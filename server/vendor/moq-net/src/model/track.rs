use crate::{Error, Result, Timescale, Timestamp, coding};
use crate::{broadcast, cache, group, stats};

use super::{Datagram, Requests};

use super::Cap;
pub use super::subscription::{Position, Subscription};

use std::{
	collections::{BTreeMap, HashSet, VecDeque},
	ops::{Bound, RangeBounds},
	sync::Arc,
	sync::OnceLock,
	sync::atomic::{AtomicBool, Ordering},
	task::{Poll, ready},
	time::Duration,
};

pub const DEFAULT_MAX_AGE: Duration = Duration::from_secs(5);

const MAX_DATAGRAMS: usize = 64;

const EVICT_SLACK: usize = 64;

const EVICT_SCAN: usize = 4;

#[derive(Clone, Copy)]
pub(super) struct ExpiryScan {
	start: usize,
	width: usize,
	now: u64,
	max_ticks: u64,
	gc: bool,
}

#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct Info {
	pub timescale: Timescale,
	pub max_age: Duration,
	pub priority: u8,
}

impl Default for Info {
	fn default() -> Self {
		Self {
			timescale: Timescale::default(),
			max_age: DEFAULT_MAX_AGE,
			priority: 0,
		}
	}
}

impl Info {
	pub fn with_timescale(mut self, timescale: Timescale) -> Self {
		self.timescale = timescale;
		self
	}

	pub fn with_max_age(mut self, max_age: Duration) -> Self {
		self.max_age = max_age;
		self
	}

	pub fn with_priority(mut self, priority: u8) -> Self {
		self.priority = priority;
		self
	}
}

#[derive(Default)]
pub(crate) struct TrackState {
	info: Option<Info>,
	published: bool,
	claimed: bool,

	broadcast: Arc<broadcast::Info>,

	cache: Arc<cache::Track>,

	lookup: BTreeMap<u64, Slot>,

	arrival: VecDeque<(u64, u32)>,

	evict: VecDeque<(u64, u32)>,

	debt: u64,

	datagrams: VecDeque<Datagram>,

	datagram_offset: usize,

	offset: usize,

	max_sequence: Option<u64>,

	latest_group: Option<u64>,

	next_stamp: u32,

	final_sequence: Option<u64>,

	sealed: bool,

	start_sequence: Option<u64>,

	start_pending: bool,

	resume: Option<Position>,

	abort: Option<Error>,

	settled: bool,

	subscriptions: kio::Shared<Subscriptions>,

	fetch: kio::Shared<FetchState>,
}

struct Slot {
	group: group::Producer,

	stamp: u32,

	visible: bool,
}

pub(crate) const CACHE_OVERHEAD: u64 = 2 * (size_of::<u64>() + size_of::<Slot>() + 2 * size_of::<(u64, u32)>()) as u64;

type Subscriptions = Vec<kio::Consumer<Subscription>>;

pub(crate) type FetchState = Requests<u64, PendingFetch>;

pub(crate) struct PendingFetch {
	priority: u8,

	frame_start: u64,

	result: kio::Producer<FetchOutcome>,
}

#[derive(Default)]
pub(crate) struct FetchOutcome {
	pub(crate) rejected: Option<Error>,
}

impl TrackState {
	fn normalize_info(broadcast: &broadcast::Info, mut info: Info) -> Info {
		info.max_age = info.max_age.min(broadcast.cache_duration);
		info
	}

	fn accept(&mut self, info: Info) {
		self.published = true;
		self.install(info);
	}

	fn poll_info(&self) -> Poll<Result<Info>> {
		if let Some(info) = &self.info {
			Poll::Ready(Ok(info.clone()))
		} else if let Some(err) = &self.abort {
			Poll::Ready(Err(err.clone()))
		} else {
			Poll::Pending
		}
	}

	fn poll_recv_group(&self, index: usize, min_sequence: u64) -> Poll<Result<Option<(group::Producer, usize)>>> {
		let start = index.saturating_sub(self.offset);
		for (i, (sequence, stamp)) in self.arrival.iter().enumerate().skip(start) {
			if *sequence >= min_sequence
				&& let Some(slot) = self.lookup.get(sequence)
				&& slot.stamp == *stamp
				&& !slot.group.is_aborted()
			{
				return Poll::Ready(Ok(Some((slot.group.clone(), self.offset + i))));
			}
		}

		if self.is_complete() {
			Poll::Ready(Ok(None))
		} else if let Some(err) = &self.abort {
			Poll::Ready(Err(err.clone()))
		} else {
			Poll::Pending
		}
	}

	fn poll_recv_datagram(&self, index: usize) -> Poll<Result<Option<(Datagram, usize)>>> {
		let start = index.saturating_sub(self.datagram_offset);
		if let Some(datagram) = self.datagrams.get(start) {
			return Poll::Ready(Ok(Some((datagram.clone(), self.datagram_offset + start))));
		}

		if self.is_complete() {
			Poll::Ready(Ok(None))
		} else if let Some(err) = &self.abort {
			Poll::Ready(Err(err.clone()))
		} else {
			Poll::Pending
		}
	}

	fn datagram_edge(&self) -> usize {
		self.datagram_offset + self.datagrams.len()
	}

	fn push_datagram(&mut self, datagram: Datagram) {
		if self.datagrams.len() == MAX_DATAGRAMS {
			self.datagrams.pop_front();
			self.datagram_offset += 1;
		}
		self.datagrams.push_back(datagram);
	}

	fn poll_next_in_range(
		&self,
		next_sequence: u64,
		end_sequence: Option<u64>,
	) -> Poll<Result<Option<group::Producer>>> {
		if let Some(end) = end_sequence
			&& end <= next_sequence
		{
			if let Some(err) = &self.abort {
				return Poll::Ready(Err(err.clone()));
			}
			return Poll::Pending;
		}

		let best = self
			.lookup
			.range(next_sequence..)
			.map(|(_, slot)| &slot.group)
			.take_while(|group| super::subscription::before_end(group.sequence, end_sequence))
			.find(|group| !group.is_aborted());

		if let Some(group) = best {
			return Poll::Ready(Ok(Some(group.clone())));
		}

		if let Some(err) = &self.abort {
			return Poll::Ready(Err(err.clone()));
		}
		if self.sealed || self.final_sequence.is_some_and(|fin| next_sequence >= fin) {
			return Poll::Ready(Ok(None));
		}
		Poll::Pending
	}

	fn covering_group(&self, sequence: u64, frame_start: u64) -> Option<&group::Producer> {
		let slot = self.lookup.get(&sequence)?;
		let first = slot.group.live_first_frame()?;
		(first as u64 <= frame_start).then_some(&slot.group)
	}

	fn max_age_bound(&self) -> Option<Duration> {
		self.info.as_ref().map(|info| info.max_age)
	}

	fn live_edge(&self, cap: Option<u64>) -> Option<PresentationEdge> {
		self.lookup
			.range(..)
			.rev()
			.filter(|(seq, _)| super::subscription::before_end(**seq, cap))
			.find_map(|(_, slot)| {
				if !slot.visible || slot.group.is_aborted() {
					return None;
				}
				let timestamp = slot.group.timestamp()?;
				Some(PresentationEdge {
					sequence: slot.group.sequence,
					stamp: slot.stamp,
					timestamp: slot.group.latest().unwrap_or(timestamp),
				})
			})
	}

	fn drift_edge(&self, cap: Option<u64>, outer: Option<(u64, Timestamp)>, successor: Option<Timestamp>) -> Edge {
		Edge {
			presentation: self.live_edge(cap),
			outer,
			cap,
			successor,
		}
	}

	fn holds(&self, sequence: u64, stamp: u32) -> bool {
		self.lookup
			.get(&sequence)
			.is_some_and(|slot| slot.stamp == stamp && !slot.group.is_aborted())
	}

	fn reach(&self, sequence: u64, cap: Option<u64>, beyond: Option<Timestamp>) -> Option<Timestamp> {
		match self.first_start(sequence.saturating_add(1), cap) {
			Some(start) => start,
			None => beyond,
		}
	}

	fn first_start(&self, from: u64, cap: Option<u64>) -> Option<Option<Timestamp>> {
		let slot = self
			.lookup
			.range(from..)
			.map(|(_, slot)| slot)
			.take_while(|slot| super::subscription::before_end(slot.group.sequence, cap))
			.find(|slot| slot.visible && !slot.group.is_aborted())?;
		Some(slot.group.timestamp())
	}

	fn served_start(&self, from: u64, cap: Option<u64>) -> Option<ServedStart> {
		let slot = self
			.lookup
			.range(from..)
			.map(|(_, slot)| slot)
			.take_while(|slot| super::subscription::before_end(slot.group.sequence, cap))
			.find(|slot| slot.visible && !slot.group.is_aborted())?;
		Some(ServedStart {
			sequence: slot.group.sequence,
			stamp: slot.stamp,
			timestamp: slot.group.timestamp()?,
		})
	}

	fn is_stale(&self, sequence: u64, edge: &Edge, budget: Duration) -> bool {
		if !self.lookup.contains_key(&sequence) {
			return false;
		}

		let local = edge
			.presentation
			.filter(|live| self.holds(live.sequence, live.stamp))
			.map(|live| (live.sequence, live.timestamp));
		let Some((_, timestamp)) = local
			.into_iter()
			.chain(edge.outer)
			.filter(|(live, _)| *live > sequence)
			.max_by_key(|(live, _)| *live)
		else {
			return false;
		};
		self.reach(sequence, edge.cap, edge.successor)
			.is_some_and(|reach| matches!(timestamp.checked_sub(reach), Ok(age) if Duration::from(age) >= budget))
	}

	fn poll_fetch_cached(&self, sequence: u64, frame_start: u64) -> Poll<Result<group::Consumer>> {
		if let Some(group) = self.covering_group(sequence, frame_start) {
			group.cache_refresh();
			return Poll::Ready(Ok(group.consume()));
		}

		if let Some(err) = &self.abort {
			return Poll::Ready(Err(err.clone()));
		}

		if self.final_sequence.is_some_and(|fin| sequence >= fin) {
			return Poll::Ready(Err(Error::NotFound));
		}

		Poll::Pending
	}

	pub(super) fn evict_expired(&mut self) {
		let scan = self.expiry_scan();
		self.evict_expired_scan(scan);
	}

	pub(super) fn expiry_scan(&self) -> ExpiryScan {
		ExpiryScan {
			start: self.cache.next_expiry_scan(EVICT_SCAN),
			width: EVICT_SCAN,
			now: self.cache.pool().now(),
			max_ticks: self.cache.pool().expiry_ticks(),
			gc: false,
		}
	}

	pub(super) fn expiry_scan_drain(&self) -> ExpiryScan {
		ExpiryScan {
			start: 0,
			width: self.evict.len(),
			now: self.cache.pool().now(),
			max_ticks: self.cache.pool().expiry_ticks(),
			gc: true,
		}
	}

	#[cfg(test)]
	pub(super) fn date_cache_accesses(&self, now: u64) {
		for slot in self.lookup.values() {
			slot.group.cache_accessed_tick(Some(now));
		}
	}

	pub(super) fn expiry_mutation_due(&self, scan: ExpiryScan) -> bool {
		let len = self.evict.len();
		if len > 0 {
			let start = scan.start % len;
			let mut retained = 0;
			for step in 0..len.min(scan.width) {
				let (sequence, stamp) = self.evict[(start + step) % len];
				let Some(slot) = self.lookup.get(&sequence) else {
					continue;
				};
				if slot.stamp != stamp {
					continue;
				}
				if slot.group.is_aborted()
					|| (Some(sequence) != self.latest_group
						&& slot
							.group
							.cache_accessed_tick(scan.gc.then_some(scan.now))
							.is_some_and(|tick| scan.now.saturating_sub(tick) > scan.max_ticks))
				{
					return true;
				}
				retained += 1;
				if !scan.gc && retained >= EVICT_SCAN {
					break;
				}
			}
		}

		self.arrival
			.front()
			.is_some_and(|(sequence, stamp)| !self.is_current(*sequence, *stamp))
			|| self
				.evict
				.front()
				.is_some_and(|(sequence, stamp)| !self.is_current(*sequence, *stamp))
			|| self.evict.len() > 2 * self.lookup.len() + EVICT_SLACK
	}

	pub(super) fn evict_expired_scan(&mut self, scan: ExpiryScan) {
		let len = self.evict.len();
		if len > 0 {
			let start = scan.start % len;
			let mut retained = 0;
			for step in 0..len.min(scan.width) {
				let (sequence, stamp) = self.evict[(start + step) % len];
				let Some(slot) = self.lookup.get(&sequence) else {
					continue;
				};
				if slot.stamp != stamp {
					continue;
				}
				if slot.group.is_aborted() {
					self.lookup.remove(&sequence);
					continue;
				}
				if Some(sequence) == self.latest_group
					|| slot
						.group
						.cache_accessed_tick(scan.gc.then_some(scan.now))
						.is_none_or(|tick| scan.now.saturating_sub(tick) <= scan.max_ticks)
				{
					retained += 1;
					if !scan.gc && retained >= EVICT_SCAN {
						break;
					}
					continue;
				}
				let slot = self.lookup.remove(&sequence).unwrap();
				let _ = slot.group.abort(Error::Old);
			}
		}

		while let Some((sequence, stamp)) = self.arrival.front() {
			if self.lookup.get(sequence).is_some_and(|slot| slot.stamp == *stamp) {
				break;
			}
			self.arrival.pop_front();
			self.offset += 1;
		}

		while let Some((sequence, stamp)) = self.evict.front() {
			if self.lookup.get(sequence).is_some_and(|slot| slot.stamp == *stamp) {
				break;
			}
			self.evict.pop_front();
		}

		if self.evict.len() > 2 * self.lookup.len() + EVICT_SLACK {
			let lookup = &self.lookup;
			self.evict
				.retain(|(sequence, stamp)| lookup.get(sequence).is_some_and(|slot| slot.stamp == *stamp));
		}
	}

	fn is_current(&self, sequence: u64, stamp: u32) -> bool {
		self.lookup.get(&sequence).is_some_and(|slot| slot.stamp == stamp)
	}

	fn clear_cache(&mut self) {
		self.lookup.clear();
		self.arrival.clear();
		self.evict.clear();
		self.latest_group = None;
		self.debt = 0;
	}

	fn install(&mut self, info: Info) {
		let info = Self::normalize_info(&self.broadcast, info);
		self.info = Some(info);
	}

	fn spawn(broadcast: Arc<broadcast::Info>) -> kio::Producer<Self> {
		let state = kio::Producer::new(Self {
			broadcast: broadcast.clone(),
			..Default::default()
		});
		let cache = cache::Track::new(broadcast.pool.clone(), state.downgrade());
		state.write().ok().expect("a new track is open").cache = cache;
		state
	}

	fn claim_sequence(&mut self, sequence: u64, frame_start: u64) -> Result<()> {
		if let Some(slot) = self.lookup.get(&sequence) {
			if slot
				.group
				.live_first_frame()
				.is_some_and(|first| first as u64 <= frame_start)
			{
				return Err(Error::Duplicate);
			}
			self.lookup.remove(&sequence);
		}
		Ok(())
	}

	fn insert_group(&mut self, group: &group::Producer, visible: bool) {
		let sequence = group.sequence;
		self.next_stamp = self.next_stamp.wrapping_add(1);
		let stamp = self.next_stamp;

		if self.latest_group.is_none_or(|latest| sequence >= latest) {
			if let Some(latest) = self.latest_group
				&& sequence > latest
				&& let Some(prev) = self.lookup.get(&latest)
			{
				prev.group.cache_demote();
				self.evict.push_back((latest, prev.stamp));
			}
			self.latest_group = Some(sequence);
		} else {
			group.cache_demote();
			self.evict.push_back((sequence, stamp));
		}

		self.max_sequence = Some(self.max_sequence.map_or(sequence, |max| max.max(sequence)));
		self.lookup.insert(
			sequence,
			Slot {
				group: group.clone(),
				stamp,
				visible,
			},
		);
		if visible {
			self.arrival.push_back((sequence, stamp));
		}
	}

	fn commit_group(&mut self, group: &group::Producer, visible: bool) {
		self.charge_debt();
		self.insert_group(group, visible);
		self.evict_expired();
	}

	pub(super) fn charge_debt(&mut self) {
		let written = self.cache.take_written();
		let pool = self.cache.pool().clone();
		match pool.accrue(written) {
			Some(mut accrued) => {
				if self.oldest_is_stale(&pool) {
					accrued = accrued.saturating_mul(2);
				}
				self.debt = self.debt.saturating_add(accrued).min(pool.used());
				self.pay_debt(&pool, written.saturating_mul(2));
			}
			None => self.debt = 0,
		}
	}

	fn oldest_is_stale(&self, pool: &cache::Pool) -> bool {
		let Some(average) = pool.average() else {
			return false;
		};
		let Some((sequence, stamp)) = self.evict.front() else {
			return false;
		};
		let Some(slot) = self.lookup.get(sequence) else {
			return false;
		};
		slot.stamp == *stamp && !slot.group.is_aborted() && slot.group.cache_accessed() <= average
	}

	fn pay_debt(&mut self, pool: &cache::Pool, cap: u64) {
		let average = pool.average().unwrap_or(0);
		let mut paid = 0u64;
		let mut scanned = 0usize;
		for _ in 0..self.evict.len() {
			if self.debt == 0 || paid >= cap || scanned >= EVICT_SCAN {
				return;
			}
			let Some((sequence, stamp)) = self.evict.pop_front() else {
				return;
			};
			let Some(slot) = self.lookup.get(&sequence) else {
				continue;
			};
			if slot.stamp != stamp {
				continue;
			}
			if slot.group.is_aborted() {
				self.lookup.remove(&sequence);
				continue;
			}
			if Some(sequence) == self.latest_group {
				self.evict.push_back((sequence, stamp));
				continue;
			}

			scanned += 1;
			if slot.group.cache_accessed() > average {
				self.evict.push_back((sequence, stamp));
				continue;
			}
			let size = slot.group.cache_size();
			if size > self.debt {
				self.evict.push_front((sequence, stamp));
				return;
			}

			self.debt -= size;
			paid = paid.saturating_add(size);
			let slot = self.lookup.remove(&sequence).unwrap();
			let _ = slot.group.abort(Error::Evicted);
		}
	}

	fn set_start(&mut self, start_sequence: Option<u64>, pending: bool) {
		self.start_sequence = start_sequence;
		self.start_pending = pending;
	}

	fn set_final(&mut self, final_sequence: u64) -> Result<()> {
		if self.final_sequence.is_some() {
			return Err(Error::Closed);
		}
		if let Some(max) = self.max_sequence
			&& final_sequence <= max
		{
			return Err(Error::ProtocolViolation);
		}
		self.final_sequence = Some(final_sequence);
		Ok(())
	}

	fn is_complete(&self) -> bool {
		let reached = self
			.final_sequence
			.is_some_and(|fin| self.sealed || self.max_sequence.map_or(0, |max| max.saturating_add(1)) >= fin);
		reached && (self.abort.is_none() || self.settled)
	}

	fn is_settled(&self) -> bool {
		let Some(fin) = self.final_sequence else {
			return false;
		};
		self.is_complete() && self.lookup.range(..fin).all(|(_, slot)| slot.group.is_finished())
	}

	fn resume_position(&self) -> Option<Position> {
		if self.resume.is_some() {
			return self.resume;
		}

		let max = self.latest_group?;
		match self.lookup.get(&max).and_then(|slot| slot.group.resume_frame()) {
			Some(frame) => Some(Position {
				group: max,
				frame: frame as u64,
			}),
			None => Some(Position::group(max.saturating_add(1))),
		}
	}

	fn poll_finished(&self) -> Poll<Result<u64>> {
		if let Some(fin) = self.final_sequence {
			Poll::Ready(Ok(fin))
		} else if let Some(err) = &self.abort {
			Poll::Ready(Err(err.clone()))
		} else {
			Poll::Pending
		}
	}

	fn modify(producer: &kio::Producer<Self>) -> Result<kio::Mut<'_, Self>> {
		producer.write().map_err(|r| r.abort.clone().unwrap_or(Error::Dropped))
	}

	pub(crate) fn insert_group_request(
		&mut self,
		sequence: u64,
		frame_start: u64,
		info: Option<Info>,
	) -> Result<group::Producer> {
		if let Some(err) = &self.abort {
			return Err(err.clone());
		}
		if let Some(fin) = self.final_sequence
			&& sequence >= fin
		{
			return Err(Error::Closed);
		}

		if self.info.is_none() {
			self.install(info.unwrap_or_default());
		}
		let info = self.info.clone().unwrap();

		self.claim_sequence(sequence, frame_start)?;

		let group = group::Producer::new(group::Info { sequence }, info, self.cache.clone());
		group.cache_refresh();
		self.commit_group(&group, false);
		Ok(group)
	}
}

fn commit_abort(mut state: kio::Mut<'_, TrackState>, err: Error) {
	state.resume = state.resume_position();
	state.settled = state.is_settled();
	state.abort = Some(err);
	state.clear_cache();
	state.datagrams.clear();
	state.close();
}

#[derive(Clone)]
pub struct Producer {
	name: Arc<str>,
	info: Info,
	broadcast: Arc<broadcast::Info>,
	state: kio::Producer<TrackState>,
	prev_subscription: Option<Subscription>,
	alive: Arc<Alive>,
	stats: stats::Scope,
}

impl Producer {
	pub(crate) fn publisher_priority(&self) -> u8 {
		self.info.priority
	}

	pub(crate) fn new(
		broadcast: Arc<broadcast::Info>,
		name: impl Into<Arc<str>>,
		info: impl Into<Option<Info>>,
	) -> Self {
		let name = name.into();
		let info = TrackState::normalize_info(&broadcast, info.into().unwrap_or_default());
		let state = TrackState::spawn(broadcast.clone());
		state.write().ok().expect("a new track is open").accept(info.clone());
		let alive = Alive::new(name.clone(), state.clone());
		alive.publish(None);
		Self {
			name,
			info,
			state,
			broadcast,
			prev_subscription: None,
			alive,
			stats: stats::Scope::default(),
		}
	}

	pub(crate) fn with_stats(mut self, scope: stats::Scope) -> Self {
		self.alive.publish(Some(&scope));
		self.stats = scope;
		self
	}

	pub fn name(&self) -> &str {
		&self.name
	}

	pub fn broadcast(&self) -> &broadcast::Info {
		&self.broadcast
	}

	pub(crate) fn adopt_group(&mut self, group: group::Producer, visible: bool) -> Result<()> {
		let mut state = self.modify()?;
		if let Some(fin) = state.final_sequence
			&& group.sequence >= fin
		{
			return Err(Error::Closed);
		}
		if state.lookup.contains_key(&group.sequence) {
			return Err(Error::Duplicate);
		}
		state.insert_group(&group, visible);
		Ok(())
	}

	pub fn create_group(&self, group: group::Info) -> Result<group::Producer> {
		let mut state = self.modify()?;
		if let Some(fin) = state.final_sequence
			&& group.sequence >= fin
		{
			return Err(Error::Closed);
		}
		let track = state.info.clone().unwrap();

		state.claim_sequence(group.sequence, 0)?;

		let group = group::Producer::new(group, track, state.cache.clone()).with_meter(self.stats.meter());
		state.commit_group(&group, true);

		Ok(group)
	}

	pub fn append_group(&self) -> Result<group::Producer> {
		let mut state = self.modify()?;
		let sequence = match state.max_sequence {
			Some(s) => s.checked_add(1).ok_or(coding::BoundsExceeded)?,
			None => 0,
		};
		if let Some(fin) = state.final_sequence
			&& sequence >= fin
		{
			return Err(Error::Closed);
		}

		let track = state.info.clone().unwrap();

		let group =
			group::Producer::new(group::Info { sequence }, track, state.cache.clone()).with_meter(self.stats.meter());
		state.commit_group(&group, true);

		Ok(group)
	}

	pub fn append_datagram<B: crate::IntoBytes>(&mut self, timestamp: Timestamp, payload: B) -> Result<u64> {
		let payload = payload.into_bytes();
		if payload.len() > super::datagram::MAX_DATAGRAM_PAYLOAD {
			return Err(Error::FrameTooLarge);
		}
		let meter = self.stats.meter();
		let mut state = self.modify()?;
		let timescale = state.info.as_ref().unwrap().timescale;
		let timestamp = timestamp.convert(timescale).map_err(|_| Error::TimestampMismatch)?;
		let sequence = match state.max_sequence {
			Some(s) => s.checked_add(1).ok_or(coding::BoundsExceeded)?,
			None => 0,
		};
		if let Some(fin) = state.final_sequence
			&& sequence >= fin
		{
			return Err(Error::Closed);
		}
		state.max_sequence = Some(sequence);
		meter.datagram(payload.len() as u64);
		state.push_datagram(Datagram {
			sequence,
			timestamp,
			payload,
		});
		let cache = state.cache.clone();
		drop(state);
		cache.settle(None);
		Ok(sequence)
	}

	pub fn insert_datagram<B: crate::IntoBytes>(
		&mut self,
		sequence: u64,
		timestamp: Timestamp,
		payload: B,
	) -> Result<()> {
		let payload = payload.into_bytes();
		if payload.len() > super::datagram::MAX_DATAGRAM_PAYLOAD {
			return Err(Error::FrameTooLarge);
		}
		let meter = self.stats.meter();
		let mut state = self.modify()?;
		let timescale = state.info.as_ref().unwrap().timescale;
		let timestamp = timestamp.convert(timescale).map_err(|_| Error::TimestampMismatch)?;
		if let Some(fin) = state.final_sequence
			&& sequence >= fin
		{
			return Err(Error::Closed);
		}
		state.max_sequence = Some(state.max_sequence.unwrap_or(0).max(sequence));
		meter.datagram(payload.len() as u64);
		state.push_datagram(Datagram {
			sequence,
			timestamp,
			payload,
		});
		let cache = state.cache.clone();
		drop(state);
		cache.settle(None);
		Ok(())
	}

	pub fn write_frame<B: crate::IntoBytes>(&mut self, timestamp: Timestamp, frame: B) -> Result<()> {
		let frame = crate::IntoBytes::into_bytes(frame);
		if frame.len() as u64 > group::MAX_CACHE_BYTES {
			return Err(Error::FrameTooLarge);
		}
		let mut group = self.append_group()?;
		group.write_frame(timestamp, frame)?;
		group.finish()?;
		Ok(())
	}

	pub fn finish(&self) -> Result<()> {
		let mut state = self.modify()?;
		let final_sequence = match state.max_sequence {
			Some(max) => max.checked_add(1).ok_or(coding::BoundsExceeded)?,
			None => 0,
		};
		state.set_final(final_sequence)
	}

	pub fn finish_at(&mut self, final_sequence: u64) -> Result<()> {
		self.modify()?.set_final(final_sequence)
	}

	pub fn start_at(&mut self, sequence: impl Into<Option<u64>>) -> Result<()> {
		self.modify()?.set_start(sequence.into(), false);
		Ok(())
	}

	pub(crate) fn request_start(&mut self, sequence: Option<u64>) -> Result<()> {
		self.modify()?.set_start(sequence, true);
		Ok(())
	}

	#[cfg(test)]
	pub(crate) fn start_sequence(&self) -> Option<u64> {
		self.state.read().start_sequence
	}

	pub fn final_sequence(&self) -> Option<u64> {
		self.state.read().final_sequence
	}

	pub fn abort(self, err: Error) -> Result<()> {
		commit_abort(self.modify()?, err);
		Ok(())
	}

	#[expect(
		clippy::result_large_err,
		reason = "return the owned producer without allocating on an idle check"
	)]
	pub fn abort_unused(self, err: Error) -> std::result::Result<(), Self> {
		match self.state.write_unused() {
			kio::Unused::Idle(guard) => {
				commit_abort(guard, err);
				return Ok(());
			}
			kio::Unused::Closed => return Ok(()),
			kio::Unused::Used => {}
		}
		Err(self)
	}

	pub fn is_used(&self) -> bool {
		!self.is_closed() && self.state.is_used()
	}

	pub async fn unused(&self) -> Result<()> {
		self.state.unused().await.map_err(|_| self.abort_reason())
	}

	pub async fn used(&self) -> Result<()> {
		self.state.used().await.map_err(|_| self.abort_reason())
	}

	pub async fn closed(&self) -> Error {
		kio::wait(|waiter| self.poll_closed(waiter)).await
	}

	pub fn poll_closed(&self, waiter: &kio::Waiter) -> Poll<Error> {
		self.state.poll_closed(waiter).map(|()| self.abort_reason())
	}

	fn abort_reason(&self) -> Error {
		self.state.read().abort.clone().unwrap_or(Error::Dropped)
	}

	pub fn is_closed(&self) -> bool {
		self.state.read().is_closed()
	}

	pub fn latest(&self) -> Option<u64> {
		self.state.read().max_sequence
	}

	pub fn is_clone(&self, other: &Self) -> bool {
		self.state.same_channel(&other.state)
	}

	pub(crate) fn weak(&self) -> TrackWeak {
		TrackWeak {
			name: self.name.clone(),
			state: self.state.weak(),
		}
	}

	pub fn demand(&self) -> Demand {
		Demand {
			name: self.name.clone(),
			state: self.state.weak(),
		}
	}

	pub fn consume(&self) -> Consumer {
		Consumer::plain(self.name.clone(), self.state.consume())
	}

	pub fn subscribe(&self, subscription: impl Into<Option<Subscription>>) -> Subscriber {
		let preferences = subscription.into().unwrap_or_default();

		let info = self.info.clone();
		let min_sequence = floor_of(&preferences);
		let subscription = kio::Producer::new(preferences);
		register_subscription(self.state.read(), &subscription);
		let drift_anchor = kio::Producer::new(Anchor::default());

		let broadcast = self.state.read().broadcast.clone();
		let datagram_index = self.state.read().datagram_edge();
		Subscriber {
			name: self.name.clone(),
			broadcast,
			info,
			inner: SubscriberKind::Plain(PlainSubscriber {
				state: self.state.consume(),
				subscription,
				min_sequence,
				index: 0,
				datagram_index,
				next_sequence: 0,
				end_sequence: None,
				parked: BTreeMap::new(),
				stale_cap: None,
				drift_anchor,
				stale: stats::Content::default(),
				seek_pending: BTreeMap::new(),
			}),
			stats: stats::Scope::default(),
			_stats_sub: stats::Subscription::default(),
		}
	}

	pub async fn subscription_changed(&mut self) -> Result<Option<Subscription>> {
		kio::wait(|waiter| self.poll_subscription_changed(waiter)).await
	}

	pub fn subscription(&self) -> Option<Subscription> {
		let state = self.state.read();
		let (subs, bound) = (state.subscriptions.clone(), state.max_age_bound());
		drop(state);
		snapshot_subscription(&subs, bound)
	}

	pub fn poll_subscription_changed(&mut self, waiter: &kio::Waiter) -> Poll<Result<Option<Subscription>>> {
		if self.state.poll_closed(waiter).is_ready() {
			let abort = self.state.read().abort.clone();
			return Poll::Ready(Err(abort.unwrap_or(Error::Dropped)));
		}

		let state = self.state.read();
		let (subs, bound) = (state.subscriptions.clone(), state.max_age_bound());
		drop(state);

		let prev = &self.prev_subscription;
		let mut combined = None;
		let mut guard = ready!(subs.poll(waiter, |subs| {
			let next = combined_subscription(subs, bound, waiter);
			if &next == prev {
				Poll::Pending
			} else {
				combined = next;
				Poll::Ready(())
			}
		}));
		guard.retain(|sub| !sub.is_closed());
		drop(guard);
		self.prev_subscription = combined.clone();
		Poll::Ready(Ok(combined))
	}

	pub fn poll_unused(&self, waiter: &kio::Waiter) -> Poll<Result<()>> {
		self.state.poll_unused(waiter).map(|used| match used {
			Some(()) => Ok(()),
			None => Err(self.abort_reason()),
		})
	}

	pub fn dynamic(&self) -> Dynamic {
		Dynamic::new(self.name.clone(), self.state.clone(), self.alive.clone())
	}

	fn modify(&self) -> Result<kio::Mut<'_, TrackState>> {
		TrackState::modify(&self.state)
	}
}

fn poll_requested_group(
	state: &kio::Producer<TrackState>,
	fetch: &kio::Shared<FetchState>,
	waiter: &kio::Waiter,
) -> Poll<Result<group::Request>> {
	if let Poll::Ready(mut guard) = fetch.poll(waiter, |fetch| {
		if fetch.has_queued() {
			Poll::Ready(())
		} else {
			Poll::Pending
		}
	}) {
		let sequence = guard.pop().expect("predicate guaranteed a request");
		let pending = guard.get(&sequence).expect("popped key must be pending");
		let priority = pending.priority;
		let frame_start = pending.frame_start;
		let result = pending.result.clone();
		drop(guard);
		return Poll::Ready(Ok(group::Request {
			state: state.clone(),
			fetch: fetch.clone(),
			sequence,
			priority,
			frame_start,
			result,
			done: false,
		}));
	}

	match state.poll_ref(waiter, |state| match &state.abort {
		Some(err) => Poll::Ready(err.clone()),
		None => Poll::Pending,
	}) {
		Poll::Ready(Ok(err)) => Poll::Ready(Err(err)),
		Poll::Ready(Err(closed)) => Poll::Ready(Err(closed.abort.clone().unwrap_or(Error::Dropped))),
		Poll::Pending => Poll::Pending,
	}
}

pub struct Dynamic {
	name: Arc<str>,
	state: kio::Producer<TrackState>,
	fetch: kio::Shared<FetchState>,
	alive: Arc<Alive>,
}

impl Dynamic {
	fn new(name: Arc<str>, state: kio::Producer<TrackState>, alive: Arc<Alive>) -> Self {
		let fetch = state.read().fetch.clone();
		fetch.lock().add_handler();
		Self {
			name,
			state,
			fetch,
			alive,
		}
	}

	pub fn name(&self) -> &str {
		&self.name
	}

	pub async fn requested_group(&self) -> Result<group::Request> {
		kio::wait(|waiter| self.poll_requested_group(waiter)).await
	}

	pub fn poll_requested_group(&self, waiter: &kio::Waiter) -> Poll<Result<group::Request>> {
		poll_requested_group(&self.state, &self.fetch, waiter)
	}

	pub fn poll_unused(&self, waiter: &kio::Waiter) -> Poll<()> {
		self.state.poll_unused(waiter).map(|_| ())
	}
}

impl Clone for Dynamic {
	fn clone(&self) -> Self {
		self.fetch.lock().add_handler();
		Self {
			name: self.name.clone(),
			state: self.state.clone(),
			fetch: self.fetch.clone(),
			alive: self.alive.clone(),
		}
	}
}

impl Drop for Dynamic {
	fn drop(&mut self) {
		let mut fetch = self.fetch.lock();
		if fetch.remove_handler() {
			fetch.drain_queued();
		}
	}
}

struct Alive {
	name: Arc<str>,
	state: kio::Producer<TrackState>,

	published: AtomicBool,

	stats: OnceLock<stats::Subscription>,
}

impl Alive {
	fn new(name: Arc<str>, state: kio::Producer<TrackState>) -> Arc<Self> {
		Arc::new(Self {
			name,
			state,
			published: Default::default(),
			stats: Default::default(),
		})
	}

	fn publish(&self, stats: Option<&stats::Scope>) {
		self.published.store(true, Ordering::Relaxed);
		if let Some(scope) = stats {
			let _ = self.stats.set(scope.subscribe());
		}
	}
}

impl Drop for Alive {
	fn drop(&mut self) {
		if !self.published.load(Ordering::Relaxed) {
			return;
		}
		match self.state.write() {
			Ok(mut state) => {
				if state.final_sequence.is_some() {
					state.sealed = true;
					return;
				}
				if state.abort.is_some() {
					return;
				}
				tracing::warn!(
					track = %self.name,
					"track::Producer dropped without finish() or abort()"
				);
				state.resume = state.resume_position();
				state.clear_cache();
				state.datagrams.clear();
			}
			Err(state) => {
				if state.final_sequence.is_some() || state.abort.is_some() {
					return;
				}
				tracing::warn!(
					track = %self.name,
					"track::Producer dropped without finish() or abort()"
				);
			}
		}
	}
}

fn combined_subscription(subs: &Subscriptions, bound: Option<Duration>, waiter: &kio::Waiter) -> Option<Subscription> {
	let mut combined = None;
	for sub in subs.iter() {
		if sub.is_closed() {
			continue;
		}
		let _ = sub.poll_closed(waiter);
		let _ = sub.poll(waiter, |_| Poll::<()>::Pending);
		if let Poll::Ready(merged) = sub.read().poll_combined(&combined) {
			combined = Some(merged);
		}
	}
	clamp_combined(combined, bound)
}

fn snapshot_subscription(subs: &kio::Shared<Subscriptions>, bound: Option<Duration>) -> Option<Subscription> {
	let mut combined: Option<Subscription> = None;
	for sub in subs.read().iter() {
		if sub.is_closed() {
			continue;
		}
		if let Poll::Ready(merged) = sub.read().poll_combined(&combined) {
			combined = Some(merged);
		}
	}
	clamp_combined(combined, bound)
}

fn servable_cap(cursor: Option<u64>, outer: Option<u64>) -> Option<u64> {
	super::subscription::min_some(cursor, outer)
}

fn floor_of(subscription: &Subscription) -> u64 {
	subscription.start.map(|start| start.group).unwrap_or(0)
}

fn clamp_max_age(mut max_age: Duration, bound: Option<Duration>) -> Duration {
	if let Some(bound) = bound {
		max_age = max_age.min(bound);
	}
	max_age
}

fn clamp_combined(combined: Option<Subscription>, bound: Option<Duration>) -> Option<Subscription> {
	let mut combined = combined?;
	combined.max_age = clamp_max_age(combined.max_age, bound);
	Some(combined)
}

fn register_subscription(state: kio::Ref<'_, TrackState>, subscription: &kio::Producer<Subscription>) {
	if state.is_closed() {
		return;
	}
	let subs = state.subscriptions.clone();
	drop(state);
	subs.lock().push(subscription.consume());
}

#[derive(Clone)]
pub(crate) struct TrackWeak {
	name: Arc<str>,
	state: kio::ProducerWeak<TrackState>,
}

impl TrackWeak {
	pub fn try_consume(&self) -> Option<Consumer> {
		Some(Consumer::plain(self.name.clone(), self.state.try_consume()?))
	}

	pub(crate) fn name(&self) -> &Arc<str> {
		&self.name
	}

	pub(crate) fn reject(&self, err: Error) -> bool {
		let Some(producer) = self.state.produce() else {
			return false;
		};
		let Ok(mut state) = producer.write() else {
			return false;
		};
		if state.published || state.claimed || state.abort.is_some() {
			return false;
		}
		state.abort = Some(err);
		state.close();
		true
	}

	pub(crate) fn is_used(&self) -> bool {
		!self.state.is_closed() && self.state.is_used()
	}

	pub(crate) fn poll_used(&self, waiter: &kio::Waiter) {
		let _ = self.state.poll_used(waiter);
	}

	pub(crate) fn poll_unused(&self, waiter: &kio::Waiter) {
		let _ = self.state.poll_unused(waiter);
	}
}

impl super::WeakEntry for TrackWeak {
	fn is_closed(&self) -> bool {
		self.state.is_closed()
	}

	fn same_channel(&self, other: &Self) -> bool {
		self.state.same_channel(&other.state)
	}
}

#[derive(Clone)]
pub struct Demand {
	name: Arc<str>,
	state: kio::ProducerWeak<TrackState>,
}

impl Demand {
	pub fn name(&self) -> &str {
		&self.name
	}

	pub async fn used(&self) -> Result<()> {
		self.state.used().await.map_err(|_| self.abort_reason())
	}

	pub async fn unused(&self) -> Result<()> {
		self.state.unused().await.map_err(|_| self.abort_reason())
	}

	pub async fn closed(&self) -> Error {
		self.state.closed().await;
		self.abort_reason()
	}

	pub(crate) fn priority(&self) -> u8 {
		self.state.read().info.as_ref().map_or(0, |info| info.priority)
	}

	pub fn is_used(&self) -> bool {
		self.state.is_used()
	}

	pub fn poll_used(&self, waiter: &kio::Waiter) -> Poll<Result<()>> {
		self.state.poll_used(waiter).map(|used| match used {
			Some(()) => Ok(()),
			None => Err(self.abort_reason()),
		})
	}

	pub fn poll_unused(&self, waiter: &kio::Waiter) -> Poll<Result<()>> {
		self.state.poll_unused(waiter).map(|used| match used {
			Some(()) => Ok(()),
			None => Err(self.abort_reason()),
		})
	}

	pub(crate) fn is_closed(&self) -> bool {
		self.state.is_closed()
	}

	pub(crate) fn poll_state(&self, waiter: &kio::Waiter) -> DemandState {
		loop {
			match self.state.poll_used(waiter) {
				Poll::Ready(None) => return DemandState::Closed,
				Poll::Pending => return DemandState::Idle,
				Poll::Ready(Some(())) => match self.state.poll_unused(waiter) {
					Poll::Ready(None) => return DemandState::Closed,
					Poll::Pending => return DemandState::Active,
					Poll::Ready(Some(())) => continue,
				},
			}
		}
	}

	fn abort_reason(&self) -> Error {
		self.state.read().abort.clone().unwrap_or(Error::Dropped)
	}
}

#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub(crate) enum DemandState {
	Active,
	Idle,
	Closed,
}

#[derive(Clone)]
pub struct Consumer {
	name: Arc<str>,
	broadcast: Arc<broadcast::Info>,
	inner: ConsumerKind,
	stats: stats::Scope,
}

#[derive(Clone)]
enum ConsumerKind {
	Plain(kio::Consumer<TrackState>),
	Spliced(super::resume::Consumer),
}

impl Consumer {
	fn plain(name: Arc<str>, state: kio::Consumer<TrackState>) -> Self {
		let broadcast = state.read().broadcast.clone();
		Self {
			name,
			broadcast,
			inner: ConsumerKind::Plain(state),
			stats: stats::Scope::default(),
		}
	}

	pub(crate) fn spliced(name: Arc<str>, broadcast: Arc<broadcast::Info>, resume: super::resume::Consumer) -> Self {
		Self {
			name,
			broadcast,
			inner: ConsumerKind::Spliced(resume),
			stats: stats::Scope::default(),
		}
	}

	pub(crate) fn with_stats(mut self, scope: stats::Scope) -> Self {
		self.stats = scope;
		self
	}

	pub(crate) fn with_broadcast(mut self, broadcast: Arc<broadcast::Info>) -> Self {
		self.broadcast = broadcast;
		self
	}

	pub(crate) fn cached_groups(&self) -> Vec<(group::Producer, bool)> {
		match &self.inner {
			ConsumerKind::Plain(state) => {
				let state = state.read();
				let mut out = Vec::with_capacity(state.lookup.len());
				for (sequence, stamp) in state.arrival.iter() {
					if let Some(slot) = state.lookup.get(sequence)
						&& slot.stamp == *stamp
						&& !slot.group.is_aborted()
					{
						out.push((slot.group.clone(), slot.visible));
					}
				}
				let mut copied: HashSet<u64> = out.iter().map(|(group, _)| group.sequence).collect();
				for (sequence, slot) in state.lookup.iter() {
					if !slot.group.is_aborted() && copied.insert(*sequence) {
						out.push((slot.group.clone(), slot.visible));
					}
				}
				out
			}
			ConsumerKind::Spliced(resume) => resume.cached_groups(),
		}
	}

	pub(crate) fn cached_group(&self, sequence: u64, frame_start: u64) -> Option<group::Consumer> {
		match &self.inner {
			ConsumerKind::Plain(state) => {
				let state = state.read();
				let group = state.covering_group(sequence, frame_start)?;
				group.cache_refresh();
				Some(group.consume())
			}
			ConsumerKind::Spliced(resume) => resume.cached_group(sequence, frame_start),
		}
	}

	pub(crate) fn cached_info(&self) -> Option<Info> {
		match &self.inner {
			ConsumerKind::Plain(state) => state.read().info.clone(),
			ConsumerKind::Spliced(resume) => resume.cached_info(),
		}
	}

	pub fn name(&self) -> &str {
		&self.name
	}

	pub fn broadcast(&self) -> &broadcast::Info {
		&self.broadcast
	}

	pub fn subscribe(&self, subscription: impl Into<Option<Subscription>>) -> kio::Pending<Subscribing> {
		let subscription = kio::Producer::new(subscription.into().unwrap_or_default());

		let inner = match &self.inner {
			ConsumerKind::Plain(state) => {
				register_subscription(state.read(), &subscription);
				SubscribingKind::Plain(state.clone())
			}
			ConsumerKind::Spliced(resume) => SubscribingKind::Spliced(resume.clone()),
		};

		kio::Pending::new(Subscribing {
			name: self.name.clone(),
			broadcast: self.broadcast.clone(),
			inner,
			subscription,
			stats: self.stats.clone(),
		})
	}

	pub(crate) fn poll_start(&self, waiter: &kio::Waiter) -> Poll<Option<u64>> {
		match &self.inner {
			ConsumerKind::Plain(state) => {
				let res = state.poll(waiter, |state| match state.start_pending && state.abort.is_none() {
					true => Poll::Pending,
					false => Poll::Ready(state.start_sequence),
				});
				match res {
					Poll::Ready(Ok(start)) => Poll::Ready(start),
					Poll::Ready(Err(state)) => Poll::Ready(state.start_sequence),
					Poll::Pending => Poll::Pending,
				}
			}
			ConsumerKind::Spliced(_) => Poll::Ready(None),
		}
	}

	pub(crate) fn peek_latest(&self) -> Option<group::Consumer> {
		match &self.inner {
			ConsumerKind::Plain(state) => {
				let sequence = state.read().max_sequence?;
				self.peek_group(sequence)
			}
			ConsumerKind::Spliced(resume) => resume.peek_latest(),
		}
	}

	pub(crate) fn live_edge(&self, cap: Option<u64>) -> Option<LiveEdge> {
		match &self.inner {
			ConsumerKind::Plain(state) => {
				let edge = state.read().live_edge(cap)?;
				Some(LiveEdge {
					sequence: edge.sequence,
					timestamp: edge.timestamp,
					stamp: edge.stamp,
					track: state.weak(),
				})
			}
			ConsumerKind::Spliced(resume) => resume.live_edge(cap),
		}
	}

	pub(crate) fn served_start(&self, from: u64, cap: Option<u64>) -> Option<Successor> {
		match &self.inner {
			ConsumerKind::Plain(state) => {
				let served = state.read().served_start(from, cap)?;
				Some(Successor {
					sequence: served.sequence,
					timestamp: served.timestamp,
					stamp: served.stamp,
					track: state.weak(),
				})
			}
			ConsumerKind::Spliced(resume) => resume.served_start(from, cap),
		}
	}

	pub(crate) fn peek_before(&self, sequence: u64) -> Option<group::Consumer> {
		match &self.inner {
			ConsumerKind::Plain(state) => {
				let state = state.read();
				state
					.lookup
					.range(..sequence)
					.rev()
					.map(|(_, slot)| &slot.group)
					.find(|group| !group.is_aborted())
					.map(|group| group.consume())
			}
			ConsumerKind::Spliced(resume) => resume.peek_before(sequence),
		}
	}

	pub(crate) fn peek_group(&self, sequence: u64) -> Option<group::Consumer> {
		match &self.inner {
			ConsumerKind::Plain(state) => {
				let state = state.read();
				let slot = state.lookup.get(&sequence)?;
				if slot.group.is_aborted() {
					return None;
				}
				Some(slot.group.consume())
			}
			ConsumerKind::Spliced(resume) => resume.peek_group(sequence),
		}
	}

	pub(crate) fn guard_group(
		&self,
		group: group::Consumer,
		subscription: kio::Consumer<Subscription>,
		anchor: kio::Consumer<Anchor>,
		bound: Option<u64>,
	) -> group::Consumer {
		let ConsumerKind::Plain(state) = &self.inner else {
			return group;
		};
		let sequence = group.sequence;
		group.with_expiry(Arc::new(GroupExpiry {
			state: state.weak(),
			subscription,
			anchor,
			bound,
			sequence,
		}))
	}

	pub(crate) fn poll_peek_group(&self, sequence: u64, waiter: &kio::Waiter) -> Poll<Option<group::Consumer>> {
		let ConsumerKind::Plain(state) = &self.inner else {
			return Poll::Pending;
		};

		let res = state.poll(waiter, |state| {
			match state.lookup.get(&sequence) {
				Some(slot) if !slot.group.is_aborted() => Poll::Ready(Some(slot.group.consume())),
				Some(_) => Poll::Ready(None),
				None if state.final_sequence.is_some_and(|fin| sequence >= fin) => Poll::Ready(None),
				None if state.start_sequence.is_some_and(|start| sequence < start) => Poll::Ready(None),
				None => Poll::Pending,
			}
		});

		match res {
			Poll::Ready(Ok(res)) => Poll::Ready(res),
			Poll::Ready(Err(_)) => Poll::Ready(None),
			Poll::Pending => Poll::Pending,
		}
	}

	pub(crate) fn poll_serving_group(&self, sequence: u64, index: u64, waiter: &kio::Waiter) -> Poll<()> {
		let ConsumerKind::Plain(state) = &self.inner else {
			return Poll::Pending;
		};
		let res = state.poll(waiter, |state| match state.lookup.get(&sequence) {
			Some(slot) if !slot.group.is_aborted() => {
				let mut group = slot.group.consume();
				group.start_at(index);
				match group.index() == index {
					true => Poll::Ready(()),
					false => Poll::Pending,
				}
			}
			_ => Poll::Pending,
		});
		match res {
			Poll::Ready(Ok(())) => Poll::Ready(()),
			Poll::Ready(Err(_)) | Poll::Pending => Poll::Pending,
		}
	}

	pub fn fetch_group(&self, sequence: u64, options: impl Into<Option<group::Fetch>>) -> kio::Pending<Fetching> {
		let options = options.into().unwrap_or_default();

		self.stats.fetch();

		let state = match &self.inner {
			ConsumerKind::Plain(state) => state,
			ConsumerKind::Spliced(resume) => {
				return kio::Pending::new(Fetching {
					inner: FetchingKind::Spliced(resume.fetch_group(sequence, options)),
					stats: self.stats.clone(),
				});
			}
		};

		let mut result = None;

		let (fetch, unresolved) = {
			let state = state.read();
			(
				state.fetch.clone(),
				state.poll_fetch_cached(sequence, options.frame_start).is_pending(),
			)
		};

		if unresolved {
			let mut fetch = fetch.lock();
			if let Some(pending) = fetch.join(&sequence) {
				pending.priority = pending.priority.max(options.priority);
				pending.frame_start = pending.frame_start.min(options.frame_start);
				result = Some(pending.result.consume());
			} else {
				let producer = kio::Producer::<FetchOutcome>::default();
				let consumer = producer.consume();
				let attempt = PendingFetch {
					priority: options.priority,
					frame_start: options.frame_start,
					result: producer,
				};
				if fetch.insert(sequence, attempt).is_ok() {
					result = Some(consumer);
				}
			}
		}

		kio::Pending::new(Fetching {
			inner: FetchingKind::Plain {
				state: state.clone(),
				fetch,
				sequence,
				frame_start: options.frame_start,
				result,
			},
			stats: self.stats.clone(),
		})
	}

	pub fn query(&self) -> kio::Pending<Querying> {
		kio::Pending::new(Querying {
			inner: match &self.inner {
				ConsumerKind::Plain(state) => QueryingKind::Plain(state.clone()),
				ConsumerKind::Spliced(resume) => QueryingKind::Spliced(resume.clone()),
			},
		})
	}

	pub fn latest(&self) -> Option<u64> {
		match &self.inner {
			ConsumerKind::Plain(state) => state.read().max_sequence,
			ConsumerKind::Spliced(resume) => resume.latest(),
		}
	}

	pub(crate) fn resume_position(&self) -> Option<Position> {
		match &self.inner {
			ConsumerKind::Plain(state) => state.read().resume_position(),
			ConsumerKind::Spliced(resume) => resume.resume_position(),
		}
	}

	pub(crate) fn poll_complete(&self, waiter: &kio::Waiter) -> Poll<Result<()>> {
		let ConsumerKind::Plain(state) = &self.inner else {
			return Poll::Pending;
		};
		match ready!(state.poll(waiter, |state| {
			if state.is_complete() {
				Poll::Ready(())
			} else {
				Poll::Pending
			}
		})) {
			Ok(_) => Poll::Ready(Ok(())),
			Err(closed) => Poll::Ready(Err(closed.abort.clone().unwrap_or(Error::Dropped))),
		}
	}
}

pub struct Subscribing {
	name: Arc<str>,
	broadcast: Arc<broadcast::Info>,
	inner: SubscribingKind,
	subscription: kio::Producer<Subscription>,
	stats: stats::Scope,
}

enum SubscribingKind {
	Plain(kio::Consumer<TrackState>),
	Spliced(super::resume::Consumer),
}

impl Subscribing {
	pub fn poll_ok(&self, waiter: &kio::Waiter) -> Poll<Result<Subscriber>> {
		match &self.inner {
			SubscribingKind::Plain(state) => {
				let info = ready!(state.poll(waiter, |state| state.poll_info()))
					.map_err(|e| e.abort.clone().unwrap_or(Error::Dropped))??;

				let drift_anchor = kio::Producer::new(Anchor::default());
				let min_sequence = floor_of(&self.subscription.read());
				let datagram_index = state.read().datagram_edge();
				Poll::Ready(Ok(Subscriber {
					name: self.name.clone(),
					broadcast: self.broadcast.clone(),
					info,
					inner: SubscriberKind::Plain(PlainSubscriber {
						state: state.clone(),
						subscription: self.subscription.clone(),
						min_sequence,
						index: 0,
						datagram_index,
						next_sequence: 0,
						end_sequence: None,
						parked: BTreeMap::new(),
						stale_cap: None,
						drift_anchor,
						stale: stats::Content::default(),
						seek_pending: BTreeMap::new(),
					}),
					stats: self.stats.clone(),
					_stats_sub: self.stats.subscribe(),
				}))
			}
			SubscribingKind::Spliced(resume) => {
				let info = ready!(resume.poll_info(waiter))?;

				Poll::Ready(Ok(Subscriber {
					name: self.name.clone(),
					broadcast: self.broadcast.clone(),
					info,
					inner: SubscriberKind::Spliced(Box::new(resume.subscribe_shared(self.subscription.clone()))),
					stats: self.stats.clone(),
					_stats_sub: self.stats.subscribe(),
				}))
			}
		}
	}

	pub fn update(&mut self, subscription: Subscription) -> Result<()> {
		let mut state = self.subscription.write().map_err(|_| Error::Closed)?;
		*state = subscription;
		Ok(())
	}
}

impl kio::Pollable for Subscribing {
	type Output = Result<Subscriber>;

	fn poll(&self, waiter: &kio::Waiter) -> Poll<Self::Output> {
		self.poll_ok(waiter)
	}
}

pub struct Querying {
	inner: QueryingKind,
}

enum QueryingKind {
	Plain(kio::Consumer<TrackState>),
	Spliced(super::resume::Consumer),
}

impl Querying {
	pub fn poll_ok(&self, waiter: &kio::Waiter) -> Poll<Result<Info>> {
		match &self.inner {
			QueryingKind::Plain(state) => {
				let info = ready!(state.poll(waiter, |state| state.poll_info()))
					.map_err(|e| e.abort.clone().unwrap_or(Error::Dropped))??;
				Poll::Ready(Ok(info))
			}
			QueryingKind::Spliced(resume) => resume.poll_info(waiter),
		}
	}
}

impl kio::Pollable for Querying {
	type Output = Result<Info>;

	fn poll(&self, waiter: &kio::Waiter) -> Poll<Self::Output> {
		self.poll_ok(waiter)
	}
}

impl group::Request {
	pub fn sequence(&self) -> u64 {
		self.sequence
	}

	pub fn priority(&self) -> u8 {
		self.priority
	}

	pub fn frame_start(&self) -> u64 {
		self.frame_start
	}

	pub fn accept(mut self, info: impl Into<Option<Info>>) -> Result<group::Producer> {
		self.done = true;
		let res = TrackState::modify(&self.state)
			.and_then(|mut state| state.insert_group_request(self.sequence, self.frame_start, info.into()));
		self.remove();
		res
	}

	pub fn reject(mut self, err: Error) {
		self.done = true;
		self.remove();
		if let Ok(mut outcome) = self.result.write() {
			outcome.rejected = Some(err);
		}
	}

	fn remove(&self) {
		self.fetch
			.lock()
			.remove_if(&self.sequence, |pending| pending.result.same_channel(&self.result));
	}
}

impl Drop for group::Request {
	fn drop(&mut self) {
		if self.done {
			return;
		}
		self.remove();
		if let Ok(mut outcome) = self.result.write() {
			outcome.rejected = Some(Error::Dropped);
		}
	}
}

pub struct Fetching {
	inner: FetchingKind,
	stats: stats::Scope,
}

enum FetchingKind {
	Plain {
		state: kio::Consumer<TrackState>,
		fetch: kio::Shared<FetchState>,
		sequence: u64,
		frame_start: u64,
		result: Option<kio::Consumer<FetchOutcome>>,
	},
	Spliced(kio::Pending<super::resume::Fetching>),
}

impl kio::Pollable for Fetching {
	type Output = Result<group::Consumer>;

	fn poll(&self, waiter: &kio::Waiter) -> Poll<Self::Output> {
		let (state, fetch, sequence, frame_start, result) = match &self.inner {
			FetchingKind::Plain {
				state,
				fetch,
				sequence,
				frame_start,
				result,
			} => (state, fetch, *sequence, *frame_start, result.as_ref()),
			FetchingKind::Spliced(spliced) => {
				return kio::Pollable::poll(&**spliced, waiter)
					.map(|res| res.map(|group| group.with_meter(self.stats.meter())));
			}
		};

		match state.poll(waiter, |state| state.poll_fetch_cached(sequence, frame_start)) {
			Poll::Ready(Ok(res)) => {
				return Poll::Ready(res.map(|mut group| {
					group.start_at(frame_start);
					group.with_meter(self.stats.meter())
				}));
			}
			Poll::Ready(Err(closed)) => {
				return Poll::Ready(Err(closed.abort.clone().unwrap_or(Error::Dropped)));
			}
			Poll::Pending => {}
		}

		let Some(result) = result else {
			return match fetch.poll(waiter, |fetch| match fetch.has_handlers() {
				false => Poll::Ready(()),
				true => Poll::Pending,
			}) {
				Poll::Ready(_guard) => Poll::Ready(Err(Error::NotFound)),
				Poll::Pending => Poll::Pending,
			};
		};

		match result.poll(waiter, |outcome| match &outcome.rejected {
			Some(err) => Poll::Ready(err.clone()),
			None => Poll::Pending,
		}) {
			Poll::Ready(Ok(err)) => Poll::Ready(Err(err)),
			Poll::Ready(Err(_closed)) => Poll::Ready(Err(Error::NotFound)),
			Poll::Pending => Poll::Pending,
		}
	}
}

pub struct Subscriber {
	name: Arc<str>,
	broadcast: Arc<broadcast::Info>,
	info: Info,
	inner: SubscriberKind,
	stats: stats::Scope,
	_stats_sub: stats::Subscription,
}

enum SubscriberKind {
	Plain(PlainSubscriber),
	Spliced(Box<super::resume::Subscriber>),
}

#[derive(Clone)]
struct Drift {
	budget: Duration,
	edge: Edge,
	outer: Option<LiveEdge>,
	successor: Option<Successor>,
}

struct GroupExpiry {
	state: kio::ConsumerWeak<TrackState>,
	subscription: kio::Consumer<Subscription>,
	anchor: kio::Consumer<Anchor>,
	bound: Option<u64>,
	sequence: u64,
}

impl group::Expiry for GroupExpiry {
	fn is_expired(&self, waiter: &kio::Waiter) -> bool {
		let mut max_age = Duration::default();
		let _ = self.subscription.poll(waiter, |subscription| {
			max_age = subscription.max_age;
			Poll::<()>::Pending
		});

		let mut anchor = Anchor::default();
		let _ = self.anchor.poll(waiter, |current| {
			anchor = (**current).clone();
			Poll::<()>::Pending
		});
		let anchor = anchor.capped(self.bound);
		let cap = anchor.cap;
		let outer = anchor
			.edge
			.filter(LiveEdge::is_live)
			.map(|live| (live.sequence, live.timestamp));
		let successor = anchor.successor.as_ref().and_then(Successor::start);

		let mut expired = false;
		let _ = self.state.poll(waiter, |state| {
			let budget = clamp_max_age(max_age, state.max_age_bound());
			loop {
				let edge = state.drift_edge(cap, outer, successor);
				expired = state.is_stale(self.sequence, &edge, budget);
				if expired {
					break;
				}

				let mut timestamp_raced = false;
				if let Some(slot) = state.lookup.get(&self.sequence) {
					let group = &slot.group;
					if group.timestamp().is_none()
						&& group.poll_timestamp(waiter).is_ready()
						&& group.timestamp().is_some()
					{
						timestamp_raced = true;
					}
				}
				for (_, slot) in state
					.lookup
					.range((std::ops::Bound::Excluded(self.sequence), std::ops::Bound::Unbounded))
				{
					let group = &slot.group;
					if !super::subscription::before_end(group.sequence, cap) {
						break;
					}
					if slot.visible
						&& !group.is_aborted()
						&& group.timestamp().is_none()
						&& group.poll_timestamp(waiter).is_ready()
						&& group.timestamp().is_some()
					{
						timestamp_raced = true;
						break;
					}
				}
				if !timestamp_raced {
					break;
				}
			}

			Poll::<()>::Pending
		});

		expired
	}
}

#[derive(Clone, Copy)]
struct Edge {
	presentation: Option<PresentationEdge>,
	outer: Option<(u64, Timestamp)>,
	cap: Option<u64>,
	successor: Option<Timestamp>,
}

#[derive(Clone, Default, PartialEq)]
pub(crate) struct Anchor {
	pub cap: Option<u64>,
	pub edge: Option<LiveEdge>,
	pub successor: Option<Successor>,
}

impl Anchor {
	pub fn capped(mut self, cap: Option<u64>) -> Self {
		let capped = servable_cap(cap, self.cap);
		if capped != self.cap {
			self.cap = capped;
			self.successor = None;
		}
		self
	}
}

#[derive(Clone)]
pub(crate) struct LiveEdge {
	pub sequence: u64,
	pub timestamp: Timestamp,
	stamp: u32,
	track: kio::ConsumerWeak<TrackState>,
}

impl LiveEdge {
	fn is_live(&self) -> bool {
		self.track.read().holds(self.sequence, self.stamp)
	}
}

impl PartialEq for LiveEdge {
	fn eq(&self, other: &Self) -> bool {
		self.sequence == other.sequence
			&& self.timestamp == other.timestamp
			&& self.stamp == other.stamp
			&& self.track.same_channel(&other.track)
	}
}

struct ServedStart {
	sequence: u64,
	stamp: u32,
	timestamp: Timestamp,
}

#[derive(Clone)]
pub(crate) struct Successor {
	sequence: u64,
	timestamp: Timestamp,
	stamp: u32,
	track: kio::ConsumerWeak<TrackState>,
}

impl Successor {
	fn start(&self) -> Option<Timestamp> {
		let state = self.track.read();
		let slot = state.lookup.get(&self.sequence)?;
		if slot.stamp != self.stamp || slot.group.is_aborted() {
			return None;
		}
		slot.group.timestamp()
	}
}

impl PartialEq for Successor {
	fn eq(&self, other: &Self) -> bool {
		self.sequence == other.sequence
			&& self.timestamp == other.timestamp
			&& self.stamp == other.stamp
			&& self.track.same_channel(&other.track)
	}
}

#[derive(Clone, Copy)]
struct PresentationEdge {
	sequence: u64,
	stamp: u32,
	timestamp: Timestamp,
}

struct PlainSubscriber {
	state: kio::Consumer<TrackState>,

	subscription: kio::Producer<Subscription>,
	index: usize,
	datagram_index: usize,
	min_sequence: u64,
	next_sequence: u64,
	end_sequence: Option<u64>,
	parked: BTreeMap<u64, group::Consumer>,
	stale_cap: Option<u64>,
	drift_anchor: kio::Producer<Anchor>,
	stale: stats::Content,
	seek_pending: BTreeMap<u64, stats::Content>,
}

impl PlainSubscriber {
	fn anchor(&self, end: Option<u64>) -> Anchor {
		self.drift_anchor.read().clone().capped(end)
	}

	fn update_drift_anchor(&mut self, outer: Anchor) {
		let anchor = outer.capped(self.end_sequence);
		if *self.drift_anchor.read() != anchor
			&& let Ok(mut current) = self.drift_anchor.write()
		{
			*current = anchor;
		}
	}

	fn poll<F, R>(&self, waiter: &kio::Waiter, f: F) -> Poll<Result<R>>
	where
		F: Fn(&kio::Ref<'_, TrackState>) -> Poll<Result<R>>,
	{
		Poll::Ready(match ready!(self.state.poll(waiter, f)) {
			Ok(res) => res,
			Err(state) => Err(state.abort.clone().unwrap_or(Error::Dropped)),
		})
	}

	fn take_stale(&mut self) -> stats::Content {
		std::mem::take(&mut self.stale)
	}

	fn note_stale(&mut self, group: &group::Consumer) {
		self.stale.add(group.content());
	}

	fn poll_drift(&self, anchor: Anchor, waiter: &kio::Waiter) -> Poll<Result<Drift>> {
		let mut max_age = Duration::default();
		let _ = self.subscription.poll(waiter, |subscription| {
			max_age = subscription.max_age;
			Poll::<()>::Pending
		});
		let cap = anchor.cap;
		let outer = anchor.edge;
		let successor = anchor.successor;
		self.poll(waiter, |state| {
			Poll::Ready(Ok(Drift {
				budget: clamp_max_age(max_age, state.max_age_bound()),
				edge: state.drift_edge(cap, None, None),
				outer: outer.clone(),
				successor: successor.clone(),
			}))
		})
	}

	fn poll_stale(&self, group: &group::Consumer, drift: &Drift, waiter: &kio::Waiter) -> Poll<Result<bool>> {
		let outer = drift
			.outer
			.as_ref()
			.filter(|live| live.is_live())
			.map(|live| (live.sequence, live.timestamp));
		let successor = drift.successor.as_ref().and_then(Successor::start);
		let presentation = drift.edge.presentation;
		let cap = drift.edge.cap;
		let budget = drift.budget;
		self.poll(waiter, move |state| {
			let edge = Edge {
				presentation,
				outer,
				cap,
				successor,
			};
			Poll::Ready(Ok(state.is_stale(group.sequence, &edge, budget)))
		})
	}

	fn with_expiry(&self, group: group::Consumer) -> group::Consumer {
		let sequence = group.sequence;
		group.with_expiry(Arc::new(GroupExpiry {
			state: self.state.weak(),
			subscription: self.subscription.consume(),
			anchor: self.drift_anchor.consume(),
			bound: None,
			sequence,
		}))
	}

	fn poll_recv_group(&mut self, waiter: &kio::Waiter) -> Poll<Result<Option<group::Consumer>>> {
		let watch = |group: &group::Consumer| match group.poll_closed(waiter) {
			Poll::Pending => true,
			Poll::Ready(()) => !group.is_aborted(),
		};

		let min_sequence = self.min_sequence;
		self.parked
			.retain(|sequence, group| *sequence >= min_sequence && watch(group));

		let drift = ready!(self.poll_drift(self.anchor(self.end_sequence), waiter))?;

		loop {
			let consumer = match self.parked.keys().next().copied() {
				Some(sequence) if super::subscription::before_end(sequence, self.end_sequence) => {
					let group = self.parked.remove(&sequence).expect("just looked it up");
					group.cache_refresh();
					group
				}
				_ => {
					let Some((producer, found_index)) =
						ready!(self.poll(waiter, |state| state.poll_recv_group(self.index, self.min_sequence))?)
					else {
						if self.parked.is_empty() {
							return Poll::Ready(Ok(None));
						}
						return Poll::Pending;
					};
					let consumer = producer.consume();
					consumer.cache_refresh();
					self.index = found_index + 1;

					if !super::subscription::before_end(consumer.sequence, self.end_sequence) {
						if watch(&consumer) {
							self.parked.insert(consumer.sequence, consumer);
						}
						continue;
					}
					consumer
				}
			};

			if ready!(self.poll_stale(&consumer, &drift, waiter))? {
				self.stale.add(consumer.content());
				continue;
			}
			return Poll::Ready(Ok(Some(self.with_expiry(consumer))));
		}
	}

	fn poll_recv_datagram(&mut self, waiter: &kio::Waiter) -> Poll<Result<Option<Datagram>>> {
		let Some((datagram, found_index)) =
			ready!(self.poll(waiter, |state| state.poll_recv_datagram(self.datagram_index))?)
		else {
			return Poll::Ready(Ok(None));
		};

		self.datagram_index = found_index + 1;
		Poll::Ready(Ok(Some(datagram)))
	}

	fn poll_next_group(&mut self, waiter: &kio::Waiter) -> Poll<Result<Option<group::Consumer>>> {
		let floor = self.next_sequence.max(self.min_sequence);
		let Some(group) = ready!(self.poll_seek_group(floor, self.end_sequence, waiter))? else {
			return Poll::Ready(Ok(None));
		};
		self.next_sequence = group.sequence.saturating_add(1);
		self.commit_seek_stale(self.next_sequence);
		group.cache_refresh();
		Poll::Ready(Ok(Some(group)))
	}

	fn poll_seek_group(
		&mut self,
		floor: u64,
		end: Option<u64>,
		waiter: &kio::Waiter,
	) -> Poll<Result<Option<group::Consumer>>> {
		let mut floor = floor.max(self.min_sequence);
		let end = super::subscription::min_some(end, self.end_sequence);
		let drift = ready!(self.poll_drift(self.anchor(end), waiter))?;

		loop {
			let Some(producer) = ready!(self.poll(waiter, |state| state.poll_next_in_range(floor, end))?) else {
				return Poll::Ready(Ok(None));
			};
			let group = producer.consume();

			if ready!(self.poll_stale(&group, &drift, waiter))? {
				self.seek_pending.insert(group.sequence, group.content());
				floor = group.sequence.saturating_add(1);
				continue;
			}

			self.seek_pending.remove(&group.sequence);
			return Poll::Ready(Ok(Some(self.with_expiry(group))));
		}
	}

	fn commit_seek_stale(&mut self, committed: u64) {
		let keep = self.seek_pending.split_off(&committed);
		for (_, content) in std::mem::replace(&mut self.seek_pending, keep) {
			self.stale.add(content);
		}
	}

	fn discard_seek_conviction(&mut self, sequence: u64) {
		self.seek_pending.remove(&sequence);
	}
}

#[derive(Clone)]
pub struct Control {
	subscription: kio::Producer<Subscription>,
}

impl Control {
	pub fn subscription(&self) -> Subscription {
		self.subscription.read().clone()
	}

	pub fn update(&self, subscription: Subscription) -> Result<()> {
		let mut state = self.subscription.write().map_err(|_| Error::Closed)?;
		*state = subscription;
		Ok(())
	}
}

impl Subscriber {
	pub fn info(&self) -> &Info {
		&self.info
	}

	pub fn name(&self) -> &str {
		&self.name
	}

	pub fn broadcast(&self) -> &broadcast::Info {
		&self.broadcast
	}

	fn count_stale(&mut self, meter: &stats::Meter) {
		if meter.is_tracked() {
			meter.stale(self.take_stale());
		}
	}

	pub(crate) fn take_stale(&mut self) -> stats::Content {
		match &mut self.inner {
			SubscriberKind::Plain(plain) => plain.take_stale(),
			SubscriberKind::Spliced(spliced) => spliced.take_stale(),
		}
	}

	pub(crate) fn set_anchor(&mut self, anchor: Anchor) {
		match &mut self.inner {
			SubscriberKind::Plain(plain) => {
				plain.stale_cap = anchor.cap;
				plain.update_drift_anchor(anchor);
			}
			SubscriberKind::Spliced(spliced) => spliced.set_anchor(anchor),
		}
	}

	pub(crate) fn commit_seek_stale(&mut self, committed: u64) {
		match &mut self.inner {
			SubscriberKind::Plain(plain) => plain.commit_seek_stale(committed),
			SubscriberKind::Spliced(spliced) => spliced.commit_seek_stale(committed),
		}
	}

	pub(crate) fn discard_seek_conviction(&mut self, sequence: u64) {
		match &mut self.inner {
			SubscriberKind::Plain(plain) => plain.discard_seek_conviction(sequence),
			SubscriberKind::Spliced(spliced) => spliced.discard_seek_conviction(sequence),
		}
	}

	pub(crate) fn poll_stale(&mut self, group: &group::Consumer, waiter: &kio::Waiter) -> Poll<Result<bool>> {
		let plain = match &mut self.inner {
			SubscriberKind::Plain(plain) => plain,
			SubscriberKind::Spliced(spliced) => return spliced.poll_stale(group, waiter),
		};
		let drift = ready!(plain.poll_drift(plain.anchor(plain.end_sequence), waiter))?;
		let stale = ready!(plain.poll_stale(group, &drift, waiter))?;
		if stale {
			plain.note_stale(group);
		}
		Poll::Ready(Ok(stale))
	}

	pub fn control(&self) -> Control {
		Control {
			subscription: match &self.inner {
				SubscriberKind::Plain(plain) => plain.subscription.clone(),
				SubscriberKind::Spliced(spliced) => spliced.prefs(),
			},
		}
	}

	pub fn poll_recv_group(&mut self, waiter: &kio::Waiter) -> Poll<Result<Option<group::Consumer>>> {
		let meter = self.stats.meter();
		let res = match &mut self.inner {
			SubscriberKind::Plain(plain) => plain.poll_recv_group(waiter),
			SubscriberKind::Spliced(spliced) => spliced.poll_recv_group(waiter),
		};
		self.count_stale(&meter);
		res.map(|res| res.map(|group| group.map(|group| group.with_meter(meter))))
	}

	pub async fn recv_group(&mut self) -> Result<Option<group::Consumer>> {
		kio::wait(|waiter| self.poll_recv_group(waiter)).await
	}

	pub fn poll_recv_datagram(&mut self, waiter: &kio::Waiter) -> Poll<Result<Option<Datagram>>> {
		let meter = self.stats.meter();
		let res = match &mut self.inner {
			SubscriberKind::Plain(plain) => plain.poll_recv_datagram(waiter),
			SubscriberKind::Spliced(spliced) => spliced.poll_recv_datagram(waiter),
		};
		if let Poll::Ready(Ok(Some(datagram))) = &res {
			meter.datagram(datagram.payload.len() as u64);
		}
		res
	}

	pub async fn recv_datagram(&mut self) -> Result<Option<Datagram>> {
		kio::wait(|waiter| self.poll_recv_datagram(waiter)).await
	}

	fn poll_next_group(&mut self, waiter: &kio::Waiter) -> Poll<Result<Option<group::Consumer>>> {
		let meter = self.stats.meter();
		let res = match &mut self.inner {
			SubscriberKind::Plain(plain) => plain.poll_next_group(waiter),
			SubscriberKind::Spliced(spliced) => spliced.poll_next_group(waiter),
		};
		self.count_stale(&meter);
		res.map(|res| res.map(|group| group.map(|group| group.with_meter(meter))))
	}

	pub(crate) fn poll_seek_group(
		&mut self,
		floor: u64,
		end: Option<u64>,
		waiter: &kio::Waiter,
	) -> Poll<Result<Option<group::Consumer>>> {
		let meter = self.stats.meter();
		let res = match &mut self.inner {
			SubscriberKind::Plain(plain) => plain.poll_seek_group(floor, end, waiter),
			SubscriberKind::Spliced(spliced) => spliced.poll_seek_group(floor, end, waiter),
		};
		self.count_stale(&meter);
		res.map(|res| res.map(|group| group.map(|group| group.with_meter(meter))))
	}

	pub fn ordered(self) -> Ordered {
		Ordered { inner: self }
	}

	pub fn is_clone(&self, other: &Self) -> bool {
		match (&self.inner, &other.inner) {
			(SubscriberKind::Plain(a), SubscriberKind::Plain(b)) => a.state.same_channel(&b.state),
			(SubscriberKind::Spliced(a), SubscriberKind::Spliced(b)) => a.is_clone(b),
			_ => false,
		}
	}

	pub fn poll_finished(&mut self, waiter: &kio::Waiter) -> Poll<Result<u64>> {
		match &mut self.inner {
			SubscriberKind::Plain(plain) => plain.poll(waiter, |state| state.poll_finished()),
			SubscriberKind::Spliced(spliced) => spliced.poll_finished(waiter),
		}
	}

	pub async fn finished(&mut self) -> Result<u64> {
		kio::wait(|waiter| self.poll_finished(waiter)).await
	}

	pub fn set_groups(&mut self, groups: impl RangeBounds<u64>) {
		let (start, end) = super::subscription::sequence_bounds(groups);
		self.raise_start_to(start);
		self.end_at(end.map_or(Bound::Unbounded, Bound::Excluded));
	}

	pub(crate) fn start_at(&mut self, sequence: u64) {
		match &mut self.inner {
			SubscriberKind::Plain(plain) => plain.min_sequence = sequence,
			SubscriberKind::Spliced(spliced) => spliced.start_at(sequence),
		}
	}

	pub(crate) fn raise_start_to(&mut self, sequence: u64) {
		match &mut self.inner {
			SubscriberKind::Plain(plain) => plain.min_sequence = plain.min_sequence.max(sequence),
			SubscriberKind::Spliced(spliced) => spliced.raise_start_to(sequence),
		}
	}

	pub(crate) fn end_at(&mut self, end: impl Into<Cap>) {
		let end = end.into();
		match &mut self.inner {
			SubscriberKind::Plain(plain) => {
				plain.end_sequence = end.exclusive();
				let outer = Anchor {
					cap: plain.stale_cap,
					..plain.drift_anchor.read().clone()
				};
				plain.update_drift_anchor(outer);
			}
			SubscriberKind::Spliced(spliced) => spliced.end_at(end),
		}
	}

	pub fn subscription(&self) -> Subscription {
		self.control().subscription()
	}

	pub fn update(&mut self, subscription: Subscription) -> Result<()> {
		match &mut self.inner {
			SubscriberKind::Plain(plain) => {
				let mut state = plain.subscription.write().map_err(|_| Error::Closed)?;
				*state = subscription;
			}
			SubscriberKind::Spliced(spliced) => spliced.update(subscription),
		}
		Ok(())
	}

	pub fn latest(&self) -> Option<u64> {
		match &self.inner {
			SubscriberKind::Plain(plain) => plain.state.read().max_sequence,
			SubscriberKind::Spliced(spliced) => spliced.latest(),
		}
	}
}

pub struct Ordered {
	inner: Subscriber,
}

impl Ordered {
	pub fn info(&self) -> &Info {
		self.inner.info()
	}

	pub fn name(&self) -> &str {
		self.inner.name()
	}

	pub fn broadcast(&self) -> &broadcast::Info {
		self.inner.broadcast()
	}

	pub fn poll_next_group(&mut self, waiter: &kio::Waiter) -> Poll<Result<Option<group::Consumer>>> {
		self.inner.poll_next_group(waiter)
	}

	pub async fn next_group(&mut self) -> Result<Option<group::Consumer>> {
		kio::wait(|waiter| self.poll_next_group(waiter)).await
	}

	pub fn poll_recv_datagram(&mut self, waiter: &kio::Waiter) -> Poll<Result<Option<Datagram>>> {
		self.inner.poll_recv_datagram(waiter)
	}

	pub async fn recv_datagram(&mut self) -> Result<Option<Datagram>> {
		kio::wait(|waiter| self.poll_recv_datagram(waiter)).await
	}

	pub fn set_groups(&mut self, groups: impl RangeBounds<u64>) {
		self.inner.set_groups(groups);
	}

	pub fn control(&self) -> Control {
		self.inner.control()
	}

	pub fn subscription(&self) -> Subscription {
		self.inner.subscription()
	}

	pub fn update(&mut self, subscription: Subscription) -> Result<()> {
		self.inner.update(subscription)
	}

	pub fn poll_finished(&mut self, waiter: &kio::Waiter) -> Poll<Result<u64>> {
		self.inner.poll_finished(waiter)
	}

	pub async fn finished(&mut self) -> Result<u64> {
		kio::wait(|waiter| self.poll_finished(waiter)).await
	}

	pub fn latest(&self) -> Option<u64> {
		self.inner.latest()
	}

	pub fn is_clone(&self, other: &Self) -> bool {
		self.inner.is_clone(&other.inner)
	}
}

pub struct Request {
	name: Arc<str>,
	broadcast: Arc<broadcast::Info>,
	state: kio::Producer<TrackState>,

	prev_subscription: Option<Subscription>,

	alive: Arc<Alive>,

	_dynamic: Dynamic,

	stats: stats::Scope,

	resolving_start: bool,
}

impl Request {
	pub(crate) fn new(broadcast: Arc<broadcast::Info>, name: impl Into<Arc<str>>) -> Self {
		let name = name.into();
		let state = TrackState::spawn(broadcast.clone());
		let alive = Alive::new(name.clone(), state.clone());
		let dynamic = Dynamic::new(name.clone(), state.clone(), alive.clone());
		Self {
			name,
			broadcast,
			state,
			prev_subscription: None,
			alive,
			_dynamic: dynamic,
			stats: stats::Scope::default(),
			resolving_start: false,
		}
	}

	pub(crate) fn resolving_start(mut self) -> Self {
		self.resolving_start = true;
		self
	}

	pub(crate) fn with_stats(mut self, scope: stats::Scope) -> Self {
		self.stats = scope;
		self
	}

	pub fn name(&self) -> &str {
		&self.name
	}

	pub fn consume(&self) -> Consumer {
		Consumer::plain(self.name.clone(), self.state.consume())
	}

	pub fn dynamic(&self) -> Dynamic {
		Dynamic::new(self.name.clone(), self.state.clone(), self.alive.clone())
	}

	pub fn poll_unused(&self, waiter: &kio::Waiter) -> Poll<()> {
		self.state.poll_unused(waiter).map(|_| ())
	}

	pub(crate) fn claim(self) -> Self {
		if let Ok(mut state) = self.state.write() {
			state.claimed = true;
		}
		self
	}

	pub(crate) fn reject_unused(&self, err: Error) -> bool {
		match self.state.write_unused() {
			kio::Unused::Idle(guard) => {
				commit_abort(guard, err);
				true
			}
			kio::Unused::Closed => true,
			kio::Unused::Used => false,
		}
	}

	pub fn accept(self, info: impl Into<Option<Info>>) -> Producer {
		let info = TrackState::normalize_info(&self.broadcast, info.into().unwrap_or_default());
		if let Ok(mut state) = self.state.write() {
			state.accept(info.clone());
			state.start_pending = self.resolving_start;
		}
		self.alive.publish(Some(&self.stats));
		Producer {
			name: self.name,
			info,
			broadcast: self.broadcast,
			state: self.state,
			prev_subscription: None,
			alive: self.alive,
			stats: self.stats,
		}
	}

	pub fn reject(self, err: Error) {
		if let Ok(mut state) = self.state.write() {
			state.abort = Some(err);
		}
	}

	pub fn subscription(&self) -> Option<Subscription> {
		let state = self.state.read();
		let (subs, bound) = (state.subscriptions.clone(), state.max_age_bound());
		drop(state);
		snapshot_subscription(&subs, bound)
	}

	pub async fn subscription_changed(&mut self) -> Option<Subscription> {
		kio::wait(|waiter| self.poll_subscription_changed(waiter)).await
	}

	pub fn poll_subscription_changed(&mut self, waiter: &kio::Waiter) -> Poll<Option<Subscription>> {
		let state = self.state.read();
		let (subs, bound) = (state.subscriptions.clone(), state.max_age_bound());
		drop(state);

		let prev = &self.prev_subscription;
		let mut combined = None;
		let mut guard = ready!(subs.poll(waiter, |subs| {
			let next = combined_subscription(subs, bound, waiter);
			if &next == prev {
				Poll::Pending
			} else {
				combined = next;
				Poll::Ready(())
			}
		}));
		guard.retain(|sub| !sub.is_closed());
		drop(guard);
		self.prev_subscription = combined.clone();
		Poll::Ready(combined)
	}

	pub(super) fn weak(&self) -> TrackWeak {
		TrackWeak {
			name: self.name.clone(),
			state: self.state.weak(),
		}
	}
}

#[cfg(test)]
use futures::FutureExt;

#[cfg(test)]
#[allow(missing_docs)]
impl Subscriber {
	pub fn assert_group(&mut self) -> group::Consumer {
		self.recv_group()
			.now_or_never()
			.expect("group would have blocked")
			.expect("would have errored")
			.expect("track was closed")
	}

	pub fn assert_no_group(&mut self) {
		assert!(
			self.recv_group().now_or_never().is_none(),
			"recv_group would not have blocked"
		);
	}

	pub fn assert_not_closed(&mut self) {
		assert!(self.finished().now_or_never().is_none(), "should not be closed");
	}

	pub fn assert_closed(&mut self) {
		assert!(self.finished().now_or_never().is_some(), "should be closed");
	}

	pub fn assert_error(&mut self) {
		assert!(
			self.finished().now_or_never().expect("should not block").is_err(),
			"should be error"
		);
	}

	pub fn assert_is_clone(&self, other: &Self) {
		assert!(self.is_clone(other), "should be clone");
	}

	pub fn assert_not_clone(&self, other: &Self) {
		assert!(!self.is_clone(other), "should not be clone");
	}
}

#[cfg(test)]
mod test {
	use super::*;
	use crate::frame;
	use crate::model::test_tracing::count_drop_warnings;
	use std::time::Duration;

	fn track_producer(name: impl Into<Arc<str>>, info: impl Into<Option<Info>>) -> Producer {
		Producer::new(Arc::new(broadcast::Info::default()), name, info)
	}

	fn replay() -> Subscription {
		Subscription::default().with_max_age(Duration::from_secs(30))
	}

	fn live_groups(state: &TrackState) -> usize {
		state.lookup.len()
	}

	fn first_live_sequence(state: &TrackState) -> u64 {
		state
			.arrival
			.iter()
			.find(|(sequence, stamp)| state.lookup.get(sequence).is_some_and(|slot| slot.stamp == *stamp))
			.map(|(sequence, _)| *sequence)
			.unwrap()
	}

	fn recv_datagram(dg: &mut Subscriber) -> Datagram {
		dg.recv_datagram()
			.now_or_never()
			.expect("datagram would have blocked")
			.expect("would have errored")
			.expect("track was closed")
	}

	#[tokio::test]
	async fn peek_resolves_below_the_declared_start() {
		let mut producer = track_producer("test", None);
		let consumer = producer.consume();

		let mut cached = producer.create_group(group::Info { sequence: 1 }).unwrap();
		cached.write_frame(Timestamp::ZERO, b"backfill".to_vec()).unwrap();
		cached.finish().unwrap();

		let waiter = kio::Waiter::noop();
		assert!(consumer.poll_peek_group(0, &waiter).is_pending());

		producer.start_at(3).unwrap();
		assert!(matches!(consumer.poll_peek_group(0, &waiter), Poll::Ready(None)));
		assert!(matches!(consumer.poll_peek_group(1, &waiter), Poll::Ready(Some(_))));
		assert!(consumer.poll_peek_group(3, &waiter).is_pending());

		producer.start_at(4).unwrap();
		assert!(matches!(consumer.poll_peek_group(3, &waiter), Poll::Ready(None)));
		producer.start_at(0).unwrap();
		assert!(consumer.poll_peek_group(0, &waiter).is_pending());
	}

	#[tokio::test]
	async fn append_datagram_shares_group_sequence() {
		let mut producer = track_producer("test", None);
		let ts = Timestamp::from_millis(10).unwrap();

		assert_eq!(producer.append_group().unwrap().sequence, 0);
		assert_eq!(producer.append_datagram(ts, &b"a"[..]).unwrap(), 1);
		assert_eq!(producer.append_group().unwrap().sequence, 2);
		assert_eq!(producer.append_datagram(ts, &b"b"[..]).unwrap(), 3);
		assert_eq!(producer.latest(), Some(3));
	}

	#[tokio::test]
	async fn append_datagram_roundtrip() {
		let mut producer = track_producer("test", None);
		let mut dg = producer.subscribe(None);

		let ts = Timestamp::from_millis(42).unwrap();
		let seq = producer.append_datagram(ts, &b"hello"[..]).unwrap();

		let got = recv_datagram(&mut dg);
		assert_eq!(got.sequence, seq);
		assert_eq!(got.timestamp, ts);
		assert_eq!(&got.payload[..], b"hello");
	}

	#[tokio::test]
	async fn insert_datagram_preserves_sequence() {
		let mut producer = track_producer("test", None);
		let mut dg = producer.subscribe(None);

		let ts = Timestamp::from_millis(5).unwrap();
		producer
			.insert_datagram(100, ts, bytes::Bytes::from_static(b"x"))
			.unwrap();

		assert_eq!(recv_datagram(&mut dg).sequence, 100);
		assert_eq!(producer.append_group().unwrap().sequence, 101);
	}

	#[tokio::test]
	async fn insert_datagram_leaves_a_gap() {
		let mut producer = track_producer("test", None);
		let mut dg = producer.subscribe(None);
		let ts = Timestamp::from_millis(0).unwrap();

		producer
			.insert_datagram(10, ts, bytes::Bytes::from_static(b"gap"))
			.unwrap();
		assert_eq!(recv_datagram(&mut dg).sequence, 10);
		assert_eq!(producer.append_datagram(ts, &b"next"[..]).unwrap(), 11);
		assert_eq!(producer.append_group().unwrap().sequence, 12);
	}

	#[tokio::test]
	async fn insert_datagram_out_of_order_does_not_rewind() {
		let mut producer = track_producer("test", None);
		let mut dg = producer.subscribe(None);
		let ts = Timestamp::from_millis(0).unwrap();

		producer
			.insert_datagram(10, ts, bytes::Bytes::from_static(b"high"))
			.unwrap();
		producer
			.insert_datagram(5, ts, bytes::Bytes::from_static(b"low"))
			.unwrap();

		assert_eq!(recv_datagram(&mut dg).sequence, 10);
		assert_eq!(recv_datagram(&mut dg).sequence, 5);
		assert_eq!(producer.append_datagram(ts, &b"next"[..]).unwrap(), 11);
	}

	#[tokio::test]
	async fn insert_datagram_duplicate_is_best_effort() {
		let mut producer = track_producer("test", None);
		let mut dg = producer.subscribe(None);
		let ts = Timestamp::from_millis(0).unwrap();

		producer
			.insert_datagram(3, ts, bytes::Bytes::from_static(b"first"))
			.unwrap();
		producer
			.insert_datagram(3, ts, bytes::Bytes::from_static(b"again"))
			.unwrap();

		assert_eq!(&recv_datagram(&mut dg).payload[..], b"first");
		assert_eq!(&recv_datagram(&mut dg).payload[..], b"again");
		assert_eq!(producer.append_datagram(ts, &b"next"[..]).unwrap(), 4);
	}

	#[tokio::test]
	async fn insert_datagram_stale_does_not_rewind_after_append() {
		let mut producer = track_producer("test", None);
		let mut dg = producer.subscribe(None);
		let ts = Timestamp::from_millis(0).unwrap();

		assert_eq!(producer.append_datagram(ts, &b"0"[..]).unwrap(), 0);
		assert_eq!(producer.append_datagram(ts, &b"1"[..]).unwrap(), 1);
		producer
			.insert_datagram(0, ts, bytes::Bytes::from_static(b"stale"))
			.unwrap();

		assert_eq!(recv_datagram(&mut dg).sequence, 0);
		assert_eq!(recv_datagram(&mut dg).sequence, 1);
		assert_eq!(recv_datagram(&mut dg).sequence, 0);
		assert_eq!(producer.append_datagram(ts, &b"2"[..]).unwrap(), 2);
		assert_eq!(producer.append_group().unwrap().sequence, 3);
	}

	#[tokio::test]
	async fn insert_datagram_cloned_producers_share_counter() {
		let mut producer = track_producer("test", None);
		let mut other = producer.clone();
		let mut dg = producer.subscribe(None);
		let ts = Timestamp::from_millis(0).unwrap();

		producer
			.insert_datagram(4, ts, bytes::Bytes::from_static(b"a"))
			.unwrap();
		assert_eq!(other.append_datagram(ts, &b"b"[..]).unwrap(), 5);
		other.insert_datagram(8, ts, bytes::Bytes::from_static(b"c")).unwrap();
		assert_eq!(producer.append_group().unwrap().sequence, 9);

		assert_eq!(recv_datagram(&mut dg).sequence, 4);
		assert_eq!(recv_datagram(&mut dg).sequence, 5);
		assert_eq!(recv_datagram(&mut dg).sequence, 8);
	}

	#[test]
	fn insert_datagram_after_finish_is_closed() {
		let mut producer = track_producer("test", None);
		let ts = Timestamp::from_millis(0).unwrap();
		producer.finish().unwrap();
		assert!(matches!(
			producer.insert_datagram(0, ts, bytes::Bytes::from_static(b"x")),
			Err(Error::Closed)
		));
		assert!(matches!(producer.append_datagram(ts, &b"x"[..]), Err(Error::Closed)));
	}

	#[test]
	fn insert_datagram_after_abort_fails() {
		let producer = track_producer("test", None);
		let mut other = producer.clone();
		let ts = Timestamp::from_millis(0).unwrap();
		producer.abort(Error::Cancel).unwrap();
		assert!(other.insert_datagram(0, ts, bytes::Bytes::from_static(b"x")).is_err());
	}

	#[test]
	fn insert_datagram_respects_finish_at() {
		let mut producer = track_producer("test", None);
		let ts = Timestamp::from_millis(0).unwrap();
		producer.finish_at(10).unwrap();
		producer
			.insert_datagram(5, ts, bytes::Bytes::from_static(b"ok"))
			.unwrap();
		assert!(matches!(
			producer.insert_datagram(10, ts, bytes::Bytes::from_static(b"late")),
			Err(Error::Closed)
		));
		assert_eq!(producer.append_group().unwrap().sequence, 6);
	}

	#[test]
	fn resume_position_uses_the_latest_group() {
		let mut datagram_only = track_producer("datagram-only", None);
		let datagram_only_consumer = datagram_only.consume();
		datagram_only
			.insert_datagram(8, Timestamp::ZERO, bytes::Bytes::from_static(b"x"))
			.unwrap();
		assert_eq!(
			datagram_only_consumer.resume_position(),
			None,
			"a datagram creates no group position to resume"
		);

		let mut producer = track_producer("mixed", None);
		let consumer = producer.consume();
		let mut group = producer.create_group(group::Info { sequence: 3 }).unwrap();
		group
			.write_frame(Timestamp::ZERO, bytes::Bytes::from_static(b"head"))
			.unwrap();
		producer
			.insert_datagram(8, Timestamp::ZERO, bytes::Bytes::from_static(b"x"))
			.unwrap();

		assert_eq!(
			consumer.resume_position(),
			Some(Position { group: 3, frame: 1 }),
			"the replacement must continue the open group"
		);
		group.abort(Error::Cancel).unwrap();
	}

	#[tokio::test]
	async fn recv_datagram_leaves_the_ordered_cursor_alone() {
		let mut producer = track_producer("test", None);
		let mut datagrams = producer.subscribe(None);
		let mut subscriber = producer.subscribe(None).ordered();
		let ts = Timestamp::from_millis(5).unwrap();

		producer
			.insert_datagram(5, ts, bytes::Bytes::from_static(b"x"))
			.unwrap();
		assert_eq!(recv_datagram(&mut datagrams).sequence, 5);

		producer.create_group(group::Info { sequence: 3 }).unwrap();
		producer.create_group(group::Info { sequence: 6 }).unwrap();

		let mut next = || {
			subscriber
				.next_group()
				.now_or_never()
				.expect("group would have blocked")
				.expect("would have errored")
				.expect("track was closed")
				.sequence
		};
		assert_eq!(next(), 3, "the datagram at sequence 5 did not consume group 3");
		assert_eq!(next(), 6);
	}

	#[tokio::test]
	async fn datagram_normalized_to_track_timescale() {
		let info = Info::default().with_timescale(Timescale::MICRO);
		let mut producer = track_producer("test", info);
		let mut dg = producer.subscribe(None);

		producer
			.append_datagram(Timestamp::from_millis(2).unwrap(), &b"z"[..])
			.unwrap();
		let got = recv_datagram(&mut dg);
		assert_eq!(got.timestamp.scale(), Timescale::MICRO);
		assert_eq!(got.timestamp.value(), 2_000);
	}

	#[tokio::test]
	async fn datagram_rejects_oversized() {
		let mut producer = track_producer("test", None);
		let big = bytes::Bytes::from(vec![0u8; crate::model::datagram::MAX_DATAGRAM_PAYLOAD + 1]);
		let ts = Timestamp::from_millis(0).unwrap();
		assert!(matches!(
			producer.append_datagram(ts, big.clone()),
			Err(Error::FrameTooLarge)
		));
		assert!(matches!(
			producer.insert_datagram(0, ts, big),
			Err(Error::FrameTooLarge)
		));
	}

	#[tokio::test]
	async fn datagram_fanout_to_subscribers() {
		let mut producer = track_producer("test", None);
		let mut a = producer.subscribe(None);
		let mut b = producer.subscribe(None);
		let ts = Timestamp::from_millis(1).unwrap();

		producer.append_datagram(ts, &b"first"[..]).unwrap();
		producer.append_datagram(ts, &b"second"[..]).unwrap();

		assert_eq!(&recv_datagram(&mut a).payload[..], b"first");
		assert_eq!(&recv_datagram(&mut a).payload[..], b"second");
		assert_eq!(&recv_datagram(&mut b).payload[..], b"first");
		assert_eq!(&recv_datagram(&mut b).payload[..], b"second");
	}

	#[test]
	fn datagram_buffer_drops_oldest_at_capacity() {
		let mut producer = track_producer("test", None);
		let mut slow = producer.subscribe(None);
		let mut fast = producer.subscribe(None);
		let count = MAX_DATAGRAMS * 3;
		for sequence in 0..count {
			producer.append_datagram(Timestamp::ZERO, b"x".as_slice()).unwrap();
			assert_eq!(recv_datagram(&mut fast).sequence, sequence as u64);
		}
		assert_eq!(producer.state.read().datagrams.len(), MAX_DATAGRAMS);
		for sequence in count - MAX_DATAGRAMS..count {
			assert_eq!(recv_datagram(&mut slow).sequence, sequence as u64);
		}
		assert!(slow.poll_recv_datagram(&kio::Waiter::noop()).is_pending());
	}

	#[tokio::test]
	async fn datagram_recv_pends_until_written() {
		let mut producer = track_producer("test", None);
		let mut dg = producer.subscribe(None);

		assert!(
			dg.recv_datagram().now_or_never().is_none(),
			"should block with no datagrams"
		);

		producer
			.append_datagram(Timestamp::from_millis(0).unwrap(), &b"go"[..])
			.unwrap();
		assert_eq!(&recv_datagram(&mut dg).payload[..], b"go");
	}

	#[tokio::test]
	async fn datagram_wire_roundtrip_between_tracks() {
		use crate::coding::{Decode, Encode};
		use crate::lite;

		let version = lite::Version::Lite05;

		let mut origin = track_producer("test", None);
		let mut origin_dg = origin.subscribe(None);
		let ts = Timestamp::from_millis(7).unwrap();
		let seq = origin.append_datagram(ts, &b"payload"[..]).unwrap();

		let d = recv_datagram(&mut origin_dg);
		let body = lite::Datagram {
			subscribe: 5,
			sequence: d.sequence,
			timestamp: d.timestamp.value(),
			payload: d.payload.clone(),
		}
		.encode_bytes(version)
		.unwrap();

		let mut slice = &body[..];
		let wire = lite::Datagram::decode(&mut slice, version).unwrap();
		let mut downstream = track_producer("test", None);
		let mut downstream_dg = downstream.subscribe(None);
		downstream
			.insert_datagram(
				wire.sequence,
				Timestamp::new(wire.timestamp, Timescale::MILLI).unwrap(),
				wire.payload,
			)
			.unwrap();

		let got = recv_datagram(&mut downstream_dg);
		assert_eq!(got.sequence, seq);
		assert_eq!(got.timestamp, ts);
		assert_eq!(&got.payload[..], b"payload");
	}

	#[tokio::test]
	async fn evict_expired_groups() {
		let producer = track_producer("test", None);

		producer.append_group().unwrap();
		producer.append_group().unwrap();
		producer.append_group().unwrap();

		{
			let state = producer.state.read();
			assert_eq!(live_groups(&state), 3);
			assert_eq!(state.offset, 0);
		}

		crate::model::clock::advance(cache::DEFAULT_EXPIRY + Duration::from_secs(1));

		producer.append_group().unwrap();

		{
			let state = producer.state.read();
			assert_eq!(live_groups(&state), 1);
			assert_eq!(first_live_sequence(&state), 3);
			assert_eq!(state.offset, 3);
			assert!(!state.lookup.contains_key(&0));
			assert!(!state.lookup.contains_key(&1));
			assert!(!state.lookup.contains_key(&2));
			assert!(state.lookup.contains_key(&3));
		}
	}

	#[tokio::test]
	async fn aging_out_a_finished_group_keeps_the_clean_end() {
		let producer = track_producer("test", None);
		let mut group = producer.create_group(group::Info { sequence: 0 }).unwrap();
		let mut consumer = group.consume();

		group
			.write_frame(Timestamp::from_millis(0).unwrap(), b"hello".as_slice())
			.unwrap();
		assert_eq!(consumer.next_frame().await.unwrap().unwrap().size, 5);

		crate::model::clock::advance(cache::DEFAULT_EXPIRY * 2);
		group.finish().unwrap();
		let _next = producer.create_group(group::Info { sequence: 1 }).unwrap();

		assert!(consumer.next_frame().await.unwrap().is_none());
	}

	#[tokio::test]
	async fn active_reader_survives_expiry() {
		let producer = track_producer("test", None);
		let mut subscriber = producer.subscribe(None);

		let mut group = producer.create_group(0u64.into()).unwrap();
		for _ in 0..10 {
			group.write_frame(Timestamp::ZERO, b"x".as_slice()).unwrap();
		}
		group.finish().unwrap();
		let mut reading = subscriber.assert_group();

		producer.create_group(1u64.into()).unwrap().finish().unwrap();

		for seq in 2..12u64 {
			crate::model::clock::advance(cache::DEFAULT_EXPIRY / 2);
			let frame = reading.next_frame().await;
			assert!(
				matches!(frame, Ok(Some(_))),
				"an actively-read group must not expire mid-read (step {seq})"
			);
			producer.create_group(seq.into()).unwrap().finish().unwrap();
		}

		let state = producer.state.read();
		assert!(state.lookup.contains_key(&0), "the read group survived");
		assert!(!state.lookup.contains_key(&1), "the unread group still expired");
	}

	#[tokio::test]
	async fn slow_prefetch_reader_survives_expiry() {
		let producer = track_producer("test", None);
		let mut subscriber = producer.subscribe(None);

		let mut group = producer.create_group(0u64.into()).unwrap();
		for _ in 0..20 {
			group.write_frame(Timestamp::ZERO, b"x".as_slice()).unwrap();
		}
		group.finish().unwrap();
		let mut reading = subscriber.assert_group();

		for seq in 1..20u64 {
			crate::model::clock::advance(cache::DEFAULT_EXPIRY / 2);
			let frame = reading.read_frame().await;
			assert!(
				matches!(frame, Ok(Some(_))),
				"a slow prefetch reader must not expire mid-read (step {seq})"
			);
			producer.create_group(seq.into()).unwrap().finish().unwrap();
		}
	}

	#[tokio::test]
	async fn delivery_restarts_the_expiry_clock() {
		let producer = track_producer("test", None);
		let mut subscriber = producer.subscribe(replay());

		let mut group = producer.create_group(0u64.into()).unwrap();
		group.write_frame(Timestamp::ZERO, b"x".as_slice()).unwrap();
		group.finish().unwrap();
		producer.create_group(1u64.into()).unwrap().finish().unwrap();

		crate::model::clock::advance(cache::DEFAULT_EXPIRY - Duration::from_secs(1));
		let mut reading = subscriber.assert_group();

		crate::model::clock::advance(cache::DEFAULT_EXPIRY - Duration::from_secs(1));
		producer.create_group(2u64.into()).unwrap().finish().unwrap();

		let frame = reading.read_frame().await.unwrap();
		assert!(frame.is_some(), "a just-delivered group must not expire unread");
	}

	#[tokio::test]
	async fn streaming_frame_writes_keep_the_group_alive() {
		let producer = track_producer("test", None);
		let mut straggler = producer.create_group(0u64.into()).unwrap();
		producer.create_group(1u64.into()).unwrap().finish().unwrap();

		let mut frame = straggler
			.create_frame(frame::Info {
				size: 10,
				timestamp: Timestamp::ZERO,
			})
			.unwrap();
		for seq in 2..12u64 {
			crate::model::clock::advance(cache::DEFAULT_EXPIRY / 2);
			frame.write(bytes::Bytes::from_static(b"x")).unwrap();
			producer.create_group(seq.into()).unwrap().finish().unwrap();
		}
		frame.finish().unwrap();
		straggler.finish().unwrap();

		let state = producer.state.read();
		assert!(
			state.lookup.contains_key(&0),
			"a group streaming a frame survives expiry"
		);
	}

	#[tokio::test]
	async fn coalesced_frame_completion_keeps_the_group_alive() {
		let producer = track_producer("test", None);
		let mut straggler = producer.create_group(0u64.into()).unwrap();
		producer.create_group(1u64.into()).unwrap().finish().unwrap();

		let mut frame = straggler
			.create_frame_owned(frame::Info {
				size: 3,
				timestamp: Timestamp::ZERO,
			})
			.unwrap();

		crate::model::clock::advance(cache::DEFAULT_EXPIRY + Duration::from_secs(1));
		frame.write(bytes::Bytes::from_static(b"abc")).unwrap();
		frame.finish().unwrap();
		straggler.finish().unwrap();

		producer.create_group(2u64.into()).unwrap().finish().unwrap();

		let state = producer.state.read();
		assert!(
			state.lookup.contains_key(&0),
			"a group whose frame just completed must not expire"
		);
	}

	#[tokio::test]
	async fn parked_reoffer_restarts_the_expiry_clock() {
		let producer = track_producer("test", None);
		let mut subscriber = producer.subscribe(None);
		subscriber.set_groups(..1);

		for seq in 0..2u64 {
			let mut group = producer.create_group(seq.into()).unwrap();
			group.write_frame(Timestamp::ZERO, b"x".as_slice()).unwrap();
			group.finish().unwrap();
		}

		assert_eq!(subscriber.assert_group().sequence, 0);
		subscriber.assert_no_group();

		crate::model::clock::advance(cache::DEFAULT_EXPIRY - Duration::from_secs(1));
		subscriber.set_groups(..2);
		let mut reading = subscriber.assert_group();
		assert_eq!(reading.sequence, 1);

		crate::model::clock::advance(cache::DEFAULT_EXPIRY - Duration::from_secs(1));
		producer.create_group(2u64.into()).unwrap().finish().unwrap();

		let frame = reading.read_frame().await.unwrap();
		assert!(frame.is_some(), "a just-re-offered group must not expire unread");
	}

	#[tokio::test]
	async fn evict_keeps_max_sequence() {
		let producer = track_producer("test", None);
		producer.append_group().unwrap();

		crate::model::clock::advance(cache::DEFAULT_EXPIRY + Duration::from_secs(1));

		producer.append_group().unwrap();

		{
			let state = producer.state.read();
			assert_eq!(live_groups(&state), 1);
			assert_eq!(first_live_sequence(&state), 1);
			assert_eq!(state.offset, 1);
		}
	}

	#[tokio::test]
	async fn no_eviction_when_fresh() {
		let producer = track_producer("test", None);
		producer.append_group().unwrap();
		producer.append_group().unwrap();
		producer.append_group().unwrap();

		{
			let state = producer.state.read();
			assert_eq!(live_groups(&state), 3);
			assert_eq!(state.offset, 0);
		}
	}

	#[tokio::test]
	async fn consumer_skips_evicted_groups() {
		let producer = track_producer("test", None);
		producer.append_group().unwrap();

		let mut consumer = producer.subscribe(None);

		crate::model::clock::advance(cache::DEFAULT_EXPIRY + Duration::from_secs(1));
		producer.append_group().unwrap();

		let group = consumer.assert_group();
		assert_eq!(group.sequence, 1);
	}

	fn track_producer_expiring(name: impl Into<Arc<str>>, expiry: impl Into<Option<Duration>>) -> Producer {
		track_producer_pooled(name, cache::Pool::new(cache::Config::default().with_expiry(expiry)))
	}

	fn track_producer_pooled(name: impl Into<Arc<str>>, pool: cache::Pool) -> Producer {
		Producer::new(
			Arc::new(broadcast::Info {
				pool,
				..Default::default()
			}),
			name,
			None,
		)
	}

	#[tokio::test]
	async fn pool_sweep_expires_without_a_write() {
		let pool = cache::Pool::new(cache::Config::default().with_expiry(Duration::from_secs(1)));
		let producer = track_producer_pooled("test", pool.clone());
		let mut stalled = producer.append_group().unwrap();
		stalled.write_frame(Timestamp::ZERO, b"x".as_slice()).unwrap();
		producer.append_group().unwrap();

		crate::model::clock::advance(Duration::from_secs(2));
		pool.sweep();

		assert!(
			!producer.state.read().lookup.contains_key(&0),
			"the sweep reclaimed an idle open group with no write behind it"
		);
	}

	#[test]
	fn cache_gc_dates_activity_before_expiring_it() {
		let pool = cache::Pool::new(cache::Config::default().with_expiry(Duration::from_secs(1)));
		let now = crate::model::clock::now();
		assert_eq!(pool.gc(now), Some(now + Duration::from_millis(500)));
		let producer = track_producer_pooled("test", pool.clone());
		let mut group = producer.append_group().unwrap();
		group.write_frame(Timestamp::ZERO, b"first".as_slice()).unwrap();
		producer.append_group().unwrap();
		let later = now + Duration::from_secs(60);
		pool.gc(later);
		assert!(producer.state.read().lookup.contains_key(&0));
		pool.gc(later + Duration::from_secs(2));
		assert!(!producer.state.read().lookup.contains_key(&0));
	}

	#[test]
	fn cache_gc_reaches_old_entries_behind_a_fresh_front() {
		let expiry = Duration::from_secs(1);
		let pool = cache::Pool::new(cache::Config::default().with_expiry(expiry));
		let producer = track_producer_pooled("test", pool.clone());
		let now = crate::model::clock::now();
		let groups: Vec<_> = (0..EVICT_SCAN * 3).map(|_| producer.append_group().unwrap()).collect();
		producer.append_group().unwrap();
		pool.gc(now);
		for group in &groups[..EVICT_SCAN * 2] {
			group.cache_refresh();
		}
		pool.gc(now + expiry * 2);
		let state = producer.state.read();
		for sequence in 0..EVICT_SCAN * 2 {
			assert!(state.lookup.contains_key(&(sequence as u64)), "fresh front survives");
		}
		for sequence in EVICT_SCAN * 2..EVICT_SCAN * 3 {
			assert!(!state.lookup.contains_key(&(sequence as u64)), "old tail is reclaimed");
		}
	}

	#[tokio::test]
	async fn pool_sweep_drains_a_deep_backlog() {
		let pool = cache::Pool::new(cache::Config::default().with_expiry(Duration::from_secs(1)));
		let producer = track_producer_pooled("test", pool.clone());

		let backlog = 4 * EVICT_SCAN;
		for _ in 0..backlog {
			let mut group = producer.append_group().unwrap();
			group.write_frame(Timestamp::ZERO, b"x".as_slice()).unwrap();
		}
		producer.append_group().unwrap();

		crate::model::clock::advance(Duration::from_secs(2));
		pool.sweep();

		let state = producer.state.read();
		let stale = (0..backlog as u64).filter(|seq| state.lookup.contains_key(seq)).count();
		assert_eq!(stale, 0, "one sweep reclaimed the whole idle backlog");
	}

	#[tokio::test]
	async fn pool_expiry_controls_eviction() {
		let producer = track_producer_expiring("test", Duration::from_secs(1));
		producer.append_group().unwrap();

		crate::model::clock::advance(Duration::from_secs(2));
		producer.append_group().unwrap();

		let state = producer.state.read();
		assert_eq!(live_groups(&state), 1);
		assert_eq!(first_live_sequence(&state), 1);
	}

	#[tokio::test]
	async fn small_frame_write_expires_idle_siblings() {
		let producer = track_producer_expiring("test", Duration::from_secs(1));
		producer.append_group().unwrap().finish().unwrap();
		let mut live = producer.append_group().unwrap();

		crate::model::clock::advance(Duration::from_secs(2));
		live.write_frame(Timestamp::ZERO, b"x".as_slice()).unwrap();

		let expired = !producer.state.read().lookup.contains_key(&0);
		assert!(expired, "a small frame write runs expiry");
	}

	#[tokio::test]
	async fn fresh_expiry_scan_does_not_wake_track_consumers() {
		use std::sync::atomic::{AtomicBool, Ordering};

		let producer = track_producer_expiring("test", cache::DEFAULT_EXPIRY);
		producer.append_group().unwrap().finish().unwrap();
		let mut live = producer.append_group().unwrap();
		let mut consumer = producer.subscribe(None);
		assert_eq!(consumer.assert_group().sequence, 0);
		assert_eq!(consumer.assert_group().sequence, 1);

		let woken = Arc::new(AtomicBool::new(false));
		let waiter = kio::Waiter::new(futures::task::waker(Arc::new(FlagWake(woken.clone()))));
		assert!(consumer.poll_recv_group(&waiter).is_pending());

		live.write_frame(Timestamp::ZERO, b"x".as_slice()).unwrap();
		assert!(
			!woken.load(Ordering::SeqCst),
			"a no-op expiry scan must not wake track consumers"
		);
	}

	#[tokio::test]
	async fn streaming_frame_write_expires_idle_siblings() {
		let producer = track_producer_expiring("test", Duration::from_secs(1));
		producer.append_group().unwrap().finish().unwrap();
		let mut live = producer.append_group().unwrap();
		let mut frame = live
			.create_frame(frame::Info {
				size: 1,
				timestamp: Timestamp::ZERO,
			})
			.unwrap();

		crate::model::clock::advance(Duration::from_secs(2));
		frame.write(b"x".as_slice()).unwrap();

		let expired = !producer.state.read().lookup.contains_key(&0);
		assert!(expired, "a streamed chunk runs expiry");
	}

	#[tokio::test]
	async fn appended_datagram_expires_idle_groups() {
		let mut producer = track_producer_expiring("test", Duration::from_secs(1));
		producer.append_group().unwrap().finish().unwrap();
		producer.append_group().unwrap().finish().unwrap();

		crate::model::clock::advance(Duration::from_secs(2));
		producer.append_datagram(Timestamp::ZERO, b"x".as_slice()).unwrap();

		let expired = !producer.state.read().lookup.contains_key(&0);
		assert!(expired, "an appended datagram runs expiry");
	}

	#[tokio::test]
	async fn forwarded_datagram_expires_idle_groups() {
		let mut producer = track_producer_expiring("test", Duration::from_secs(1));
		producer.append_group().unwrap().finish().unwrap();
		producer.append_group().unwrap().finish().unwrap();

		crate::model::clock::advance(Duration::from_secs(2));
		producer
			.insert_datagram(2, Timestamp::ZERO, bytes::Bytes::from_static(b"x"))
			.unwrap();

		let expired = !producer.state.read().lookup.contains_key(&0);
		assert!(expired, "a forwarded datagram runs expiry");
	}

	#[tokio::test]
	async fn max_age_does_not_drive_wall_eviction() {
		let producer = track_producer("test", Info::default().with_max_age(Duration::from_secs(1)));
		producer.append_group().unwrap();

		crate::model::clock::advance(Duration::from_secs(10));
		producer.append_group().unwrap();

		let state = producer.state.read();
		assert_eq!(live_groups(&state), 2, "max_age is media time, not a wall clock");
	}

	#[tokio::test]
	async fn disabled_pool_expiry_never_reclaims() {
		let producer = track_producer_expiring("test", None);
		producer.append_group().unwrap();

		crate::model::clock::advance(Duration::from_secs(3600));
		producer.append_group().unwrap();

		let state = producer.state.read();
		assert_eq!(live_groups(&state), 2);
	}

	#[test]
	fn max_age_clamped_to_cache() {
		let producer = track_producer("test", Info::default().with_max_age(Duration::from_secs(2)));

		let mut subscriber = producer.subscribe(Subscription::default().with_max_age(Duration::from_secs(10)));
		assert_eq!(subscriber.subscription().max_age, Duration::from_secs(10));
		assert_eq!(producer.subscription().unwrap().max_age, Duration::from_secs(2));

		subscriber
			.update(Subscription::default().with_max_age(Duration::from_millis(500)))
			.unwrap();
		assert_eq!(producer.subscription().unwrap().max_age, Duration::from_millis(500));

		subscriber
			.update(Subscription::default().with_max_age(Duration::ZERO))
			.unwrap();
		assert_eq!(producer.subscription().unwrap().max_age, Duration::ZERO);
	}

	fn track_producer_capped(name: impl Into<Arc<str>>, info: Info, cap: Duration) -> Producer {
		Producer::new(
			Arc::new(broadcast::Info {
				cache_duration: cap,
				..Default::default()
			}),
			name,
			info,
		)
	}

	#[test]
	fn origin_cache_duration_clamps_max_age() {
		let capped = track_producer_capped(
			"test",
			Info::default().with_max_age(Duration::from_secs(60)),
			Duration::from_secs(1),
		);
		assert_eq!(capped.state.read().max_age_bound(), Some(Duration::from_secs(1)));
		assert_eq!(capped.subscribe(None).info().max_age, Duration::from_secs(1));

		let under = track_producer_capped(
			"test",
			Info::default().with_max_age(Duration::from_millis(500)),
			Duration::from_secs(1),
		);
		assert_eq!(under.state.read().max_age_bound(), Some(Duration::from_millis(500)));
	}

	#[tokio::test]
	async fn origin_cache_duration_does_not_wall_evict() {
		let producer = track_producer_capped(
			"test",
			Info::default().with_max_age(Duration::from_secs(60)),
			Duration::from_secs(1),
		);
		producer.append_group().unwrap();

		crate::model::clock::advance(Duration::from_secs(2));
		producer.append_group().unwrap();

		let state = producer.state.read();
		assert_eq!(live_groups(&state), 2);
	}

	#[test]
	fn max_age_clamped_via_every_update_path() {
		let producer = track_producer("test", Info::default().with_max_age(Duration::from_secs(2)));
		let over = Subscription::default().with_max_age(Duration::from_secs(10));

		let mut subscriber = producer.subscribe(over.clone());
		assert_eq!(producer.subscription().unwrap().max_age, Duration::from_secs(2));

		subscriber.control().update(over.clone()).unwrap();
		assert_eq!(producer.subscription().unwrap().max_age, Duration::from_secs(2));

		subscriber.update(over).unwrap();
		assert_eq!(producer.subscription().unwrap().max_age, Duration::from_secs(2));
	}

	#[test]
	fn max_age_aggregate_clamps_across_subscribers() {
		let producer = track_producer("test", Info::default().with_max_age(Duration::from_secs(2)));

		let _a = producer.subscribe(Subscription::default().with_max_age(Duration::from_millis(500)));
		let _b = producer.subscribe(Subscription::default().with_max_age(Duration::from_secs(10)));

		assert_eq!(producer.subscription().unwrap().max_age, Duration::from_secs(2));
	}

	fn append_at(producer: &mut Producer, millis: u64) -> u64 {
		let mut group = producer.append_group().unwrap();
		group
			.write_frame(Timestamp::from_millis(millis).unwrap(), bytes::Bytes::from_static(b"x"))
			.unwrap();
		group.finish().unwrap();
		group.sequence
	}

	fn drain(subscriber: &mut Subscriber) -> Vec<u64> {
		let mut sequences = Vec::new();
		while let Some(Ok(Some(group))) = subscriber.recv_group().now_or_never() {
			sequences.push(group.sequence);
		}
		sequences
	}

	#[test]
	fn real_time_skips_a_backlog_to_the_live_edge() {
		let mut producer = track_producer("test", None);
		for second in 0..5 {
			append_at(&mut producer, second * 1000);
		}

		let mut subscriber = producer.subscribe(None);
		assert_eq!(drain(&mut subscriber), vec![4]);

		append_at(&mut producer, 5000);
		assert_eq!(drain(&mut subscriber), vec![5]);
	}

	#[test]
	fn real_time_skips_a_backlog_after_catching_up() {
		let mut producer = track_producer("test", None);
		append_at(&mut producer, 0);
		let mut subscriber = producer.subscribe(None);
		assert_eq!(drain(&mut subscriber), vec![0]);

		for second in 1..6 {
			append_at(&mut producer, second * 1000);
		}
		assert_eq!(drain(&mut subscriber), vec![5]);
	}

	#[test]
	fn a_newer_edge_changes_an_active_catch_up() {
		let mut producer = track_producer("test", None);
		for second in 0..5 {
			append_at(&mut producer, second * 1000);
		}
		let mut subscriber = producer.subscribe(Subscription::default().with_max_age(Duration::from_secs(1)));
		assert_eq!(
			subscriber
				.recv_group()
				.now_or_never()
				.unwrap()
				.unwrap()
				.unwrap()
				.sequence,
			3
		);

		append_at(&mut producer, 5000);
		append_at(&mut producer, 10000);
		assert_eq!(drain(&mut subscriber), vec![5, 6]);
	}

	#[test]
	fn a_growing_edge_changes_an_active_catch_up() {
		let mut producer = track_producer("test", None);
		append_at(&mut producer, 0);
		append_at(&mut producer, 1000);
		let mut edge = producer.append_group().unwrap();
		edge.write_frame(Timestamp::from_millis(2000).unwrap(), bytes::Bytes::from_static(b"a"))
			.unwrap();

		let mut subscriber = producer.subscribe(Subscription::default().with_max_age(Duration::from_secs(2)));
		assert_eq!(
			subscriber
				.recv_group()
				.now_or_never()
				.unwrap()
				.unwrap()
				.unwrap()
				.sequence,
			0
		);

		edge.write_frame(Timestamp::from_millis(5000).unwrap(), bytes::Bytes::from_static(b"b"))
			.unwrap();
		assert_eq!(drain(&mut subscriber), vec![2]);
	}

	#[test]
	fn a_budget_admits_groups_within_it() {
		let mut producer = track_producer("test", None);
		for second in 0..5 {
			append_at(&mut producer, second * 1000);
		}

		let mut subscriber = producer.subscribe(Subscription::default().with_max_age(Duration::from_secs(2)));
		assert_eq!(drain(&mut subscriber), vec![2, 3, 4]);
	}

	#[test]
	fn a_budget_reaches_back_over_the_cache() {
		let mut producer = track_producer("test", None);
		for second in 0..5 {
			append_at(&mut producer, second * 1000);
		}

		let mut live = producer.subscribe(None);
		assert_eq!(drain(&mut live), vec![4]);

		let budget = Subscription::default().with_max_age(Duration::from_secs(2));
		let mut subscriber = producer.subscribe(budget);
		assert_eq!(drain(&mut subscriber), vec![2, 3, 4]);
	}

	#[test]
	fn a_named_start_is_a_floor_not_a_request() {
		let mut producer = track_producer("test", None);
		for second in 0..5 {
			append_at(&mut producer, second * 1000);
		}

		let named = Subscription::default().with_start(Position::group(1));
		let mut subscriber = producer.subscribe(named);
		assert_eq!(drain(&mut subscriber), vec![4]);

		let floored = Subscription::default()
			.with_start(Position::group(3))
			.with_max_age(Duration::from_secs(10));
		let mut subscriber = producer.subscribe(floored);
		assert_eq!(drain(&mut subscriber), vec![3, 4]);

		let slack = Subscription::default()
			.with_start(Position::group(1))
			.with_max_age(Duration::from_secs(2));
		let mut subscriber = producer.subscribe(slack);
		assert_eq!(drain(&mut subscriber), vec![2, 3, 4]);
	}

	#[test]
	fn a_floor_above_the_live_edge_waits_there() {
		let mut producer = track_producer("test", None);
		for second in 0..3 {
			append_at(&mut producer, second * 1000);
		}

		let resumed = Subscription::default()
			.with_start(Position::group(7))
			.with_max_age(Duration::from_secs(10));
		let mut subscriber = producer.subscribe(resumed);
		assert_eq!(drain(&mut subscriber), Vec::<u64>::new());
		append_at(&mut producer, 3000);
		assert_eq!(drain(&mut subscriber), Vec::<u64>::new());
		for second in 4..8 {
			append_at(&mut producer, second * 1000);
		}
		assert_eq!(drain(&mut subscriber), vec![7]);
	}

	#[test]
	fn a_late_lower_group_within_the_budget_is_delivered() {
		let producer = track_producer("test", None);
		for (sequence, millis) in [(5, 0), (6, 1000), (7, 2000)] {
			let mut group = producer.create_group(group::Info { sequence }).unwrap();
			group
				.write_frame(Timestamp::from_millis(millis).unwrap(), bytes::Bytes::from_static(b"x"))
				.unwrap();
			group.finish().unwrap();
		}

		let mut subscriber = producer.subscribe(Subscription::default().with_max_age(Duration::from_secs(5)));
		assert_eq!(drain(&mut subscriber), vec![5, 6, 7]);

		let mut late = producer.create_group(group::Info { sequence: 4 }).unwrap();
		late.write_frame(Timestamp::from_millis(500).unwrap(), bytes::Bytes::from_static(b"late"))
			.unwrap();
		late.finish().unwrap();
		assert_eq!(drain(&mut subscriber), vec![4]);
	}

	#[test]
	fn drift_is_measured_in_presentation_time_not_arrival_time() {
		let mut producer = track_producer("test", None);
		for second in 0..4 {
			append_at(&mut producer, second * 1000);
		}

		let mut subscriber = producer.subscribe(Subscription::default().with_max_age(Duration::from_millis(1500)));
		assert_eq!(drain(&mut subscriber), vec![1, 2, 3]);
	}

	#[tokio::test]
	async fn a_stamped_successor_expires_an_unstamped_group() {
		let mut producer = track_producer("test", None);
		let mut subscriber = producer.subscribe(None);
		producer.append_group().unwrap();

		append_at(&mut producer, 1000);

		assert_eq!(drain(&mut subscriber), vec![1]);
	}

	#[tokio::test]
	async fn a_handed_out_group_expires_while_its_first_frame_is_stalled() {
		let mut producer = track_producer("test", None);
		let mut subscriber = producer.subscribe(None);
		producer.append_group().unwrap();

		let mut stalled = subscriber.recv_group().await.unwrap().expect("stalled group");
		let pending = tokio::spawn(async move { stalled.read_frame().await });
		tokio::task::yield_now().await;
		assert!(
			!pending.is_finished(),
			"the empty live edge still waits for its first frame"
		);

		crate::model::clock::advance(Duration::from_secs(1));
		append_at(&mut producer, 1000);

		let result = pending.await.unwrap();
		assert!(matches!(result, Ok(None)), "the held group ends: {result:?}");
	}

	#[tokio::test]
	async fn a_handed_out_group_wakes_when_a_newer_group_gets_its_first_timestamp() {
		let mut producer = track_producer("test", None);
		let mut subscriber = producer.subscribe(Subscription::default().with_max_age(Duration::from_millis(500)));
		let mut old = producer.append_group().unwrap();
		old.write_frame(Timestamp::ZERO, bytes::Bytes::from_static(b"old"))
			.unwrap();

		append_at(&mut producer, 1000);

		let mut held = subscriber.recv_group().await.unwrap().expect("old group");
		assert!(held.read_frame().await.unwrap().is_some());

		let mut live = producer.append_group().unwrap();
		let pending = tokio::spawn(async move { held.read_frame().await });
		tokio::task::yield_now().await;
		assert!(!pending.is_finished(), "the newer group has no timestamp yet");

		live.write_frame(
			Timestamp::from_millis(2000).unwrap(),
			bytes::Bytes::from_static(b"live"),
		)
		.unwrap();
		tokio::task::yield_now().await;

		assert!(pending.is_finished(), "the new presentation edge wakes the held reader");
		let result = pending.await.unwrap();
		assert!(matches!(result, Ok(None)), "the held group ends: {result:?}");
	}

	#[tokio::test]
	async fn real_time_reads_a_live_stream_without_truncating_it() {
		let producer = track_producer("test", None);
		let mut subscriber = producer.subscribe(None);

		let gop = |n: u64| {
			[
				Timestamp::from_millis(n * 2000).unwrap(),
				Timestamp::from_millis(n * 2000 + 1900).unwrap(),
			]
		};
		let write = |group: &mut group::Producer, timestamp| {
			group.write_frame(timestamp, bytes::Bytes::from_static(b"x")).unwrap();
		};

		let mut open = producer.append_group().unwrap();
		write(&mut open, gop(0)[0]);
		write(&mut open, gop(0)[1]);
		let mut reading = subscriber.recv_group().await.unwrap().expect("the live group");

		let mut read = Vec::new();
		for n in 1..5u64 {
			let sequence = reading.sequence;
			let mut frames = 0;
			while let Some(res) = reading.read_frame().now_or_never() {
				match res.expect("no truncation while draining") {
					Some(_) => frames += 1,
					None => panic!("group {sequence} ended early"),
				}
			}
			read.push((sequence, frames));

			let next = {
				let mut end = std::pin::pin!(reading.read_frame());
				assert!(futures::poll!(end.as_mut()).is_pending(), "parked on the FIN");

				let mut opened = producer.append_group().unwrap();
				write(&mut opened, gop(n)[0]);
				let verdict = futures::poll!(end.as_mut());

				open.finish().unwrap();
				let res = match verdict {
					Poll::Ready(res) => res,
					Poll::Pending => end.await,
				};
				assert!(
					matches!(res, Ok(None)),
					"group {sequence} ends at the boundary rather than failing: {res:?}"
				);
				opened
			};
			let mut next = next;
			write(&mut next, gop(n)[1]);

			reading = subscriber.recv_group().await.unwrap().expect("the next live group");
			open = next;
		}

		assert_eq!(read, vec![(0, 2), (1, 2), (2, 2), (3, 2)], "every frame of every group");
	}

	#[tokio::test]
	async fn a_budget_is_measured_from_the_readers_position() {
		let producer = track_producer("test", None);
		let mut subscriber = producer.subscribe(Subscription::default().with_max_age(Duration::from_secs(1)));

		let mut open = producer.append_group().unwrap();
		open.write_frame(Timestamp::ZERO, bytes::Bytes::from_static(b"key"))
			.unwrap();
		open.write_frame(
			Timestamp::from_millis(1900).unwrap(),
			bytes::Bytes::from_static(b"tail"),
		)
		.unwrap();

		let mut reading = subscriber.recv_group().await.unwrap().expect("the live group");
		assert!(reading.read_frame().await.unwrap().is_some());
		assert!(reading.read_frame().await.unwrap().is_some());

		let mut end = std::pin::pin!(reading.read_frame());
		assert!(futures::poll!(end.as_mut()).is_pending(), "parked at 1900ms");

		let mut next = producer.append_group().unwrap();
		next.write_frame(Timestamp::from_millis(2000).unwrap(), bytes::Bytes::from_static(b"key"))
			.unwrap();
		assert!(
			futures::poll!(end.as_mut()).is_pending(),
			"a reader inside its budget is not expired by the next group opening"
		);

		open.write_frame(
			Timestamp::from_millis(1950).unwrap(),
			bytes::Bytes::from_static(b"late"),
		)
		.unwrap();
		let late = end.await.expect("the straggler is not truncated");
		assert_eq!(
			late.map(|frame| frame.timestamp),
			Some(Timestamp::from_millis(1950).unwrap())
		);
	}

	#[tokio::test]
	async fn an_ended_group_stays_ended_when_probed_again() {
		let mut producer = track_producer("test", None);
		let mut subscriber = producer.subscribe(None);
		let mut open = producer.append_group().unwrap();
		open.write_frame(Timestamp::ZERO, bytes::Bytes::from_static(b"a"))
			.unwrap();

		let mut group = subscriber.recv_group().await.unwrap().expect("group");
		assert!(group.read_frame().await.unwrap().is_some());

		let probes = tokio::spawn(async move {
			let first = group.read_frame().await;
			let second = group.read_frame().await;
			let finished = group.finished().await;
			(first, second, finished)
		});
		tokio::task::yield_now().await;

		append_at(&mut producer, 1000);

		let (first, second, finished) = probes.await.unwrap();
		assert!(matches!(first, Ok(None)), "the group ends: {first:?}");
		assert!(matches!(second, Ok(None)), "and stays ended: {second:?}");
		assert!(matches!(finished, Ok(1)), "reporting what it delivered: {finished:?}");
	}

	#[tokio::test]
	async fn a_drained_group_finishes_cleanly_after_the_live_edge_advances() {
		let mut producer = track_producer("test", None);
		let mut subscriber = producer.subscribe(None);
		append_at(&mut producer, 0);

		let mut group = subscriber.recv_group().await.unwrap().expect("first group");
		assert!(group.read_frame().await.unwrap().is_some());

		append_at(&mut producer, 1000);

		assert!(group.read_frame().await.unwrap().is_none());
		assert!(!group.latency_expired());
	}

	#[tokio::test]
	async fn a_handed_out_partial_frame_expires_while_its_payload_is_stalled() {
		let mut producer = track_producer("test", None);
		let mut subscriber = producer.subscribe(None);
		let mut source = producer.append_group().unwrap();
		let mut writing = source
			.create_frame(frame::Info {
				size: 6,
				timestamp: Timestamp::ZERO,
			})
			.unwrap();
		writing.write(bytes::Bytes::from_static(b"old")).unwrap();

		let mut group = subscriber.recv_group().await.unwrap().expect("partial group");
		let mut frame = group.next_frame().await.unwrap().expect("partial frame");
		assert_eq!(
			frame.read_chunk().await.unwrap(),
			Some(bytes::Bytes::from_static(b"old"))
		);
		let pending = tokio::spawn(async move { frame.read_chunk().await });
		tokio::task::yield_now().await;
		assert!(!pending.is_finished(), "the partial payload is still stalled");

		crate::model::clock::advance(Duration::from_secs(1));
		append_at(&mut producer, 1000);

		let result = pending.await.unwrap();
		assert!(
			matches!(result, Err(Error::Old)),
			"the in-flight frame expires: {result:?}"
		);
		writing.abort(Error::Cancel).unwrap();
	}

	#[test]
	fn max_age_bounds_the_budget() {
		let mut producer = track_producer("test", Info::default().with_max_age(Duration::from_millis(500)));
		append_at(&mut producer, 0);
		append_at(&mut producer, 1000);
		append_at(&mut producer, 2000);

		let mut subscriber = producer.subscribe(Subscription::default().with_max_age(Duration::from_secs(10)));
		assert_eq!(drain(&mut subscriber), vec![1, 2]);
	}

	#[test]
	fn an_explicit_start_gets_no_exemption_from_the_budget() {
		let mut producer = track_producer("test", None);
		for second in 0..4 {
			append_at(&mut producer, second * 1000);
		}

		let mut subscriber = producer.subscribe(Subscription::default().with_start(Position::group(0)));
		subscriber.start_at(0);
		assert_eq!(drain(&mut subscriber), vec![3]);

		let mut patient = producer.subscribe(
			Subscription::default()
				.with_start(Position::group(0))
				.with_max_age(Duration::from_secs(10)),
		);
		patient.start_at(0);
		assert_eq!(drain(&mut patient), vec![0, 1, 2, 3]);
	}

	#[test]
	fn a_long_group_is_not_stale_while_its_tail_reaches_the_edge() {
		let mut producer = track_producer("test", None);

		let mut long = producer.append_group().unwrap();
		for ms in [0u64, 500, 1000, 1500, 2000] {
			long.write_frame(Timestamp::from_millis(ms).unwrap(), bytes::Bytes::from_static(b"x"))
				.unwrap();
		}
		long.finish().unwrap();
		append_at(&mut producer, 2000);

		let mut sub = producer.subscribe(Subscription::default().with_max_age(Duration::from_millis(500)));
		assert_eq!(drain(&mut sub), vec![0, 1]);
	}

	#[test]
	fn a_long_group_is_stale_once_its_successor_falls_behind() {
		let mut producer = track_producer("test", None);

		let mut long = producer.append_group().unwrap();
		for ms in [0u64, 500, 1000] {
			long.write_frame(Timestamp::from_millis(ms).unwrap(), bytes::Bytes::from_static(b"x"))
				.unwrap();
		}
		long.finish().unwrap();
		append_at(&mut producer, 3000);
		append_at(&mut producer, 4000);

		let mut sub = producer.subscribe(Subscription::default().with_max_age(Duration::from_millis(500)));
		assert_eq!(drain(&mut sub), vec![1, 2]);
	}

	#[tokio::test]
	async fn an_unstamped_immediate_successor_leaves_reach_unbounded() {
		let mut producer = track_producer("test", None);
		let mut subscriber = producer.subscribe(None);

		append_at(&mut producer, 0);
		producer.append_group().unwrap();
		append_at(&mut producer, 10_000);

		assert_eq!(drain(&mut subscriber), vec![0, 2]);
	}

	#[test]
	fn reach_follows_the_immediate_successor_not_a_later_rewind() {
		let mut producer = track_producer("test", None);

		append_at(&mut producer, 0);
		append_at(&mut producer, 10_000);
		append_at(&mut producer, 1_000);
		append_at(&mut producer, 2_000);

		let mut sub = producer.subscribe(Subscription::default().with_max_age(Duration::from_millis(500)));
		assert!(
			drain(&mut sub).contains(&0),
			"group 0 is bounded by its successor at 10s, not by a later rewind"
		);
	}

	#[tokio::test]
	async fn ordered_carries_datagrams() {
		let mut producer = track_producer("test", None);
		let mut sub = producer.subscribe(None).ordered();

		producer
			.insert_datagram(5, Timestamp::from_millis(5).unwrap(), bytes::Bytes::from_static(b"x"))
			.unwrap();
		producer.create_group(group::Info { sequence: 3 }).unwrap();

		let datagram = sub
			.recv_datagram()
			.now_or_never()
			.expect("datagram would have blocked")
			.expect("would have errored")
			.expect("track was closed");
		assert_eq!(datagram.sequence, 5);

		let group = sub
			.next_group()
			.now_or_never()
			.expect("group would have blocked")
			.expect("would have errored")
			.expect("track was closed");
		assert_eq!(group.sequence, 3);
	}

	fn drain_ordered(subscriber: &mut Ordered) -> Vec<u64> {
		let mut sequences = Vec::new();
		while let Some(Ok(Some(group))) = subscriber.next_group().now_or_never() {
			sequences.push(group.sequence);
		}
		sequences
	}

	#[test]
	fn next_group_sheds_a_stale_backlog() {
		let mut producer = track_producer("test", None);
		for second in 0..4 {
			append_at(&mut producer, second * 1000);
		}

		let mut subscriber = producer.subscribe(None).ordered();
		assert_eq!(drain_ordered(&mut subscriber), vec![3]);

		let mut arrival = producer.subscribe(None);
		assert_eq!(drain(&mut arrival), vec![3]);
	}

	#[test]
	fn next_group_keeps_a_backlog_inside_the_budget() {
		let mut producer = track_producer("test", None);
		for second in 0..4 {
			append_at(&mut producer, second * 1000);
		}

		let mut subscriber = producer
			.subscribe(Subscription::default().with_max_age(Duration::from_millis(1500)))
			.ordered();
		assert_eq!(drain_ordered(&mut subscriber), vec![1, 2, 3]);

		let mut replay = producer.subscribe(replay()).ordered();
		assert_eq!(drain_ordered(&mut replay), vec![0, 1, 2, 3]);
	}

	#[test]
	fn next_group_keeps_a_group_with_no_proven_reach() {
		let mut producer = track_producer("test", None);
		append_at(&mut producer, 0);
		producer.append_group().unwrap();
		append_at(&mut producer, 10_000);

		let mut subscriber = producer.subscribe(None).ordered();
		assert_eq!(drain_ordered(&mut subscriber), vec![0, 2]);
	}

	#[tokio::test]
	async fn real_time_skips_older_sequences_with_equal_ages() {
		let mut producer = track_producer("test", None);
		append_at(&mut producer, 0);
		append_at(&mut producer, 0);

		let mut subscriber = producer.subscribe(None);
		assert_eq!(drain(&mut subscriber), vec![1]);
	}

	#[test]
	fn fetch_ignores_the_budget() {
		let mut producer = track_producer("test", None);
		for second in 0..4 {
			append_at(&mut producer, second * 1000);
		}

		let consumer = producer.consume();
		let group = consumer.fetch_group(0, None).now_or_never().unwrap().unwrap();
		assert_eq!(group.sequence, 0);
	}

	#[tokio::test]
	async fn fetched_group_is_not_a_live_drift_edge() {
		let mut producer = track_producer("test", None);
		let dynamic = producer.dynamic();
		let consumer = producer.consume();
		append_at(&mut producer, 0);

		let pending = consumer.fetch_group(100, None);
		let req = dynamic
			.requested_group()
			.now_or_never()
			.expect("fetch request is ready")
			.unwrap();
		let mut fetched = req.accept(None).unwrap();
		fetched
			.write_frame(
				Timestamp::from_millis(100_000).unwrap(),
				bytes::Bytes::from_static(b"fetched"),
			)
			.unwrap();
		fetched.finish().unwrap();
		pending.await.unwrap();

		let mut groups = producer.subscribe(None);
		assert_eq!(groups.assert_group().sequence, 0);
		groups.assert_no_group();
	}

	#[test]
	fn an_evicted_live_edge_convicts_nothing() {
		let mut producer = track_producer("test", None);
		append_at(&mut producer, 0);
		let edge = append_at(&mut producer, 30_000);

		let state = producer.state.read();
		let drift = Drift {
			budget: Duration::ZERO,
			edge: state.drift_edge(None, None, None),
			outer: None,
			successor: None,
		};
		assert!(
			state.is_stale(0, &drift.edge, drift.budget),
			"stale against a live edge"
		);
		drop(state);

		let slot = producer.modify().unwrap().lookup.remove(&edge).unwrap();
		let _ = slot.group.abort(Error::Evicted);

		let state = producer.state.read();
		assert!(
			!state.is_stale(0, &drift.edge, drift.budget),
			"a vanished edge is no reason to drop what is left"
		);
	}

	#[tokio::test]
	async fn an_evicted_outer_edge_convicts_nothing() {
		let mut producer = track_producer("a", None);
		let mut subscriber = producer.subscribe(Subscription::default().with_max_age(Duration::from_secs(1)));
		let mut open = producer.append_group().unwrap();
		open.write_frame(Timestamp::ZERO, bytes::Bytes::from_static(b"a"))
			.unwrap();
		let mut group = subscriber.recv_group().await.unwrap().expect("group");
		assert!(group.read_frame().await.unwrap().is_some());
		append_at(&mut producer, 10);

		let mut next = track_producer("b", None);
		append_at(&mut next, 30_000);
		let edge = append_at(&mut next, 30_010);
		subscriber.set_anchor(Anchor {
			cap: None,
			edge: next.consume().live_edge(None),
			successor: None,
		});

		let mut control = group.clone();
		assert!(
			matches!(control.read_frame().now_or_never(), Some(Ok(None))),
			"the open group ends against the outer edge"
		);

		let slot = next.modify().unwrap().lookup.remove(&edge).unwrap();
		let _ = slot.group.abort(Error::Evicted);

		assert!(
			group.read_frame().now_or_never().is_none(),
			"a vanished outer edge is no reason to drop what is left"
		);
		assert!(!group.latency_expired());
		open.finish().unwrap();
	}

	#[tokio::test]
	async fn an_evicted_successor_convicts_nothing() {
		let producer = track_producer("a", None);
		let mut subscriber = producer.subscribe(Subscription::default().with_max_age(Duration::from_secs(1)));
		let mut open = producer.append_group().unwrap();
		open.write_frame(Timestamp::ZERO, bytes::Bytes::from_static(b"a"))
			.unwrap();
		let mut group = subscriber.recv_group().await.unwrap().expect("group");
		assert!(group.read_frame().await.unwrap().is_some());

		let mut next = track_producer("b", None);
		let successor = append_at(&mut next, 10);
		append_at(&mut next, 30_000);
		let consumer = next.consume();
		subscriber.set_anchor(Anchor {
			cap: None,
			edge: consumer.live_edge(None),
			successor: consumer.served_start(successor, None),
		});

		let mut control = group.clone();
		assert!(
			matches!(control.read_frame().now_or_never(), Some(Ok(None))),
			"the open group ends against the successor"
		);

		let slot = next.modify().unwrap().lookup.remove(&successor).unwrap();
		let _ = slot.group.abort(Error::Evicted);

		assert!(
			group.read_frame().now_or_never().is_none(),
			"a vanished successor is no reason to drop what is left"
		);
		assert!(!group.latency_expired());
		open.finish().unwrap();
	}

	#[tokio::test]
	async fn a_lower_sequence_is_never_the_live_edge() {
		let producer = track_producer("test", None);
		let mut straggler = producer.create_group(0u64.into()).unwrap();
		straggler
			.write_frame(Timestamp::from_millis(60_000).unwrap(), bytes::Bytes::from_static(b"x"))
			.unwrap();
		straggler.finish().unwrap();

		let mut rewound = producer.create_group(1u64.into()).unwrap();
		rewound
			.write_frame(Timestamp::from_millis(0).unwrap(), bytes::Bytes::from_static(b"x"))
			.unwrap();
		rewound.finish().unwrap();

		let mut subscriber = producer.subscribe(replay());
		assert_eq!(drain(&mut subscriber), vec![0, 1]);
	}

	#[test]
	fn a_requested_end_does_not_cap_the_live_edge() {
		let mut producer = track_producer("test", None);
		for second in 0..4 {
			append_at(&mut producer, second * 1000);
		}

		let mut subscriber = producer.subscribe(Subscription::default().with_end(Position::after_group(1)));
		assert_eq!(drain(&mut subscriber), vec![3]);
	}

	#[test]
	fn a_capped_subscriber_measures_drift_against_its_cap() {
		let mut producer = track_producer("test", None);
		append_at(&mut producer, 0);
		append_at(&mut producer, 1000);

		let mut subscriber = producer.subscribe(Subscription::default().with_end(Position::after_group(0)));
		subscriber.set_groups(..1);
		assert_eq!(drain(&mut subscriber), vec![0]);

		subscriber.set_groups(..);
		assert_eq!(drain(&mut subscriber), vec![1]);
	}

	#[test]
	fn subscriber_control_updates_while_read_future_is_pending() {
		let producer = track_producer("test", None);
		let mut subscriber = producer.subscribe(None);
		let control = subscriber.control();

		let mut recv = Box::pin(subscriber.recv_group());
		assert!(recv.as_mut().now_or_never().is_none());

		control.update(Subscription::default().with_priority(7)).unwrap();

		let aggregate = producer.subscription().expect("expected an active subscription");
		assert_eq!(aggregate.priority, 7);
	}

	#[test]
	fn dropped_subscriber_leaves_no_ghost_in_aggregate() {
		let mut producer = track_producer("test", None);
		let a = producer.subscribe(Subscription::default().with_priority(5));

		let waiter = kio::Waiter::noop();
		assert!(
			matches!(producer.poll_subscription_changed(&waiter), Poll::Ready(Ok(Some(_)))),
			"one live subscriber should aggregate to Some",
		);

		drop(a);

		assert!(
			matches!(producer.poll_subscription_changed(&waiter), Poll::Ready(Ok(None))),
			"a dropped subscriber must not linger in the aggregate",
		);

		assert!(
			producer.subscription().is_none(),
			"snapshot must exclude a dropped subscriber",
		);
	}

	#[test]
	fn dropped_subscriber_wakes_the_aggregate() {
		use std::sync::atomic::{AtomicBool, Ordering};

		let mut producer = track_producer("test", None);
		let a = producer.subscribe(Subscription::default().with_priority(5));

		let woken = Arc::new(AtomicBool::new(false));
		let waiter = kio::Waiter::new(futures::task::waker(Arc::new(FlagWake(woken.clone()))));

		assert!(matches!(
			producer.poll_subscription_changed(&waiter),
			Poll::Ready(Ok(Some(_)))
		));
		assert!(
			producer.poll_subscription_changed(&waiter).is_pending(),
			"the aggregate is unchanged, so this poll must park",
		);
		assert!(!woken.load(Ordering::SeqCst), "nothing happened yet");

		drop(a);
		assert!(
			woken.load(Ordering::SeqCst),
			"the last subscriber leaving must wake the aggregate watcher",
		);
	}

	#[test]
	fn widest_subscriber_update_wakes_the_aggregate() {
		use std::sync::atomic::{AtomicBool, Ordering};

		let mut producer = track_producer("test", None);
		let _narrow = producer.subscribe(Subscription::default().with_end(Position::after_group(3)));
		let mut wide = producer.subscribe(Subscription::default());

		let woken = Arc::new(AtomicBool::new(false));
		let waiter = kio::Waiter::new(futures::task::waker(Arc::new(FlagWake(woken.clone()))));

		assert!(matches!(
			producer.poll_subscription_changed(&waiter),
			Poll::Ready(Ok(Some(_)))
		));
		assert!(producer.poll_subscription_changed(&waiter).is_pending());
		assert!(!woken.load(Ordering::SeqCst), "nothing happened yet");

		wide.update(Subscription::default().with_end(Position::after_group(5)))
			.unwrap();
		assert!(
			woken.load(Ordering::SeqCst),
			"the widest subscriber changing must wake the aggregate watcher",
		);
		match producer.poll_subscription_changed(&waiter) {
			Poll::Ready(Ok(Some(sub))) => assert_eq!(sub.end, Position::after_group(5)),
			other => panic!("expected the narrowed aggregate, got {other:?}"),
		}
	}

	struct FlagWake(Arc<std::sync::atomic::AtomicBool>);

	impl futures::task::ArcWake for FlagWake {
		fn wake_by_ref(arc_self: &Arc<Self>) {
			arc_self.0.store(true, std::sync::atomic::Ordering::SeqCst);
		}
	}

	#[tokio::test]
	async fn out_of_order_max_sequence_at_front() {
		let producer = track_producer("test", None);

		producer.create_group(group::Info { sequence: 5 }).unwrap();
		producer.create_group(group::Info { sequence: 3 }).unwrap();
		producer.create_group(group::Info { sequence: 4 }).unwrap();

		{
			let state = producer.state.read();
			assert_eq!(state.max_sequence, Some(5));
		}

		crate::model::clock::advance(cache::DEFAULT_EXPIRY + Duration::from_secs(1));

		producer.append_group().unwrap();

		{
			let state = producer.state.read();
			assert_eq!(live_groups(&state), 1);
			assert_eq!(first_live_sequence(&state), 6);
			assert!(!state.lookup.contains_key(&3));
			assert!(!state.lookup.contains_key(&4));
			assert!(!state.lookup.contains_key(&5));
			assert!(state.lookup.contains_key(&6));
		}
	}

	#[tokio::test]
	async fn max_sequence_at_front_blocks_trim() {
		let producer = track_producer("test", None);

		producer.create_group(group::Info { sequence: 5 }).unwrap();

		crate::model::clock::advance(cache::DEFAULT_EXPIRY + Duration::from_secs(1));

		producer.create_group(group::Info { sequence: 3 }).unwrap();

		{
			let state = producer.state.read();
			assert_eq!(live_groups(&state), 2);
			assert_eq!(state.offset, 0);
		}

		crate::model::clock::advance(cache::DEFAULT_EXPIRY + Duration::from_secs(1));

		producer.create_group(group::Info { sequence: 2 }).unwrap();

		{
			let state = producer.state.read();
			assert_eq!(live_groups(&state), 2);
			assert_eq!(state.offset, 0);
			assert!(state.lookup.contains_key(&5));
			assert!(!state.lookup.contains_key(&3));
			assert!(state.lookup.contains_key(&2));
		}

		let mut consumer = producer.subscribe(None);
		let group = consumer.assert_group();
		assert_eq!(group.sequence, 5);
	}

	#[tokio::test]
	async fn abort_clears_cached_groups() {
		let producer = track_producer("test", None);
		producer.append_group().unwrap();
		producer.append_group().unwrap();

		let mut consumer = producer.subscribe(None);
		assert_eq!(live_groups(&producer.state.read()), 2);

		producer.clone().abort(Error::Cancel).unwrap();

		{
			let state = producer.state.read();
			assert!(state.lookup.is_empty(), "cached groups should be dropped on abort");
			assert!(state.arrival.is_empty());
			assert!(state.evict.is_empty());
		}

		let result = consumer.recv_group().now_or_never().expect("should not block");
		assert!(matches!(result, Err(Error::Cancel)));
	}

	#[tokio::test]
	async fn drop_unfinished_clears_cached_groups() {
		let producer = track_producer("test", None);
		let writer = producer.clone();
		writer.append_group().unwrap();

		let mut consumer = producer.subscribe(None);
		assert_eq!(live_groups(&producer.state.read()), 1);

		drop(writer);
		drop(producer);

		let result = consumer.recv_group().now_or_never().expect("should not block");
		assert!(matches!(result, Err(Error::Dropped)));
	}

	#[tokio::test]
	async fn drop_after_abort_does_not_warn() {
		let warns = count_drop_warnings("track::Producer dropped without finish", || {
			let producer = track_producer("test", None);
			let keep = producer.clone();
			let writer = producer.clone();
			let group = writer.append_group().unwrap();
			group.finish().unwrap();
			let _consumer = producer.subscribe(None);
			writer.abort(Error::Cancel).unwrap();
			drop(keep);
		});
		assert_eq!(warns, 0, "abort-then-drop must not emit unfinished-producer WARN");
	}

	#[tokio::test]
	async fn drop_unfinished_warns() {
		let warns = count_drop_warnings("track::Producer dropped without finish", || {
			let producer = track_producer("test", None);
			let writer = producer.clone();
			writer.append_group().unwrap();
			let _consumer = producer.subscribe(None);
			drop(writer);
			drop(producer);
		});
		assert!(warns >= 1, "unfinished drop must emit unfinished-producer WARN");
	}

	#[tokio::test]
	async fn drop_finished_keeps_cached_groups() {
		let producer = track_producer("test", None);
		producer.append_group().unwrap();
		producer.finish().unwrap();

		let mut consumer = producer.subscribe(None);
		drop(producer);

		assert_eq!(consumer.assert_group().sequence, 0);
		let done = consumer.recv_group().now_or_never().expect("should not block").unwrap();
		assert!(done.is_none(), "consumer should drain then see clean finish");
	}

	#[tokio::test]
	async fn drop_short_of_the_boundary_ends_cleanly() {
		let mut producer = track_producer("test", None);
		producer.append_group().unwrap();
		producer.finish_at(3).unwrap();

		let mut consumer = producer.subscribe(None);
		assert_eq!(consumer.assert_group().sequence, 0);
		assert!(
			consumer.recv_group().now_or_never().is_none(),
			"groups 1 and 2 are owed"
		);

		drop(producer);
		let done = consumer.recv_group().now_or_never().expect("should not block").unwrap();
		assert!(
			done.is_none(),
			"the track ends at its boundary without the missing groups"
		);
	}

	#[tokio::test]
	async fn ordered_ends_cleanly_when_sealed_short_of_the_boundary() {
		let mut producer = track_producer("test", None);
		producer.create_group(group::Info { sequence: 0 }).unwrap();
		producer.create_group(group::Info { sequence: 2 }).unwrap();
		producer.finish_at(4).unwrap();

		let mut ordered = producer.subscribe(None).ordered();
		drop(producer);

		let first = ordered.next_group().now_or_never().expect("group 0").unwrap().unwrap();
		assert_eq!(first.sequence, 0);
		let second = ordered.next_group().now_or_never().expect("group 2").unwrap().unwrap();
		assert_eq!(second.sequence, 2);
		let done = ordered.next_group().now_or_never().expect("end").unwrap();
		assert!(done.is_none(), "missing groups below the boundary are not an error");
	}

	#[tokio::test]
	async fn cached_groups_preserve_arrival_order() {
		let producer = track_producer("test", None);
		producer.create_group(group::Info { sequence: 5 }).unwrap();
		producer.create_group(group::Info { sequence: 3 }).unwrap();

		let groups = producer.consume().cached_groups();
		let sequences: Vec<u64> = groups.iter().map(|(group, _)| group.sequence).collect();
		assert_eq!(
			sequences,
			vec![5, 3],
			"warm snapshot must follow arrival, not sequence order"
		);
	}

	#[test]
	fn append_finish_cannot_be_rewritten() {
		let producer = track_producer("test", None);

		assert!(producer.finish().is_ok());
		assert!(producer.finish().is_err());
		assert!(producer.append_group().is_err());
	}

	#[test]
	fn finish_after_groups() {
		let producer = track_producer("test", None);

		producer.append_group().unwrap();
		assert!(producer.finish().is_ok());
		assert!(producer.finish().is_err());
		assert!(producer.append_group().is_err());
	}

	#[test]
	fn finish_at_rejects_a_boundary_at_or_below_the_live_edge() {
		let mut producer = track_producer("test", None);
		producer.create_group(group::Info { sequence: 5 }).unwrap();

		assert!(producer.finish_at(4).is_err());
		assert!(producer.finish_at(5).is_err());
		assert!(producer.finish_at(6).is_ok());

		{
			let state = producer.state.read();
			assert_eq!(state.final_sequence, Some(6));
		}

		assert!(producer.finish_at(6).is_err());
		assert!(producer.create_group(group::Info { sequence: 4 }).is_ok());
		assert!(producer.create_group(group::Info { sequence: 6 }).is_err());
	}

	#[test]
	fn final_sequence_reports_the_declared_boundary() {
		let mut producer = track_producer("test", None);
		assert_eq!(producer.final_sequence(), None);

		producer.create_group(group::Info { sequence: 5 }).unwrap();
		assert_eq!(producer.final_sequence(), None, "a group does not declare a boundary");

		producer.finish_at(9).unwrap();
		assert_eq!(producer.final_sequence(), Some(9));

		assert!(producer.finish().is_err());
	}

	#[test]
	fn final_sequence_reports_the_live_edge_after_finish() {
		let producer = track_producer("test", None);
		producer.create_group(group::Info { sequence: 5 }).unwrap();
		producer.finish().unwrap();
		assert_eq!(producer.final_sequence(), Some(6));
	}

	#[tokio::test]
	async fn finish_at_declares_a_future_boundary() {
		let mut producer = track_producer("test", None);
		producer.create_group(group::Info { sequence: 5 }).unwrap();

		producer.finish_at(7).unwrap();

		let mut consumer = producer.subscribe(None);
		assert_eq!(consumer.assert_group().sequence, 5);

		let boundary = consumer
			.finished()
			.now_or_never()
			.expect("boundary is known immediately")
			.expect("would have errored");
		assert_eq!(boundary, 7);
		assert!(
			consumer.recv_group().now_or_never().is_none(),
			"should wait for the outstanding group"
		);

		producer.create_group(group::Info { sequence: 6 }).unwrap();
		assert_eq!(consumer.assert_group().sequence, 6);
		let done = consumer
			.recv_group()
			.now_or_never()
			.expect("should not block")
			.expect("would have errored");
		assert!(done.is_none(), "track completes once the boundary is reached");
	}

	#[tokio::test]
	async fn abort_before_the_end_settles_wins() {
		let mut producer = track_producer("test", None);
		let mut consumer = producer.subscribe(None);

		let head = producer.create_group(group::Info { sequence: 0 }).unwrap();
		head.finish().unwrap();
		let _tail = producer.create_group(group::Info { sequence: 1 }).unwrap();
		producer.finish_at(2).unwrap();
		assert_eq!(consumer.assert_group().sequence, 0);

		producer.abort(Error::Timeout).unwrap();
		let res = consumer.recv_group().now_or_never().expect("should not block");
		assert!(matches!(res, Err(Error::Timeout)));
	}

	#[tokio::test]
	async fn abort_after_the_end_settles_ends_clean() {
		let mut producer = track_producer("test", None);
		let mut consumer = producer.subscribe(None);

		for sequence in 0..2 {
			let group = producer.create_group(group::Info { sequence }).unwrap();
			group.finish().unwrap();
		}
		producer.finish_at(2).unwrap();
		assert_eq!(consumer.assert_group().sequence, 0);
		assert_eq!(consumer.assert_group().sequence, 1);

		producer.abort(Error::Timeout).unwrap();
		let res = consumer.recv_group().now_or_never().expect("should not block");
		assert!(matches!(res, Ok(None)));
	}

	#[tokio::test]
	async fn recv_group_finishes_without_waiting_for_gaps() {
		let producer = track_producer("test", None);
		producer.create_group(group::Info { sequence: 1 }).unwrap();
		producer.finish().unwrap();

		let mut consumer = producer.subscribe(None);
		assert_eq!(consumer.assert_group().sequence, 1);

		let done = consumer
			.recv_group()
			.now_or_never()
			.expect("should not block")
			.expect("would have errored");
		assert!(done.is_none(), "track should finish without waiting for gaps");
	}

	#[tokio::test]
	async fn next_group_skips_late_arrivals() {
		let producer = track_producer("test", None);
		let mut consumer = producer.subscribe(None).ordered();

		producer.create_group(group::Info { sequence: 5 }).unwrap();
		let group = consumer
			.next_group()
			.now_or_never()
			.expect("should not block")
			.expect("would have errored")
			.expect("track should not be closed");
		assert_eq!(group.sequence, 5);

		producer.create_group(group::Info { sequence: 3 }).unwrap();
		producer.create_group(group::Info { sequence: 4 }).unwrap();
		producer.create_group(group::Info { sequence: 7 }).unwrap();

		let group = consumer
			.next_group()
			.now_or_never()
			.expect("should not block")
			.expect("would have errored")
			.expect("track should not be closed");
		assert_eq!(group.sequence, 7);

		assert!(
			consumer.next_group().now_or_never().is_none(),
			"should block waiting for a higher sequence"
		);
	}

	#[tokio::test]
	async fn next_group_returns_arrivals_in_order() {
		let producer = track_producer("test", None);
		let mut consumer = producer.subscribe(replay()).ordered();

		producer.create_group(group::Info { sequence: 3 }).unwrap();
		producer.create_group(group::Info { sequence: 5 }).unwrap();

		let group = consumer
			.next_group()
			.now_or_never()
			.expect("should not block")
			.expect("would have errored")
			.expect("track should not be closed");
		assert_eq!(group.sequence, 3);

		let group = consumer
			.next_group()
			.now_or_never()
			.expect("should not block")
			.expect("would have errored")
			.expect("track should not be closed");
		assert_eq!(group.sequence, 5);
	}

	#[tokio::test]
	async fn ordered_and_arrival_cursors_are_independent() {
		let producer = track_producer("test", None);
		let mut ordered = producer.subscribe(replay()).ordered();
		let mut arrival = producer.subscribe(replay());

		producer.create_group(group::Info { sequence: 5 }).unwrap();
		producer.create_group(group::Info { sequence: 3 }).unwrap();

		let group = ordered
			.next_group()
			.now_or_never()
			.expect("should not block")
			.expect("would have errored")
			.expect("track should not be closed");
		assert_eq!(group.sequence, 3);

		assert_eq!(arrival.assert_group().sequence, 5);
	}

	#[tokio::test]
	async fn end_at_caps_next_group() {
		let producer = track_producer("test", None);
		let mut consumer = producer.subscribe(replay()).ordered();

		for s in 0..6 {
			producer.create_group(group::Info { sequence: s }).unwrap();
		}

		consumer.set_groups(..3);

		assert_eq!(
			consumer.next_group().now_or_never().unwrap().unwrap().unwrap().sequence,
			0
		);
		assert_eq!(
			consumer.next_group().now_or_never().unwrap().unwrap().unwrap().sequence,
			1
		);
		assert_eq!(
			consumer.next_group().now_or_never().unwrap().unwrap().unwrap().sequence,
			2
		);

		assert!(
			consumer.next_group().now_or_never().is_none(),
			"capped consumer must block instead of returning out-of-range groups"
		);
	}

	#[tokio::test]
	async fn end_at_release_drains_cached_groups() {
		let producer = track_producer("test", None);
		let mut consumer = producer.subscribe(replay()).ordered();

		for s in 0..6 {
			producer.create_group(group::Info { sequence: s }).unwrap();
		}

		consumer.set_groups(..2);
		assert_eq!(
			consumer.next_group().now_or_never().unwrap().unwrap().unwrap().sequence,
			0
		);
		assert_eq!(
			consumer.next_group().now_or_never().unwrap().unwrap().unwrap().sequence,
			1
		);
		assert!(consumer.next_group().now_or_never().is_none(), "capped at 2");

		consumer.set_groups(..5);
		assert_eq!(
			consumer.next_group().now_or_never().unwrap().unwrap().unwrap().sequence,
			2
		);
		assert_eq!(
			consumer.next_group().now_or_never().unwrap().unwrap().unwrap().sequence,
			3
		);
		assert_eq!(
			consumer.next_group().now_or_never().unwrap().unwrap().unwrap().sequence,
			4
		);
		assert!(consumer.next_group().now_or_never().is_none(), "capped at 5");

		consumer.set_groups(..);
		assert_eq!(
			consumer.next_group().now_or_never().unwrap().unwrap().unwrap().sequence,
			5
		);
		assert!(consumer.next_group().now_or_never().is_none(), "no more groups");
	}

	#[tokio::test]
	async fn end_at_lower_than_cursor_parks_consumer() {
		let producer = track_producer("test", None);
		let mut consumer = producer.subscribe(replay()).ordered();

		for s in 0..3 {
			producer.create_group(group::Info { sequence: s }).unwrap();
		}

		assert_eq!(
			consumer.next_group().now_or_never().unwrap().unwrap().unwrap().sequence,
			0
		);
		assert_eq!(
			consumer.next_group().now_or_never().unwrap().unwrap().unwrap().sequence,
			1
		);
		assert_eq!(
			consumer.next_group().now_or_never().unwrap().unwrap().unwrap().sequence,
			2
		);

		consumer.set_groups(..2);
		producer.create_group(group::Info { sequence: 3 }).unwrap();
		producer.create_group(group::Info { sequence: 4 }).unwrap();
		assert!(
			consumer.next_group().now_or_never().is_none(),
			"cap is below cursor; nothing returnable until cap rises"
		);

		consumer.set_groups(..);
		assert_eq!(
			consumer.next_group().now_or_never().unwrap().unwrap().unwrap().sequence,
			3
		);
		assert_eq!(
			consumer.next_group().now_or_never().unwrap().unwrap().unwrap().sequence,
			4
		);
	}

	#[tokio::test]
	async fn end_at_toggling_around_late_arrivals() {
		let producer = track_producer("test", None);
		let mut consumer = producer.subscribe(replay()).ordered();

		consumer.set_groups(..6);

		producer.create_group(group::Info { sequence: 2 }).unwrap();
		producer.create_group(group::Info { sequence: 5 }).unwrap();
		producer.create_group(group::Info { sequence: 3 }).unwrap();
		producer.create_group(group::Info { sequence: 8 }).unwrap();
		producer.create_group(group::Info { sequence: 4 }).unwrap();

		assert_eq!(
			consumer.next_group().now_or_never().unwrap().unwrap().unwrap().sequence,
			2
		);
		assert_eq!(
			consumer.next_group().now_or_never().unwrap().unwrap().unwrap().sequence,
			3
		);
		assert_eq!(
			consumer.next_group().now_or_never().unwrap().unwrap().unwrap().sequence,
			4
		);
		assert_eq!(
			consumer.next_group().now_or_never().unwrap().unwrap().unwrap().sequence,
			5
		);
		assert!(consumer.next_group().now_or_never().is_none());

		consumer.set_groups(..11);
		assert_eq!(
			consumer.next_group().now_or_never().unwrap().unwrap().unwrap().sequence,
			8
		);
	}

	#[tokio::test]
	async fn end_at_parks_recv_group() {
		let producer = track_producer("test", None);
		let mut consumer = producer.subscribe(replay());

		for s in 0..3 {
			producer.create_group(group::Info { sequence: s }).unwrap();
		}

		consumer.set_groups(..2);
		assert_eq!(
			consumer.recv_group().now_or_never().unwrap().unwrap().unwrap().sequence,
			0
		);
		assert_eq!(
			consumer.recv_group().now_or_never().unwrap().unwrap().unwrap().sequence,
			1
		);
		assert!(consumer.recv_group().now_or_never().is_none(), "capped at 2");

		producer.finish().unwrap();
		assert!(
			consumer.recv_group().now_or_never().is_none(),
			"still parked after finish"
		);

		consumer.set_groups(..);
		assert_eq!(
			consumer.recv_group().now_or_never().unwrap().unwrap().unwrap().sequence,
			2
		);
		assert!(
			matches!(consumer.recv_group().now_or_never(), Some(Ok(None))),
			"finished once the parked group drains"
		);
	}

	#[tokio::test]
	async fn recv_group_serves_arrivals_behind_the_cap() {
		let producer = track_producer("test", None);
		let mut consumer = producer.subscribe(replay());

		consumer.set_groups(..2);

		producer.create_group(group::Info { sequence: 2 }).unwrap();
		producer.create_group(group::Info { sequence: 0 }).unwrap();
		producer.create_group(group::Info { sequence: 1 }).unwrap();

		assert_eq!(
			consumer.recv_group().now_or_never().unwrap().unwrap().unwrap().sequence,
			0
		);
		assert_eq!(
			consumer.recv_group().now_or_never().unwrap().unwrap().unwrap().sequence,
			1
		);
		assert!(consumer.recv_group().now_or_never().is_none(), "capped at 2");

		consumer.set_groups(..3);
		assert_eq!(
			consumer.recv_group().now_or_never().unwrap().unwrap().unwrap().sequence,
			2
		);
	}

	#[tokio::test]
	async fn group_ranges_preserve_the_floor_when_the_cap_changes() {
		let producer = track_producer("test", None);
		let mut consumer = producer.subscribe(None);
		consumer.set_groups(2..=2);
		producer.create_group(group::Info { sequence: 2 }).unwrap();
		assert_eq!(consumer.recv_group().await.unwrap().unwrap().sequence, 2);
		consumer.set_groups(..4);
		producer.create_group(group::Info { sequence: 1 }).unwrap();
		producer.create_group(group::Info { sequence: 3 }).unwrap();
		assert_eq!(consumer.recv_group().await.unwrap().unwrap().sequence, 3);
		consumer.set_groups(0..=4);
		producer.create_group(group::Info { sequence: 0 }).unwrap();
		producer.create_group(group::Info { sequence: 4 }).unwrap();
		assert_eq!(consumer.recv_group().await.unwrap().unwrap().sequence, 4);
	}

	#[tokio::test]
	async fn start_at_drops_parked_recv_groups() {
		let producer = track_producer("test", None);
		let mut consumer = producer.subscribe(None);

		consumer.set_groups(..1);
		producer.create_group(group::Info { sequence: 1 }).unwrap();
		assert!(
			consumer.recv_group().now_or_never().is_none(),
			"group 1 parked at the cap"
		);

		consumer.start_at(2);
		consumer.set_groups(..);
		producer.create_group(group::Info { sequence: 2 }).unwrap();
		assert_eq!(
			consumer.recv_group().now_or_never().unwrap().unwrap().unwrap().sequence,
			2,
			"the overtaken parked group is dropped, not re-offered"
		);
	}

	#[tokio::test]
	async fn evicted_parked_recv_groups_are_dropped() {
		let producer = track_producer("test", None);
		let mut consumer = producer.subscribe(None);

		producer.create_group(group::Info { sequence: 0 }).unwrap();
		assert_eq!(
			consumer.recv_group().now_or_never().unwrap().unwrap().unwrap().sequence,
			0
		);

		consumer.set_groups(..1);
		let straggler = producer.create_group(group::Info { sequence: 1 }).unwrap();
		assert!(
			consumer.recv_group().now_or_never().is_none(),
			"group 1 parked at the cap"
		);

		straggler.abort(Error::Old).unwrap();
		producer.finish().unwrap();

		consumer.set_groups(..);
		assert!(
			matches!(consumer.recv_group().now_or_never(), Some(Ok(None))),
			"a dead parked group must not be delivered or hold the stream open"
		);
	}

	#[tokio::test]
	async fn evicted_parked_group_wakes_the_clean_end() {
		use std::sync::atomic::{AtomicUsize, Ordering};
		use std::task::{Context, Wake};

		struct CountWaker(AtomicUsize);
		impl Wake for CountWaker {
			fn wake(self: std::sync::Arc<Self>) {
				self.0.fetch_add(1, Ordering::SeqCst);
			}
		}

		let producer = track_producer("test", None);
		let mut consumer = producer.subscribe(None);

		producer.create_group(group::Info { sequence: 0 }).unwrap();
		assert_eq!(
			consumer.recv_group().now_or_never().unwrap().unwrap().unwrap().sequence,
			0
		);

		consumer.set_groups(..1);
		let straggler = producer.create_group(group::Info { sequence: 1 }).unwrap();
		assert!(consumer.recv_group().now_or_never().is_none(), "parked at the cap");
		producer.finish().unwrap();

		let counter = std::sync::Arc::new(CountWaker(AtomicUsize::new(0)));
		let waker = std::task::Waker::from(counter.clone());
		let mut cx = Context::from_waker(&waker);
		let mut fut = std::pin::pin!(consumer.recv_group());
		assert!(
			fut.as_mut().poll(&mut cx).is_pending(),
			"the parked group holds it open"
		);

		straggler.abort(Error::Old).unwrap();
		assert!(counter.0.load(Ordering::SeqCst) > 0, "the eviction wakeup was lost");
		assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Ready(Ok(None))));
	}

	#[tokio::test]
	async fn end_at_zero_is_the_empty_range() {
		let producer = track_producer("test", None);
		let mut consumer = producer.subscribe(replay());
		producer.create_group(group::Info { sequence: 0 }).unwrap();
		producer.create_group(group::Info { sequence: 1 }).unwrap();

		consumer.set_groups(..0);
		assert!(
			consumer.recv_group().now_or_never().is_none(),
			"empty cap delivers nothing"
		);

		consumer.set_groups(..1);
		assert_eq!(
			consumer.recv_group().now_or_never().unwrap().unwrap().unwrap().sequence,
			0
		);
		assert!(consumer.recv_group().now_or_never().is_none(), "group 1 stays parked");
	}

	#[tokio::test]
	async fn empty_local_cap_holds_while_another_subscriber_requests_everything() {
		let producer = track_producer("test", None);
		let mut everything = producer.subscribe(replay());
		let mut empty = producer.subscribe(Subscription::default().with_end(Position::group(0)));
		empty.set_groups((Bound::Unbounded, Position::group(0).group_end()));

		for s in 0..3 {
			producer.create_group(group::Info { sequence: s }).unwrap();
		}

		assert_eq!(
			everything
				.recv_group()
				.now_or_never()
				.unwrap()
				.unwrap()
				.unwrap()
				.sequence,
			0
		);
		assert!(
			empty.recv_group().now_or_never().is_none(),
			"local empty cap must not ride the unbounded aggregate"
		);

		empty.set_groups(..2);
		assert_eq!(empty.recv_group().now_or_never().unwrap().unwrap().unwrap().sequence, 0);
		assert_eq!(empty.recv_group().now_or_never().unwrap().unwrap().unwrap().sequence, 1);
		assert!(empty.recv_group().now_or_never().is_none(), "still capped at 2");

		empty.set_groups(..);
		assert_eq!(empty.recv_group().now_or_never().unwrap().unwrap().unwrap().sequence, 2);
	}

	#[tokio::test]
	async fn end_at_frame_limited_last_group() {
		let producer = track_producer("test", None);
		let mut consumer = producer.subscribe(replay()).ordered();
		let end = Position::after(1, 1).unwrap();
		consumer.set_groups((Bound::Unbounded, end.group_end()));

		for s in 0..3u64 {
			let mut group = producer.create_group(group::Info { sequence: s }).unwrap();
			for i in 0..3u8 {
				group.write_frame(Timestamp::ZERO, vec![i]).unwrap();
			}
			group.finish().unwrap();
		}

		assert_eq!(
			consumer.next_group().now_or_never().unwrap().unwrap().unwrap().sequence,
			0
		);
		let mut last = consumer.next_group().now_or_never().unwrap().unwrap().unwrap();
		assert_eq!(last.sequence, 1);
		last.set_frames(..end.frame);
		assert_eq!(
			last.read_frame().now_or_never().unwrap().unwrap().unwrap().payload[0],
			0
		);
		assert_eq!(
			last.read_frame().now_or_never().unwrap().unwrap().unwrap().payload[0],
			1
		);
		assert!(
			last.read_frame().now_or_never().unwrap().unwrap().is_none(),
			"frame cap is exclusive"
		);
		assert!(
			consumer.next_group().now_or_never().is_none(),
			"group 2 is past the exclusive group cap"
		);
	}

	#[tokio::test]
	async fn end_at_maximum_group_is_unbounded() {
		let producer = track_producer("test", None);
		let mut consumer = producer.subscribe(replay()).ordered();
		consumer.set_groups(..=u64::MAX);

		producer.create_group(group::Info { sequence: 0 }).unwrap();
		producer.create_group(group::Info { sequence: u64::MAX }).unwrap();

		assert_eq!(
			consumer.next_group().now_or_never().unwrap().unwrap().unwrap().sequence,
			0
		);
		assert_eq!(
			consumer.next_group().now_or_never().unwrap().unwrap().unwrap().sequence,
			u64::MAX
		);
	}

	#[test]
	fn write_frame_rejects_an_oversized_frame_before_appending_its_group() {
		let mut producer = track_producer("test", None);
		let frame = bytes::Bytes::from(vec![0; group::MAX_CACHE_BYTES as usize + 1]);

		assert!(matches!(
			producer.write_frame(Timestamp::ZERO, frame),
			Err(Error::FrameTooLarge)
		));
		assert_eq!(producer.latest(), None, "the rejected frame did not publish a group");
	}

	#[test]
	fn append_group_returns_bounds_exceeded_on_sequence_overflow() {
		let producer = track_producer("test", None);
		{
			let mut state = producer.state.write().ok().unwrap();
			state.max_sequence = Some(u64::MAX);
		}

		assert!(matches!(producer.append_group(), Err(Error::BoundsExceeded(_))));
	}

	#[tokio::test]
	async fn fetch_cache_hit() {
		let producer = track_producer("test", None);

		let mut group = producer.append_group().unwrap();
		group
			.write_frame(Timestamp::ZERO, bytes::Bytes::from_static(b"hello"))
			.unwrap();
		group.finish().unwrap();

		let dynamic = producer.dynamic();
		let consumer = producer.consume();
		assert!(consumer.peek_group(0).is_some());
		let mut g = consumer.fetch_group(0, None).await.unwrap();
		assert_eq!(g.sequence, 0);
		assert_eq!(&g.read_frame().await.unwrap().unwrap().payload[..], b"hello");

		assert!(dynamic.poll_requested_group(&kio::Waiter::noop()).is_pending());
	}

	#[tokio::test]
	async fn fetch_miss_signals_dynamic() {
		let producer = track_producer("test", None);
		let dynamic = producer.dynamic();
		let consumer = producer.consume();

		assert!(consumer.peek_group(5).is_none());
		let pending = consumer.fetch_group(5, group::Fetch::default().with_priority(7));
		assert!(kio::Pollable::poll(&*pending, &kio::Waiter::noop()).is_pending());

		let req = dynamic
			.requested_group()
			.now_or_never()
			.expect("should not block")
			.unwrap();
		assert_eq!(req.sequence(), 5);
		assert_eq!(req.priority(), 7);

		let mut group = req.accept(None).unwrap();
		group
			.write_frame(Timestamp::ZERO, bytes::Bytes::from_static(b"hi"))
			.unwrap();
		group.finish().unwrap();

		let mut g = pending.await.unwrap();
		assert_eq!(g.sequence, 5);
		assert_eq!(&g.read_frame().await.unwrap().unwrap().payload[..], b"hi");
	}

	#[tokio::test]
	async fn fetch_miss_rejects() {
		let producer = track_producer("test", None);
		let dynamic = producer.dynamic();
		let consumer = producer.consume();

		let pending = consumer.fetch_group(5, None);
		let req = dynamic
			.requested_group()
			.now_or_never()
			.expect("should not block")
			.unwrap();

		req.reject(Error::Cancel);
		assert!(matches!(pending.await, Err(Error::Cancel)));
		let fetch = producer.state.read().fetch.clone();
		assert!(fetch.read().is_empty());
	}

	#[tokio::test]
	async fn fetch_miss_drop_rejects() {
		let producer = track_producer("test", None);
		let dynamic = producer.dynamic();
		let consumer = producer.consume();

		let pending = consumer.fetch_group(5, None);
		let req = dynamic
			.requested_group()
			.now_or_never()
			.expect("should not block")
			.unwrap();

		drop(req);
		assert!(matches!(pending.await, Err(Error::Dropped)));
	}

	#[tokio::test]
	async fn fetch_reject_does_not_poison_retry() {
		let producer = track_producer("test", None);
		let dynamic = producer.dynamic();
		let consumer = producer.consume();

		let pending = consumer.fetch_group(5, None);
		let req = dynamic
			.requested_group()
			.now_or_never()
			.expect("should not block")
			.unwrap();
		req.reject(Error::Cancel);
		assert!(matches!(pending.await, Err(Error::Cancel)));

		let retry = consumer.fetch_group(5, None);
		let req = dynamic
			.requested_group()
			.now_or_never()
			.expect("should not block")
			.unwrap();
		let mut group = req.accept(None).unwrap();
		group
			.write_frame(Timestamp::ZERO, bytes::Bytes::from_static(b"retry"))
			.unwrap();
		group.finish().unwrap();

		let mut group = retry.await.unwrap();
		assert_eq!(&group.read_frame().await.unwrap().unwrap().payload[..], b"retry");
	}

	#[tokio::test]
	async fn fetch_ignores_a_group_that_starts_too_late() {
		let producer = track_producer("test", None);
		let dynamic = producer.dynamic();
		let consumer = producer.consume();

		let mut group = producer.create_group(group::Info { sequence: 0 }).unwrap();
		group.start_at(3).unwrap();
		group
			.write_frame(Timestamp::ZERO, bytes::Bytes::from_static(b"tail"))
			.unwrap();
		group.finish().unwrap();

		let fetch = consumer.fetch_group(0, group::Fetch::default().with_frame_start(3));
		let cached = fetch.now_or_never().expect("covered by the cache").unwrap();
		assert_eq!(cached.index(), 3);

		let mut fetch = std::pin::pin!(consumer.fetch_group(0, None));
		assert!(
			futures::poll!(fetch.as_mut()).is_pending(),
			"must not answer from the tail"
		);

		let request = dynamic.requested_group().await.unwrap();
		assert_eq!((request.sequence(), request.frame_start()), (0, 0));

		let mut whole = request.accept(None).unwrap();
		whole
			.write_frame(Timestamp::ZERO, bytes::Bytes::from_static(b"head"))
			.unwrap();
		whole.finish().unwrap();

		let mut served = fetch.await.unwrap();
		assert_eq!(served.index(), 0);
		assert_eq!(
			served.read_frame().await.unwrap().unwrap().payload,
			bytes::Bytes::from_static(b"head")
		);
	}

	#[tokio::test]
	async fn fetch_widens_or_fails_cleanly() {
		let producer = track_producer("test", None);
		let dynamic = producer.dynamic();
		let consumer = producer.consume();

		let _narrow = consumer.fetch_group(0, group::Fetch::default().with_frame_start(5));
		let mut narrow = std::pin::pin!(_narrow);
		assert!(futures::poll!(narrow.as_mut()).is_pending());

		let _wider = consumer.fetch_group(0, group::Fetch::default().with_frame_start(2));
		let mut wider = std::pin::pin!(_wider);
		assert!(futures::poll!(wider.as_mut()).is_pending());

		let request = dynamic.requested_group().await.unwrap();
		assert_eq!(request.frame_start(), 2, "widened while queued");

		let _widest = consumer.fetch_group(0, group::Fetch::default().with_frame_start(0));
		let mut widest = std::pin::pin!(_widest);
		assert!(futures::poll!(widest.as_mut()).is_pending());
		assert_eq!(request.frame_start(), 2, "the in-flight range is already on the wire");

		let mut group = request.accept(None).unwrap();
		group.start_at(2).unwrap();
		group
			.write_frame(Timestamp::ZERO, bytes::Bytes::from_static(b"from2"))
			.unwrap();
		group.finish().unwrap();

		assert_eq!(narrow.await.unwrap().index(), 5);
		assert_eq!(wider.await.unwrap().index(), 2);
		assert!(matches!(widest.await, Err(Error::NotFound)));
	}

	#[tokio::test]
	async fn fetch_coalesces_concurrent() {
		let producer = track_producer("test", None);
		let dynamic = producer.dynamic();
		let consumer = producer.consume();

		let first = consumer.fetch_group(5, group::Fetch::default().with_priority(1));
		let second = consumer.fetch_group(5, group::Fetch::default().with_priority(7));
		assert!(kio::Pollable::poll(&*first, &kio::Waiter::noop()).is_pending());

		let req = dynamic
			.requested_group()
			.now_or_never()
			.expect("should not block")
			.unwrap();
		assert_eq!(req.sequence(), 5);
		assert_eq!(req.priority(), 7);
		assert!(
			dynamic.poll_requested_group(&kio::Waiter::noop()).is_pending(),
			"the second fetch queued a duplicate request"
		);

		let third = consumer.fetch_group(5, None);

		let mut group = req.accept(None).unwrap();
		group
			.write_frame(Timestamp::ZERO, bytes::Bytes::from_static(b"hi"))
			.unwrap();
		group.finish().unwrap();

		assert_eq!(first.await.unwrap().sequence, 5);
		assert_eq!(second.await.unwrap().sequence, 5);
		assert_eq!(third.await.unwrap().sequence, 5);
	}

	#[tokio::test]
	async fn fetch_coalesced_reject_fails_all() {
		let producer = track_producer("test", None);
		let dynamic = producer.dynamic();
		let consumer = producer.consume();

		let first = consumer.fetch_group(5, None);
		let second = consumer.fetch_group(5, None);
		let req = dynamic
			.requested_group()
			.now_or_never()
			.expect("should not block")
			.unwrap();
		req.reject(Error::Cancel);

		assert!(matches!(first.await, Err(Error::Cancel)));
		assert!(matches!(second.await, Err(Error::Cancel)));

		let retry = consumer.fetch_group(5, None);
		assert!(kio::Pollable::poll(&*retry, &kio::Waiter::noop()).is_pending());
		let req = dynamic
			.requested_group()
			.now_or_never()
			.expect("should not block")
			.unwrap();
		assert_eq!(req.sequence(), 5);
	}

	#[tokio::test]
	async fn fetch_queued_fails_when_handlers_leave() {
		let producer = track_producer("test", None);
		let dynamic = producer.dynamic();
		let consumer = producer.consume();

		let pending = consumer.fetch_group(5, None);
		assert!(kio::Pollable::poll(&*pending, &kio::Waiter::noop()).is_pending());
		drop(dynamic);
		assert!(matches!(pending.await, Err(Error::NotFound)));

		let fetch = producer.state.read().fetch.clone();
		assert!(fetch.read().is_empty());
	}

	#[tokio::test]
	async fn fetch_miss_no_dynamic_not_found() {
		let producer = track_producer("test", None);
		producer.append_group().unwrap();
		let consumer = producer.consume();
		assert!(matches!(consumer.fetch_group(5, None).await, Err(Error::NotFound)));
	}

	#[tokio::test]
	async fn fetch_past_final_not_found() {
		let producer = track_producer("test", None);
		producer.append_group().unwrap();
		producer.finish().unwrap();

		let dynamic = producer.dynamic();
		let consumer = producer.consume();
		assert!(matches!(consumer.fetch_group(5, None).await, Err(Error::NotFound)));

		assert!(dynamic.poll_requested_group(&kio::Waiter::noop()).is_pending());
	}

	fn pooled_producer(capacity: u64) -> (Producer, cache::Pool) {
		let config = cache::Config::default()
			.with_capacity(capacity)
			.with_expiry(cache::DEFAULT_EXPIRY);
		let pool = cache::Pool::new(config);
		let broadcast = broadcast::Info {
			pool: pool.clone(),
			..Default::default()
		};
		let producer = Producer::new(Arc::new(broadcast), "test", None);
		(producer, pool)
	}

	fn finished_group(producer: &mut Producer, size: usize) -> u64 {
		let mut group = producer.append_group().unwrap();
		group
			.write_frame(Timestamp::ZERO, bytes::Bytes::from(vec![0u8; size]))
			.unwrap();
		group.finish().unwrap();
		group.sequence
	}

	#[tokio::test]
	async fn debt_evicts_oldest_group() {
		let (mut producer, pool) = pooled_producer(10_000);

		finished_group(&mut producer, 10_000);
		finished_group(&mut producer, 10_000);
		finished_group(&mut producer, 10_000);

		let consumer = producer.consume();
		assert!(consumer.peek_group(0).is_none(), "oldest group is evicted");
		assert!(consumer.peek_group(2).is_some(), "latest group survives");
		assert!(
			pool.used() <= 2 * (10_000 + cache::ENTRY_OVERHEAD),
			"usage hovers near capacity: {}",
			pool.used()
		);

		let mut subscriber = producer.subscribe(replay());
		assert!(subscriber.assert_group().sequence > 0, "evicted group is not delivered");
	}

	#[tokio::test]
	async fn latest_group_never_evicted() {
		let (mut producer, pool) = pooled_producer(100);
		finished_group(&mut producer, 1000);
		assert!(pool.used() > 100, "the latest may exceed the budget");

		finished_group(&mut producer, 1000);
		finished_group(&mut producer, 1000);

		let consumer = producer.consume();
		assert!(consumer.peek_group(0).is_none());
		let mut group = consumer.peek_group(2).expect("latest survives");
		assert_eq!(group.read_frame().await.unwrap().unwrap().payload.len(), 1000);
	}

	#[tokio::test]
	async fn fetch_refresh_survives_eviction() {
		let (mut producer, _pool) = pooled_producer(10_000);
		let consumer = producer.consume();

		finished_group(&mut producer, 3_000);
		crate::model::clock::advance(Duration::from_secs(1));
		finished_group(&mut producer, 3_000);
		crate::model::clock::advance(Duration::from_secs(1));
		finished_group(&mut producer, 3_000);
		crate::model::clock::advance(Duration::from_millis(500));

		let mut fetched = consumer.fetch_group(0, None).await.unwrap();
		assert_eq!(fetched.read_frame().await.unwrap().unwrap().payload.len(), 3_000);
		crate::model::clock::advance(Duration::from_millis(500));

		finished_group(&mut producer, 3_000);
		crate::model::clock::advance(Duration::from_secs(1));
		finished_group(&mut producer, 3_000);

		assert!(consumer.peek_group(0).is_some(), "refreshed group survives");
		assert!(consumer.peek_group(1).is_none(), "unread group is evicted instead");
	}

	#[tokio::test]
	async fn eviction_aborts_readers() {
		let (mut producer, _pool) = pooled_producer(10_000);
		let mut subscriber = producer.subscribe(None);

		finished_group(&mut producer, 10_000);
		let mut group0 = subscriber.assert_group();

		finished_group(&mut producer, 10_000);
		finished_group(&mut producer, 10_000);

		let read = group0.read_frame().await;
		assert!(matches!(read, Err(Error::Evicted)), "expected Evicted, got {read:?}");
	}

	#[tokio::test]
	async fn small_writes_carry_debt() {
		let unit = 100 * cache::ENTRY_OVERHEAD;
		let (mut producer, pool) = pooled_producer(22 * unit);
		let consumer = producer.consume();

		finished_group(&mut producer, 20 * unit as usize);

		for _ in 0..3 {
			finished_group(&mut producer, unit as usize);
		}
		assert!(consumer.peek_group(0).is_some(), "debt smaller than the victim carries");

		for _ in 0..20 {
			finished_group(&mut producer, unit as usize);
		}
		assert!(
			consumer.peek_group(0).is_none(),
			"accumulated debt evicts the large group"
		);
		assert!(pool.used() <= 24 * unit, "usage hovers near capacity: {}", pool.used());
	}

	#[tokio::test]
	async fn payment_capped_per_write() {
		let (mut producer, pool) = pooled_producer(1 << 40);
		for _ in 0..10 {
			finished_group(&mut producer, 1_000);
		}

		pool.resize(100);
		let before = pool.used();

		finished_group(&mut producer, 1_000);

		let consumer = producer.consume();
		assert!(consumer.peek_group(0).is_none(), "the oldest groups are evicted");
		assert!(consumer.peek_group(1).is_none());
		assert!(consumer.peek_group(2).is_some(), "the backlog drains gradually");
		assert!(pool.used() > before - 4_000, "one write must not dump the backlog");
	}

	#[tokio::test]
	async fn accept_preserves_write_accounting() {
		let config = cache::Config::default()
			.with_capacity(12_000)
			.with_expiry(cache::DEFAULT_EXPIRY);
		let pool = cache::Pool::new(config);
		let broadcast = broadcast::Info {
			pool: pool.clone(),
			..Default::default()
		};
		let request = Request::new(Arc::new(broadcast), "test");
		let dynamic = request.dynamic();
		let consumer = request.consume();

		let pending = consumer.fetch_group(0, None);
		let req = dynamic
			.requested_group()
			.now_or_never()
			.expect("should not block")
			.unwrap();
		let mut backfill = req.accept(None).unwrap();
		pending.await.unwrap();
		backfill
			.write_frame(Timestamp::ZERO, bytes::Bytes::from(vec![0u8; 30_000]))
			.unwrap();

		let producer = request.accept(None);
		producer.append_group().unwrap().finish().unwrap();
		producer.append_group().unwrap().finish().unwrap();

		assert!(
			producer.consume().peek_group(0).is_none(),
			"pre-accept backfill growth is reclaimed after accept"
		);
		assert!(pool.used() <= 13_000, "usage converges: {}", pool.used());
	}

	#[tokio::test]
	async fn recreated_sequence_bounds_eviction_hints() {
		let (producer, _pool) = pooled_producer(1 << 40);
		producer.create_group(5u64.into()).unwrap().finish().unwrap();

		for _ in 0..200 {
			let group = producer.create_group(1u64.into()).unwrap();
			group.abort(Error::Cancel).unwrap();
		}

		let state = producer.state.read();
		assert!(
			state.evict.len() <= 2 * state.lookup.len() + EVICT_SLACK,
			"stale hints are compacted: {} entries for {} slots",
			state.evict.len(),
			state.lookup.len()
		);
	}

	#[tokio::test]
	async fn same_tick_write_outranks_inserted() {
		let unit = 100 * cache::ENTRY_OVERHEAD;
		let (mut producer, _pool) = pooled_producer(10 * unit);

		producer.append_group().unwrap().finish().unwrap();
		finished_group(&mut producer, 3 * unit as usize);
		finished_group(&mut producer, 3 * unit as usize);
		finished_group(&mut producer, 3 * unit as usize);
		finished_group(&mut producer, 3 * unit as usize);

		let consumer = producer.consume();
		assert!(consumer.peek_group(0).is_none(), "insert-only content pays first");
		assert!(consumer.peek_group(1).is_some(), "same-tick written content survives");
	}

	#[tokio::test]
	async fn frame_only_writer_pays() {
		let (producer, pool) = pooled_producer(2_000);
		let mut demoted = producer.append_group().unwrap();
		producer.append_group().unwrap().finish().unwrap();

		demoted
			.write_frame(Timestamp::ZERO, bytes::Bytes::from(vec![0u8; 300_000]))
			.unwrap();

		assert!(
			pool.used() <= 5_000,
			"the frame write settled the debt: {}",
			pool.used()
		);
		assert!(matches!(demoted.finish(), Err(Error::Evicted)));
	}

	#[tokio::test]
	async fn each_track_owns_its_account() {
		let broadcast = Arc::new(broadcast::Info::default());
		let info = Info::default();
		let a = Producer::new(broadcast.clone(), "a", info.clone());
		let b = Producer::new(broadcast, "b", info);

		let a = a.state.read().cache.clone();
		let b = b.state.read().cache.clone();
		assert!(!Arc::ptr_eq(&a, &b), "each track owns its account");
	}

	#[tokio::test]
	async fn a_dynamic_defers_teardown() {
		let (mut producer, pool) = pooled_producer(1 << 40);
		let dynamic = producer.dynamic();
		finished_group(&mut producer, 100);

		drop(producer);
		assert!(pool.used() > 0, "the handler still serves the cache");

		drop(dynamic);
		assert_eq!(pool.used(), 0, "the last handle tears it down");
	}

	#[tokio::test]
	async fn finished_track_frees_its_cache() {
		let (mut producer, pool) = pooled_producer(1 << 40);
		finished_group(&mut producer, 100);
		producer.finish().unwrap();

		let state = producer.state.downgrade();
		drop(producer);

		assert!(state.upgrade().is_none(), "the track state is freed");
		assert_eq!(pool.used(), 0, "so are its cached bytes");
	}

	#[tokio::test]
	async fn teardown_ignores_a_settling_group() {
		let (mut producer, pool) = pooled_producer(1 << 40);
		finished_group(&mut producer, 100);

		let settling = producer.state.downgrade().upgrade().expect("open");
		drop(producer);

		assert_eq!(pool.used(), 0, "the abrupt teardown still released the cache");
		drop(settling);
	}

	#[tokio::test]
	async fn cached_group_outlives_its_track() {
		let (mut producer, pool) = pooled_producer(1 << 40);
		let sequence = finished_group(&mut producer, 100);
		let group = producer.consume().peek_group(sequence).expect("cached");
		producer.finish().unwrap();

		let state = producer.state.downgrade();
		drop(producer);
		assert!(state.upgrade().is_none(), "the track state is freed");
		assert!(pool.used() > 0, "the retained group keeps its own bytes");

		drop(group);
		assert_eq!(pool.used(), 0, "which it releases when dropped");
	}

	#[tokio::test]
	async fn pre_accept_backfill_settles_late_writes() {
		let config = cache::Config::default()
			.with_capacity(2_000)
			.with_expiry(cache::DEFAULT_EXPIRY);
		let pool = cache::Pool::new(config);
		let broadcast = broadcast::Info {
			pool: pool.clone(),
			..Default::default()
		};
		let request = Request::new(Arc::new(broadcast), "test");
		let dynamic = request.dynamic();
		let consumer = request.consume();

		let pending = consumer.fetch_group(0, None);
		let req = dynamic
			.requested_group()
			.now_or_never()
			.expect("should not block")
			.unwrap();
		let mut backfill = req.accept(None).unwrap();
		pending.await.unwrap();

		let producer = request.accept(None);
		producer.append_group().unwrap().finish().unwrap();

		backfill
			.write_frame(Timestamp::ZERO, bytes::Bytes::from(vec![0u8; 300_000]))
			.unwrap();

		assert!(
			pool.used() <= 5_000,
			"the frame write settled the debt: {}",
			pool.used()
		);
	}

	#[tokio::test]
	async fn write_restarts_retention_clock() {
		let (producer, _pool) = pooled_producer(1 << 40);
		let mut straggler = producer.append_group().unwrap();
		producer.append_group().unwrap().finish().unwrap();

		crate::model::clock::advance(cache::DEFAULT_EXPIRY + Duration::from_secs(1));
		straggler
			.write_frame(Timestamp::ZERO, bytes::Bytes::from(vec![0u8; 100]))
			.unwrap();
		producer.append_group().unwrap().finish().unwrap();

		let consumer = producer.consume();
		assert!(consumer.peek_group(0).is_some(), "the write restarted the clock");

		crate::model::clock::advance(cache::DEFAULT_EXPIRY + Duration::from_secs(1));
		producer.append_group().unwrap().finish().unwrap();
		assert!(consumer.peek_group(0).is_none(), "idle content still expires");
	}

	#[tokio::test]
	async fn refreshed_front_does_not_starve_expiry() {
		let (producer, _pool) = pooled_producer(1 << 40);
		let dynamic = producer.dynamic();
		let consumer = producer.consume();

		producer.create_group(10u64.into()).unwrap().finish().unwrap();
		for sequence in 1..=5u64 {
			let pending = consumer.fetch_group(sequence, None);
			let req = dynamic
				.requested_group()
				.now_or_never()
				.expect("should not block")
				.unwrap();
			let mut group = req.accept(None).unwrap();
			group
				.write_frame(Timestamp::ZERO, bytes::Bytes::from(vec![0u8; 100]))
				.unwrap();
			group.finish().unwrap();
			pending.await.unwrap();
		}

		crate::model::clock::advance(cache::DEFAULT_EXPIRY + Duration::from_secs(1));
		for sequence in 1..=4u64 {
			consumer.fetch_group(sequence, None).await.unwrap();
		}

		for _ in 0..3 {
			producer.append_group().unwrap().finish().unwrap();
		}
		assert!(consumer.peek_group(5).is_none(), "expired backfill is reclaimed");
		assert!(consumer.peek_group(1).is_some(), "refreshed backfill survives");
	}

	#[tokio::test]
	async fn recreated_sequence_delivered_once() {
		let (producer, _pool) = pooled_producer(1 << 40);

		producer.create_group(0u64.into()).unwrap().finish().unwrap();
		let aborted = producer.create_group(1u64.into()).unwrap();
		aborted.abort(Error::Cancel).unwrap();
		producer.create_group(2u64.into()).unwrap().finish().unwrap();
		producer.create_group(1u64.into()).unwrap().finish().unwrap();

		let mut subscriber = producer.subscribe(replay());
		assert_eq!(subscriber.assert_group().sequence, 0);
		assert_eq!(subscriber.assert_group().sequence, 2);
		assert_eq!(
			subscriber.assert_group().sequence,
			1,
			"replacement arrives at its own position"
		);
		subscriber.assert_no_group();
	}

	#[tokio::test]
	async fn datagrams_do_not_block_eviction() {
		let (mut producer, pool) = pooled_producer(1_000);
		for _ in 0..10 {
			finished_group(&mut producer, 1_000);
			producer.append_datagram(Timestamp::ZERO, &b"beat"[..]).unwrap();
		}

		let consumer = producer.consume();
		assert!(consumer.peek_group(0).is_none(), "old groups still evict");
		assert!(
			pool.used() < 4 * 1_256,
			"interleaved datagrams must not bypass the budget: {}",
			pool.used()
		);
	}

	#[tokio::test]
	async fn aborted_group_leaves_no_ghost_sample() {
		let (producer, pool) = pooled_producer(1 << 40);
		let group0 = producer.append_group().unwrap();
		producer.append_group().unwrap();

		assert!(pool.average().is_some(), "demoted group is sampled");
		group0.abort(Error::Cancel).unwrap();
		assert_eq!(pool.average(), None, "the abort must remove the sample");
	}

	#[tokio::test]
	async fn empty_groups_repay_overhead() {
		let (producer, pool) = pooled_producer(1_000);
		for _ in 0..100 {
			let group = producer.append_group().unwrap();
			group.finish().unwrap();
		}

		assert!(
			pool.used() <= 3_000,
			"empty-group overhead must stay near the budget: {}",
			pool.used()
		);
	}

	#[tokio::test]
	async fn growth_on_demoted_group_is_billed() {
		let (producer, pool) = pooled_producer(2_000);
		let mut straggler = producer.append_group().unwrap();
		producer.append_group().unwrap().finish().unwrap();

		straggler
			.write_frame(Timestamp::ZERO, bytes::Bytes::from(vec![0u8; 10_000]))
			.unwrap();

		producer.append_group().unwrap().finish().unwrap();

		let consumer = producer.consume();
		assert!(consumer.peek_group(0).is_none(), "the ballooned group is evicted");
		assert!(pool.used() <= 3_000, "growth is reclaimed: {}", pool.used());
	}

	#[tokio::test]
	async fn refilled_sequence_stays_out_of_subscriptions() {
		let (producer, _pool) = pooled_producer(1 << 40);
		let dynamic = producer.dynamic();
		let consumer = producer.consume();

		producer.create_group(0u64.into()).unwrap().finish().unwrap();
		let aborted = producer.create_group(1u64.into()).unwrap();
		aborted.abort(Error::Cancel).unwrap();
		producer.create_group(2u64.into()).unwrap().finish().unwrap();

		let pending = consumer.fetch_group(1, None);
		let req = dynamic
			.requested_group()
			.now_or_never()
			.expect("should not block")
			.unwrap();
		let mut group = req.accept(None).unwrap();
		group
			.write_frame(Timestamp::ZERO, bytes::Bytes::from_static(b"backfill"))
			.unwrap();
		group.finish().unwrap();
		pending.await.unwrap();

		assert!(consumer.peek_group(1).is_some());
		let mut subscriber = producer.subscribe(replay());
		assert_eq!(subscriber.assert_group().sequence, 0);
		assert_eq!(subscriber.assert_group().sequence, 2);
		subscriber.assert_no_group();
	}

	#[tokio::test]
	async fn expired_backfill_behind_refreshed_reclaimed() {
		let (producer, _pool) = pooled_producer(1 << 40);
		let dynamic = producer.dynamic();
		let consumer = producer.consume();

		producer.create_group(5u64.into()).unwrap().finish().unwrap();
		for sequence in [2u64, 3u64] {
			let pending = consumer.fetch_group(sequence, None);
			let req = dynamic
				.requested_group()
				.now_or_never()
				.expect("should not block")
				.unwrap();
			let mut group = req.accept(None).unwrap();
			group
				.write_frame(Timestamp::ZERO, bytes::Bytes::from(vec![0u8; 100]))
				.unwrap();
			group.finish().unwrap();
			pending.await.unwrap();
		}

		crate::model::clock::advance(cache::DEFAULT_EXPIRY / 2 + Duration::from_secs(1));
		consumer.fetch_group(2, None).await.unwrap();
		crate::model::clock::advance(cache::DEFAULT_EXPIRY / 2 + Duration::from_secs(1));
		producer.create_group(6u64.into()).unwrap().finish().unwrap();

		let consumer = producer.consume();
		assert!(consumer.peek_group(2).is_some(), "refreshed backfill survives");
		assert!(consumer.peek_group(3).is_none(), "expired backfill is reclaimed");
	}

	#[tokio::test]
	async fn same_tick_fetch_protects() {
		let (mut producer, _pool) = pooled_producer(10_000);
		let consumer = producer.consume();

		finished_group(&mut producer, 3_000);
		finished_group(&mut producer, 3_000);
		finished_group(&mut producer, 3_000);

		consumer.fetch_group(0, None).await.unwrap();

		finished_group(&mut producer, 3_000);
		finished_group(&mut producer, 3_000);

		assert!(consumer.peek_group(0).is_some(), "same-tick refresh protects");
		assert!(consumer.peek_group(1).is_none(), "the unread group dies instead");
	}

	#[tokio::test]
	async fn refetched_latest_stays_protected() {
		let (producer, _pool) = pooled_producer(10_000);
		let dynamic = producer.dynamic();
		let consumer = producer.consume();

		let straggler = producer.append_group().unwrap();

		let latest = producer.append_group().unwrap();
		latest.abort(Error::Cancel).unwrap();

		let pending = consumer.fetch_group(1, None);
		let req = dynamic
			.requested_group()
			.now_or_never()
			.expect("should not block")
			.unwrap();
		let mut group = req.accept(None).unwrap();
		group
			.write_frame(Timestamp::ZERO, bytes::Bytes::from(vec![0u8; 1000]))
			.unwrap();
		group.finish().unwrap();
		pending.await.unwrap();

		{
			let state = producer.state.read();
			assert!(state.lookup.contains_key(&1), "refetched group is cached");
			assert!(
				state.evict.iter().all(|(sequence, _)| *sequence != 1),
				"the live edge must not be an eviction candidate"
			);
		}
		drop(straggler);
	}

	#[tokio::test]
	async fn eviction_allows_refetch() {
		let (mut producer, _pool) = pooled_producer(10_000);
		let dynamic = producer.dynamic();

		finished_group(&mut producer, 10_000);
		finished_group(&mut producer, 10_000);
		finished_group(&mut producer, 10_000);

		let consumer = producer.consume();
		assert!(consumer.peek_group(0).is_none());
		let pending = consumer.fetch_group(0, None);

		let req = dynamic
			.requested_group()
			.now_or_never()
			.expect("should not block")
			.unwrap();
		assert_eq!(req.sequence(), 0);

		let mut group = req.accept(None).unwrap();
		group
			.write_frame(Timestamp::ZERO, bytes::Bytes::from_static(b"refetched"))
			.unwrap();
		group.finish().unwrap();

		let mut group = pending.await.unwrap();
		assert_eq!(&group.read_frame().await.unwrap().unwrap().payload[..], b"refetched");
	}

	#[test]
	fn an_aborted_group_releases_its_sequence() {
		let producer = track_producer("test", None);
		let consumer = producer.consume();

		let mut group = producer.create_group(group::Info { sequence: 3 }).unwrap();
		group
			.write_frame(Timestamp::ZERO, bytes::Bytes::from_static(b"head"))
			.unwrap();

		assert!(matches!(
			producer.create_group(group::Info { sequence: 3 }),
			Err(Error::Duplicate)
		));
		assert!(consumer.peek_group(3).is_some());

		group.abort(Error::Cancel).unwrap();

		assert!(consumer.peek_group(3).is_none(), "an aborted slot is a cache miss");
		producer
			.create_group(group::Info { sequence: 3 })
			.expect("an aborted slot releases its sequence")
			.finish()
			.unwrap();
	}

	#[tokio::test]
	async fn fetched_backfill_not_subscribed() {
		let (producer, _pool) = pooled_producer(1 << 40);
		let dynamic = producer.dynamic();
		let consumer = producer.consume();

		producer.create_group(5u64.into()).unwrap().finish().unwrap();
		producer.create_group(6u64.into()).unwrap().finish().unwrap();

		let pending = consumer.fetch_group(2, None);
		let req = dynamic
			.requested_group()
			.now_or_never()
			.expect("should not block")
			.unwrap();
		let mut group = req.accept(None).unwrap();
		group
			.write_frame(Timestamp::ZERO, bytes::Bytes::from_static(b"backfill"))
			.unwrap();
		group.finish().unwrap();
		let mut fetched = pending.await.unwrap();
		assert_eq!(&fetched.read_frame().await.unwrap().unwrap().payload[..], b"backfill");
		assert!(consumer.peek_group(2).is_some(), "backfill is cached for later fetches");

		let mut subscriber = producer.subscribe(replay());
		assert_eq!(subscriber.assert_group().sequence, 5);
		assert_eq!(subscriber.assert_group().sequence, 6);
		subscriber.assert_no_group();
	}

	#[tokio::test]
	async fn expired_backfill_reclaimed() {
		let (producer, pool) = pooled_producer(1 << 40);
		let dynamic = producer.dynamic();
		let consumer = producer.consume();

		producer.create_group(5u64.into()).unwrap().finish().unwrap();

		let pending = consumer.fetch_group(2, None);
		let req = dynamic
			.requested_group()
			.now_or_never()
			.expect("should not block")
			.unwrap();
		let mut group = req.accept(None).unwrap();
		group
			.write_frame(Timestamp::ZERO, bytes::Bytes::from(vec![0u8; 1000]))
			.unwrap();
		group.finish().unwrap();
		pending.await.unwrap();
		let used = pool.used();

		crate::model::clock::advance(cache::DEFAULT_EXPIRY + Duration::from_secs(1));
		producer.create_group(6u64.into()).unwrap().finish().unwrap();

		assert!(consumer.peek_group(2).is_none(), "expired backfill is reclaimed");
		assert!(pool.used() < used, "its bytes are released");
	}

	#[tokio::test]
	async fn fetch_aborts_with_track() {
		let producer = track_producer("test", None);
		let dynamic = producer.dynamic();
		let consumer = producer.consume();

		let pending = consumer.fetch_group(3, None);
		assert!(kio::Pollable::poll(&*pending, &kio::Waiter::noop()).is_pending());

		producer.abort(Error::Cancel).unwrap();
		assert!(pending.await.is_err());
		drop(dynamic);
	}
}
