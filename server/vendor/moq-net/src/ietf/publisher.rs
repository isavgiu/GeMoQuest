use crate::runtime::Timers as _;
use crate::{frame, group, origin, track};
use std::{
	collections::HashMap,
	ops::Bound,
	sync::{
		Arc,
		atomic::{AtomicU64, Ordering},
	},
	task::{Poll, ready},
	time::Duration,
};

use web_transport_trait::poll::SendStream as _;

use crate::{
	AsPath, Error, Timescale, Timestamp,
	coding::{Stream, Writer},
	ietf::{self, Control, EndLocation, FetchHeader, FetchType, Filter, GroupOrder, Location, RequestId},
	track::Subscription,
	util::{MaybeBoxedExt, MaybeSendBox},
};

use super::{Message, Version, cluster, error::request, peer};

const MAX_SAFE_AGE_MS: u64 = (1_u64 << 53) - 1;

fn serving_subscription(subscriber_priority: u8) -> Subscription {
	Subscription {
		priority: super::priority::from_wire(subscriber_priority),
		max_age: Duration::from_millis(MAX_SAFE_AGE_MS),
		..Default::default()
	}
}

enum FillStep {
	Batch,
	Partial(frame::Consumer),
	Done,
}

struct Watched {
	route: crate::origin::Route,
	sent: Advert,
	deferred: bool,
	refused: Refused,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Refused {
	#[default]
	No,
	Until(crate::runtime::Instant),
	Never,
}

impl Refused {
	fn offerable(&self, now: crate::runtime::Instant) -> bool {
		match self {
			Self::No => true,
			Self::Until(at) => now >= *at,
			Self::Never => false,
		}
	}

	fn pending(&self) -> bool {
		*self != Self::Never
	}
}

impl Watched {
	fn new(route: crate::origin::Route) -> Self {
		Self {
			route,
			sent: Advert::None,
			deferred: false,
			refused: Refused::No,
		}
	}
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
enum Advert {
	#[default]
	None,
	Plain,
	Cluster(cluster::Advert),
}

impl Advert {
	fn wanted(&self) -> bool {
		!matches!(self, Self::None)
	}

	fn params(&self) -> Option<cluster::Advert> {
		match self {
			Self::Cluster(advert) => Some(advert.clone()),
			_ => None,
		}
	}
}

const ADVERTISE_TIMEOUT: Duration = Duration::from_secs(5);

const RETRY_BASE: Duration = Duration::from_millis(100);

const RETRY_MAX: Duration = Duration::from_secs(5);

fn jitter(delay: Duration) -> Duration {
	use rand::RngExt;
	delay.mul_f64(0.5 + rand::rng().random::<f64>() / 2.0)
}

enum Target<S: crate::transport::poll::Session> {
	Inline(Stream<S, Version>),
	Requests(Option<Stream<S, Version>>),
}

impl<S: crate::transport::poll::Session> Target<S> {
	fn stream(&mut self) -> Option<&mut Stream<S, Version>> {
		match self {
			Self::Inline(stream) | Self::Requests(Some(stream)) => Some(stream),
			Self::Requests(None) => None,
		}
	}

	fn poll_closed(&mut self, cx: &mut std::task::Context<'_>) -> Poll<Result<(), Error>> {
		match self.stream() {
			Some(stream) => stream.reader.poll_closed(cx),
			None => Poll::Pending,
		}
	}
}

struct Namespaces<S: crate::transport::poll::Session> {
	peer: cluster::Peer,
	target: Target<S>,
	watched: HashMap<crate::PathOwned, Watched>,
	requests: HashMap<crate::PathOwned, NamespaceRequest<S>>,
}

impl<S: crate::transport::poll::Session> Namespaces<S> {
	fn new(peer: cluster::Peer, target: Target<S>) -> Self {
		Self {
			peer,
			target,
			watched: HashMap::new(),
			requests: HashMap::new(),
		}
	}
}

enum NamespaceEvent {
	Closed(Result<(), Error>),
	Update(Option<crate::announce::Update>),
	Retry,
}

#[derive(Clone)]
pub(super) struct Publisher<S: crate::transport::poll::Session> {
	runtime: crate::time::Clock,
	session: S,
	origin: origin::Consumer,
	control: Control,
	self_origin: crate::Hop,
	peer_hop: Option<crate::Hop>,
	peer_setup: peer::PeerSetup,
	joins: kio::Shared<HashMap<RequestId, Option<Joined>>>,
	version: Version,
}

#[derive(Clone)]
enum Joined {
	Unsupported,
	Empty,
	Group {
		end: Location,
		cache: track::Consumer,
		timescale: Option<Timescale>,
	},
}

struct Join {
	joins: kio::Shared<HashMap<RequestId, Option<Joined>>>,
	request_id: RequestId,
}

impl Drop for Join {
	fn drop(&mut self) {
		self.joins.lock().remove(&self.request_id);
	}
}

impl<S> Publisher<S>
where
	S: crate::transport::poll::Boxable,
{
	pub fn new(
		runtime: crate::time::Clock,
		session: S,
		origin: origin::Consumer,
		control: Control,
		peer_hop: Option<crate::Hop>,
		peer_setup: peer::PeerSetup,
		version: Version,
	) -> Self {
		Self {
			runtime,
			session,
			self_origin: origin.hop(),
			origin,
			control,
			peer_hop,
			peer_setup,
			joins: Default::default(),
			version,
		}
	}

	async fn peer(&self) -> cluster::Peer {
		match cluster::supported(self.version) {
			true => self.peer_setup.get().await.cluster,
			false => cluster::Peer::default(),
		}
	}

	async fn requires_solicitation(&self) -> bool {
		self.peer_setup.get().await.solicit.unwrap_or(false)
	}

	async fn serving_origin(&self) -> origin::Consumer {
		self.excluding(&self.peer().await)
	}

	fn excluding(&self, peer: &cluster::Peer) -> origin::Consumer {
		self.origin.clone().excluding(self.exclude(peer))
	}

	fn exclude(&self, peer: &cluster::Peer) -> crate::Hop {
		peer.identity().or(self.peer_hop).unwrap_or(crate::Hop::UNKNOWN)
	}

	fn select(&self, route: &crate::origin::Route, peer: &cluster::Peer) -> Advert {
		if self.self_origin != crate::Hop::UNKNOWN && route.hops.contains(&self.self_origin) {
			return Advert::None;
		}

		if !peer.negotiated() {
			return Advert::Plain;
		}

		let cost = route.cost.clamped().warm;
		match cluster::Advert::forward(&route.hops, cost, self.self_origin) {
			Ok(advert) => Advert::Cluster(advert),
			Err(_) => Advert::None,
		}
	}

	pub fn handle_stream(
		&self,
		id: u64,
		mut data: bytes::Bytes,
		stream: Stream<S, Version>,
	) -> Result<MaybeSendBox<'static, ()>, Error> {
		let this = self.clone();
		let task = match id {
			ietf::Subscribe::ID => {
				let msg = ietf::Subscribe::decode_msg(&mut data, this.version)?;
				if !data.is_empty() {
					return Err(Error::WrongSize);
				}
				tracing::debug!(message = ?msg, "received subscribe");
				let task = this.run_subscribe_stream(stream, msg);
				async move {
					if let Err(err) = task.await {
						tracing::debug!(%err, "subscribe stream error");
					}
				}
				.maybe_boxed()
			}
			ietf::Fetch::ID => {
				let msg = ietf::Fetch::decode_msg(&mut data, this.version)?;
				if !data.is_empty() {
					return Err(Error::WrongSize);
				}
				tracing::debug!(message = ?msg, "received fetch");
				async move {
					if let Err(err) = this.run_fetch_stream(stream, msg).await {
						tracing::debug!(%err, "fetch stream error");
					}
				}
				.maybe_boxed()
			}
			ietf::SubscribeNamespace::ID | ietf::SubscribeNamespaceLegacy::ID => {
				let msg = if id == ietf::SubscribeNamespace::ID {
					ietf::SubscribeNamespace::decode_msg(&mut data, this.version)?
				} else {
					let legacy = ietf::SubscribeNamespaceLegacy::decode_msg(&mut data, this.version)?;
					ietf::SubscribeNamespace {
						request_id: legacy.request_id,
						namespace: legacy.namespace,
						hidden: legacy.hidden,
					}
				};
				if !data.is_empty() {
					return Err(Error::WrongSize);
				}
				tracing::debug!(message = ?msg, "received subscribe_namespace");
				async move {
					if let Err(err) = this.run_subscribe_namespace_stream(stream, msg).await {
						tracing::debug!(%err, "subscribe_namespace stream error");
					}
				}
				.maybe_boxed()
			}
			ietf::TrackStatus::ID => {
				let msg = ietf::TrackStatus::decode_msg(&mut data, this.version)?;
				if !data.is_empty() {
					return Err(Error::WrongSize);
				}
				async move {
					if let Err(err) = this.reject_track_status(stream, msg.request_id).await {
						tracing::debug!(%err, "track status refusal failed");
					}
				}
				.maybe_boxed()
			}
			_ => {
				tracing::warn!(id, "unexpected bidi stream type for publisher");
				return Err(Error::UnexpectedStream);
			}
		};
		Ok(task)
	}

	fn run_subscribe_stream(
		self,
		mut stream: Stream<S, Version>,
		msg: ietf::Subscribe<'_>,
	) -> impl std::future::Future<Output = Result<(), Error>> {
		let join = (!Filter::is_draft20(self.version)).then(|| self.register_join(msg.request_id));
		async move {
			let _join = join;
			let request_id = msg.request_id;
			let track_name = msg.track_name.clone();
			let absolute = self.origin.absolute(&msg.track_namespace).to_owned();

			tracing::info!(id = %request_id, broadcast = %absolute, track = %track_name, "subscribe started");

			let broadcast = match self
				.serving_origin()
				.await
				.request_broadcast(&msg.track_namespace)
				.await
			{
				Ok(broadcast) => broadcast,
				Err(err) => {
					return self.reject_subscribe(stream, request_id, &err, &err.to_string()).await;
				}
			};

			let track = match broadcast.track(&msg.track_name) {
				Ok(track) => track,
				Err(err) => {
					return self.reject_subscribe(stream, request_id, &err, &err.to_string()).await;
				}
			};

			let mut subscription = serving_subscription(msg.subscriber_priority);
			let priority = subscription.priority;

			let (cache, mut track) = {
				match track.subscribe(subscription.clone()).await {
					Ok(subscribed) => (track, subscribed),
					Err(err) => {
						return self.reject_subscribe(stream, request_id, &err, &err.to_string()).await;
					}
				}
			};

			let edge = live_edge(&cache);
			let range = subscribe_range(&msg, edge, self.version);
			subscription.start = range.start.map(|start| track::Position {
				group: start.group,
				frame: start.object,
			});
			subscription.end = range.end.and_then(|end| match end.object {
				Some(object) => track::Position::after(end.group, object),
				None => track::Position::after_group(end.group),
			});
			let _ = track.update(subscription);
			let timescale = msg.properties_wanted.then(|| track.info().timescale);

			if let Some(join) = &_join {
				let joined = match (msg.filter, edge.largest) {
					(Filter::NextObject, Some(largest)) => Joined::Group {
						end: Location {
							group: largest.group,
							object: largest.object + 1,
						},
						cache: cache.clone(),
						timescale,
					},
					(Filter::NextObject, None) => Joined::Empty,
					_ => Joined::Unsupported,
				};
				join.joins.lock().insert(request_id, Some(joined));
			}

			let fill = msg
				.fill
				.filter(|_| Filter::is_draft20(self.version))
				.map(|fill| (fill_range(fill, msg.filter, edge.largest), cache, timescale));

			stream.writer.encode(&ietf::SubscribeOk::ID).await?;
			stream
				.writer
				.encode(&ietf::SubscribeOk {
					request_id: match self.version {
						Version::Draft14 | Version::Draft15 | Version::Draft16 => Some(request_id),
						_ => None,
					},
					track_alias: request_id.0,
					largest: edge.largest,
					properties: match msg.properties_wanted {
						true => ietf::Properties {
							timescale: Some(track.info().timescale),
							priority: Some(super::priority::to_wire(track.info().priority)),
							group_order: Some(GroupOrder::Descending),
						},
						false => ietf::Properties::default(),
					},
				})
				.await?;

			let mut track_serve =
				TrackServe::new(self.session.clone(), track, request_id, self.version, range, timescale);
			let served = {
				let serve = async {
					match fill {
						Some((fill, cache, timescale)) => {
							let fill = self.run_fill(request_id, priority, fill, cache, timescale);
							let track = kio::wait(|waiter| track_serve.poll(waiter));
							let (res, filled) = futures::join!(track, fill);
							(res, filled)
						}
						None => (kio::wait(|waiter| track_serve.poll(waiter)).await, false),
					}
				};
				let mut serve = std::pin::pin!(serve);
				let mut closed_session = self.session.clone();
				kio::wait(|waiter| {
					if let Poll::Ready(served) = waiter.poll_future(serve.as_mut()) {
						return Poll::Ready(Some(served));
					}
					let mut cx = std::task::Context::from_waker(waiter.waker());
					if stream.reader.poll_closed(&mut cx).is_ready() || closed_session.poll_closed(&mut cx).is_ready() {
						return Poll::Ready(None);
					}
					Poll::Pending
				})
				.await
			};

			let completed = served.is_some();
			let (res, filled) = served.unwrap_or((Ok(()), false));
			let mut streams = track_serve.opened() + u64::from(filled);

			if completed
				&& res.is_ok()
				&& let Some(end) = track_serve.end()
			{
				match track_serve.write_end_of_track(end, priority).await {
					Ok(()) => streams += 1,
					Err(err) => tracing::debug!(%err, id = %request_id, "end of track failed"),
				}
			}

			let (status, reason) = match &res {
				Ok(()) => (ietf::PublishDoneStatus::TrackEnded, "track ended"),
				Err(_) => (ietf::PublishDoneStatus::InternalError, "internal error"),
			};
			let _ = stream.writer.encode(&ietf::PublishDone::ID).await;
			let _ = stream
				.writer
				.encode(&ietf::PublishDone {
					request_id: match self.version {
						Version::Draft14 | Version::Draft15 | Version::Draft16 => Some(request_id),
						_ => None,
					},
					status_code: status.code(self.version),
					stream_count: streams,
					reason_phrase: reason.into(),
				})
				.await;

			let _ = stream.writer.close().await;

			res
		}
	}

	async fn reject_subscribe(
		&self,
		mut stream: Stream<S, Version>,
		request_id: RequestId,
		err: &Error,
		reason: &str,
	) -> Result<(), Error> {
		self.write_subscribe_error(&mut stream.writer, request_id, err, reason)
			.await?;

		let _ = stream.writer.close().await;
		Ok(())
	}

	async fn write_subscribe_error(
		&self,
		writer: &mut Writer<S::SendStream, Version>,
		request_id: RequestId,
		err: &Error,
		reason: &str,
	) -> Result<(), Error> {
		let error_code = request::to_code(err, request::Kind::Subscribe, self.version);

		match self.version {
			Version::Draft14 => {
				writer.encode(&ietf::SubscribeError::ID).await?;
				writer
					.encode(&ietf::SubscribeError {
						request_id,
						error_code,
						reason_phrase: reason.into(),
					})
					.await?;
			}
			Version::Draft15 | Version::Draft16 => {
				writer.encode(&ietf::RequestError::ID).await?;
				writer
					.encode(&ietf::RequestError {
						request_id: Some(request_id),
						error_code,
						reason_phrase: reason.into(),
						retry_interval: 0,
					})
					.await?;
			}
			_ => {
				writer.encode(&ietf::RequestError::ID).await?;
				writer
					.encode(&ietf::RequestError {
						request_id: None,
						error_code,
						reason_phrase: reason.into(),
						retry_interval: 0,
					})
					.await?;
			}
		}
		Ok(())
	}

	async fn run_fill(
		&self,
		request_id: RequestId,
		priority: u8,
		fill: FillServe,
		track: track::Consumer,
		timescale: Option<Timescale>,
	) -> bool {
		if matches!(fill, FillServe::Empty) {
			return false;
		}

		let mut session = self.session.clone();
		let stream = match session.open_uni().await {
			Ok(stream) => stream,
			Err(err) => {
				tracing::debug!(err = %Error::from_transport(err), fill = %request_id, "fill stream failed to open");
				return false;
			}
		};
		let mut stream = Writer::new(stream, self.version);
		stream.set_priority(priority);

		let res = async {
			stream.encode(&FetchHeader::TYPE).await?;
			stream.encode(&FetchHeader { request_id }).await?;

			let FillServe::Group { sequence, skip, until } = fill else {
				return Err(Error::Unsupported);
			};

			let group = track
				.fetch_group(
					sequence,
					group::Fetch {
						priority,
						..Default::default()
					},
				)
				.await?;
			Self::write_fetch_group(&mut stream, group, sequence, skip, until, timescale, self.version).await
		}
		.await;

		match res {
			Ok(()) => {
				if let Err(err) = stream.close().await {
					tracing::debug!(%err, fill = %request_id, "fill stream close failed");
				} else {
					tracing::debug!(fill = %request_id, "fill complete");
				}
			}
			Err(err) => {
				tracing::debug!(%err, fill = %request_id, "fill failed, resetting its stream");
				stream.abort(&err);
			}
		}
		true
	}

	async fn write_fetch_group(
		stream: &mut Writer<S::SendStream, Version>,
		mut group: group::Consumer,
		sequence: u64,
		skip: u64,
		until: Option<u64>,
		timescale: Option<Timescale>,
		version: Version,
	) -> Result<(), Error> {
		let mut index: u64 = 0;
		let mut first = true;

		let mut buf: frame::Buffer = frame::Buffer::new();
		'serve: loop {
			if until.is_some_and(|until| index >= until) {
				break;
			}

			let step = {
				let mut closed = std::pin::pin!(stream.closed());
				kio::wait(|waiter| {
					if waiter.poll_future(closed.as_mut()).is_ready() {
						return Poll::Ready(Err(Error::Cancel));
					}
					match group.poll_read_frames(waiter, &mut buf) {
						Poll::Pending => match group.poll_next_frame(waiter) {
							Poll::Ready(Ok(Some(frame))) => Poll::Ready(Ok(FillStep::Partial(frame))),
							Poll::Ready(Ok(None)) => Poll::Ready(Ok(FillStep::Done)),
							Poll::Ready(Err(err)) => Poll::Ready(Err(err)),
							Poll::Pending => Poll::Pending,
						},
						Poll::Ready(Ok(0)) => Poll::Ready(Ok(FillStep::Done)),
						Poll::Ready(Ok(_)) => Poll::Ready(Ok(FillStep::Batch)),
						Poll::Ready(Err(err)) => Poll::Ready(Err(err)),
					}
				})
				.await
			};

			match step? {
				FillStep::Batch => {
					for i in 0..buf.filled().len() {
						if until.is_some_and(|until| index >= until) {
							break 'serve;
						}
						let frame = buf.filled()[i].clone();
						if index >= skip {
							Self::write_fetch_object(
								stream,
								sequence,
								index,
								std::mem::take(&mut first),
								frame.timestamp,
								timescale,
								version,
							)
							.await?;
							stream.encode(&(frame.payload.len() as u64)).await?;
							if frame.payload.is_empty() && matches!(version, Version::Draft14 | Version::Draft15) {
								stream.encode(&0u64).await?;
							}
							if !frame.payload.is_empty() {
								let mut payload = frame.payload;
								stream.write_all(&mut payload).await?;
							}
						}
						index += 1;
						group.keep_alive();
					}
				}
				FillStep::Partial(mut frame) => {
					if index < skip {
						loop {
							let chunk = {
								let mut closed = std::pin::pin!(stream.closed());
								kio::wait(|waiter| {
									if waiter.poll_future(closed.as_mut()).is_ready() {
										return Poll::Ready(Err(Error::Cancel));
									}
									frame.poll_read_chunk(waiter)
								})
								.await
							};
							if chunk?.is_none() {
								break;
							}
						}
						index += 1;
						continue;
					}

					Self::write_fetch_object(
						stream,
						sequence,
						index,
						std::mem::take(&mut first),
						frame.timestamp,
						timescale,
						version,
					)
					.await?;
					index += 1;

					stream.encode(&frame.size).await?;
					if frame.size == 0 && matches!(version, Version::Draft14 | Version::Draft15) {
						stream.encode(&0u64).await?;
					}
					loop {
						let chunk = {
							let mut closed = std::pin::pin!(stream.closed());
							kio::wait(|waiter| {
								if waiter.poll_future(closed.as_mut()).is_ready() {
									return Poll::Ready(Err(Error::Cancel));
								}
								frame.poll_read_chunk(waiter)
							})
							.await
						};

						match chunk? {
							Some(mut chunk) => stream.write_all(&mut chunk).await?,
							None => break,
						}
					}
				}
				FillStep::Done => break,
			}
		}

		if until.is_some_and(|until| index < until) {
			return Err(Error::NotFound);
		}

		Ok(())
	}

	async fn write_fetch_object(
		stream: &mut Writer<S::SendStream, Version>,
		sequence: u64,
		object: u64,
		first: bool,
		timestamp: Timestamp,
		timescale: Option<Timescale>,
		version: Version,
	) -> Result<(), Error> {
		let properties = match timescale {
			Some(timescale) => {
				let mut properties = bytes::BytesMut::new();
				ietf::encode_object_time(&mut properties, timestamp, timescale, version)?;
				Some(properties.to_vec())
			}
			None => None,
		};

		if version == Version::Draft14 {
			stream.encode(&sequence).await?;
			stream.encode(&0u64).await?;
			stream.encode(&object).await?;
			stream.encode(&0u8).await?;
			stream.encode(&properties.unwrap_or_default()).await?;
			return Ok(());
		}

		let header = match first {
			true => ietf::FetchObject::Object {
				subgroup: ietf::FetchSubgroup::Zero,
				group: Some(sequence),
				object: Some(object),
				priority: Some(0),
				properties,
			},
			false => ietf::FetchObject::Object {
				subgroup: ietf::FetchSubgroup::Zero,
				group: None,
				object: None,
				priority: None,
				properties,
			},
		};

		stream.encode(&header).await?;

		Ok(())
	}

	fn register_join(&self, request_id: RequestId) -> Join {
		self.joins.lock().insert(request_id, None);
		Join {
			joins: self.joins.clone(),
			request_id,
		}
	}

	async fn run_fetch_stream(mut self, mut stream: Stream<S, Version>, msg: ietf::Fetch<'_>) -> Result<(), Error> {
		if Filter::is_draft20(self.version) {
			return self
				.reject_fetch(
					stream,
					msg.request_id,
					&Error::Unsupported,
					"joining FETCH removed in draft-20",
				)
				.await;
		}

		let subscribe_id = match msg.fetch_type {
			FetchType::Standalone { .. } => {
				return self
					.reject_fetch(stream, msg.request_id, &Error::Unsupported, "not supported")
					.await;
			}
			FetchType::RelativeJoining {
				subscriber_request_id,
				group_offset,
			} => {
				if group_offset != 0 {
					return self
						.reject_fetch(stream, msg.request_id, &Error::Unsupported, "not supported")
						.await;
				}
				subscriber_request_id
			}
			FetchType::AbsoluteJoining { .. } => {
				return self
					.reject_fetch(stream, msg.request_id, &Error::Unsupported, "not supported")
					.await;
			}
		};

		let joined = {
			let mut pending = false;
			let mut deadline = crate::runtime::Deadline::after(&self.runtime, Duration::from_secs(10));
			kio::wait(|waiter| {
				let mut cx = std::task::Context::from_waker(waiter.waker());
				if stream.reader.poll_closed(&mut cx).is_ready() {
					return Poll::Ready(Err(Error::Cancel));
				}
				let joins = self.joins.poll(waiter, |joins| match joins.get(&subscribe_id) {
					Some(Some(_)) => Poll::Ready(()),
					Some(None) => {
						pending = true;
						Poll::Pending
					}
					None if pending => Poll::Ready(()),
					None => Poll::Pending,
				});
				if let Poll::Ready(joins) = joins {
					return Poll::Ready(Ok(joins.get(&subscribe_id).cloned().flatten()));
				}
				if deadline.poll(waiter).is_ready() {
					return Poll::Ready(if pending { Err(Error::Timeout) } else { Ok(None) });
				}
				Poll::Pending
			})
			.await
		};
		let joined = match joined {
			Err(Error::Timeout) => {
				return self
					.reject_fetch(stream, msg.request_id, &Error::Timeout, "subscription not ready")
					.await;
			}
			result => result?,
		};
		let (end, cache, timescale) = match joined {
			None => {
				return self
					.reject_fetch(
						stream,
						msg.request_id,
						&if matches!(
							self.version,
							Version::Draft14
								| Version::Draft15 | Version::Draft16
								| Version::Draft17 | Version::Draft18
								| Version::Draft19
						) {
							Error::InvalidJoiningRequestId
						} else {
							Error::NotFound
						},
						"no such subscription",
					)
					.await;
			}
			Some(Joined::Unsupported) => {
				if matches!(self.version, Version::Draft14 | Version::Draft15 | Version::Draft16) {
					self.session.close(
						crate::SessionError::ProtocolViolation.to_code(),
						"joining FETCH requires Largest Object filter",
					);
					return Err(Error::ProtocolViolation);
				}
				return self
					.reject_fetch(
						stream,
						msg.request_id,
						&Error::Unsupported,
						"joining filter not supported",
					)
					.await;
			}
			Some(Joined::Empty) => {
				return self
					.reject_fetch(
						stream,
						msg.request_id,
						&Error::InvalidRange,
						"no objects at subscription start",
					)
					.await;
			}
			Some(Joined::Group { end, cache, timescale }) => (end, cache, timescale),
		};
		let priority = super::priority::from_wire(msg.subscriber_priority);
		let mut group = match cache
			.fetch_group(
				end.group,
				group::Fetch {
					priority,
					..Default::default()
				},
			)
			.await
		{
			Ok(group) => group,
			Err(err) => {
				return self
					.reject_fetch(stream, msg.request_id, &err, "joining group unavailable")
					.await;
			}
		};

		let mut prefix = Vec::new();
		for _ in 0..end.object {
			match group.read_frame().await {
				Ok(Some(frame)) => prefix.push(frame),
				_ => {
					return self
						.reject_fetch(stream, msg.request_id, &Error::Evicted, "joining prefix unavailable")
						.await;
				}
			}
		}

		stream.writer.encode(&ietf::FetchOk::ID).await?;
		stream
			.writer
			.encode(&ietf::FetchOk {
				request_id: match self.version {
					Version::Draft14 | Version::Draft15 | Version::Draft16 => Some(msg.request_id),
					_ => None,
				},
				group_order: msg.group_order.any_to_descending(),
				end_of_track: false,
				end_location: end,
			})
			.await?;

		let uni = self.session.open_uni().await.map_err(Error::from_transport)?;
		let mut writer = Writer::new(uni, self.version);
		writer.set_priority(priority);
		writer.encode(&FetchHeader::TYPE).await?;
		writer
			.encode(&FetchHeader {
				request_id: msg.request_id,
			})
			.await?;
		for (index, frame) in prefix.into_iter().enumerate() {
			Self::write_fetch_object(
				&mut writer,
				end.group,
				index as u64,
				index == 0,
				frame.timestamp,
				timescale,
				self.version,
			)
			.await?;
			writer.encode(&(frame.payload.len() as u64)).await?;
			if frame.payload.is_empty() && matches!(self.version, Version::Draft14 | Version::Draft15) {
				writer.encode(&0u64).await?;
			}
			if !frame.payload.is_empty() {
				let mut payload = frame.payload;
				writer.write_all(&mut payload).await?;
			}
		}
		writer.close().await?;

		let _ = stream.writer.close().await;

		Ok(())
	}

	async fn reject_track_status(&self, mut stream: Stream<S, Version>, request_id: RequestId) -> Result<(), Error> {
		let error_code = request::to_code(&Error::Unsupported, request::Kind::TrackStatus, self.version);
		if self.version == Version::Draft14 {
			stream.writer.encode(&0x0fu64).await?;
			stream
				.writer
				.encode(&ietf::SubscribeError {
					request_id,
					error_code,
					reason_phrase: "TRACK_STATUS is not supported".into(),
				})
				.await?;
		} else {
			stream.writer.encode(&ietf::RequestError::ID).await?;
			stream
				.writer
				.encode(&ietf::RequestError {
					request_id: matches!(self.version, Version::Draft15 | Version::Draft16).then_some(request_id),
					error_code,
					reason_phrase: "TRACK_STATUS is not supported".into(),
					retry_interval: 0,
				})
				.await?;
		}
		let _ = stream.writer.close().await;
		Ok(())
	}

	async fn reject_fetch(
		&self,
		mut stream: Stream<S, Version>,
		request_id: RequestId,
		err: &Error,
		reason: &str,
	) -> Result<(), Error> {
		self.write_fetch_error(&mut stream.writer, request_id, err, reason)
			.await?;

		let _ = stream.writer.close().await;
		Ok(())
	}

	async fn write_fetch_error(
		&self,
		writer: &mut Writer<S::SendStream, Version>,
		request_id: RequestId,
		err: &Error,
		reason: &str,
	) -> Result<(), Error> {
		let error_code = request::to_code(err, request::Kind::Fetch, self.version);

		match self.version {
			Version::Draft14 => {
				writer.encode(&ietf::FetchError::ID).await?;
				writer
					.encode(&ietf::FetchError {
						request_id,
						error_code,
						reason_phrase: reason.into(),
					})
					.await?;
			}
			Version::Draft15 | Version::Draft16 => {
				writer.encode(&ietf::RequestError::ID).await?;
				writer
					.encode(&ietf::RequestError {
						request_id: Some(request_id),
						error_code,
						reason_phrase: reason.into(),
						retry_interval: 0,
					})
					.await?;
			}
			_ => {
				writer.encode(&ietf::RequestError::ID).await?;
				writer
					.encode(&ietf::RequestError {
						request_id: None,
						error_code,
						reason_phrase: reason.into(),
						retry_interval: 0,
					})
					.await?;
			}
		}
		Ok(())
	}

	async fn sync_namespace(
		&self,
		ns: &mut Namespaces<S>,
		suffix: &crate::PathOwned,
		path: &crate::PathOwned,
	) -> Result<(), Error> {
		let Namespaces {
			peer,
			target,
			watched,
			requests,
		} = ns;

		let Some(watch) = watched.get(suffix) else {
			return Ok(());
		};
		let advert = self.select(&watch.route, peer);
		let refused = watch.refused;
		let wanted = advert.wanted();
		let held = watch.sent.wanted();
		let unchanged = advert == watch.sent;

		if unchanged {
			if !wanted && let Some(watch) = watched.get_mut(suffix) {
				watch.deferred = false;
			}
			return Ok(());
		}

		if wanted && !held && !refused.offerable(self.runtime.now()) {
			return Ok(());
		}

		let absolute = self.origin.absolute(path).to_owned();
		let mut refused = watch.refused;
		let sent = match target {
			Target::Requests(_) => {
				match (advert.wanted(), requests.get_mut(suffix)) {
					(false, _) => {
						if held {
							tracing::debug!(broadcast = %absolute, "namespace_done");
						}
						self.withdraw_namespace(target, requests, suffix.clone()).await?;
					}
					(true, Some(_)) => {
						tracing::debug!(broadcast = %absolute, "publish_namespace update");
						refused = self
							.update_namespace(target, requests, path, suffix, &watch.sent, &advert)
							.await?;
					}
					(true, None) => {
						tracing::debug!(broadcast = %absolute, "publish_namespace");
						refused = self
							.advertise_namespace(requests, path, suffix.clone(), advert.params())
							.await?;
					}
				}
				match requests.contains_key(suffix) {
					true => advert,
					false => Advert::None,
				}
			}
			Target::Inline(stream) => {
				match (advert.wanted(), held) {
					(true, _) => {
						tracing::debug!(broadcast = %absolute, "namespace");
						stream.writer.encode(&ietf::Namespace::ID).await?;
						stream
							.writer
							.encode(&ietf::Namespace {
								suffix: suffix.as_path(),
								cluster: advert.params(),
							})
							.await?;
					}
					(false, true) => {
						tracing::debug!(broadcast = %absolute, "namespace_done");
						stream.writer.encode(&ietf::NamespaceDone::ID).await?;
						stream
							.writer
							.encode(&ietf::NamespaceDone {
								suffix: suffix.as_path(),
							})
							.await?;
					}
					(false, false) => {}
				}
				advert
			}
		};

		if let Some(watch) = watched.get_mut(suffix) {
			watch.refused = refused;
			watch.deferred = wanted && !sent.wanted() && refused.pending();
			watch.sent = sent;
		}
		Ok(())
	}

	async fn advertise_namespace(
		&self,
		requests: &mut HashMap<crate::PathOwned, NamespaceRequest<S>>,
		path: &crate::PathOwned,
		suffix: crate::PathOwned,
		cluster: Option<cluster::Advert>,
	) -> Result<Refused, Error> {
		let request_id = self.control.next_request_id(&self.runtime).await?;

		let Some(mut request) = self.open_request().await? else {
			tracing::debug!(broadcast = %self.origin.absolute(path), "no stream for the advertisement");
			return Ok(Refused::No);
		};

		request.writer.encode(&ietf::PublishNamespace::ID).await?;
		request
			.writer
			.encode(&ietf::PublishNamespace {
				request_id,
				track_namespace: path.as_path(),
				cluster,
			})
			.await?;

		let Some((type_id, mut data)) = self.read_response(&mut request).await? else {
			tracing::debug!(broadcast = %self.origin.absolute(path), "no answer to the advertisement");
			return Ok(Refused::No);
		};

		match (self.version, type_id) {
			(Version::Draft14, ietf::PublishNamespaceOk::ID) => {
				let msg = ietf::PublishNamespaceOk::decode_msg(&mut data, self.version)?;
				tracing::debug!(message = ?msg, "publish namespace ok");
			}
			(Version::Draft14, ietf::PublishNamespaceError::ID) => {
				let msg = ietf::PublishNamespaceError::decode_msg(&mut data, self.version)?;
				tracing::warn!(message = ?msg, "publish namespace error");
				return Ok(Refused::No);
			}
			(_, ietf::RequestOk::ID) => {
				let msg = ietf::RequestOk::decode_msg(&mut data, self.version)?;
				tracing::debug!(message = ?msg, "publish namespace ok");
			}
			(_, ietf::RequestError::ID) => {
				let msg = ietf::RequestError::decode_msg(&mut data, self.version)?;
				tracing::warn!(message = ?msg, "publish namespace error");
				return Ok(self.refusal(msg.retry_interval));
			}
			_ => return Err(Error::UnexpectedMessage),
		}

		requests.insert(
			suffix,
			NamespaceRequest {
				path: path.clone(),
				request_id,
				stream: request,
			},
		);
		Ok(Refused::No)
	}

	async fn update_namespace(
		&self,
		target: &mut Target<S>,
		requests: &mut HashMap<crate::PathOwned, NamespaceRequest<S>>,
		path: &crate::PathOwned,
		suffix: &crate::PathOwned,
		held: &Advert,
		advert: &Advert,
	) -> Result<Refused, Error> {
		let (Some(next), Some(held)) = (advert.params(), held.params()) else {
			return Ok(Refused::No);
		};
		if held.hops.hops().iter().next() != next.hops.hops().iter().next() {
			tracing::debug!(broadcast = %self.origin.absolute(path), "publisher changed; advertising again");
			self.withdraw_namespace(target, requests, suffix.clone()).await?;
			return self
				.advertise_namespace(requests, path, suffix.clone(), Some(next))
				.await;
		}
		let Some(request) = requests.get_mut(suffix) else {
			return Ok(Refused::No);
		};
		let request_id = self.control.next_request_id(&self.runtime).await?;
		let update = ietf::PublishNamespaceUpdate::between(request_id, &held, &next);

		request.stream.writer.encode(&ietf::PublishNamespaceUpdate::ID).await?;
		request.stream.writer.encode(&update).await?;

		let absolute = self.origin.absolute(&request.path).to_owned();
		let Some((type_id, mut data)) = self.read_response(&mut request.stream).await? else {
			tracing::debug!(broadcast = %absolute, "no answer to the update");
			requests.remove(suffix);
			return Ok(Refused::No);
		};

		match type_id {
			ietf::RequestOk::ID => {
				let msg = ietf::RequestOk::decode_msg(&mut data, self.version)?;
				tracing::debug!(message = ?msg, "publish_namespace update ok");
				Ok(Refused::No)
			}
			ietf::RequestError::ID => {
				let msg = ietf::RequestError::decode_msg(&mut data, self.version)?;
				tracing::warn!(message = ?msg, "publish_namespace update error");
				self.withdraw_namespace(target, requests, suffix.clone()).await?;
				Ok(self.refusal(msg.retry_interval))
			}
			_ => Err(Error::UnexpectedMessage),
		}
	}

	fn refusal(&self, retry_interval: u64) -> Refused {
		match (self.version, retry_interval) {
			(Version::Draft14 | Version::Draft15, _) => Refused::No,
			(_, 0) => Refused::Never,
			(_, ms) => Refused::Until(self.runtime.now() + Duration::from_millis(ms)),
		}
	}

	async fn open_request(&self) -> Result<Option<Stream<S, Version>>, Error> {
		let mut session = self.session.clone();
		let mut open = std::pin::pin!(Stream::open(&mut session, self.version));
		let mut timeout = crate::runtime::Deadline::after(&self.runtime, ADVERTISE_TIMEOUT);

		kio::wait(|waiter| {
			if let Poll::Ready(res) = waiter.poll_future(open.as_mut()) {
				return Poll::Ready(res.map(Some));
			}
			if timeout.poll(waiter).is_ready() {
				return Poll::Ready(Ok(None));
			}
			Poll::Pending
		})
		.await
	}

	async fn read_response(&self, request: &mut Stream<S, Version>) -> Result<Option<(u64, bytes::Bytes)>, Error> {
		let mut read = std::pin::pin!(async {
			let type_id: u64 = request.reader.decode().await?;
			let size: u16 = request.reader.decode().await?;
			let data = request.reader.read_exact(size as usize).await?;
			Ok::<_, Error>((type_id, data))
		});
		let mut timeout = crate::runtime::Deadline::after(&self.runtime, ADVERTISE_TIMEOUT);

		kio::wait(|waiter| {
			if let Poll::Ready(res) = waiter.poll_future(read.as_mut()) {
				return Poll::Ready(res.map(Some));
			}
			if timeout.poll(waiter).is_ready() {
				return Poll::Ready(Ok(None));
			}
			Poll::Pending
		})
		.await
	}

	async fn withdraw_namespace(
		&self,
		target: &mut Target<S>,
		requests: &mut HashMap<crate::PathOwned, NamespaceRequest<S>>,
		suffix: crate::PathOwned,
	) -> Result<(), Error> {
		match target {
			Target::Requests(_) => {
				if let Some(mut request) = requests.remove(&suffix) {
					if matches!(self.version, Version::Draft14 | Version::Draft15 | Version::Draft16) {
						let _ = request
							.stream
							.writer
							.encode_message(&ietf::PublishNamespaceDone {
								track_namespace: request.path.as_path(),
								request_id: request.request_id,
							})
							.await;
					}

					let _ = request.stream.writer.close().await;
				}
			}
			Target::Inline(stream) => {
				stream.writer.encode(&ietf::NamespaceDone::ID).await?;
				stream
					.writer
					.encode(&ietf::NamespaceDone {
						suffix: suffix.as_path(),
					})
					.await?;
			}
		}
		Ok(())
	}

	async fn withdraw_requests(
		&self,
		target: &mut Target<S>,
		requests: &mut HashMap<crate::PathOwned, NamespaceRequest<S>>,
	) {
		let suffixes: Vec<crate::PathOwned> = requests.keys().cloned().collect();
		for suffix in suffixes {
			let _ = self.withdraw_namespace(target, requests, suffix).await;
		}
	}

	pub async fn run_publish_namespaces(self) -> Result<(), Error> {
		if self.requires_solicitation().await {
			return Ok(());
		}

		let peer = self.peer().await;

		let origin = self.excluding(&peer);

		let ns = Namespaces::new(peer, Target::Requests(None));
		self.run_namespaces(origin, crate::Path::empty().to_owned(), ns).await
	}

	async fn run_subscribe_namespace_stream(
		self,
		mut stream: Stream<S, Version>,
		msg: ietf::SubscribeNamespace<'_>,
	) -> Result<(), Error> {
		let prefix = msg.namespace.to_owned();

		tracing::debug!(prefix = %self.origin.absolute(&prefix), "subscribe_namespace stream");

		let scope = crate::Pattern::subtree(prefix.as_str())
			.map(|subtree| subtree.rebase(prefix.as_str()))
			.unwrap_or_default();
		let origin = self
			.origin
			.scope(&prefix, &scope)
			.unwrap_or_else(|_| self.origin.empty());

		match self.version {
			Version::Draft14 => {
				stream.writer.encode(&ietf::SubscribeNamespaceOk::ID).await?;
				stream
					.writer
					.encode(&ietf::SubscribeNamespaceOk {
						request_id: msg.request_id,
					})
					.await?;
			}
			Version::Draft15 | Version::Draft16 => {
				stream.writer.encode(&ietf::RequestOk::ID).await?;
				stream
					.writer
					.encode(&ietf::RequestOk {
						request_id: Some(msg.request_id),
					})
					.await?;
			}
			_ => {
				stream.writer.encode(&ietf::RequestOk::ID).await?;
				stream.writer.encode(&ietf::RequestOk { request_id: None }).await?;
			}
		}

		let peer = self.peer().await;
		let origin = origin.excluding(self.exclude(&peer));

		let target = match self.version {
			Version::Draft14 | Version::Draft15 => Target::Requests(Some(stream)),
			_ => Target::Inline(stream),
		};

		let origin = match msg.hidden {
			true => origin.with_hidden(true),
			false => origin,
		};

		let origin = match self.requires_solicitation().await {
			true => origin,
			false if self.origin.includes_hidden() => origin.empty(),
			false => origin.beyond(&self.origin),
		};

		let ns = Namespaces::new(peer, target);
		self.run_namespaces(origin, prefix, ns).await
	}

	async fn run_namespaces(
		&self,
		origin: origin::Consumer,
		prefix: crate::PathOwned,
		mut ns: Namespaces<S>,
	) -> Result<(), Error> {
		let mut announced = origin.announced();

		let mut retry = crate::runtime::Deadline::new(&self.runtime);
		let mut retry_at: Option<crate::runtime::Instant> = None;
		let mut retry_delay = RETRY_BASE;

		let res = loop {
			match ns.watched.values().any(|watch| watch.deferred) {
				true => retry_at = retry_at.or_else(|| Some(self.runtime.now() + jitter(retry_delay))),
				false => {
					retry_at = None;
					retry_delay = RETRY_BASE;
				}
			}
			retry.set(retry_at);

			let event = {
				let Namespaces { target, .. } = &mut ns;
				kio::wait(|waiter| {
					let mut cx = std::task::Context::from_waker(waiter.waker());
					if let Poll::Ready(res) = target.poll_closed(&mut cx) {
						return Poll::Ready(NamespaceEvent::Closed(res));
					}
					if let Poll::Ready(update) = announced.poll_next(waiter) {
						return Poll::Ready(NamespaceEvent::Update(update));
					}
					if retry.poll(waiter).is_ready() {
						return Poll::Ready(NamespaceEvent::Retry);
					}
					Poll::Pending
				})
				.await
			};

			match event {
				NamespaceEvent::Closed(res) => break res,
				NamespaceEvent::Retry => {
					retry_at = None;
					retry_delay = (retry_delay * 2).min(RETRY_MAX);

					let deferred: Vec<crate::PathOwned> = ns
						.watched
						.iter()
						.filter(|(_, watch)| watch.deferred)
						.map(|(suffix, _)| suffix.clone())
						.collect();

					for suffix in deferred {
						let path = prefix.join(&suffix);
						self.sync_namespace(&mut ns, &suffix, &path).await?;
					}
				}
				NamespaceEvent::Update(None) => {
					self.withdraw_requests(&mut ns.target, &mut ns.requests).await;
					let Some(stream) = ns.target.stream() else {
						return Ok(());
					};
					stream.writer.finish()?;
					return stream.writer.closed().await;
				}
				NamespaceEvent::Update(Some(update)) => {
					let suffix = update.prefix;
					let path = prefix.join(&suffix);

					if update.kind.is_active() {
						match ns.watched.get_mut(&suffix) {
							Some(watch) => watch.route = update.route,
							None => {
								ns.watched.insert(suffix.clone(), Watched::new(update.route));
							}
						}
						self.sync_namespace(&mut ns, &suffix, &path).await?;
					} else {
						let held = ns.watched.remove(&suffix).is_some_and(|watch| watch.sent.wanted());
						if held {
							tracing::debug!(route = %self.origin.absolute(&path), "namespace_done");
							self.withdraw_namespace(&mut ns.target, &mut ns.requests, suffix)
								.await?;
						}
					}
				}
			}
		};

		self.withdraw_requests(&mut ns.target, &mut ns.requests).await;

		res
	}
}

struct TrackServe<S: crate::transport::poll::Session> {
	session: S,
	track: track::Subscriber,
	request_id: RequestId,
	version: Version,
	range: ServeRange,
	timescale: Option<Timescale>,
	children: kio::Tasks<GroupServe<S>>,
	draining: bool,
	opened: Arc<AtomicU64>,
	end: Option<u64>,
}

impl<S: crate::transport::poll::Session> TrackServe<S> {
	fn new(
		session: S,
		mut track: track::Subscriber,
		request_id: RequestId,
		version: Version,
		range: ServeRange,
		timescale: Option<Timescale>,
	) -> Self {
		match range.start {
			Some(start) => track.start_at(start.group),
			None => {
				if let Some(latest) = track.latest() {
					track.start_at(latest);
				}
			}
		}
		track.end_at(range.end.map_or(Bound::Unbounded, |end| Bound::Included(end.group)));

		Self {
			session,
			track,
			request_id,
			version,
			range,
			timescale,
			children: kio::Tasks::new(),
			draining: false,
			opened: Default::default(),
			end: None,
		}
	}

	fn opened(&self) -> u64 {
		self.opened.load(Ordering::Relaxed)
	}

	fn end(&self) -> Option<u64> {
		let end = self.end?;
		let reached = self.range.end.is_none_or(|last| last.group.saturating_add(1) >= end);
		reached.then_some(end)
	}

	async fn write_end_of_track(&mut self, end: u64, priority: u8) -> Result<(), Error> {
		let mut stream = std::future::poll_fn(|cx| self.session.poll_open_uni(cx))
			.await
			.map_err(Error::from_transport)?;
		stream.set_priority(priority);

		let mut writer = Writer::new(stream, self.version);
		writer.buffer(&ietf::GroupHeader {
			track_alias: self.request_id.0,
			group_id: end,
			sub_group_id: 0,
			publisher_priority: super::priority::to_wire(self.track.info().priority),
			flags: ietf::GroupFlags::default(),
		})?;
		writer.buffer(&0u64)?;
		writer.buffer(&0u64)?;
		writer.encode(&END_OF_TRACK).await?;
		writer.close().await
	}

	fn poll(&mut self, waiter: &kio::Waiter) -> Poll<Result<(), Error>> {
		if self.draining {
			return self.children.poll(waiter).map(Ok);
		}

		let _ = self.children.poll(waiter);
		loop {
			match self.track.poll_recv_group(waiter) {
				Poll::Ready(Ok(Some(group))) => {
					let sequence = group.sequence;
					tracing::debug!(subscribe = %self.request_id, track = %self.track.name(), sequence, "serving group");

					let slice = GroupSlice {
						skip: match self.range.start {
							Some(start) if start.group == sequence => start.object,
							_ => 0,
						},
						until: match self.range.end {
							Some(end) if end.group == sequence => end.object.map(|object| object.saturating_add(1)),
							_ => None,
						},
					};
					if slice.until.is_some_and(|until| until <= slice.skip) {
						continue;
					}

					let msg = ietf::GroupHeader {
						track_alias: self.request_id.0,
						group_id: sequence,
						sub_group_id: 0,
						publisher_priority: super::priority::to_wire(self.track.info().priority),
						flags: ietf::GroupFlags {
							has_extensions: self.timescale.is_some(),
							first_object: slice.skip == 0,
							..Default::default()
						},
					};

					self.children.push(
						GroupServe::new(
							self.session.clone(),
							msg,
							self.track.subscription().priority,
							group,
							self.timescale,
							self.version,
							slice,
						)
						.counted(self.opened.clone()),
					);
				}
				Poll::Ready(Ok(None)) => {
					self.draining = true;
					if let Poll::Ready(Ok(end)) = self.track.poll_finished(waiter) {
						self.end = Some(end);
					}
					return self.children.poll(waiter).map(Ok);
				}
				Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
				Poll::Pending => break,
			}
		}
		let _ = self.children.poll(waiter);
		Poll::Pending
	}
}

struct GroupServe<S: crate::transport::poll::Session> {
	session: S,
	opened: Arc<AtomicU64>,
	msg: ietf::GroupHeader,
	priority: u8,
	group: group::Consumer,
	timescale: Option<Timescale>,
	version: Version,
	object_delta: u64,
	state: GroupState<S>,
}

#[allow(clippy::large_enum_variant)]
enum GroupState<S: crate::transport::poll::Session> {
	Open,
	Serve {
		writer: Writer<S::SendStream, Version>,
		frame: Option<frame::Consumer>,
		chunk: Option<bytes::Bytes>,
		batch: Box<frame::Buffer>,
		batch_pos: usize,
	},
	Closed {
		writer: Writer<S::SendStream, Version>,
	},
	Done,
}

impl<S: crate::transport::poll::Session> kio::Task for GroupServe<S> {
	fn poll(&mut self, waiter: &kio::Waiter) -> Poll<()> {
		ready!(self.poll_serve(waiter)).map(|()| ()).unwrap_or(());
		Poll::Ready(())
	}
}

impl<S: crate::transport::poll::Session> GroupServe<S> {
	fn new(
		session: S,
		msg: ietf::GroupHeader,
		priority: u8,
		mut group: group::Consumer,
		timescale: Option<Timescale>,
		version: Version,
		slice: GroupSlice,
	) -> Self {
		group.skip_to(slice.skip);
		group.end_at(slice.until.map_or(Bound::Unbounded, Bound::Excluded));
		let object_delta = group.index();
		Self {
			session,
			opened: Default::default(),
			msg,
			priority,
			group,
			timescale,
			version,
			object_delta,
			state: GroupState::Open,
		}
	}

	fn counted(mut self, opened: Arc<AtomicU64>) -> Self {
		self.opened = opened;
		self
	}

	fn poll_serve(&mut self, waiter: &kio::Waiter) -> Poll<Result<(), Error>> {
		let mut cx = std::task::Context::from_waker(waiter.waker());
		loop {
			match &mut self.state {
				GroupState::Open => {
					if self.group.poll_expired(waiter) {
						self.state = GroupState::Done;
						return Poll::Ready(Err(Error::Old));
					}
					let stream = match ready!(self.session.poll_open_uni(&mut cx)) {
						Ok(stream) => stream,
						Err(err) => {
							self.state = GroupState::Done;
							return Poll::Ready(Err(Error::from_transport(err)));
						}
					};
					self.opened.fetch_add(1, Ordering::Relaxed);
					let mut stream = stream;
					stream.set_priority(self.priority);

					let mut writer = Writer::new(stream, self.version);
					if let Err(err) = writer.buffer(&self.msg) {
						self.state = GroupState::Done;
						return Poll::Ready(Err(err));
					}
					self.state = GroupState::Serve {
						writer,
						frame: None,
						chunk: None,
						batch: Box::new(frame::Buffer::new()),
						batch_pos: 0,
					};
				}
				GroupState::Serve {
					writer,
					frame,
					chunk,
					batch,
					batch_pos,
				} => {
					if writer.poll_closed(&mut cx).is_ready() {
						self.state = GroupState::Done;
						return Poll::Ready(Err(Error::Cancel));
					}
					let res = 'serve: {
						loop {
							match writer.poll_flush(&mut cx) {
								Poll::Ready(Ok(())) => {}
								Poll::Ready(Err(err)) => break 'serve Err(err),
								Poll::Pending => {
									if self.group.poll_expired_while_pending(waiter, true) {
										break 'serve Err(Error::Old);
									}
									return Poll::Pending;
								}
							}
							if let Some(pending) = chunk {
								match writer.poll_write(&mut cx, pending) {
									Poll::Ready(Ok(_)) => {
										if !bytes::Buf::has_remaining(pending) {
											*chunk = None;
										}
									}
									Poll::Ready(Err(err)) => break 'serve Err(err),
									Poll::Pending => {
										if self.group.poll_expired_while_pending(waiter, true) {
											break 'serve Err(Error::Old);
										}
										return Poll::Pending;
									}
								}
							} else if let Some(pending) = frame {
								match pending.poll_read_chunk(waiter) {
									Poll::Ready(Ok(Some(next))) => *chunk = Some(next),
									Poll::Ready(Ok(None)) => *frame = None,
									Poll::Ready(Err(err)) => break 'serve Err(err),
									Poll::Pending => return Poll::Pending,
								}
							} else if *batch_pos < batch.len() {
								let batched = &mut batch.filled_mut()[*batch_pos];
								if let Err(err) = buffer_object_info(
									writer,
									std::mem::take(&mut self.object_delta),
									self.msg.flags.has_extensions,
									batched.timestamp,
									batched.payload.len() as u64,
									self.timescale,
									self.version,
								) {
									break 'serve Err(err);
								}
								let payload = std::mem::take(&mut batched.payload);
								if !payload.is_empty() {
									*chunk = Some(payload);
								}
								*batch_pos += 1;
								self.group.keep_alive();
							} else {
								match self.group.poll_read_frames(waiter, batch) {
									Poll::Ready(Ok(count)) if count > 0 => {
										*batch_pos = 0;
										continue;
									}
									Poll::Ready(Ok(_)) => break 'serve Ok(()),
									Poll::Ready(Err(err)) => break 'serve Err(err),
									Poll::Pending => {}
								}

								match self.group.poll_next_frame(waiter) {
									Poll::Ready(Ok(Some(next))) => {
										if let Err(err) = buffer_object(
											writer,
											std::mem::take(&mut self.object_delta),
											self.msg.flags.has_extensions,
											&next,
											self.timescale,
											self.version,
										) {
											break 'serve Err(err);
										}
										if next.size > 0 {
											*frame = Some(next);
										}
									}
									Poll::Ready(Ok(None)) => break 'serve Ok(()),
									Poll::Ready(Err(err)) => break 'serve Err(err),
									Poll::Pending => return Poll::Pending,
								}
							}
						}
					};

					let GroupState::Serve { writer, .. } = std::mem::replace(&mut self.state, GroupState::Done) else {
						unreachable!()
					};
					match res {
						Ok(()) => {
							let mut writer = writer;
							match writer.finish() {
								Ok(()) => self.state = GroupState::Closed { writer },
								Err(err) => return Poll::Ready(Err(err)),
							}
						}
						Err(err) => return Poll::Ready(Err(err)),
					}
				}
				GroupState::Closed { writer } => {
					let res = ready!(writer.poll_close(&mut cx));
					let sequence = self.msg.group_id;
					self.state = GroupState::Done;
					return Poll::Ready(res.map(|()| {
						tracing::debug!(sequence, "finished group");
					}));
				}
				GroupState::Done => return Poll::Ready(Ok(())),
			}
		}
	}
}

const END_OF_TRACK: u64 = 0x4;

fn buffer_object<W: crate::transport::poll::SendStream>(
	writer: &mut Writer<W, Version>,
	delta: u64,
	has_extensions: bool,
	frame: &frame::Consumer,
	timescale: Option<Timescale>,
	version: Version,
) -> Result<(), Error> {
	buffer_object_info(
		writer,
		delta,
		has_extensions,
		frame.timestamp,
		frame.size,
		timescale,
		version,
	)
}

fn buffer_object_info<W: crate::transport::poll::SendStream>(
	writer: &mut Writer<W, Version>,
	delta: u64,
	has_extensions: bool,
	timestamp: Timestamp,
	size: u64,
	timescale: Option<Timescale>,
	version: Version,
) -> Result<(), Error> {
	writer.buffer(&delta)?;

	if let Some(timescale) = timescale.filter(|_| has_extensions) {
		let mut ext = bytes::BytesMut::new();
		ietf::encode_object_time(&mut ext, timestamp, timescale, version)?;
		writer.buffer(&(ext.len() as u64))?;
		writer.buffer_raw(&ext);
	}

	writer.buffer(&size)?;
	if size == 0 {
		writer.buffer(&0u8)?;
	}
	Ok(())
}

struct NamespaceRequest<S: crate::transport::poll::Session> {
	path: crate::PathOwned,
	request_id: RequestId,
	stream: Stream<S, Version>,
}

#[cfg(test)]
mod group_priority_test {
	use super::*;
	use crate::coding::Decode;
	use crate::ietf::priority;
	use crate::lite::test_transport::SinkSession;

	#[tokio::test]
	async fn group_stream_preserves_model_priority() {
		let log = crate::lite::test_transport::Log::default();
		let session = SinkSession::new(log.clone());

		let track = track::Producer::new(std::sync::Arc::new(crate::broadcast::Info::default()), "test", None);
		let mut group = track.create_group(group::Info { sequence: 0 }).unwrap();
		group
			.write_frame(crate::Timestamp::from_millis(0).unwrap(), b"hello".as_slice())
			.unwrap();
		let consumer = group.consume();
		group.finish().unwrap();

		let msg = ietf::GroupHeader {
			track_alias: 0,
			group_id: 0,
			sub_group_id: 0,
			publisher_priority: 0,
			flags: Default::default(),
		};

		let mut serve = GroupServe::new(
			session,
			msg,
			200,
			consumer,
			Some(Timescale::default()),
			Version::Draft14,
			GroupSlice::default(),
		);
		kio::wait(|waiter| serve.poll_serve(waiter)).await.unwrap();

		assert_eq!(
			log.priorities(),
			vec![200],
			"model priority must pass through unchanged"
		);
	}

	#[tokio::test]
	async fn group_header_carries_the_publisher_priority() {
		let log = crate::lite::test_transport::Log::default();
		let session = SinkSession::new(log.clone());

		let info = track::Info::default().with_priority(hang_audio_priority());
		let track = track::Producer::new(std::sync::Arc::new(crate::broadcast::Info::default()), "test", info);
		let subscriber = track.subscribe(None);

		let mut group = track.append_group().unwrap();
		group.write_frame(crate::Timestamp::ZERO, b"hello".as_slice()).unwrap();
		group.finish().unwrap();
		track.finish().unwrap();

		let mut serve = TrackServe::new(
			session,
			subscriber,
			RequestId(0),
			Version::Draft14,
			ServeRange::default(),
			Some(Timescale::default()),
		);
		kio::wait(|waiter| serve.poll(waiter)).await.unwrap();

		let written = log.writes.lock().unwrap().clone();
		let mut buf = bytes::Bytes::from(written);
		let header = ietf::GroupHeader::decode(&mut buf, Version::Draft14).expect("a group header");
		assert_eq!(
			header.publisher_priority,
			priority::to_wire(hang_audio_priority()),
			"the wire is lower-first, so audio must encode below video"
		);
		assert!(
			priority::to_wire(hang_audio_priority()) < priority::to_wire(hang_video_priority()),
			"audio outranks video on the wire"
		);
	}

	fn hang_audio_priority() -> u8 {
		80
	}

	fn hang_video_priority() -> u8 {
		60
	}

	#[tokio::test]
	async fn group_waiting_for_stream_credit_expires() {
		tokio::time::pause();

		let gate = kio::Producer::new(false);
		let session = SinkSession::gated_open_uni(gate.consume());
		let track = track::Producer::new(std::sync::Arc::new(crate::broadcast::Info::default()), "test", None);
		let mut subscriber = track.subscribe(None);
		let mut old = track.append_group().unwrap();
		old.write_frame(crate::Timestamp::ZERO, b"old".as_slice()).unwrap();
		old.finish().unwrap();
		let group = subscriber.recv_group().await.unwrap().expect("old group");

		let mut serve = GroupServe::new(
			session,
			ietf::GroupHeader {
				track_alias: 0,
				group_id: 0,
				sub_group_id: 0,
				publisher_priority: 0,
				flags: Default::default(),
			},
			0,
			group,
			Some(Timescale::default()),
			Version::Draft19,
			GroupSlice::default(),
		);
		let mut serving = std::pin::pin!(kio::wait(|waiter| serve.poll_serve(waiter)));
		assert!(
			futures::poll!(serving.as_mut()).is_pending(),
			"stream credit is exhausted"
		);

		tokio::time::advance(Duration::from_secs(1)).await;
		let mut edge = track.append_group().unwrap();
		edge.write_frame(crate::Timestamp::from_millis(1000).unwrap(), b"edge".as_slice())
			.unwrap();
		edge.finish().unwrap();

		assert!(matches!(serving.await, Err(Error::Old)));
	}

	#[tokio::test]
	async fn blocked_final_transport_chunk_expires_with_the_group() {
		tokio::time::pause();

		let gate = kio::Producer::new(true);
		let session = SinkSession::gated_uni(gate.consume());
		let track = track::Producer::new(std::sync::Arc::new(crate::broadcast::Info::default()), "test", None);
		let mut subscriber = track.subscribe(None);
		let mut old = track.append_group().unwrap();
		let mut frame = old
			.create_frame(frame::Info {
				timestamp: crate::Timestamp::ZERO,
				size: 2,
			})
			.unwrap();
		frame.write(b"a".as_slice()).unwrap();
		let group = subscriber.recv_group().await.unwrap().expect("old group");
		let mut serve = GroupServe::new(
			session,
			ietf::GroupHeader {
				track_alias: 0,
				group_id: 0,
				sub_group_id: 0,
				publisher_priority: 0,
				flags: Default::default(),
			},
			0,
			group,
			Some(Timescale::default()),
			Version::Draft19,
			GroupSlice::default(),
		);
		let mut serving = std::pin::pin!(kio::wait(|waiter| serve.poll_serve(waiter)));
		assert!(futures::poll!(serving.as_mut()).is_pending());

		let Ok(mut open) = gate.write() else {
			panic!("transport gate closed");
		};
		*open = false;
		drop(open);
		frame.write(b"b".as_slice()).unwrap();
		frame.finish().unwrap();
		old.finish().unwrap();
		assert!(
			futures::poll!(serving.as_mut()).is_pending(),
			"the final byte is transport-blocked"
		);

		tokio::time::advance(Duration::from_secs(1)).await;
		let mut edge = track.append_group().unwrap();
		edge.write_frame(crate::Timestamp::from_millis(1000).unwrap(), b"edge".as_slice())
			.unwrap();
		edge.finish().unwrap();

		assert!(matches!(serving.await, Err(Error::Old)));
	}
}

#[cfg(test)]
mod subscribe_cursor_test {
	use super::*;
	use crate::lite::test_transport::{Log, SinkSession};

	#[tokio::test]
	async fn a_subscribe_is_served_from_the_live_edge() {
		let log = Log::default();
		let session = SinkSession::new(log.clone());

		let track = track::Producer::new(std::sync::Arc::new(crate::broadcast::Info::default()), "video", None);
		for sequence in 0..4 {
			let mut group = track.create_group(group::Info { sequence }).unwrap();
			group
				.write_frame(crate::Timestamp::from_millis(0).unwrap(), b"frame".as_slice())
				.unwrap();
			group.finish().unwrap();
		}

		let subscriber = track.subscribe(None);
		track.finish().unwrap();

		let mut serve = TrackServe::new(
			session,
			subscriber,
			RequestId(1),
			Version::Draft14,
			ServeRange::default(),
			Some(Timescale::default()),
		);
		kio::wait(|waiter| serve.poll(waiter)).await.unwrap();

		assert_eq!(log.priorities().len(), 1, "only group 3 should have been served");
	}
}

#[cfg(test)]
mod serve_tests {
	use super::*;
	use crate::coding::Decode;
	use crate::lite::test_transport::{Log, ScriptedSession, SinkSession};
	use crate::model::ProduceTest;

	fn occurrences(log: &Log, needle: &[u8]) -> usize {
		let writes = log.writes.lock().unwrap();
		writes.windows(needle.len()).filter(|window| *window == needle).count()
	}

	fn timestamp() -> crate::Timestamp {
		crate::Timestamp::from_millis(0).unwrap()
	}

	struct Serve {
		publisher: Publisher<ScriptedSession>,
		session: ScriptedSession,
		log: Log,
		track: track::Producer,
		_origin: origin::Producer,
		_broadcast: crate::broadcast::Producer,
	}

	fn serve(version: Version) -> Serve {
		let origin = crate::origin::Config::new(crate::Hop::new(1).unwrap()).produce();
		let broadcast = origin.publish("room", crate::origin::Route::default()).unwrap();
		let track = broadcast.create_track("video", None).unwrap();

		let session = ScriptedSession::per_stream(vec![Vec::new()]);
		let log = session.log.clone();

		let peer_setup = peer::PeerSetup::default();
		peer_setup.set(peer::Peer::default());

		let publisher = Publisher::new(
			crate::time::Clock::tokio(),
			session.clone(),
			origin.consume(),
			Control::new(None, false),
			None,
			peer_setup,
			version,
		);

		Serve {
			publisher,
			session,
			log,
			track,
			_origin: origin,
			_broadcast: broadcast,
		}
	}

	const REQUEST_ID: u64 = 0x2B;

	fn subscribe(filter: Filter, fill: Option<ietf::Fill>) -> ietf::Subscribe<'static> {
		ietf::Subscribe {
			request_id: RequestId(REQUEST_ID),
			track_namespace: crate::Path::new("room"),
			track_name: "video".into(),
			subscriber_priority: 128,
			group_order: GroupOrder::Descending,
			filter,
			fill,
			properties_wanted: true,
		}
	}

	const FETCH_STREAM: &[u8] = &[FetchHeader::TYPE as u8, REQUEST_ID as u8];

	async fn run_live(h: &mut Serve, msg: ietf::Subscribe<'static>) {
		tokio::time::sleep(std::time::Duration::from_millis(1)).await;

		let mut session = h.session.clone();
		let stream = Stream::open(&mut session, h.publisher.version).await.unwrap();
		let mut serve = std::pin::pin!(h.publisher.clone().run_subscribe_stream(stream, msg));

		for _ in 0..200 {
			assert!(
				futures::poll!(serve.as_mut()).is_pending(),
				"subscription ended before the track finished"
			);
		}

		h.track.finish().unwrap();
		serve.await.unwrap();
	}

	#[tokio::test]
	async fn a_missing_broadcast_is_refused_with_the_draft_s_code() {
		for version in [
			Version::Draft14,
			Version::Draft15,
			Version::Draft16,
			Version::Draft17,
			Version::Draft18,
			Version::Draft19,
			Version::Draft20,
		] {
			let error_code = match version {
				Version::Draft14 => 0x4,
				_ => 0x10,
			};

			let h = serve(version);
			let mut session = h.session.clone();
			let stream = Stream::open(&mut session, version).await.unwrap();

			let mut msg = subscribe(Filter::NextObject, None);
			msg.track_namespace = crate::Path::new("absent");

			h.publisher.clone().run_subscribe_stream(stream, msg).await.unwrap();

			let expected = {
				let log = crate::lite::test_transport::Log::default();
				let mut writer =
					crate::coding::Writer::new(crate::lite::test_transport::SinkSend::new(log.clone()), version);

				match version {
					Version::Draft14 => {
						writer.encode(&ietf::SubscribeError::ID).await.unwrap();
						writer
							.encode(&ietf::SubscribeError {
								request_id: RequestId(REQUEST_ID),
								error_code,
								reason_phrase: Error::Unroutable.to_string().into(),
							})
							.await
							.unwrap();
					}
					_ => {
						writer.encode(&ietf::RequestError::ID).await.unwrap();
						writer
							.encode(&ietf::RequestError {
								request_id: match version {
									Version::Draft15 | Version::Draft16 => Some(RequestId(REQUEST_ID)),
									_ => None,
								},
								error_code,
								reason_phrase: Error::Unroutable.to_string().into(),
								retry_interval: 0,
							})
							.await
							.unwrap();
					}
				}

				log.writes.lock().unwrap().clone()
			};

			assert_eq!(
				occurrences(&h.log, &expected),
				1,
				"{version} must refuse a missing broadcast with {error_code:#x}"
			);
		}
	}

	#[tokio::test]
	async fn track_status_is_refused_on_every_draft() {
		for version in [
			Version::Draft14,
			Version::Draft15,
			Version::Draft16,
			Version::Draft17,
			Version::Draft18,
			Version::Draft19,
			Version::Draft20,
			Version::Draft21,
			Version::Draft22,
		] {
			let h = serve(version);
			let stream = Stream::open(&mut h.session.clone(), version).await.unwrap();
			let msg = ietf::TrackStatus {
				request_id: RequestId(REQUEST_ID),
				track_namespace: crate::Path::new("live"),
				track_name: "video".into(),
			};
			let mut body = bytes::BytesMut::new();
			msg.encode_msg(&mut body, version).unwrap();
			let mark = h.log.writes.lock().unwrap().len();
			h.publisher
				.clone()
				.handle_stream(ietf::TrackStatus::ID, body.freeze(), stream)
				.unwrap()
				.await;
			let actual = h.log.writes.lock().unwrap()[mark..].to_vec();
			let expected = {
				let log = crate::lite::test_transport::Log::default();
				let mut writer =
					crate::coding::Writer::new(crate::lite::test_transport::SinkSend::new(log.clone()), version);
				if version == Version::Draft14 {
					writer.encode(&0x0fu64).await.unwrap();
					writer
						.encode(&ietf::SubscribeError {
							request_id: RequestId(REQUEST_ID),
							error_code: 0x3,
							reason_phrase: "TRACK_STATUS is not supported".into(),
						})
						.await
						.unwrap();
				} else {
					writer.encode(&ietf::RequestError::ID).await.unwrap();
					writer
						.encode(&ietf::RequestError {
							request_id: matches!(version, Version::Draft15 | Version::Draft16)
								.then_some(RequestId(REQUEST_ID)),
							error_code: 0x3,
							reason_phrase: "TRACK_STATUS is not supported".into(),
							retry_interval: 0,
						})
						.await
						.unwrap();
				}
				log.writes.lock().unwrap().clone()
			};
			assert_eq!(actual, expected, "{version}: wrong TRACK_STATUS refusal bytes");
			assert!(h.log.resets().is_empty(), "{version}: refusal was reset");
		}
	}

	#[tokio::test]
	async fn canonical_join_serves_the_head_on_a_fetch_stream() {
		let mut h = serve(Version::Draft20);

		let mut group = h.track.create_group(group::Info { sequence: 0 }).unwrap();
		for payload in [b"head-0", b"head-1", b"head-2"] {
			group.write_frame(timestamp(), payload.as_slice()).unwrap();
		}
		group.finish().unwrap();

		run_live(
			&mut h,
			subscribe(
				Filter::NextObject,
				Some(ietf::Fill {
					filter: Some(Filter::Relative(1)),
					range_filters: false,
				}),
			),
		)
		.await;

		assert_eq!(occurrences(&h.log, FETCH_STREAM), 1, "expected one fill fetch stream");
		for payload in [b"head-0", b"head-1", b"head-2"] {
			assert_eq!(
				occurrences(&h.log, payload),
				1,
				"each object exactly once, via the fill"
			);
		}
		assert!(h.log.resets().is_empty(), "a served fill must not reset");
	}

	#[tokio::test]
	async fn relative_one_replays_the_current_group() {
		let mut h = serve(Version::Draft20);

		let mut group = h.track.create_group(group::Info { sequence: 0 }).unwrap();
		for payload in [b"head-0", b"head-1", b"head-2"] {
			group.write_frame(timestamp(), payload.as_slice()).unwrap();
		}
		group.finish().unwrap();

		run_live(&mut h, subscribe(Filter::Relative(1), None)).await;

		assert_eq!(occurrences(&h.log, FETCH_STREAM), 0, "no fill was requested");
		for payload in [b"head-0", b"head-1", b"head-2"] {
			assert_eq!(occurrences(&h.log, payload), 1, "the whole group replays in range");
		}
	}

	#[tokio::test]
	async fn next_object_does_not_replay_the_head() {
		let mut h = serve(Version::Draft20);

		let mut group = h.track.create_group(group::Info { sequence: 0 }).unwrap();
		for payload in [b"head-0", b"head-1", b"head-2"] {
			group.write_frame(timestamp(), payload.as_slice()).unwrap();
		}
		group.finish().unwrap();

		run_live(&mut h, subscribe(Filter::NextObject, None)).await;

		for payload in [b"head-0", b"head-1", b"head-2"] {
			assert_eq!(
				occurrences(&h.log, payload),
				0,
				"the head is outside the requested range"
			);
		}
	}

	#[tokio::test]
	async fn a_multi_group_fill_resets_its_stream() {
		let mut h = serve(Version::Draft20);

		for sequence in 0..2 {
			let mut group = h.track.create_group(group::Info { sequence }).unwrap();
			group.write_frame(timestamp(), b"frame".as_slice()).unwrap();
			group.finish().unwrap();
		}

		run_live(
			&mut h,
			subscribe(
				Filter::NextObject,
				Some(ietf::Fill {
					filter: Some(Filter::Relative(2)),
					range_filters: false,
				}),
			),
		)
		.await;

		assert_eq!(occurrences(&h.log, FETCH_STREAM), 1, "the promised stream still opens");
		assert_eq!(h.log.resets().len(), 1, "and is reset as the failure signal");
	}

	const FETCH_ID: RequestId = RequestId(0x2C);

	const JOINING_DRAFTS: [Version; 6] = [
		Version::Draft14,
		Version::Draft15,
		Version::Draft16,
		Version::Draft17,
		Version::Draft18,
		Version::Draft19,
	];

	fn invalid_joining_request_id(version: Version) -> u64 {
		if version == Version::Draft14 { 0x7 } else { 0x32 }
	}

	fn invalid_range(version: Version) -> u64 {
		if version == Version::Draft14 { 0x5 } else { 0x11 }
	}

	fn does_not_exist(version: Version) -> u64 {
		match version {
			Version::Draft14 => 0x4,
			_ => 0x10,
		}
	}

	async fn settle() {
		tokio::time::sleep(std::time::Duration::from_millis(1)).await;
	}

	fn publish_groups(h: &mut Serve, latest: u64) {
		for sequence in 0..=latest {
			let mut group = h.track.create_group(group::Info { sequence }).unwrap();
			group.write_frame(timestamp(), b"frame".as_slice()).unwrap();
			group.finish().unwrap();
		}
	}

	async fn joining_fetch(h: &Serve, mark: usize) -> Result<Vec<u8>, Error> {
		let version = h.publisher.version;
		let stream = Stream::open(&mut h.session.clone(), version).await.unwrap();
		h.publisher
			.clone()
			.run_fetch_stream(
				stream,
				ietf::Fetch {
					request_id: FETCH_ID,
					subscriber_priority: 128,
					group_order: GroupOrder::Ascending,
					fetch_type: FetchType::RelativeJoining {
						subscriber_request_id: RequestId(REQUEST_ID),
						group_offset: 0,
					},
				},
			)
			.await?;

		Ok(h.log.writes.lock().unwrap()[mark..].to_vec())
	}

	async fn registered(h: &Serve, serving: impl std::future::Future<Output = Result<(), Error>>) {
		tokio::select! {
			_ = h.publisher.joins.wait(|joins| {
				if matches!(joins.get(&RequestId(REQUEST_ID)), Some(Some(_))) { Poll::Ready(()) } else { Poll::Pending }
			}) => {}
			result = serving => panic!("subscription ended before registering: {result:?}"),
		}
	}

	#[tokio::test]
	async fn a_joining_fetch_is_answered_with_fetch_ok() {
		const LATEST: u64 = 5;

		for version in JOINING_DRAFTS {
			let mut h = serve(version);
			publish_groups(&mut h, LATEST - 1);
			let mut group = h.track.create_group(group::Info { sequence: LATEST }).unwrap();
			let payloads: &[&[u8]] = &[b"first-object", b"", b"third-object"];
			for payload in payloads {
				group.write_frame(timestamp(), *payload).unwrap();
			}

			settle().await;

			let stream = Stream::open(&mut h.session.clone(), version).await.unwrap();
			let mut serve = std::pin::pin!(
				h.publisher
					.clone()
					.run_subscribe_stream(stream, subscribe(Filter::NextObject, None))
			);

			registered(&h, serve.as_mut()).await;
			assert_eq!(
				occurrences(&h.log, b"first-object"),
				0,
				"subscription replayed the prefix"
			);
			group.write_frame(timestamp(), b"new-object".as_slice()).unwrap();
			let mark = h.log.writes.lock().unwrap().len();

			let response = joining_fetch(&h, mark).await.unwrap();

			let mut buf = bytes::Bytes::from(response);
			let id = u64::decode(&mut buf, version).unwrap();
			assert_eq!(id, ietf::FetchOk::ID, "{version}: not a FETCH_OK");

			let ok = ietf::FetchOk::decode(&mut buf, version).unwrap();
			assert_eq!(
				ok.request_id,
				match version {
					Version::Draft14 | Version::Draft15 | Version::Draft16 => Some(FETCH_ID),
					_ => None,
				},
				"{version}: wrong request id"
			);
			assert!(!ok.end_of_track, "{version}: the track has not ended");
			if version == Version::Draft14 {
				assert_eq!(ok.group_order, GroupOrder::Ascending);
			}
			assert_eq!(
				ok.end_location,
				Location {
					group: LATEST,
					object: payloads.len() as u64
				},
				"{version}: wrong saved end boundary"
			);

			assert_eq!(u64::decode(&mut buf, version).unwrap(), FetchHeader::TYPE);
			assert_eq!(FetchHeader::decode(&mut buf, version).unwrap().request_id, FETCH_ID);
			for (index, payload) in payloads.iter().enumerate() {
				if version == Version::Draft14 {
					assert_eq!(u64::decode(&mut buf, version).unwrap(), LATEST);
					assert_eq!(u64::decode(&mut buf, version).unwrap(), 0);
					assert_eq!(u64::decode(&mut buf, version).unwrap(), index as u64);
					assert_eq!(u8::decode(&mut buf, version).unwrap(), 0);
				} else {
					assert_eq!(
						u64::decode(&mut buf, version).unwrap(),
						if index == 0 { 0x3c } else { 0x20 }
					);
					if index == 0 {
						assert_eq!(u64::decode(&mut buf, version).unwrap(), LATEST);
						assert_eq!(u64::decode(&mut buf, version).unwrap(), 0);
						assert_eq!(u8::decode(&mut buf, version).unwrap(), 0);
					}
				}
				let _properties = Vec::<u8>::decode(&mut buf, version).unwrap();
				let size = u64::decode(&mut buf, version).unwrap() as usize;
				assert_eq!(size, payload.len());
				if size == 0 && matches!(version, Version::Draft14 | Version::Draft15) {
					assert_eq!(u64::decode(&mut buf, version).unwrap(), 0);
				}
				assert_eq!(buf.split_to(size).as_ref(), *payload);
			}
			assert!(buf.is_empty(), "FETCH delivered objects beyond the saved prefix");
			let mark = h.log.writes.lock().unwrap().len();
			assert!(futures::poll!(serve.as_mut()).is_pending());
			let mut tail = bytes::Bytes::from(h.log.writes.lock().unwrap()[mark..].to_vec());
			assert_eq!(u64::decode(&mut tail, version).unwrap(), payloads.len() as u64);
			assert_eq!(occurrences(&h.log, b"new-object"), 1);
			assert!(h.log.resets().is_empty(), "{version}: an answered fetch must not reset");
		}
	}

	#[tokio::test]
	async fn a_joining_fetch_waits_for_its_dispatched_subscription() {
		let version = Version::Draft17;
		let mut h = serve(version);
		publish_groups(&mut h, 5);
		settle().await;
		let stream = Stream::open(&mut h.session.clone(), version).await.unwrap();
		let mut data = bytes::BytesMut::new();
		subscribe(Filter::NextObject, None)
			.encode_msg(&mut data, version)
			.unwrap();
		let mut serving = h
			.publisher
			.handle_stream(ietf::Subscribe::ID, data.freeze(), stream)
			.unwrap();
		let mut fetching = Box::pin(joining_fetch(&h, 0));
		assert!(
			futures::poll!(fetching.as_mut()).is_pending(),
			"FETCH must wait for the dispatched subscription"
		);
		tokio::select! {
			response = &mut fetching => { response.unwrap(); }
			_ = &mut serving => panic!("subscription ended before FETCH"),
		}
		assert_eq!(occurrences(&h.log, b"frame"), 1, "FETCH delivers the saved prefix");
		assert!(h.log.resets().is_empty());
	}

	#[tokio::test]
	async fn a_joining_fetch_waits_for_a_reordered_subscription() {
		let version = Version::Draft19;
		let mut h = serve(version);
		publish_groups(&mut h, 5);
		settle().await;
		let mut fetching = Box::pin(joining_fetch(&h, 0));
		assert!(
			futures::poll!(fetching.as_mut()).is_pending(),
			"allow SUBSCRIBE to arrive on its stream"
		);
		let stream = Stream::open(&mut h.session.clone(), version).await.unwrap();
		let mut data = bytes::BytesMut::new();
		subscribe(Filter::NextObject, None)
			.encode_msg(&mut data, version)
			.unwrap();
		let mut serving = h
			.publisher
			.handle_stream(ietf::Subscribe::ID, data.freeze(), stream)
			.unwrap();
		tokio::select! {
			response = &mut fetching => { response.unwrap(); }
			_ = &mut serving => panic!("subscription ended before FETCH"),
		}
		assert_eq!(occurrences(&h.log, b"frame"), 1);
		assert!(h.log.resets().is_empty());
	}

	#[tokio::test]
	async fn a_joining_fetch_wakes_when_its_pending_subscription_is_dropped() {
		for version in JOINING_DRAFTS {
			let h = serve(version);
			let stream = Stream::open(&mut h.session.clone(), version).await.unwrap();
			let mut data = bytes::BytesMut::new();
			subscribe(Filter::NextObject, None)
				.encode_msg(&mut data, version)
				.unwrap();
			let serving = h
				.publisher
				.handle_stream(ietf::Subscribe::ID, data.freeze(), stream)
				.unwrap();
			let mut fetching = Box::pin(joining_fetch(&h, 0));
			assert!(futures::poll!(fetching.as_mut()).is_pending());
			drop(serving);
			let mut response = bytes::Bytes::from(fetching.await.unwrap());
			let id = u64::decode(&mut response, version).unwrap();
			if version == Version::Draft14 {
				assert_eq!(id, ietf::FetchError::ID);
				assert_eq!(
					ietf::FetchError::decode(&mut response, version).unwrap().error_code,
					invalid_joining_request_id(version)
				);
			} else {
				assert_eq!(id, ietf::RequestError::ID);
				assert_eq!(
					ietf::RequestError::decode(&mut response, version).unwrap().error_code,
					invalid_joining_request_id(version)
				);
			}
			assert!(response.is_empty());
			assert!(h.publisher.joins.read().is_empty());
		}
	}

	#[tokio::test(start_paused = true)]
	async fn a_joining_fetch_times_out_an_unresolved_subscription() {
		let version = Version::Draft17;
		let h = serve(version);
		let stream = Stream::open(&mut h.session.clone(), version).await.unwrap();
		let _serving = h
			.publisher
			.clone()
			.run_subscribe_stream(stream, subscribe(Filter::NextObject, None));
		let mut response = bytes::Bytes::from(joining_fetch(&h, 0).await.unwrap());
		assert_eq!(u64::decode(&mut response, version).unwrap(), ietf::RequestError::ID);
		assert_eq!(
			ietf::RequestError::decode(&mut response, version).unwrap().error_code,
			0x2
		);
		assert!(response.is_empty());
		assert!(h.log.resets().is_empty());
	}

	#[tokio::test]
	async fn a_joining_fetch_refuses_a_missing_prefix_before_fetch_ok() {
		let version = Version::Draft17;
		let h = serve(version);
		let mut group = h.track.create_group(group::Info { sequence: 5 }).unwrap();
		group.start_at(1).unwrap();
		group.write_frame(timestamp(), b"frame".as_slice()).unwrap();
		group.finish().unwrap();
		settle().await;
		let stream = Stream::open(&mut h.session.clone(), version).await.unwrap();
		let mut serving = Box::pin(
			h.publisher
				.clone()
				.run_subscribe_stream(stream, subscribe(Filter::NextObject, None)),
		);
		registered(&h, serving.as_mut()).await;
		let mark = h.log.writes.lock().unwrap().len();
		let mut response = bytes::Bytes::from(joining_fetch(&h, mark).await.expect("refuse before opening data"));
		assert_eq!(u64::decode(&mut response, version).unwrap(), ietf::RequestError::ID);
		assert_eq!(
			ietf::RequestError::decode(&mut response, version).unwrap().error_code,
			does_not_exist(version)
		);
		assert!(response.is_empty());
		assert!(h.log.resets().is_empty());
	}

	#[tokio::test(start_paused = true)]
	async fn a_joining_fetch_without_its_subscription_is_refused() {
		for version in JOINING_DRAFTS {
			let mut h = serve(version);
			publish_groups(&mut h, 5);
			run_live(&mut h, subscribe(Filter::NextObject, None)).await;
			let mark = h.log.writes.lock().unwrap().len();
			let mut buf = bytes::Bytes::from(joining_fetch(&h, mark).await.unwrap());
			let id = u64::decode(&mut buf, version).unwrap();
			if version == Version::Draft14 {
				assert_eq!(id, ietf::FetchError::ID);
				assert_eq!(
					ietf::FetchError::decode(&mut buf, version).unwrap().error_code,
					invalid_joining_request_id(version)
				);
			} else {
				assert_eq!(id, ietf::RequestError::ID);
				assert_eq!(
					ietf::RequestError::decode(&mut buf, version).unwrap().error_code,
					invalid_joining_request_id(version)
				);
			}
			assert!(buf.is_empty());
			assert!(h.log.resets().is_empty());
		}
	}

	#[tokio::test]
	async fn a_joining_fetch_rejects_unsupported_filters() {
		for version in JOINING_DRAFTS {
			for filter in [Filter::Unfiltered, Filter::Relative(0)] {
				let mut h = serve(version);
				publish_groups(&mut h, 5);
				settle().await;
				let stream = Stream::open(&mut h.session.clone(), version).await.unwrap();
				let mut serving = std::pin::pin!(
					h.publisher
						.clone()
						.run_subscribe_stream(stream, subscribe(filter, None))
				);
				registered(&h, serving.as_mut()).await;
				let mark = h.log.writes.lock().unwrap().len();
				let result = joining_fetch(&h, mark).await;
				if matches!(version, Version::Draft14 | Version::Draft15 | Version::Draft16) {
					assert!(matches!(result, Err(Error::ProtocolViolation)));
					assert_eq!(h.log.closes()[0].0, 0x3);
				} else {
					let mut buf = bytes::Bytes::from(result.unwrap());
					assert_eq!(u64::decode(&mut buf, version).unwrap(), ietf::RequestError::ID);
					assert_eq!(ietf::RequestError::decode(&mut buf, version).unwrap().error_code, 0x3);
				}
			}
		}
	}

	#[tokio::test]
	async fn a_joining_fetch_rejects_an_empty_snapshot() {
		for version in JOINING_DRAFTS {
			let h = serve(version);
			settle().await;
			let stream = Stream::open(&mut h.session.clone(), version).await.unwrap();
			let mut serving = std::pin::pin!(
				h.publisher
					.clone()
					.run_subscribe_stream(stream, subscribe(Filter::NextObject, None))
			);
			registered(&h, serving.as_mut()).await;
			let mark = h.log.writes.lock().unwrap().len();
			let mut buf = bytes::Bytes::from(joining_fetch(&h, mark).await.unwrap());
			let id = u64::decode(&mut buf, version).unwrap();
			if version == Version::Draft14 {
				assert_eq!(id, ietf::FetchError::ID);
				assert_eq!(
					ietf::FetchError::decode(&mut buf, version).unwrap().error_code,
					invalid_range(version)
				);
			} else {
				assert_eq!(id, ietf::RequestError::ID);
				assert_eq!(
					ietf::RequestError::decode(&mut buf, version).unwrap().error_code,
					invalid_range(version)
				);
			}
			assert!(buf.is_empty());
			assert!(h.log.resets().is_empty());
		}
	}

	#[tokio::test]
	async fn a_joining_fetch_is_not_supported_on_draft20() {
		let h = serve(Version::Draft20);
		let mut buf = bytes::Bytes::from(joining_fetch(&h, 0).await.unwrap());
		assert_eq!(u64::decode(&mut buf, Version::Draft20).unwrap(), ietf::RequestError::ID);
		assert_eq!(
			ietf::RequestError::decode(&mut buf, Version::Draft20)
				.unwrap()
				.error_code,
			0x3
		);
		assert!(buf.is_empty());
	}

	#[tokio::test]
	async fn an_empty_track_opens_no_fill_stream() {
		let mut h = serve(Version::Draft20);

		run_live(
			&mut h,
			subscribe(
				Filter::NextObject,
				Some(ietf::Fill {
					filter: Some(Filter::Relative(1)),
					range_filters: false,
				}),
			),
		)
		.await;

		assert_eq!(occurrences(&h.log, FETCH_STREAM), 0);
		assert!(h.log.resets().is_empty());
	}

	async fn subscribe_ok_largest(version: Version) -> Option<Location> {
		let mut h = serve(version);

		let mut group = h.track.create_group(group::Info { sequence: 5 }).unwrap();
		for payload in [b"5-0", b"5-1", b"5-2", b"5-3"] {
			group.write_frame(timestamp(), payload.as_slice()).unwrap();
		}
		group.finish().unwrap();

		run_live(&mut h, subscribe(Filter::Unfiltered, None)).await;

		let writes = h.log.writes.lock().unwrap().clone();
		let mut buf = writes.as_slice();
		assert_eq!(u64::decode(&mut buf, version).unwrap(), ietf::SubscribeOk::ID);
		ietf::SubscribeOk::decode(&mut buf, version).unwrap().largest
	}

	#[tokio::test]
	async fn largest_object_is_the_live_edge_before_draft20() {
		for version in [
			Version::Draft14,
			Version::Draft15,
			Version::Draft16,
			Version::Draft17,
			Version::Draft18,
			Version::Draft19,
		] {
			assert_eq!(
				subscribe_ok_largest(version).await,
				Some(Location { group: 5, object: 3 }),
				"{version:?} advertises the snapshot used by joining FETCH"
			);
		}
	}

	#[tokio::test]
	async fn largest_object_is_the_live_edge_on_draft20() {
		assert_eq!(
			subscribe_ok_largest(Version::Draft20).await,
			Some(Location { group: 5, object: 3 }),
			"a fill sizes its backfill against the true edge"
		);
	}

	#[tokio::test]
	async fn run_group_honors_the_slice() {
		fn header() -> ietf::GroupHeader {
			ietf::GroupHeader {
				track_alias: 0,
				group_id: 0,
				sub_group_id: 0,
				publisher_priority: 0,
				flags: ietf::GroupFlags {
					first_object: false,
					..Default::default()
				},
			}
		}

		async fn serve_slice(slice: GroupSlice) -> Vec<u8> {
			let log = Log::default();
			let session = SinkSession::new(log.clone());
			let track = track::Producer::new(std::sync::Arc::new(crate::broadcast::Info::default()), "test", None);
			let mut group = track.create_group(group::Info { sequence: 0 }).unwrap();
			for payload in [b"aa", b"bb", b"cc", b"dd"] {
				group.write_frame(timestamp(), payload.as_slice()).unwrap();
			}
			let consumer = group.consume();
			group.finish().unwrap();

			let mut serve = GroupServe::new(
				session,
				header(),
				0,
				consumer,
				Some(Timescale::default()),
				Version::Draft20,
				slice,
			);
			kio::wait(|waiter| serve.poll_serve(waiter)).await.unwrap();

			log.writes.lock().unwrap().clone()
		}

		let trimmed = serve_slice(GroupSlice { skip: 2, until: None }).await;
		assert!(
			trimmed.ends_with(&[0x02, 0x02, b'c', b'c', 0x00, 0x02, b'd', b'd']),
			"expected delta 2 then cc, delta 0 then dd, got {trimmed:x?}"
		);

		let capped = serve_slice(GroupSlice {
			skip: 0,
			until: Some(2),
		})
		.await;
		assert!(
			capped.ends_with(&[0x00, 0x02, b'a', b'a', 0x00, 0x02, b'b', b'b']),
			"expected aa then bb only, got {capped:x?}"
		);
		assert_eq!(
			capped.windows(2).filter(|w| *w == b"cc").count(),
			0,
			"the cap excludes cc"
		);
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::lite::test_transport::SinkSession;
	use crate::model::ProduceTest;
	use futures::FutureExt;

	async fn settle() {
		tokio::time::sleep(Duration::from_millis(1)).await;
	}

	fn occurrences(log: &crate::lite::test_transport::Log, needle: &[u8]) -> usize {
		let writes = log.writes.lock().unwrap();
		writes.windows(needle.len()).filter(|window| *window == needle).count()
	}

	fn declared(solicit: Option<bool>) -> peer::PeerSetup {
		let slot = peer::PeerSetup::default();
		slot.set(peer::Peer {
			solicit,
			..Default::default()
		});
		slot
	}

	#[test]
	fn serving_subscription_keeps_retained_backlog() {
		let producer = track::Producer::new(std::sync::Arc::new(crate::broadcast::Info::default()), "video", None);
		for millis in [0, 1000] {
			let mut group = producer.append_group().unwrap();
			group
				.write_frame(crate::Timestamp::from_millis(millis).unwrap(), b"frame".as_slice())
				.unwrap();
			group.finish().unwrap();
		}

		let subscription = serving_subscription(128);
		assert_eq!(subscription.max_age.as_millis(), MAX_SAFE_AGE_MS as u128);
		let mut subscriber = producer.subscribe(subscription);
		for sequence in [0, 1] {
			let group = subscriber
				.recv_group()
				.now_or_never()
				.expect("retained group should be ready")
				.unwrap()
				.expect("track should remain open");
			assert_eq!(group.sequence, sequence);
		}
	}

	fn requires_solicitation() -> peer::PeerSetup {
		declared(Some(true))
	}

	async fn echo_harness(
		assigned: crate::Hop,
	) -> (
		Publisher<SinkSession>,
		origin::Consumer,
		Vec<crate::model::AnnounceProducer>,
	) {
		let other = crate::Hop::new(778).unwrap();
		let origin = crate::origin::Config::new(crate::Hop::new(1).unwrap()).produce();
		let consumer = origin.consume();

		let session = crate::lite::test_transport::SinkSession::new(Default::default());
		let publisher = Publisher::new(
			crate::time::Clock::tokio(),
			session,
			origin.consume(),
			Control::new(None, false),
			Some(assigned),
			peer::PeerSetup::default(),
			Version::Draft16,
		);

		let mut echoed_hops = crate::Hops::new();
		echoed_hops.push(crate::Hop::UNKNOWN).unwrap();
		let echoed = origin
			.announce(
				"from/peer",
				crate::origin::Route::default()
					.with_hops(echoed_hops)
					.with_via(assigned),
			)
			.unwrap();

		let mut local_hops = crate::Hops::new();
		local_hops.push(other).unwrap();
		let local = origin
			.announce("from/us", crate::origin::Route::default().with_hops(local_hops))
			.unwrap();

		(publisher, consumer, vec![echoed, local])
	}

	#[tokio::test(start_paused = true)]
	async fn assigned_peer_hop_filters_echoed_announces() {
		let assigned = crate::Hop::new(777).unwrap();
		let (publisher, consumer, _routes) = echo_harness(assigned).await;

		let peer = cluster::Peer::default();

		let mut announced = consumer.excluding(assigned).announced();
		let local = announced.assert_next_active("from/us");
		announced.assert_next_wait();

		assert_eq!(publisher.select(&local, &peer), Advert::Plain);
	}

	#[tokio::test(start_paused = true)]
	async fn anonymous_chain_is_forwarded_with_zero_and_not_echoed() {
		let assigned = crate::Hop::new(777).unwrap();
		let r1 = crate::Hop::new(9).unwrap();
		let origin = crate::origin::Config::new(crate::Hop::new(1).unwrap()).produce();
		let consumer = origin.consume();
		let publisher = Publisher::new(
			crate::time::Clock::tokio(),
			crate::lite::test_transport::SinkSession::new(Default::default()),
			origin.consume(),
			Control::new(None, false),
			Some(assigned),
			peer::PeerSetup::default(),
			Version::Draft19,
		);

		let mut hops = crate::Hops::new();
		hops.push(crate::Hop::UNKNOWN).unwrap();
		hops.push(r1).unwrap();
		let _echoed = origin
			.announce(
				"from/peer",
				crate::origin::Route::default().with_hops(hops.clone()).with_via(r1),
			)
			.unwrap();

		let peer = cluster::Peer {
			hop: Some(r1),
			cost: None,
		};
		let mut announced = consumer.excluding(publisher.exclude(&peer)).announced();
		announced.assert_next_wait();

		let forwarded = cluster::Advert::forward(&hops, 0, crate::Hop::new(1).unwrap()).unwrap();
		let ids: Vec<_> = forwarded.hops.hops().iter().map(|h| h.id()).collect();
		assert_eq!(ids, vec![0, 9, 1]);
	}

	#[tokio::test(start_paused = true)]
	async fn withheld_peer_hop_falls_back_to_assigned() {
		let assigned = crate::Hop::new(777).unwrap();
		let declared = crate::Hop::new(9).unwrap();
		let (publisher, _consumer, _routes) = echo_harness(assigned).await;

		let withheld = cluster::Peer {
			hop: Some(crate::Hop::UNKNOWN),
			cost: None,
		};
		assert!(withheld.negotiated(), "the extension is on");
		assert_eq!(publisher.exclude(&withheld), assigned, "0 names nobody, so we do");

		let absent = cluster::Peer::default();
		assert_eq!(publisher.exclude(&absent), assigned, "so does declaring nothing");

		let named = cluster::Peer {
			hop: Some(declared),
			cost: None,
		};
		assert_eq!(publisher.exclude(&named), declared, "a declared identity wins");
	}

	#[tokio::test(start_paused = true)]
	async fn a_declared_zero_chain_is_not_advertised_back() {
		let assigned = crate::Hop::new(777).unwrap();
		let origin = crate::origin::Config::new(crate::Hop::new(1).unwrap()).produce();
		let consumer = origin.consume();

		let publisher = Publisher::new(
			crate::time::Clock::tokio(),
			crate::lite::test_transport::SinkSession::new(Default::default()),
			origin.consume(),
			Control::new(None, false),
			Some(assigned),
			peer::PeerSetup::default(),
			Version::Draft16,
		);

		let mut hops = crate::Hops::new();
		hops.push(crate::Hop::UNKNOWN).unwrap();
		let _echoed = origin
			.announce(
				"from/peer",
				crate::origin::Route::default().with_hops(hops).with_via(assigned),
			)
			.unwrap();

		let peer = cluster::Peer {
			hop: Some(crate::Hop::UNKNOWN),
			cost: None,
		};
		let mut announced = consumer.excluding(publisher.exclude(&peer)).announced();
		announced.assert_next_wait();
	}

	#[tokio::test]
	async fn namespace_follows_route_eligibility_changes() {
		let assigned = crate::Hop::new(777).unwrap();
		let clean_publisher = crate::Hop::new(778).unwrap();
		let origin = crate::origin::Config::new(crate::Hop::new(1).unwrap()).produce();

		let gate = kio::Producer::new(true);
		let session = SinkSession::gated_bi(gate.consume());
		let log = session.log.clone();
		let publisher = Publisher::new(
			crate::time::Clock::tokio(),
			session.clone(),
			origin.consume(),
			Control::new(None, false),
			Some(assigned),
			requires_solicitation(),
			Version::Draft16,
		);

		let mut tainted_hops = crate::Hops::new();
		tainted_hops.push(crate::Hop::UNKNOWN).unwrap();
		let _tainted = origin
			.announce(
				"route-flip-cam",
				crate::origin::Route::default()
					.with_hops(tainted_hops)
					.with_via(assigned),
			)
			.unwrap();
		settle().await;

		let stream = Stream::open(&mut session.clone(), Version::Draft16).await.unwrap();
		let msg = ietf::SubscribeNamespace {
			request_id: RequestId(1),
			namespace: crate::Path::new(""),
			hidden: false,
		};
		let mut run = std::pin::pin!(publisher.run_subscribe_namespace_stream(stream, msg));

		assert!(futures::poll!(run.as_mut()).is_pending());
		assert_eq!(occurrences(&log, b"route-flip-cam"), 0);

		let mut clean_hops = crate::Hops::new();
		clean_hops.push(clean_publisher).unwrap();
		let clean = origin
			.announce("route-flip-cam", crate::origin::Route::default().with_hops(clean_hops))
			.unwrap();
		settle().await;
		assert!(futures::poll!(run.as_mut()).is_pending());
		assert_eq!(
			occurrences(&log, b"route-flip-cam"),
			1,
			"NAMESPACE after a clean route joins"
		);

		drop(clean);
		settle().await;
		assert!(futures::poll!(run.as_mut()).is_pending());
		assert_eq!(
			occurrences(&log, b"route-flip-cam"),
			2,
			"NAMESPACE_DONE after the last clean route detaches"
		);
	}

	async fn publish_namespace_error(version: Version, retry_interval: u64) -> Vec<u8> {
		let log = crate::lite::test_transport::Log::default();
		let mut writer = crate::coding::Writer::new(crate::lite::test_transport::SinkSend::new(log.clone()), version);

		writer.encode(&ietf::RequestError::ID).await.unwrap();
		writer
			.encode(&ietf::RequestError {
				request_id: matches!(version, Version::Draft15 | Version::Draft16).then_some(RequestId(1)),
				error_code: 0x20,
				reason_phrase: "no".into(),
				retry_interval,
			})
			.await
			.unwrap();

		log.writes.lock().unwrap().clone()
	}

	#[tokio::test(start_paused = true)]
	async fn a_refusal_that_forbids_retrying_is_not_retried() {
		const VERSION: Version = Version::Draft17;

		let origin = crate::origin::Config::new(crate::Hop::new(1).unwrap()).produce();
		let _cam = origin.announce("lonely-cam", crate::origin::Route::default()).unwrap();
		settle().await;

		let refusal = publish_namespace_error(VERSION, 0).await;
		let session =
			crate::lite::test_transport::ScriptedSession::per_stream(vec![refusal.clone(), refusal.clone(), refusal]);
		let log = session.log.clone();

		let publisher = Publisher::new(
			crate::time::Clock::tokio(),
			session,
			origin.consume(),
			Control::new(None, false),
			None,
			declared(Some(false)),
			VERSION,
		);

		let mut run = std::pin::pin!(publisher.run_publish_namespaces());
		for _ in 0..100 {
			assert!(futures::poll!(run.as_mut()).is_pending());
			if occurrences(&log, b"lonely-cam") > 0 {
				break;
			}
			settle().await;
		}
		assert_eq!(occurrences(&log, b"lonely-cam"), 1, "the advertisement never went out");

		for _ in 0..100 {
			assert!(futures::poll!(run.as_mut()).is_pending());
			tick().await;
		}

		assert_eq!(
			occurrences(&log, b"lonely-cam"),
			1,
			"re-offered a namespace the peer asked not to be offered again"
		);
	}

	async fn publish_namespace_ok(version: Version) -> Vec<u8> {
		let log = crate::lite::test_transport::Log::default();
		let mut writer = crate::coding::Writer::new(crate::lite::test_transport::SinkSend::new(log.clone()), version);

		match version {
			Version::Draft14 => {
				writer.encode(&ietf::PublishNamespaceOk::ID).await.unwrap();
				writer
					.encode(&ietf::PublishNamespaceOk {
						request_id: RequestId(1),
					})
					.await
					.unwrap();
			}
			Version::Draft15 | Version::Draft16 => {
				writer.encode(&ietf::RequestOk::ID).await.unwrap();
				writer
					.encode(&ietf::RequestOk {
						request_id: Some(RequestId(1)),
					})
					.await
					.unwrap();
			}
			_ => {
				writer.encode(&ietf::RequestOk::ID).await.unwrap();
				writer.encode(&ietf::RequestOk { request_id: None }).await.unwrap();
			}
		}

		let writes = log.writes.lock().unwrap();
		writes.clone()
	}

	#[tokio::test]
	async fn v14_subscribe_namespace_is_answered_with_publish_namespace() {
		const VERSION: Version = Version::Draft14;

		let origin = crate::origin::Config::new(crate::Hop::new(1).unwrap()).produce();
		let consumer = origin.consume();

		let early = origin.announce("early-cam", crate::origin::Route::default()).unwrap();
		settle().await;

		let ok = publish_namespace_ok(VERSION).await;
		let session = crate::lite::test_transport::ScriptedSession::per_stream(vec![Vec::new(), ok.clone(), ok]);
		let log = session.log.clone();

		let publisher = Publisher::new(
			crate::time::Clock::tokio(),
			session.clone(),
			consumer,
			Control::new(None, false),
			None,
			requires_solicitation(),
			VERSION,
		);

		let stream = Stream::open(&mut session.clone(), VERSION).await.unwrap();
		let msg = ietf::SubscribeNamespace {
			request_id: RequestId(1),
			namespace: crate::Path::new(""),
			hidden: false,
		};
		let mut run = std::pin::pin!(publisher.run_subscribe_namespace_stream(stream, msg));

		for _ in 0..100 {
			assert!(futures::poll!(run.as_mut()).is_pending());
			if occurrences(&log, b"early-cam") >= 1 {
				break;
			}
			settle().await;
		}
		assert_eq!(
			occurrences(&log, b"early-cam"),
			1,
			"PUBLISH_NAMESPACE after subscribing"
		);

		let _late = origin.announce("late-cam", crate::origin::Route::default()).unwrap();
		for _ in 0..100 {
			assert!(futures::poll!(run.as_mut()).is_pending());
			if occurrences(&log, b"late-cam") >= 1 {
				break;
			}
			settle().await;
		}
		assert_eq!(
			occurrences(&log, b"late-cam"),
			1,
			"PUBLISH_NAMESPACE for a live announce"
		);

		drop(early);
		for _ in 0..100 {
			assert!(futures::poll!(run.as_mut()).is_pending());
			if occurrences(&log, b"early-cam") >= 2 {
				break;
			}
			settle().await;
		}
		assert_eq!(
			occurrences(&log, b"early-cam"),
			2,
			"PUBLISH_NAMESPACE_DONE on unannounce"
		);

		assert_eq!(log.bi_opens(), 3, "no extra stream for the withdrawal");
	}

	#[tokio::test]
	async fn a_peer_that_declared_nothing_is_told_unsolicited() {
		const VERSION: Version = Version::Draft17;

		let origin = crate::origin::Config::new(crate::Hop::new(1).unwrap()).produce();
		let _local = origin.announce("local-cam", crate::origin::Route::default()).unwrap();
		settle().await;

		let session =
			crate::lite::test_transport::ScriptedSession::per_stream(vec![publish_namespace_ok(VERSION).await]);
		let log = session.log.clone();

		let peer_setup = peer::PeerSetup::default();
		peer_setup.set(peer::Peer::default());

		let publisher = Publisher::new(
			crate::time::Clock::tokio(),
			session,
			origin.consume(),
			Control::new(None, false),
			None,
			peer_setup,
			VERSION,
		);

		let mut run = std::pin::pin!(publisher.run_publish_namespaces());
		for _ in 0..100 {
			assert!(futures::poll!(run.as_mut()).is_pending());
			if occurrences(&log, b"local-cam") >= 1 {
				break;
			}
			settle().await;
		}

		assert_eq!(
			occurrences(&log, b"local-cam"),
			1,
			"PUBLISH_NAMESPACE without a SUBSCRIBE_NAMESPACE"
		);
		assert_eq!(log.bi_opens(), 1, "one request stream");
	}

	async fn advertise_both_ways(solicit: Option<bool>) -> (usize, usize) {
		let log = advertise_with_hidden(solicit, "", false).await;
		(occurrences(&log, b"cam"), log.bi_opens())
	}

	async fn advertise_with_hidden(
		solicit: Option<bool>,
		prefix: &str,
		hidden: bool,
	) -> crate::lite::test_transport::Log {
		const VERSION: Version = Version::Draft17;

		let origin = crate::origin::Config::new(crate::Hop::new(1).unwrap()).produce();
		let _cam = origin.announce("cam", crate::origin::Route::default()).unwrap();
		let _stats = origin.announce(".stats/node", crate::origin::Route::default()).unwrap();
		settle().await;

		let session = crate::lite::test_transport::ScriptedSession::per_stream(vec![
			Vec::new(),
			publish_namespace_ok(VERSION).await,
		]);
		let log = session.log.clone();

		let publisher = Publisher::new(
			crate::time::Clock::tokio(),
			session.clone(),
			origin.consume(),
			Control::new(None, false),
			None,
			declared(solicit),
			VERSION,
		);

		let stream = Stream::open(&mut session.clone(), VERSION).await.unwrap();
		let msg = ietf::SubscribeNamespace {
			request_id: RequestId(1),
			namespace: crate::Path::new(prefix),
			hidden,
		};
		let mut solicited = std::pin::pin!(publisher.clone().run_subscribe_namespace_stream(stream, msg));
		let mut unsolicited = std::pin::pin!(publisher.run_publish_namespaces());

		let mut quiet = false;
		for _ in 0..100 {
			assert!(futures::poll!(solicited.as_mut()).is_pending());
			if !quiet {
				quiet = futures::poll!(unsolicited.as_mut()).is_ready();
			}
			settle().await;
		}

		log
	}

	#[tokio::test]
	async fn hidden_namespaces_need_an_opt_in() {
		for (solicit, prefix, hidden, cam, stats) in [
			(Some(false), "", false, 1, 0),
			(Some(false), "", true, 1, 1),
			(Some(false), ".stats", false, 1, 1),
			(Some(true), "", false, 1, 0),
			(Some(true), "", true, 1, 1),
			(Some(true), ".stats", false, 0, 1),
		] {
			let log = advertise_with_hidden(solicit, prefix, hidden).await;
			let case = format!("solicit {solicit:?}, prefix {prefix:?}, hidden {hidden}");
			assert_eq!(occurrences(&log, b"cam"), cam, "{case}");
			assert_eq!(occurrences(&log, b"node"), stats, "{case}");
		}
	}

	#[tokio::test]
	async fn each_namespace_is_advertised_exactly_once() {
		let (unsolicited, streams) = advertise_both_ways(Some(false)).await;
		assert_eq!(unsolicited, 1, "a peer that required nothing is told once");
		assert_eq!(streams, 2, "on its own PUBLISH_NAMESPACE request");

		let (solicited, streams) = advertise_both_ways(Some(true)).await;
		assert_eq!(solicited, 1, "a peer that asked to be told on request is told once");
		assert_eq!(streams, 1, "inline on the SUBSCRIBE_NAMESPACE stream it asked on");
	}

	#[tokio::test(start_paused = true)]
	async fn a_parked_open_still_lets_a_namespace_be_withdrawn() {
		const VERSION: Version = Version::Draft14;

		let origin = crate::origin::Config::new(crate::Hop::new(1).unwrap()).produce();
		let first = origin.announce("first-cam", crate::origin::Route::default()).unwrap();
		settle().await;

		let gate = kio::Producer::new(true);
		let ok = publish_namespace_ok(VERSION).await;
		let session = crate::lite::test_transport::ScriptedSession::gated_open(vec![ok.clone(), ok], gate.consume());
		let log = session.log.clone();

		let publisher = Publisher::new(
			crate::time::Clock::tokio(),
			session,
			origin.consume(),
			Control::new(None, false),
			None,
			declared(Some(false)),
			VERSION,
		);

		let mut run = std::pin::pin!(publisher.run_publish_namespaces());
		for _ in 0..100 {
			assert!(futures::poll!(run.as_mut()).is_pending());
			if occurrences(&log, b"first-cam") > 0 {
				break;
			}
			settle().await;
		}
		assert_eq!(
			occurrences(&log, b"first-cam"),
			1,
			"the first advertisement never went out"
		);

		set_gate(&gate, false);
		let _second = origin.announce("second-cam", crate::origin::Route::default()).unwrap();
		settle().await;

		drop(first);

		for _ in 0..100 {
			assert!(futures::poll!(run.as_mut()).is_pending());
			if occurrences(&log, b"first-cam") >= 2 {
				break;
			}
			tick().await;
		}
		assert_eq!(
			occurrences(&log, b"first-cam"),
			2,
			"PUBLISH_NAMESPACE_DONE never sent: the open wedged the loop"
		);

		set_gate(&gate, true);

		for _ in 0..100 {
			assert!(futures::poll!(run.as_mut()).is_pending());
			if occurrences(&log, b"second-cam") > 0 {
				break;
			}
			tick().await;
		}
		assert_eq!(
			occurrences(&log, b"second-cam"),
			1,
			"never retried once credit returned"
		);
	}

	#[tokio::test(start_paused = true)]
	async fn a_namespace_that_stops_being_advertisable_stops_being_deferred() {
		let assigned = crate::Hop::new(777).unwrap();

		let origin = crate::origin::Config::new(crate::Hop::new(1).unwrap()).produce();

		let mut hops = crate::Hops::new();
		hops.push(crate::Hop::new(1).unwrap()).unwrap();

		let session = crate::lite::test_transport::SinkSession::new(Default::default());
		let publisher = Publisher::new(
			crate::time::Clock::tokio(),
			session,
			origin.consume(),
			Control::new(None, false),
			Some(assigned),
			declared(Some(false)),
			Version::Draft17,
		);

		let suffix: crate::PathOwned = crate::Path::new("from/peer").to_owned();
		let mut watch = Watched::new(crate::origin::Route::default().with_hops(hops));
		watch.deferred = true;

		let mut ns = Namespaces::new(cluster::Peer::default(), Target::Requests(None));
		ns.watched.insert(suffix.clone(), watch);

		publisher.sync_namespace(&mut ns, &suffix, &suffix).await.unwrap();

		assert!(
			!ns.watched[&suffix].deferred,
			"the retry timer stays armed for a namespace that can never be advertised"
		);
	}

	#[tokio::test(start_paused = true)]
	async fn a_route_change_still_waits_out_a_refusal() {
		const VERSION: Version = Version::Draft17;

		let origin = crate::origin::Config::new(crate::Hop::new(1).unwrap()).produce();
		let cam = origin.announce("solo-cam", crate::origin::Route::default()).unwrap();
		settle().await;

		let refusal = publish_namespace_error(VERSION, 600_000).await;
		let session =
			crate::lite::test_transport::ScriptedSession::per_stream(vec![refusal.clone(), refusal.clone(), refusal]);
		let log = session.log.clone();

		let publisher = Publisher::new(
			crate::time::Clock::tokio(),
			session,
			origin.consume(),
			Control::new(None, false),
			None,
			declared(Some(false)),
			VERSION,
		);

		let mut run = std::pin::pin!(publisher.run_publish_namespaces());
		for _ in 0..100 {
			assert!(futures::poll!(run.as_mut()).is_pending());
			if occurrences(&log, b"solo-cam") > 0 {
				break;
			}
			settle().await;
		}
		assert_eq!(occurrences(&log, b"solo-cam"), 1, "the advertisement never went out");

		let _standby = origin
			.announce("solo-cam", crate::origin::Route::default().with_cost(0))
			.unwrap();

		for _ in 0..100 {
			assert!(futures::poll!(run.as_mut()).is_pending());
			tick().await;
		}

		assert_eq!(
			occurrences(&log, b"solo-cam"),
			1,
			"re-offered inside the wait the peer asked for"
		);

		drop(cam);
	}

	fn clustered(solicit: Option<bool>) -> peer::PeerSetup {
		let slot = peer::PeerSetup::default();
		slot.set(peer::Peer {
			cluster: cluster::Peer {
				hop: Some(crate::Hop::new(9).unwrap()),
				cost: None,
			},
			solicit,
			hidden: false,
		});
		slot
	}

	async fn request_update(version: Version, msg: &ietf::PublishNamespaceUpdate) -> Vec<u8> {
		let log = crate::lite::test_transport::Log::default();
		let mut writer = crate::coding::Writer::new(crate::lite::test_transport::SinkSend::new(log.clone()), version);
		writer.encode(&ietf::PublishNamespaceUpdate::ID).await.unwrap();
		writer.encode(msg).await.unwrap();
		log.writes.lock().unwrap().clone()
	}

	#[tokio::test]
	async fn a_repricing_is_a_request_update() {
		const VERSION: Version = Version::Draft19;

		let origin = crate::origin::Config::new(crate::Hop::new(1).unwrap()).produce();
		let _cold = origin
			.announce("cam", crate::origin::Route::default().with_cost(4))
			.unwrap();
		settle().await;

		let ok = publish_namespace_ok(VERSION).await;
		let session = crate::lite::test_transport::ScriptedSession::per_stream(vec![[ok.clone(), ok].concat()]);
		let log = session.log.clone();

		let publisher = Publisher::new(
			crate::time::Clock::tokio(),
			session,
			origin.consume(),
			Control::new(None, false),
			None,
			clustered(Some(false)),
			VERSION,
		);

		let mut run = std::pin::pin!(publisher.run_publish_namespaces());
		for _ in 0..100 {
			assert!(futures::poll!(run.as_mut()).is_pending());
			if occurrences(&log, b"cam") >= 1 {
				break;
			}
			settle().await;
		}
		assert_eq!(occurrences(&log, b"cam"), 1, "the advertisement never went out");

		let _warm = origin
			.announce("cam", crate::origin::Route::default().with_cost(0))
			.unwrap();

		let expected = request_update(
			VERSION,
			&ietf::PublishNamespaceUpdate {
				request_id: RequestId(3),
				hops: None,
				cost: Some(0),
			},
		)
		.await;
		for _ in 0..100 {
			assert!(futures::poll!(run.as_mut()).is_pending());
			if occurrences(&log, &expected) >= 1 {
				break;
			}
			settle().await;
		}

		assert_eq!(occurrences(&log, &expected), 1, "REQUEST_UPDATE with an explicit 0");
		assert_eq!(occurrences(&log, b"cam"), 1, "PUBLISH_NAMESPACE was not repeated");
		assert_eq!(log.bi_opens(), 1, "the update rode the request's own stream");
	}

	#[tokio::test]
	async fn a_publisher_change_is_withdrawn_and_advertised_again() {
		const VERSION: Version = Version::Draft19;

		let origin = crate::origin::Config::new(crate::Hop::new(1).unwrap()).produce();
		let publisher_a = crate::Hops::try_from(vec![crate::Hop::new(7).unwrap()]).unwrap();
		let publisher_b = crate::Hops::try_from(vec![crate::Hop::new(8).unwrap()]).unwrap();
		let _from_a = origin
			.announce(
				"cam",
				crate::origin::Route::default().with_hops(publisher_a).with_cost(4),
			)
			.unwrap();
		settle().await;

		let ok = publish_namespace_ok(VERSION).await;
		let session = crate::lite::test_transport::ScriptedSession::per_stream(vec![ok.clone(), ok]);
		let log = session.log.clone();

		let publisher = Publisher::new(
			crate::time::Clock::tokio(),
			session,
			origin.consume(),
			Control::new(None, false),
			None,
			clustered(Some(false)),
			VERSION,
		);

		let mut run = std::pin::pin!(publisher.run_publish_namespaces());
		for _ in 0..100 {
			assert!(futures::poll!(run.as_mut()).is_pending());
			if occurrences(&log, b"cam") >= 1 {
				break;
			}
			settle().await;
		}
		assert_eq!(occurrences(&log, b"cam"), 1, "the advertisement never went out");

		let _from_b = origin
			.announce(
				"cam",
				crate::origin::Route::default().with_hops(publisher_b).with_cost(0),
			)
			.unwrap();
		for _ in 0..100 {
			assert!(futures::poll!(run.as_mut()).is_pending());
			if occurrences(&log, b"cam") >= 2 {
				break;
			}
			settle().await;
		}

		assert_eq!(occurrences(&log, b"cam"), 2, "advertised again for the new publisher");
		assert_eq!(log.bi_opens(), 2, "on a fresh request stream");
		let update = request_update(
			VERSION,
			&ietf::PublishNamespaceUpdate {
				request_id: RequestId(3),
				hops: Some(cluster::HopPath::new(
					crate::Hops::try_from(vec![crate::Hop::new(8).unwrap(), crate::Hop::new(1).unwrap()]).unwrap(),
				)),
				cost: Some(0),
			},
		)
		.await;
		assert_eq!(occurrences(&log, &update), 0, "a publisher change is never an update");
	}

	#[tokio::test(start_paused = true)]
	async fn a_refused_update_is_re_advertised_fresh() {
		const VERSION: Version = Version::Draft19;

		let origin = crate::origin::Config::new(crate::Hop::new(1).unwrap()).produce();
		let _cold = origin
			.announce("cam", crate::origin::Route::default().with_cost(4))
			.unwrap();
		settle().await;

		let ok = publish_namespace_ok(VERSION).await;
		let refusal = publish_namespace_error(VERSION, 50).await;
		let session =
			crate::lite::test_transport::ScriptedSession::per_stream(vec![[ok.clone(), refusal].concat(), ok]);
		let log = session.log.clone();

		let publisher = Publisher::new(
			crate::time::Clock::tokio(),
			session,
			origin.consume(),
			Control::new(None, false),
			None,
			clustered(Some(false)),
			VERSION,
		);

		let mut run = std::pin::pin!(publisher.run_publish_namespaces());
		for _ in 0..100 {
			assert!(futures::poll!(run.as_mut()).is_pending());
			if occurrences(&log, b"cam") >= 1 {
				break;
			}
			settle().await;
		}
		assert_eq!(occurrences(&log, b"cam"), 1, "the advertisement never went out");

		let _warm = origin
			.announce("cam", crate::origin::Route::default().with_cost(0))
			.unwrap();

		for _ in 0..100 {
			assert!(futures::poll!(run.as_mut()).is_pending());
			if occurrences(&log, b"cam") >= 2 {
				break;
			}
			tick().await;
		}

		assert_eq!(occurrences(&log, b"cam"), 2, "re-advertised after the refusal");
		assert_eq!(log.bi_opens(), 2, "on a fresh request stream");
		let update = request_update(
			VERSION,
			&ietf::PublishNamespaceUpdate {
				request_id: RequestId(3),
				hops: None,
				cost: Some(0),
			},
		)
		.await;
		assert_eq!(occurrences(&log, &update), 1, "only the one update was attempted");
	}

	#[tokio::test]
	async fn a_modern_withdrawal_is_the_fin_alone() {
		const VERSION: Version = Version::Draft17;

		let origin = crate::origin::Config::new(crate::Hop::new(1).unwrap()).produce();
		let cam = origin.announce("solo-cam", crate::origin::Route::default()).unwrap();
		settle().await;

		let session =
			crate::lite::test_transport::ScriptedSession::per_stream(vec![publish_namespace_ok(VERSION).await]);
		let log = session.log.clone();

		let publisher = Publisher::new(
			crate::time::Clock::tokio(),
			session,
			origin.consume(),
			Control::new(None, false),
			None,
			declared(None),
			VERSION,
		);

		let mut run = std::pin::pin!(publisher.run_publish_namespaces());
		for _ in 0..100 {
			assert!(futures::poll!(run.as_mut()).is_pending());
			if occurrences(&log, b"solo-cam") > 0 {
				break;
			}
			settle().await;
		}
		assert_eq!(occurrences(&log, b"solo-cam"), 1, "the advertisement never went out");

		let advertised = log.writes.lock().unwrap().len();

		drop(cam);
		for _ in 0..100 {
			assert!(futures::poll!(run.as_mut()).is_pending());
			settle().await;
		}

		assert_eq!(
			log.writes.lock().unwrap().len(),
			advertised,
			"a draft-17+ withdrawal wrote a message; the FIN alone retracts"
		);
	}

	#[tokio::test(start_paused = true)]
	async fn a_silent_answer_still_lets_the_next_namespace_be_advertised() {
		const VERSION: Version = Version::Draft14;

		let origin = crate::origin::Config::new(crate::Hop::new(1).unwrap()).produce();
		let _first = origin.announce("first-cam", crate::origin::Route::default()).unwrap();
		let _second = origin.announce("second-cam", crate::origin::Route::default()).unwrap();
		settle().await;

		let session = crate::lite::test_transport::ScriptedSession::per_stream(vec![Vec::new(), Vec::new()]);
		let log = session.log.clone();

		let publisher = Publisher::new(
			crate::time::Clock::tokio(),
			session,
			origin.consume(),
			Control::new(None, false),
			None,
			declared(Some(false)),
			VERSION,
		);

		let mut run = std::pin::pin!(publisher.run_publish_namespaces());
		for _ in 0..200 {
			assert!(futures::poll!(run.as_mut()).is_pending());
			if occurrences(&log, b"first-cam") > 0 && occurrences(&log, b"second-cam") > 0 {
				break;
			}
			tick().await;
		}

		assert!(
			occurrences(&log, b"first-cam") > 0,
			"the first advertisement never went out"
		);
		assert!(
			occurrences(&log, b"second-cam") > 0,
			"the silent answer wedged the loop: the second namespace never went out"
		);
	}

	#[tokio::test(start_paused = true)]
	async fn a_namespace_refused_a_stream_is_retried_on_its_own() {
		const VERSION: Version = Version::Draft14;

		let origin = crate::origin::Config::new(crate::Hop::new(1).unwrap()).produce();
		let _cam = origin.announce("lonely-cam", crate::origin::Route::default()).unwrap();
		settle().await;

		let gate = kio::Producer::new(false);
		let ok = publish_namespace_ok(VERSION).await;
		let session = crate::lite::test_transport::ScriptedSession::gated_open(vec![ok], gate.consume());
		let log = session.log.clone();

		let publisher = Publisher::new(
			crate::time::Clock::tokio(),
			session,
			origin.consume(),
			Control::new(None, false),
			None,
			declared(Some(false)),
			VERSION,
		);

		let mut run = std::pin::pin!(publisher.run_publish_namespaces());

		for _ in 0..100 {
			assert!(futures::poll!(run.as_mut()).is_pending());
			tick().await;
		}
		assert_eq!(occurrences(&log, b"lonely-cam"), 0, "advertised without a stream");

		set_gate(&gate, true);

		for _ in 0..100 {
			assert!(futures::poll!(run.as_mut()).is_pending());
			if occurrences(&log, b"lonely-cam") > 0 {
				break;
			}
			tick().await;
		}
		assert_eq!(occurrences(&log, b"lonely-cam"), 1, "never came back on its own");
	}

	async fn tick() {
		tokio::time::advance(Duration::from_millis(200)).await;
	}

	fn set_gate(gate: &kio::Producer<bool>, open: bool) {
		let Ok(mut gate) = gate.write() else {
			panic!("gate closed")
		};
		*gate = open;
	}

	struct Harness {
		publisher: Publisher<crate::lite::test_transport::ScriptedSession>,
		session: crate::lite::test_transport::ScriptedSession,
		log: crate::lite::test_transport::Log,
		_origin: origin::Producer,
	}

	fn harness(version: Version) -> Harness {
		let origin = crate::origin::Config::new(crate::Hop::new(1).unwrap()).produce();
		let session = crate::lite::test_transport::ScriptedSession::per_stream(vec![Vec::new()]);
		let log = session.log.clone();

		let peer_setup = peer::PeerSetup::default();
		peer_setup.set(peer::Peer::default());

		let publisher = Publisher::new(
			crate::time::Clock::tokio(),
			session.clone(),
			origin.consume(),
			Control::new(None, false),
			None,
			peer_setup,
			version,
		);

		Harness {
			publisher,
			session,
			log,
			_origin: origin,
		}
	}

	async fn subscribe_missing(version: Version) -> (Vec<u8>, Vec<u32>) {
		let h = harness(version);

		let stream = Stream::open(&mut h.session.clone(), version).await.unwrap();
		h.publisher
			.clone()
			.run_subscribe_stream(
				stream,
				ietf::Subscribe {
					request_id: RequestId(1),
					track_namespace: crate::Path::new("nothing/here"),
					track_name: "video".into(),
					subscriber_priority: 128,
					group_order: GroupOrder::Descending,
					filter: Filter::NextObject,
					fill: None,
					properties_wanted: true,
				},
			)
			.await
			.unwrap();

		let writes = h.log.writes.lock().unwrap().clone();
		(writes, h.log.resets())
	}

	async fn fetch_unsupported(version: Version, fetch_type: FetchType<'_>) -> (Vec<u8>, Vec<u32>) {
		let h = harness(version);

		let stream = Stream::open(&mut h.session.clone(), version).await.unwrap();
		h.publisher
			.clone()
			.run_fetch_stream(
				stream,
				ietf::Fetch {
					request_id: RequestId(1),
					subscriber_priority: 128,
					group_order: GroupOrder::Descending,
					fetch_type,
				},
			)
			.await
			.unwrap();

		let writes = h.log.writes.lock().unwrap().clone();
		(writes, h.log.resets())
	}

	#[tokio::test]
	async fn missing_broadcast_is_refused_without_resetting_the_stream() {
		for version in [Version::Draft17, Version::Draft18, Version::Draft19, Version::Draft20] {
			let (writes, resets) = subscribe_missing(version).await;

			assert!(!writes.is_empty(), "{version}: nothing was sent");
			assert_eq!(
				writes[0],
				ietf::RequestError::ID as u8,
				"{version}: not a REQUEST_ERROR"
			);
			assert!(resets.is_empty(), "{version}: stream reset, discarding the error");
		}
	}

	#[tokio::test]
	async fn unsupported_fetch_is_refused_without_resetting_the_stream() {
		let unsupported = || {
			[
				(
					"standalone",
					FetchType::Standalone {
						namespace: crate::Path::new("nothing/here"),
						track: "video".into(),
						start: Location { group: 0, object: 0 },
						end: Location { group: 1, object: 0 },
					},
				),
				(
					"relative joining with an offset",
					FetchType::RelativeJoining {
						subscriber_request_id: RequestId(3),
						group_offset: 1,
					},
				),
				(
					"absolute joining",
					FetchType::AbsoluteJoining {
						subscriber_request_id: RequestId(3),
						group_id: 7,
					},
				),
			]
		};

		for version in [Version::Draft17, Version::Draft18, Version::Draft19, Version::Draft20] {
			for (label, fetch_type) in unsupported() {
				let (writes, resets) = fetch_unsupported(version, fetch_type).await;

				assert!(!writes.is_empty(), "{version} {label}: nothing was sent");
				assert_eq!(
					writes[0],
					ietf::RequestError::ID as u8,
					"{version} {label}: not a REQUEST_ERROR"
				);
				assert!(
					resets.is_empty(),
					"{version} {label}: stream reset, discarding the error"
				);
			}
		}
	}
}

#[derive(Default, Clone, Copy, Debug, PartialEq, Eq)]
struct LiveEdge {
	latest: Option<u64>,
	largest: Option<Location>,
	next: Option<Location>,
}

fn live_edge(track: &track::Consumer) -> LiveEdge {
	let Some(latest) = track.latest() else {
		return LiveEdge::default();
	};

	match track.peek_latest() {
		Some(group) if group.sequence == latest => {
			let count = group.frame_count() as u64;
			let largest = match count.checked_sub(1) {
				Some(object) => Some(Location { group: latest, object }),
				None => largest_before(track, latest),
			};
			let next = match largest {
				Some(largest) => Location {
					group: largest.group,
					object: largest.object.saturating_add(1),
				},
				None => Location {
					group: latest,
					object: 0,
				},
			};
			LiveEdge {
				latest: Some(latest),
				largest,
				next: Some(next),
			}
		}
		_ => LiveEdge {
			latest: Some(latest),
			largest: None,
			next: Some(Location {
				group: latest.saturating_add(1),
				object: 0,
			}),
		},
	}
}

fn largest_before(track: &track::Consumer, sequence: u64) -> Option<Location> {
	let mut sequence = sequence;
	loop {
		let group = track.peek_before(sequence)?;
		if let Some(object) = (group.frame_count() as u64).checked_sub(1) {
			return Some(Location {
				group: group.sequence,
				object,
			});
		}
		sequence = group.sequence;
	}
}

#[derive(Default, Clone, Copy, Debug, PartialEq, Eq)]
struct ServeRange {
	start: Option<Location>,
	end: Option<EndLocation>,
}

#[derive(Default, Clone, Copy, Debug, PartialEq, Eq)]
struct GroupSlice {
	skip: u64,
	until: Option<u64>,
}

fn subscribe_range(msg: &ietf::Subscribe<'_>, edge: LiveEdge, version: Version) -> ServeRange {
	if !Filter::is_draft20(version) && msg.filter != Filter::NextObject {
		if !matches!(msg.filter, Filter::NextObject | Filter::Unfiltered) {
			tracing::warn!(filter = ?msg.filter, "filter not supported before draft-20, ignoring");
		}
		return ServeRange::default();
	}

	filter_range(msg.filter, edge)
}

fn filter_range(filter: Filter, edge: LiveEdge) -> ServeRange {
	match filter {
		Filter::Unfiltered => ServeRange::default(),
		Filter::NextObject => ServeRange {
			start: edge.next,
			end: None,
		},
		Filter::Relative(groups) => ServeRange {
			start: edge
				.largest
				.map(|largest| largest.group)
				.or(edge.latest)
				.map(|group| Location {
					group: group.saturating_add(1).saturating_sub(groups),
					object: 0,
				}),
			end: None,
		},
		Filter::Absolute { start, end } => ServeRange {
			start: Some(start),
			end,
		},
	}
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FillServe {
	Empty,
	Group {
		sequence: u64,
		skip: u64,
		until: Option<u64>,
	},
	Unsupported,
}

fn fill_range(fill: ietf::Fill, subscription: Filter, largest: Option<Location>) -> FillServe {
	if fill.range_filters {
		return FillServe::Unsupported;
	}
	let filter = fill.filter.unwrap_or(subscription);

	let Some(largest) = largest else {
		return FillServe::Empty;
	};

	let start = match filter {
		Filter::Unfiltered => Location { group: 0, object: 0 },
		Filter::NextObject => return FillServe::Empty,
		Filter::Relative(groups) => Location {
			group: largest.group.saturating_add(1).saturating_sub(groups),
			object: 0,
		},
		Filter::Absolute { start, .. } => start,
	};

	let end = match filter {
		Filter::Absolute { end: Some(end), .. }
			if end.group < largest.group
				|| (end.group == largest.group && end.object.is_some_and(|object| object < largest.object)) =>
		{
			end
		}
		_ => EndLocation {
			group: largest.group,
			object: Some(largest.object),
		},
	};

	if start.group > end.group || (start.group == end.group && end.object.is_some_and(|object| object < start.object)) {
		return FillServe::Empty;
	}
	if start.group != end.group {
		return FillServe::Unsupported;
	}

	FillServe::Group {
		sequence: start.group,
		skip: start.object,
		until: end.object.map(|object| object.saturating_add(1)),
	}
}

#[cfg(test)]
mod range_tests {
	use super::*;
	use crate::ietf::EndLocation;

	fn subscribe(filter: Filter) -> ietf::Subscribe<'static> {
		ietf::Subscribe {
			request_id: RequestId(1),
			track_namespace: crate::Path::new("broadcast"),
			track_name: "video".into(),
			subscriber_priority: 128,
			group_order: GroupOrder::Descending,
			filter,
			fill: None,
			properties_wanted: true,
		}
	}

	const EDGE: LiveEdge = LiveEdge {
		latest: Some(100),
		largest: Some(Location { group: 100, object: 4 }),
		next: Some(Location { group: 100, object: 5 }),
	};

	#[tokio::test]
	async fn a_future_start_is_not_clamped_to_the_live_edge() {
		let track = track::Producer::new(std::sync::Arc::new(crate::broadcast::Info::default()), "video", None);
		track
			.create_group(group::Info { sequence: 7 })
			.unwrap()
			.finish()
			.unwrap();
		track
			.create_group(group::Info { sequence: 8 })
			.unwrap()
			.finish()
			.unwrap();

		let mut subscriber = track.subscribe(None);
		subscriber.start_at(9);
		assert!(
			futures::poll!(std::pin::pin!(subscriber.recv_group())).is_pending(),
			"a future start must wait for its group rather than serving the live edge"
		);

		track
			.create_group(group::Info { sequence: 9 })
			.unwrap()
			.finish()
			.unwrap();
		let group = subscriber.recv_group().await.unwrap().expect("group 9");
		assert_eq!(group.sequence, 9);
	}

	#[test]
	fn older_drafts_are_ignored() {
		let msg = subscribe(Filter::Absolute {
			start: Location { group: 4, object: 0 },
			end: Some(EndLocation { group: 9, object: None }),
		});
		assert_eq!(subscribe_range(&msg, EDGE, Version::Draft19), ServeRange::default());
	}

	#[test]
	fn an_unfiltered_subscription_stays_live() {
		let msg = subscribe(Filter::Unfiltered);
		assert_eq!(subscribe_range(&msg, EDGE, Version::Draft20), ServeRange::default());
	}

	#[test]
	fn next_object_starts_past_the_largest_object() {
		let msg = subscribe(Filter::NextObject);
		assert_eq!(
			subscribe_range(&msg, EDGE, Version::Draft20),
			ServeRange {
				start: Some(Location { group: 100, object: 5 }),
				end: None,
			}
		);
	}

	#[test]
	fn next_object_without_a_precise_edge_waits_for_the_next_group() {
		let edge = LiveEdge {
			latest: Some(100),
			largest: None,
			next: Some(Location { group: 101, object: 0 }),
		};
		let msg = subscribe(Filter::NextObject);
		assert_eq!(
			subscribe_range(&msg, edge, Version::Draft20),
			ServeRange {
				start: Some(Location { group: 101, object: 0 }),
				end: None,
			}
		);
	}

	#[test]
	fn relative_counts_back_from_the_next_group() {
		for (groups, expected) in [(0, 101), (1, 100), (2, 99), (5, 96)] {
			let msg = subscribe(Filter::Relative(groups));
			assert_eq!(
				subscribe_range(&msg, EDGE, Version::Draft20),
				ServeRange {
					start: Some(Location {
						group: expected,
						object: 0,
					}),
					end: None,
				},
				"{groups} groups back"
			);
		}
	}

	#[test]
	fn relative_counts_from_the_largest_group_over_an_empty_newest_group() {
		let edge = LiveEdge {
			latest: Some(1),
			largest: Some(Location { group: 0, object: 2 }),
			next: Some(Location { group: 0, object: 3 }),
		};
		let msg = subscribe(Filter::Relative(1));
		assert_eq!(
			subscribe_range(&msg, edge, Version::Draft20),
			ServeRange {
				start: Some(Location { group: 0, object: 0 }),
				end: None,
			}
		);
	}

	#[test]
	fn relative_saturates_at_the_start() {
		let msg = subscribe(Filter::Relative(500));
		assert_eq!(
			subscribe_range(&msg, EDGE, Version::Draft20),
			ServeRange {
				start: Some(Location { group: 0, object: 0 }),
				end: None,
			}
		);
	}

	#[test]
	fn relative_without_an_edge_stays_live() {
		let msg = subscribe(Filter::Relative(3));
		assert_eq!(
			subscribe_range(&msg, LiveEdge::default(), Version::Draft20),
			ServeRange::default()
		);
	}

	#[tokio::test]
	async fn an_empty_newest_group_walks_back_for_the_largest() {
		let track = track::Producer::new(std::sync::Arc::new(crate::broadcast::Info::default()), "video", None);
		let mut first = track.create_group(group::Info { sequence: 0 }).unwrap();
		for _ in 0..3 {
			first
				.write_frame(crate::Timestamp::from_millis(0).unwrap(), b"frame".as_slice())
				.unwrap();
		}
		let _open = track.create_group(group::Info { sequence: 1 }).unwrap();

		let edge = live_edge(&track.consume());
		assert_eq!(edge.latest, Some(1));
		assert_eq!(
			edge.largest,
			Some(Location { group: 0, object: 2 }),
			"the largest object is the previous group's last frame"
		);
		assert_eq!(
			edge.next,
			Some(Location { group: 0, object: 3 }),
			"the floor is one past the largest, so a late object of group 0 is not stranded"
		);
	}

	#[tokio::test]
	async fn the_walkback_crosses_a_gap_in_the_numbering() {
		let track = track::Producer::new(std::sync::Arc::new(crate::broadcast::Info::default()), "video", None);
		let mut first = track.create_group(group::Info { sequence: 0 }).unwrap();
		first
			.write_frame(crate::Timestamp::from_millis(0).unwrap(), b"frame".as_slice())
			.unwrap();
		first.finish().unwrap();
		let _open = track.create_group(group::Info { sequence: 2 }).unwrap();

		let edge = live_edge(&track.consume());
		assert_eq!(edge.latest, Some(2));
		assert_eq!(edge.largest, Some(Location { group: 0, object: 0 }));
		assert_eq!(edge.next, Some(Location { group: 0, object: 1 }));
	}

	#[test]
	fn absolute_carries_both_ends() {
		let msg = subscribe(Filter::Absolute {
			start: Location { group: 4, object: 3 },
			end: Some(EndLocation {
				group: 9,
				object: Some(6),
			}),
		});
		assert_eq!(
			subscribe_range(&msg, EDGE, Version::Draft20),
			ServeRange {
				start: Some(Location { group: 4, object: 3 }),
				end: Some(EndLocation {
					group: 9,
					object: Some(6)
				}),
			}
		);
	}
}

#[cfg(test)]
mod fill_range_tests {
	use super::*;

	const LARGEST: Option<Location> = Some(Location { group: 100, object: 4 });

	fn fill(filter: Filter) -> ietf::Fill {
		ietf::Fill {
			filter: Some(filter),
			range_filters: false,
		}
	}

	#[test]
	fn current_group_fill() {
		assert_eq!(
			fill_range(fill(Filter::Relative(1)), Filter::NextObject, LARGEST),
			FillServe::Group {
				sequence: 100,
				skip: 0,
				until: Some(5),
			}
		);
	}

	#[test]
	fn a_future_fill_is_empty() {
		assert_eq!(
			fill_range(fill(Filter::Relative(0)), Filter::NextObject, LARGEST),
			FillServe::Empty
		);
		assert_eq!(
			fill_range(fill(Filter::NextObject), Filter::NextObject, LARGEST),
			FillServe::Empty
		);
	}

	#[test]
	fn no_content_means_no_fill() {
		assert_eq!(
			fill_range(fill(Filter::Relative(1)), Filter::NextObject, None),
			FillServe::Empty
		);
		assert_eq!(
			fill_range(fill(Filter::Unfiltered), Filter::NextObject, None),
			FillServe::Empty
		);
	}

	#[test]
	fn a_past_group_is_served_whole() {
		assert_eq!(
			fill_range(
				fill(Filter::Absolute {
					start: Location { group: 7, object: 0 },
					end: Some(EndLocation { group: 7, object: None }),
				}),
				Filter::NextObject,
				LARGEST
			),
			FillServe::Group {
				sequence: 7,
				skip: 0,
				until: None,
			}
		);
	}

	#[test]
	fn object_bounds_trim_the_group() {
		assert_eq!(
			fill_range(
				fill(Filter::Absolute {
					start: Location { group: 7, object: 2 },
					end: Some(EndLocation {
						group: 7,
						object: Some(5)
					}),
				}),
				Filter::NextObject,
				LARGEST
			),
			FillServe::Group {
				sequence: 7,
				skip: 2,
				until: Some(6),
			}
		);
	}

	#[test]
	fn the_end_is_capped_at_the_largest_object() {
		assert_eq!(
			fill_range(
				fill(Filter::Absolute {
					start: Location { group: 100, object: 0 },
					end: Some(EndLocation {
						group: 100,
						object: Some(1000),
					}),
				}),
				Filter::NextObject,
				LARGEST
			),
			FillServe::Group {
				sequence: 100,
				skip: 0,
				until: Some(5),
			}
		);
	}

	#[test]
	fn a_multi_group_fill_is_unsupported() {
		assert_eq!(
			fill_range(fill(Filter::Relative(3)), Filter::NextObject, LARGEST),
			FillServe::Unsupported
		);
		assert_eq!(
			fill_range(fill(Filter::Unfiltered), Filter::NextObject, LARGEST),
			FillServe::Unsupported
		);
		assert_eq!(
			fill_range(
				fill(Filter::Absolute {
					start: Location { group: 7, object: 0 },
					end: Some(EndLocation { group: 9, object: None }),
				}),
				Filter::NextObject,
				LARGEST
			),
			FillServe::Unsupported
		);
	}

	#[test]
	fn a_range_filtered_fill_is_unsupported() {
		let fill = ietf::Fill {
			filter: Some(Filter::Relative(1)),
			range_filters: true,
		};
		assert_eq!(fill_range(fill, Filter::NextObject, LARGEST), FillServe::Unsupported);
	}

	#[test]
	fn an_omitted_filter_inherits_the_subscription() {
		let empty = ietf::Fill::default();
		assert_eq!(fill_range(empty, Filter::NextObject, LARGEST), FillServe::Empty);
		assert_eq!(
			fill_range(empty, Filter::Relative(1), LARGEST),
			FillServe::Group {
				sequence: 100,
				skip: 0,
				until: Some(5),
			}
		);
	}

	#[test]
	fn a_backwards_range_is_empty() {
		assert_eq!(
			fill_range(
				fill(Filter::Absolute {
					start: Location { group: 7, object: 5 },
					end: Some(EndLocation {
						group: 7,
						object: Some(2)
					}),
				}),
				Filter::NextObject,
				LARGEST
			),
			FillServe::Empty
		);
	}

	#[test]
	fn unfiltered_with_one_group_is_the_canonical_fill() {
		assert_eq!(
			fill_range(
				fill(Filter::Unfiltered),
				Filter::NextObject,
				Some(Location { group: 0, object: 9 })
			),
			FillServe::Group {
				sequence: 0,
				skip: 0,
				until: Some(10),
			}
		);
	}
}
