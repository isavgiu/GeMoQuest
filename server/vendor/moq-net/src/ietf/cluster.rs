use bytes::Buf;

use crate::coding::{Decode, DecodeError, Encode, EncodeError};
use crate::{Hop, Hops};

use super::{Param, Version};

pub const HOP_ID: u64 = 0x40B54;

pub const RELAY_COST: u64 = 0x40B56;

pub const HOP_PATH: u64 = 0x40B57;

pub const ROUTE_COST: u64 = 0x40B58;

pub const DEFAULT_COST: u64 = 1;

pub fn supported(version: Version) -> bool {
	!matches!(version, Version::Draft14 | Version::Draft15 | Version::Draft16)
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HopPath(Hops);

impl HopPath {
	pub fn new(hops: Hops) -> Self {
		Self(hops)
	}

	pub fn hops(&self) -> &Hops {
		&self.0
	}

	fn validate(&self) -> Result<(), DecodeError> {
		match self.0.is_empty() {
			true => Err(DecodeError::InvalidValue),
			false => Ok(()),
		}
	}
}

impl Param for HopPath {
	fn param_encode<W: bytes::BufMut>(&self, w: &mut W, version: Version) -> Result<(), EncodeError> {
		let mut buf = Vec::new();
		for hop in &self.0 {
			hop.encode(&mut buf, version)?;
		}
		buf.encode(w, version)
	}

	fn param_decode<R: Buf>(r: &mut R, version: Version) -> Result<Self, DecodeError> {
		let value = Vec::<u8>::decode(r, version)?;
		let mut buf = bytes::Bytes::from(value);

		let mut hops = Hops::new();
		while buf.has_remaining() {
			hops.push(Hop::decode(&mut buf, version)?)?;
		}

		let path = Self(hops);
		path.validate()?;
		Ok(path)
	}
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Advert {
	pub hops: HopPath,

	pub cost: u64,
}

impl Advert {
	pub fn forward(hops: &Hops, cost: u64, self_hop: Hop) -> Result<Self, crate::InvalidHop> {
		let mut hops = hops.clone();
		hops.push(self_hop)?;
		Ok(Self {
			hops: HopPath::new(hops),
			cost,
		})
	}

	pub fn loops(&self, self_hop: Hop) -> bool {
		self_hop != Hop::UNKNOWN && self.hops.hops().contains(&self_hop)
	}

	pub fn route(&self, link_cost: u64) -> crate::origin::Route {
		let advertised = crate::origin::Cost {
			warm: self.cost,
			..crate::origin::Cost::UNKNOWN
		};
		crate::origin::Route::default()
			.with_hops(self.hops.hops().clone())
			.with_cost(advertised.charged(link_cost))
	}
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Peer {
	pub hop: Option<Hop>,

	pub cost: Option<u64>,
}

impl Peer {
	pub fn negotiated(&self) -> bool {
		self.hop.is_some()
	}

	pub fn identity(&self) -> Option<Hop> {
		self.hop.filter(|hop| *hop != Hop::UNKNOWN)
	}
}

pub fn link_cost(local: Option<u64>, peer: &Peer) -> u64 {
	local.or(peer.cost).unwrap_or(DEFAULT_COST)
}

pub fn peer_from_setup(params: &super::Parameters, version: Version) -> Result<Peer, DecodeError> {
	if !supported(version) {
		return Ok(Peer::default());
	}

	let hop = params
		.get_varint(super::ParameterVarInt::HopId)
		.map(Hop::from_wire)
		.transpose()?;

	Ok(Peer {
		hop,
		cost: params.get_varint(super::ParameterVarInt::RelayCost),
	})
}

pub fn peer_into_setup(params: &mut super::Parameters, self_hop: Hop, cost: Option<u64>, version: Version) {
	if !supported(version) {
		return;
	}

	params.set_varint(super::ParameterVarInt::HopId, self_hop.id());

	if let Some(cost) = cost {
		params.set_varint(super::ParameterVarInt::RelayCost, cost);
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use bytes::BytesMut;

	const VERSION: Version = Version::Draft19;

	fn hop(id: u64) -> Hop {
		Hop::new(id).unwrap()
	}

	fn hop_path(ids: &[u64]) -> HopPath {
		let hops = ids
			.iter()
			.map(|&id| match id {
				0 => Hop::UNKNOWN,
				id => hop(id),
			})
			.collect::<Vec<_>>();
		HopPath::new(Hops::try_from(hops).unwrap())
	}

	fn round_trip(path: &HopPath) -> Result<HopPath, DecodeError> {
		let mut buf = BytesMut::new();
		path.param_encode(&mut buf, VERSION).unwrap();
		let mut bytes = buf.freeze();
		let decoded = HopPath::param_decode(&mut bytes, VERSION)?;
		assert!(!bytes.has_remaining(), "trailing bytes after decode");
		Ok(decoded)
	}

	#[test]
	fn code_points() {
		assert_eq!(HOP_ID, 0x40B54);
		assert_eq!(RELAY_COST, 0x40B56);
		assert_eq!(HOP_PATH, 0x40B57);
		assert_eq!(ROUTE_COST, 0x40B58);
		assert_eq!(HOP_ID % 2, 0);
		assert_eq!(RELAY_COST % 2, 0);
		assert_eq!(HOP_PATH % 2, 1);
		assert_eq!(ROUTE_COST % 2, 0);
	}

	#[test]
	fn hop_path_round_trips() {
		let path = hop_path(&[7, 9, 11]);
		assert_eq!(round_trip(&path).unwrap(), path);
	}

	#[test]
	fn hop_path_has_no_inner_count() {
		let mut buf = BytesMut::new();
		hop_path(&[1, 2, 3]).param_encode(&mut buf, VERSION).unwrap();
		assert_eq!(buf.to_vec(), vec![0x03, 0x01, 0x02, 0x03]);
	}

	#[test]
	fn hop_path_allows_repeated_zero() {
		let path = hop_path(&[0, 5, 0]);
		assert_eq!(round_trip(&path).unwrap(), path);
	}

	#[test]
	fn hop_path_rejects_repeated_hop() {
		let mut value = Vec::new();
		for id in [4u64, 8, 4] {
			hop(id).encode(&mut value, VERSION).unwrap();
		}

		let mut buf = BytesMut::new();
		value.encode(&mut buf, VERSION).unwrap();

		let mut bytes = buf.freeze();
		assert!(matches!(
			HopPath::param_decode(&mut bytes, VERSION),
			Err(DecodeError::InvalidValue)
		));
	}

	#[test]
	fn forward_refuses_a_chain_it_cannot_extend() {
		let mut hops = Hops::new();
		hops.push(hop(1)).unwrap();
		hops.push(hop(3)).unwrap();

		assert_eq!(
			Advert::forward(&hops, 5, hop(3)),
			Err(crate::InvalidHop::Duplicate),
			"appending an id the chain already names must not produce an advertisement"
		);

		let mut full = Hops::new();
		let mut next = 1;
		while full.push(hop(next)).is_ok() {
			next += 1;
		}
		assert_eq!(Advert::forward(&full, 0, hop(next)), Err(crate::InvalidHop::TooMany));
	}

	#[test]
	fn hop_path_rejects_empty() {
		let mut buf = BytesMut::new();
		HopPath::default().param_encode(&mut buf, VERSION).unwrap();
		let mut bytes = buf.freeze();
		assert!(matches!(
			HopPath::param_decode(&mut bytes, VERSION),
			Err(DecodeError::InvalidValue)
		));
	}

	#[test]
	fn hop_path_rejects_partial_entry() {
		let mut value = Vec::new();
		hop(300).encode(&mut value, VERSION).unwrap();
		assert!(value.len() > 1, "300 should not fit in one byte");
		value.pop();

		let mut buf = BytesMut::new();
		value.encode(&mut buf, VERSION).unwrap();

		let mut bytes = buf.freeze();
		assert!(HopPath::param_decode(&mut bytes, VERSION).is_err());
	}

	#[test]
	fn forward_appends_self() {
		let mut hops = Hops::new();
		hops.push(hop(1)).unwrap();
		hops.push(hop(2)).unwrap();

		let advert = Advert::forward(&hops, 5, hop(3)).unwrap();
		assert_eq!(advert.hops, hop_path(&[1, 2, 3]));
		assert_eq!(advert.hops.hops().iter().next().copied(), Some(hop(1)));
		assert_eq!(advert.cost, 5);
	}

	#[test]
	fn loops_ignores_unknown() {
		let advert = Advert {
			hops: hop_path(&[0, 5]),
			cost: 0,
		};
		assert!(!advert.loops(Hop::UNKNOWN));
		assert!(advert.loops(hop(5)));
		assert!(!advert.loops(hop(6)));
	}

	#[test]
	fn route_charges_the_link_and_saturates() {
		let advert = Advert {
			hops: hop_path(&[1, 2]),
			cost: 4,
		};
		let route = advert.route(3);
		assert_eq!(route.cost.warm, 7);
		assert_eq!(&route.hops, hop_path(&[1, 2]).hops());

		let absurd = Advert {
			hops: hop_path(&[1]),
			cost: u64::MAX,
		};
		assert_eq!(absurd.route(10).cost.warm, crate::origin::Cost::MAX.warm);
	}

	#[test]
	fn declared_zero_negotiates_without_an_identity() {
		let peer = Peer::default();
		assert!(!peer.negotiated());
		assert_eq!(peer.identity(), None);

		let anonymous = Peer {
			hop: Some(Hop::UNKNOWN),
			cost: Some(0),
		};
		assert!(anonymous.negotiated());
		assert_eq!(anonymous.identity(), None);

		let named = Peer {
			hop: Some(hop(9)),
			cost: None,
		};
		assert!(named.negotiated());
		assert_eq!(named.identity(), Some(hop(9)));
	}

	#[test]
	fn link_cost_prefers_local_policy_over_the_peer() {
		let unpriced = Peer::default();
		let priced = Peer {
			hop: Some(hop(9)),
			cost: Some(7),
		};
		let free = Peer {
			hop: Some(hop(9)),
			cost: Some(0),
		};

		assert_eq!(link_cost(None, &priced), 7);
		assert_eq!(link_cost(None, &free), 0);
		assert_eq!(link_cost(Some(3), &priced), 3);
		assert_eq!(link_cost(Some(0), &priced), 0);
		assert_eq!(link_cost(None, &unpriced), DEFAULT_COST);
	}

	#[test]
	fn setup_options_round_trip() {
		for (self_hop, cost) in [(hop(42), Some(0)), (hop(42), Some(9)), (Hop::UNKNOWN, None)] {
			let mut params = super::super::Parameters::default();
			peer_into_setup(&mut params, self_hop, cost, VERSION);

			let mut buf = BytesMut::new();
			params.encode(&mut buf, VERSION).unwrap();
			let mut bytes = buf.freeze();
			let decoded = super::super::Parameters::decode(&mut bytes, VERSION).unwrap();

			let peer = peer_from_setup(&decoded, VERSION).unwrap();
			assert_eq!(peer.hop, Some(self_hop));
			assert_eq!(peer.cost, cost);
		}
	}

	#[test]
	fn hop_id_is_a_bare_varint() {
		let mut params = super::super::Parameters::default();
		peer_into_setup(&mut params, hop(42), None, VERSION);

		let mut buf = BytesMut::new();
		params.encode(&mut buf, VERSION).unwrap();
		assert_eq!(buf.to_vec(), vec![0xC4, 0x0B, 0x54, 0x2A]);
	}

	#[test]
	fn setup_without_hop_id_is_not_negotiated() {
		let params = super::super::Parameters::default();
		let peer = peer_from_setup(&params, VERSION).unwrap();
		assert!(!peer.negotiated());
	}

	#[test]
	fn setup_with_only_relay_hops_is_not_negotiated() {
		let mut params = super::super::Parameters::default();
		params.set_bytes(super::super::ParameterBytes::Unknown(0x40B55), vec![0x2A]);

		let mut buf = BytesMut::new();
		params.encode(&mut buf, VERSION).unwrap();
		let mut bytes = buf.freeze();
		let decoded = super::super::Parameters::decode(&mut bytes, VERSION).unwrap();

		let peer = peer_from_setup(&decoded, VERSION).unwrap();
		assert!(!peer.negotiated());
	}

	#[test]
	fn setup_options_skipped_before_draft17() {
		let mut params = super::super::Parameters::default();
		peer_into_setup(&mut params, hop(42), Some(3), Version::Draft16);
		assert!(params.get_varint(super::super::ParameterVarInt::HopId).is_none());
		assert!(!peer_from_setup(&params, Version::Draft16).unwrap().negotiated());
	}
}
