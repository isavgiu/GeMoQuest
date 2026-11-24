use std::borrow::Cow;

use crate::{Path, coding::*, ietf::RequestId};

use super::Message;
use super::cluster;
use super::hidden::HIDDEN_PARAM;
use super::namespace::{decode_namespace, encode_namespace};

use super::Version;

pub const SUBSCRIBE_TRACKS_ID: u64 = 0x51;

fn is_legacy_version(version: Version) -> bool {
	matches!(
		version,
		Version::Draft14 | Version::Draft15 | Version::Draft16 | Version::Draft17
	)
}

#[derive(Clone, Debug)]
pub struct SubscribeNamespace<'a> {
	pub request_id: RequestId,
	pub namespace: Path<'a>,
	pub hidden: bool,
}

fn hidden_param(hidden: bool) -> Option<u64> {
	hidden.then_some(1)
}

fn hidden_from_param(value: Option<u64>) -> Result<bool, DecodeError> {
	match value {
		None | Some(0) => Ok(false),
		Some(1) => Ok(true),
		Some(_) => Err(DecodeError::InvalidValue),
	}
}

impl Message for SubscribeNamespace<'_> {
	const ID: u64 = 0x50;

	fn encode_msg<W: bytes::BufMut>(&self, w: &mut W, version: Version) -> Result<(), EncodeError> {
		if is_legacy_version(version) {
			return Err(EncodeError::Version);
		}
		self.request_id.encode(w, version)?;
		encode_namespace(w, &self.namespace, version)?;
		encode_params!(w, version, HIDDEN_PARAM => hidden_param(self.hidden));
		Ok(())
	}

	fn decode_msg<R: bytes::Buf>(r: &mut R, version: Version) -> Result<Self, DecodeError> {
		if is_legacy_version(version) {
			return Err(DecodeError::Version);
		}
		let request_id = RequestId::decode(r, version)?;
		let namespace = decode_namespace(r, version)?;
		decode_params!(r, version, HIDDEN_PARAM => hidden: Option<u64>);

		Ok(Self {
			request_id,
			namespace,
			hidden: hidden_from_param(hidden)?,
		})
	}
}

#[derive(Clone, Debug)]
pub struct SubscribeNamespaceLegacy<'a> {
	pub request_id: RequestId,
	pub namespace: Path<'a>,
	pub subscribe_options: u64,
	pub hidden: bool,
}

impl Message for SubscribeNamespaceLegacy<'_> {
	const ID: u64 = 0x11;

	fn encode_msg<W: bytes::BufMut>(&self, w: &mut W, version: Version) -> Result<(), EncodeError> {
		if !is_legacy_version(version) {
			return Err(EncodeError::Version);
		}
		self.request_id.encode(w, version)?;
		if version == Version::Draft17 {
			0u64.encode(w, version)?;
		}
		encode_namespace(w, &self.namespace, version)?;
		if matches!(version, Version::Draft16 | Version::Draft17) {
			self.subscribe_options.encode(w, version)?;
		}
		encode_params!(w, version, HIDDEN_PARAM => hidden_param(self.hidden));
		Ok(())
	}

	fn decode_msg<R: bytes::Buf>(r: &mut R, version: Version) -> Result<Self, DecodeError> {
		if !is_legacy_version(version) {
			return Err(DecodeError::Version);
		}
		let request_id = RequestId::decode(r, version)?;
		if version == Version::Draft17 {
			let _required_request_id_delta = u64::decode(r, version)?;
		}
		let namespace = decode_namespace(r, version)?;
		let subscribe_options = match version {
			Version::Draft16 | Version::Draft17 => u64::decode(r, version)?,
			_ => 0x01,
		};

		decode_params!(r, version, HIDDEN_PARAM => hidden: Option<u64>);

		Ok(Self {
			request_id,
			namespace,
			subscribe_options,
			hidden: hidden_from_param(hidden)?,
		})
	}
}

#[derive(Clone, Debug)]
pub struct SubscribeNamespaceOk {
	pub request_id: RequestId,
}

impl Message for SubscribeNamespaceOk {
	const ID: u64 = 0x12;

	fn encode_msg<W: bytes::BufMut>(&self, w: &mut W, version: Version) -> Result<(), EncodeError> {
		self.request_id.encode(w, version)?;
		Ok(())
	}

	fn decode_msg<R: bytes::Buf>(r: &mut R, version: Version) -> Result<Self, DecodeError> {
		let request_id = RequestId::decode(r, version)?;
		Ok(Self { request_id })
	}
}

#[derive(Clone, Debug)]
pub struct SubscribeNamespaceError<'a> {
	pub request_id: RequestId,
	pub error_code: u64,
	pub reason_phrase: Cow<'a, str>,
}

impl Message for SubscribeNamespaceError<'_> {
	const ID: u64 = 0x13;

	fn encode_msg<W: bytes::BufMut>(&self, w: &mut W, version: Version) -> Result<(), EncodeError> {
		self.request_id.encode(w, version)?;
		self.error_code.encode(w, version)?;
		self.reason_phrase.encode(w, version)?;
		Ok(())
	}

	fn decode_msg<R: bytes::Buf>(r: &mut R, version: Version) -> Result<Self, DecodeError> {
		let request_id = RequestId::decode(r, version)?;
		let error_code = u64::decode(r, version)?;
		let reason_phrase = Cow::<str>::decode(r, version)?;

		Ok(Self {
			request_id,
			error_code,
			reason_phrase,
		})
	}
}

#[derive(Clone, Debug)]
pub struct UnsubscribeNamespace {
	pub request_id: RequestId,
}

impl Message for UnsubscribeNamespace {
	const ID: u64 = 0x14;

	fn encode_msg<W: bytes::BufMut>(&self, w: &mut W, version: Version) -> Result<(), EncodeError> {
		self.request_id.encode(w, version)?;
		Ok(())
	}

	fn decode_msg<R: bytes::Buf>(r: &mut R, version: Version) -> Result<Self, DecodeError> {
		let request_id = RequestId::decode(r, version)?;
		Ok(Self { request_id })
	}
}

#[derive(Clone, Debug)]
pub struct Namespace<'a> {
	pub suffix: Path<'a>,

	pub cluster: Option<cluster::Advert>,
}

impl Namespace<'_> {
	pub fn decode_body<R: bytes::Buf>(r: &mut R, version: Version, negotiated: bool) -> Result<Self, DecodeError> {
		let suffix = decode_namespace(r, version)?;

		let cluster = match negotiated {
			true => super::publish_namespace::decode_cluster_params(r, version, true)?,
			false => None,
		};

		Ok(Self { suffix, cluster })
	}
}

impl Message for Namespace<'_> {
	const ID: u64 = 0x08;

	fn encode_msg<W: bytes::BufMut>(&self, w: &mut W, version: Version) -> Result<(), EncodeError> {
		encode_namespace(w, &self.suffix, version)?;
		match &self.cluster {
			Some(advert) => super::publish_namespace::encode_cluster_params(w, version, Some(advert)),
			None => Ok(()),
		}
	}

	fn decode_msg<R: bytes::Buf>(r: &mut R, version: Version) -> Result<Self, DecodeError> {
		Self::decode_body(r, version, false)
	}
}

#[derive(Clone, Debug)]
#[allow(dead_code)]
pub struct PublishBlocked<'a> {
	pub suffix: Path<'a>,
	pub track_name: Cow<'a, str>,
}

impl Message for PublishBlocked<'_> {
	const ID: u64 = 0x0F;

	fn encode_msg<W: bytes::BufMut>(&self, w: &mut W, version: Version) -> Result<(), EncodeError> {
		assert!(version == Version::Draft17, "PublishBlocked is draft17 only");
		encode_namespace(w, &self.suffix, version)?;
		self.track_name.encode(w, version)?;
		Ok(())
	}

	fn decode_msg<R: bytes::Buf>(r: &mut R, version: Version) -> Result<Self, DecodeError> {
		if version != Version::Draft17 {
			return Err(DecodeError::Unsupported);
		}
		let suffix = decode_namespace(r, version)?;
		let track_name = Cow::<str>::decode(r, version)?;
		Ok(Self { suffix, track_name })
	}
}

#[derive(Clone, Debug)]
pub struct NamespaceDone<'a> {
	pub suffix: Path<'a>,
}

impl Message for NamespaceDone<'_> {
	const ID: u64 = 0x0E;

	fn encode_msg<W: bytes::BufMut>(&self, w: &mut W, version: Version) -> Result<(), EncodeError> {
		encode_namespace(w, &self.suffix, version)?;
		Ok(())
	}

	fn decode_msg<R: bytes::Buf>(r: &mut R, version: Version) -> Result<Self, DecodeError> {
		let suffix = decode_namespace(r, version)?;
		Ok(Self { suffix })
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use bytes::BytesMut;

	fn body<M: Message>(msg: &M, version: Version) -> Vec<u8> {
		let mut buf = BytesMut::new();
		msg.encode_msg(&mut buf, version).unwrap();
		buf.to_vec()
	}

	fn hop_path(ids: &[u64]) -> cluster::HopPath {
		let hops = ids.iter().map(|&id| crate::Hop::new(id).unwrap()).collect::<Vec<_>>();
		cluster::HopPath::new(crate::Hops::try_from(hops).unwrap())
	}

	#[test]
	fn cluster_namespace_round_trips() {
		let version = Version::Draft19;
		let msg = Namespace {
			suffix: Path::new("alice.hang"),
			cluster: Some(cluster::Advert {
				hops: hop_path(&[7, 9]),
				cost: 5,
			}),
		};

		let encoded = body(&msg, version);
		let mut buf = bytes::Bytes::from(encoded.clone());
		let decoded = Namespace::decode_body(&mut buf, version, true).unwrap();
		assert!(buf.is_empty());
		assert_eq!(decoded.suffix.as_str(), "alice.hang");
		assert_eq!(decoded.cluster, msg.cluster);

		let base = Namespace {
			suffix: Path::new("alice.hang"),
			cluster: None,
		};
		let base_encoded = body(&base, version);
		assert!(base_encoded.len() < encoded.len());

		let mut buf = bytes::Bytes::from(encoded);
		let decoded = Namespace::decode_body(&mut buf, version, false).unwrap();
		assert!(decoded.cluster.is_none());
		assert!(!buf.is_empty(), "the parameters were not consumed");
	}

	#[test]
	fn cluster_namespace_omits_zero_cost() {
		let version = Version::Draft19;
		let free = Namespace {
			suffix: Path::new("a"),
			cluster: Some(cluster::Advert {
				hops: hop_path(&[7]),
				cost: 0,
			}),
		};
		let priced = Namespace {
			suffix: Path::new("a"),
			cluster: Some(cluster::Advert {
				hops: hop_path(&[7]),
				cost: 1,
			}),
		};
		assert!(body(&free, version).len() < body(&priced, version).len());

		let mut buf = bytes::Bytes::from(body(&free, version));
		let decoded = Namespace::decode_body(&mut buf, version, true).unwrap();
		assert_eq!(decoded.cluster.unwrap().cost, 0);
	}

	#[test]
	fn cluster_namespace_requires_hop_path() {
		let version = Version::Draft19;
		let mut buf = BytesMut::new();
		encode_namespace(&mut buf, &Path::new("a"), version).unwrap();
		0u64.encode(&mut buf, version).unwrap();

		let mut bytes = buf.freeze();
		assert!(matches!(
			Namespace::decode_body(&mut bytes, version, true),
			Err(DecodeError::InvalidValue)
		));
	}

	#[test]
	fn cluster_params_rejected_when_not_negotiated() {
		let version = Version::Draft19;
		let msg = super::super::PublishNamespace {
			request_id: RequestId(1),
			track_namespace: Path::new("a"),
			cluster: Some(cluster::Advert {
				hops: hop_path(&[7]),
				cost: 0,
			}),
		};

		let mut buf = BytesMut::new();
		msg.encode_msg(&mut buf, version).unwrap();
		let mut bytes = buf.freeze();
		assert!(super::super::PublishNamespace::decode_body(&mut bytes, version, false).is_err());
	}

	#[test]
	fn message_ids() {
		assert_eq!(SubscribeNamespaceLegacy::ID, 0x11);
		assert_eq!(SubscribeNamespace::ID, 0x50);
	}

	#[test]
	fn draft18_omits_subscribe_options() {
		let modern = SubscribeNamespace {
			request_id: RequestId(0),
			namespace: Path::default(),
			hidden: false,
		};
		assert_eq!(body(&modern, Version::Draft18), vec![0x00, 0x00, 0x00]);

		let legacy = SubscribeNamespaceLegacy {
			request_id: RequestId(0),
			namespace: Path::default(),
			subscribe_options: 0x01,
			hidden: false,
		};
		assert!(body(&legacy, Version::Draft17).len() > body(&modern, Version::Draft18).len());
	}

	#[test]
	fn modern_round_trips() {
		let msg = SubscribeNamespace {
			request_id: RequestId(4),
			namespace: Path::new("example/meeting"),
			hidden: false,
		};
		let mut buf = bytes::Bytes::from(body(&msg, Version::Draft18));
		let decoded = SubscribeNamespace::decode_msg(&mut buf, Version::Draft18).unwrap();
		assert!(buf.is_empty());
		assert_eq!(decoded.request_id, RequestId(4));
		assert_eq!(decoded.namespace.as_str(), "example/meeting");
	}

	#[test]
	fn hidden_round_trips() {
		for hidden in [false, true] {
			let msg = SubscribeNamespace {
				request_id: RequestId(4),
				namespace: Path::new("example"),
				hidden,
			};
			let mut buf = bytes::Bytes::from(body(&msg, Version::Draft18));
			assert_eq!(
				SubscribeNamespace::decode_msg(&mut buf, Version::Draft18)
					.unwrap()
					.hidden,
				hidden
			);

			for version in [Version::Draft14, Version::Draft16, Version::Draft17] {
				let msg = SubscribeNamespaceLegacy {
					request_id: RequestId(4),
					namespace: Path::new("example"),
					subscribe_options: 0x01,
					hidden,
				};
				let mut buf = bytes::Bytes::from(body(&msg, version));
				let decoded = SubscribeNamespaceLegacy::decode_msg(&mut buf, version).unwrap();
				assert_eq!(decoded.hidden, hidden, "{version:?}");
			}
		}
	}

	#[test]
	fn legacy_round_trips() {
		for version in [Version::Draft16, Version::Draft17] {
			let msg = SubscribeNamespaceLegacy {
				request_id: RequestId(4),
				namespace: Path::new("example/meeting"),
				subscribe_options: 0x01,
				hidden: false,
			};
			let mut buf = bytes::Bytes::from(body(&msg, version));
			let decoded = SubscribeNamespaceLegacy::decode_msg(&mut buf, version).unwrap();
			assert!(buf.is_empty(), "trailing bytes for {version:?}");
			assert_eq!(decoded.request_id, RequestId(4));
			assert_eq!(decoded.namespace.as_str(), "example/meeting");
			assert_eq!(decoded.subscribe_options, 0x01);
		}
	}

	#[test]
	fn rejects_wrong_version() {
		for version in [Version::Draft14, Version::Draft16, Version::Draft17] {
			let mut buf = bytes::Bytes::from(vec![0x00, 0x00, 0x00]);
			assert!(matches!(
				SubscribeNamespace::decode_msg(&mut buf, version),
				Err(DecodeError::Version)
			));
		}

		let mut buf = bytes::Bytes::from(vec![0x00, 0x00, 0x00]);
		assert!(matches!(
			SubscribeNamespaceLegacy::decode_msg(&mut buf, Version::Draft18),
			Err(DecodeError::Version)
		));
	}
}
