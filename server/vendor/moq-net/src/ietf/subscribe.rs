use std::borrow::Cow;

use crate::{
	Path,
	coding::*,
	ietf::{Fill, Filter, GroupOrder, Location, Param, Parameters, Properties, RequestId},
};

use super::Message;
use super::namespace::{decode_namespace, encode_namespace};

use super::Version;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IncludeProperties(pub bool);

impl Param for IncludeProperties {
	fn param_encode<W: bytes::BufMut>(&self, w: &mut W, version: Version) -> Result<(), EncodeError> {
		vec![u8::from(self.0)].encode(w, version)
	}

	fn param_decode<R: bytes::Buf>(r: &mut R, version: Version) -> Result<Self, DecodeError> {
		match Vec::<u8>::decode(r, version)?[..] {
			[0] => Ok(Self(false)),
			[1] => Ok(Self(true)),
			_ => Err(DecodeError::InvalidValue),
		}
	}
}

#[derive(Clone, Debug)]
pub struct Subscribe<'a> {
	pub request_id: RequestId,
	pub track_namespace: Path<'a>,
	pub track_name: Cow<'a, str>,
	pub subscriber_priority: u8,
	pub group_order: GroupOrder,
	pub filter: Filter,
	pub fill: Option<Fill>,
	pub properties_wanted: bool,
}

impl Message for Subscribe<'_> {
	const ID: u64 = 0x03;

	fn decode_msg<R: bytes::Buf>(r: &mut R, version: Version) -> Result<Self, DecodeError> {
		let request_id = RequestId::decode(r, version)?;
		if version == Version::Draft17 {
			let _required_request_id_delta = u64::decode(r, version)?;
		}
		let track_namespace = decode_namespace(r, version)?;
		let track_name = Cow::<str>::decode(r, version)?;

		match version {
			Version::Draft14 => {
				let subscriber_priority = u8::decode(r, version)?;
				let group_order = GroupOrder::decode(r, version)?;

				let forward = bool::decode(r, version)?;
				if !forward {
					return Err(DecodeError::Unsupported);
				}

				let filter = Filter::decode(r, version)?;

				let _params = Parameters::decode(r, version)?;

				Ok(Self {
					request_id,
					track_namespace,
					track_name,
					subscriber_priority,
					group_order,
					filter,
					fill: None,
					properties_wanted: true,
				})
			}
			_ => {
				decode_params!(r, version,
					0x02 => _object_delivery_timeout: Option<u64>,
					0x04 => rendezvous_timeout: Option<u64>,
					0x06 => _subgroup_delivery_timeout: Option<u64>,
					0x10 => forward: Option<bool>,
					0x20 => subscriber_priority: Option<u8>,
					0x21 => filter: Option<Filter>,
					0x22 => group_order: Option<GroupOrder>,
					0x23 => fill: Option<Fill>,
					0x35 => include_properties: Option<IncludeProperties>,
				);

				if (fill.is_some() || include_properties.is_some()) && !Filter::is_draft20(version) {
					return Err(DecodeError::InvalidValue);
				}

				let properties_wanted = include_properties.is_none_or(|p| p.0);

				if rendezvous_timeout.is_some() && matches!(version, Version::Draft15 | Version::Draft16) {
					return Err(DecodeError::InvalidValue);
				}

				let _ = rendezvous_timeout;

				if forward == Some(false) {
					return Err(DecodeError::Unsupported);
				}

				let subscriber_priority = subscriber_priority.unwrap_or(128);
				let group_order = group_order.unwrap_or(GroupOrder::Descending);
				let filter = filter.unwrap_or(Filter::Unfiltered);

				Ok(Self {
					request_id,
					track_namespace,
					track_name,
					subscriber_priority,
					group_order,
					filter,
					fill,
					properties_wanted,
				})
			}
		}
	}

	fn encode_msg<W: bytes::BufMut>(&self, w: &mut W, version: Version) -> Result<(), EncodeError> {
		self.request_id.encode(w, version)?;
		if version == Version::Draft17 {
			0u64.encode(w, version)?;
		}
		encode_namespace(w, &self.track_namespace, version)?;
		self.track_name.encode(w, version)?;

		match version {
			Version::Draft14 => {
				self.subscriber_priority.encode(w, version)?;
				self.group_order.encode(w, version)?;
				true.encode(w, version)?;

				self.filter.encode(w, version)?;
				0u8.encode(w, version)?;
			}
			_ => {
				let fill = self.fill.filter(|_| Filter::is_draft20(version));

				let include_properties =
					(!self.properties_wanted && Filter::is_draft20(version)).then_some(IncludeProperties(false));

				encode_params!(w, version,
					0x10 => true,
					0x20 => self.subscriber_priority,
					0x21 => self.filter,
					0x22 => self.group_order,
					0x23 => fill,
					0x35 => include_properties,
				);
			}
		}

		Ok(())
	}
}

#[derive(Clone, Debug)]
pub struct SubscribeOk {
	pub request_id: Option<RequestId>,
	pub track_alias: u64,

	pub largest: Option<Location>,

	pub properties: Properties,
}

impl Message for SubscribeOk {
	const ID: u64 = 0x04;

	fn encode_msg<W: bytes::BufMut>(&self, w: &mut W, version: Version) -> Result<(), EncodeError> {
		if matches!(version, Version::Draft14 | Version::Draft15 | Version::Draft16) {
			self.request_id
				.expect("request_id required for draft14-16")
				.encode(w, version)?;
		} else {
			assert!(self.request_id.is_none(), "request_id must be None for draft17+");
		}
		self.track_alias.encode(w, version)?;

		match version {
			Version::Draft14 => {
				0u64.encode(w, version)?;
				self.properties
					.group_order
					.unwrap_or(GroupOrder::Ascending)
					.encode(w, version)?;
				self.largest.is_some().encode(w, version)?;
				if let Some(largest) = self.largest {
					largest.encode(w, version)?;
				}
				0u8.encode(w, version)?;
			}
			_ => {
				let group_order = match version {
					Version::Draft15 => self.properties.group_order,
					_ => None,
				};

				encode_params!(w, version,
					0x09 => self.largest,
					0x22 => group_order,
				);

				self.properties.encode(w, version)?;
			}
		}

		Ok(())
	}

	fn decode_msg<R: bytes::Buf>(r: &mut R, version: Version) -> Result<Self, DecodeError> {
		let request_id = if matches!(version, Version::Draft14 | Version::Draft15 | Version::Draft16) {
			Some(RequestId::decode(r, version)?)
		} else {
			None
		};
		let track_alias = u64::decode(r, version)?;
		let mut properties = Properties::default();
		let mut largest = None;

		match version {
			Version::Draft14 => {
				let _expires = u64::decode(r, version)?;

				properties.group_order = Some(GroupOrder::decode(r, version)?.any_to_descending());

				if bool::decode(r, version)? {
					largest = Some(Location::decode(r, version)?);
				}

				let _params = Parameters::decode(r, version)?;
			}
			_ => {
				decode_params!(r, version,
					0x08 => _expires: Option<u64>,
					0x09 => largest: Option<Location>,
					0x22 => group_order: Option<GroupOrder>,
				);
				properties = Properties::decode(r, version)?;
				properties.group_order = properties.group_order.or(group_order);

				return Ok(Self {
					request_id,
					track_alias,
					largest,
					properties,
				});
			}
		}

		Ok(Self {
			request_id,
			track_alias,
			largest,
			properties,
		})
	}
}

#[derive(Clone, Debug)]
pub struct SubscribeError<'a> {
	pub request_id: RequestId,
	pub error_code: u64,
	pub reason_phrase: Cow<'a, str>,
}

impl Message for SubscribeError<'_> {
	const ID: u64 = 0x05;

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
pub struct Unsubscribe {
	pub request_id: RequestId,
}

impl Message for Unsubscribe {
	const ID: u64 = 0x0a;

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
pub struct SubscribeUpdate {
	pub request_id: RequestId,
	pub subscription_request_id: Option<RequestId>,
	pub start_location: Location,
	pub end_group: u64,
	pub subscriber_priority: u8,
	pub forward: bool,
}

impl Message for SubscribeUpdate {
	const ID: u64 = 0x02;

	fn encode_msg<W: bytes::BufMut>(&self, w: &mut W, version: Version) -> Result<(), EncodeError> {
		match version {
			Version::Draft14 => {
				self.request_id.encode(w, version)?;
				self.subscription_request_id
					.expect("subscription_request_id required for draft14")
					.encode(w, version)?;
				self.start_location.encode(w, version)?;
				self.end_group.encode(w, version)?;
				self.subscriber_priority.encode(w, version)?;
				self.forward.encode(w, version)?;
				0u8.encode(w, version)?;
			}
			Version::Draft15 | Version::Draft16 => {
				self.request_id.encode(w, version)?;
				self.subscription_request_id
					.expect("subscription_request_id required for draft15-16")
					.encode(w, version)?;
				encode_params!(w, version,
					0x10 => self.forward,
					0x20 => self.subscriber_priority,
					0x21 => Filter::NextObject,
				);
			}
			_ => {
				assert!(
					self.subscription_request_id.is_none(),
					"subscription_request_id must be None for draft17+"
				);
				self.request_id.encode(w, version)?;
				if matches!(version, Version::Draft17) {
					0u64.encode(w, version)?;
				}
				encode_params!(w, version,
					0x10 => self.forward,
					0x20 => self.subscriber_priority,
					0x21 => Filter::NextObject,
				);
			}
		}

		Ok(())
	}

	fn decode_msg<R: bytes::Buf>(r: &mut R, version: Version) -> Result<Self, DecodeError> {
		match version {
			Version::Draft14 => {
				let request_id = RequestId::decode(r, version)?;
				let subscription_request_id = Some(RequestId::decode(r, version)?);
				let start_location = Location::decode(r, version)?;
				let end_group = u64::decode(r, version)?;
				let subscriber_priority = u8::decode(r, version)?;
				let forward = bool::decode(r, version)?;
				let _parameters = Parameters::decode(r, version)?;

				Ok(Self {
					request_id,
					subscription_request_id,
					start_location,
					end_group,
					subscriber_priority,
					forward,
				})
			}
			Version::Draft15 | Version::Draft16 => {
				let request_id = RequestId::decode(r, version)?;
				let subscription_request_id = Some(RequestId::decode(r, version)?);
				decode_params!(r, version,
					0x02 => _object_delivery_timeout: Option<u64>,
					0x06 => _subgroup_delivery_timeout: Option<u64>,
					0x10 => forward: Option<bool>,
					0x20 => subscriber_priority: Option<u8>,
					0x21 => _filter: Option<Filter>,
				);

				let subscriber_priority = subscriber_priority.unwrap_or(128);
				let forward = forward.unwrap_or(true);

				Ok(Self {
					request_id,
					subscription_request_id,
					start_location: Location { group: 0, object: 0 },
					end_group: 0,
					subscriber_priority,
					forward,
				})
			}
			_ => {
				let request_id = RequestId::decode(r, version)?;
				if matches!(version, Version::Draft17) {
					let _required_request_id_delta = u64::decode(r, version)?;
				}
				decode_params!(r, version,
					0x02 => _object_delivery_timeout: Option<u64>,
					0x06 => _subgroup_delivery_timeout: Option<u64>,
					0x10 => forward: Option<bool>,
					0x20 => subscriber_priority: Option<u8>,
					0x21 => _filter: Option<Filter>,
					0x23 => fill: Option<Fill>,
				);

				if fill.is_some() && !Filter::is_draft20(version) {
					return Err(DecodeError::InvalidValue);
				}

				let subscriber_priority = subscriber_priority.unwrap_or(128);
				let forward = forward.unwrap_or(true);

				Ok(Self {
					request_id,
					subscription_request_id: None,
					start_location: Location { group: 0, object: 0 },
					end_group: 0,
					subscriber_priority,
					forward,
				})
			}
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use bytes::BytesMut;

	fn encode_message<M: Message>(msg: &M, version: Version) -> Vec<u8> {
		let mut buf = BytesMut::new();
		msg.encode_msg(&mut buf, version).unwrap();
		buf.to_vec()
	}

	fn decode_message<M: Message>(bytes: &[u8], version: Version) -> Result<M, DecodeError> {
		let mut buf = bytes::Bytes::from(bytes.to_vec());
		M::decode_msg(&mut buf, version)
	}

	#[test]
	fn test_subscribe_round_trip() {
		let msg = Subscribe {
			request_id: RequestId(1),
			track_namespace: Path::new("test"),
			track_name: "video".into(),
			subscriber_priority: 128,
			group_order: GroupOrder::Descending,
			filter: Filter::NextObject,
			fill: None,
			properties_wanted: true,
		};

		let encoded = encode_message(&msg, Version::Draft14);
		let decoded: Subscribe = decode_message(&encoded, Version::Draft14).unwrap();

		assert_eq!(decoded.request_id, RequestId(1));
		assert_eq!(decoded.track_namespace.as_str(), "test");
		assert_eq!(decoded.track_name, "video");
		assert_eq!(decoded.subscriber_priority, 128);
	}

	#[test]
	fn test_subscribe_round_trip_v15() {
		let msg = Subscribe {
			request_id: RequestId(1),
			track_namespace: Path::new("test"),
			track_name: "video".into(),
			subscriber_priority: 128,
			group_order: GroupOrder::Descending,
			filter: Filter::NextObject,
			fill: None,
			properties_wanted: true,
		};

		let encoded = encode_message(&msg, Version::Draft15);
		let decoded: Subscribe = decode_message(&encoded, Version::Draft15).unwrap();

		assert_eq!(decoded.request_id, RequestId(1));
		assert_eq!(decoded.track_namespace.as_str(), "test");
		assert_eq!(decoded.track_name, "video");
		assert_eq!(decoded.subscriber_priority, 128);
	}

	fn subscribe_with_rendezvous(millis: u64, version: Version) -> Vec<u8> {
		fn build(millis: u64, version: Version) -> Result<Vec<u8>, EncodeError> {
			let mut buf = BytesMut::new();
			RequestId(1).encode(&mut buf, version)?;
			if version == Version::Draft17 {
				0u64.encode(&mut buf, version)?;
			}
			encode_namespace(&mut buf, &Path::new("test"), version)?;
			Cow::Borrowed("video").encode(&mut buf, version)?;
			encode_params!(&mut buf, version,
				0x04 => millis,
			);
			Ok(buf.to_vec())
		}

		build(millis, version).unwrap()
	}

	#[test]
	fn rendezvous_timeout_is_accepted_and_ignored() {
		for version in [Version::Draft17, Version::Draft18, Version::Draft19, Version::Draft20] {
			for millis in [0, 5000] {
				let encoded = subscribe_with_rendezvous(millis, version);
				let msg: Subscribe = decode_message(&encoded, version)
					.unwrap_or_else(|err| panic!("{version} rendezvous {millis}ms: {err}"));
				assert_eq!(msg.track_name, "video");
			}
		}
	}

	#[test]
	fn rendezvous_timeout_is_rejected_before_draft17() {
		for version in [Version::Draft15, Version::Draft16] {
			let encoded = subscribe_with_rendezvous(0, version);
			decode_message::<Subscribe>(&encoded, version).expect_err(&format!("{version} must reject parameter 0x04"));
		}
	}

	fn first_param_key(encoded: &[u8], version: Version) -> Option<u64> {
		let mut buf = bytes::Bytes::copy_from_slice(encoded);
		RequestId::decode(&mut buf, version).unwrap();
		if version == Version::Draft17 {
			u64::decode(&mut buf, version).unwrap();
		}
		decode_namespace(&mut buf, version).unwrap();
		Cow::<str>::decode(&mut buf, version).unwrap();

		let count = u64::decode(&mut buf, version).unwrap();
		(count > 0).then(|| u64::decode(&mut buf, version).unwrap())
	}

	#[test]
	fn rendezvous_timeout_is_never_sent() {
		let msg = Subscribe {
			request_id: RequestId(1),
			track_namespace: Path::new("test"),
			track_name: "video".into(),
			subscriber_priority: 128,
			group_order: GroupOrder::Descending,
			filter: Filter::NextObject,
			fill: None,
			properties_wanted: true,
		};

		for version in [Version::Draft17, Version::Draft18, Version::Draft19, Version::Draft20] {
			assert_eq!(
				first_param_key(&subscribe_with_rendezvous(5000, version), version),
				Some(0x04),
				"{version}: reader missed a planted RENDEZVOUS_TIMEOUT"
			);

			assert_eq!(
				first_param_key(&encode_message(&msg, version), version),
				Some(0x10),
				"{version}: RENDEZVOUS_TIMEOUT must not be advertised"
			);
		}
	}

	#[test]
	fn test_subscribe_nested_namespace() {
		let msg = Subscribe {
			request_id: RequestId(100),
			track_namespace: Path::new("conference/room123"),
			track_name: "audio".into(),
			subscriber_priority: 255,
			group_order: GroupOrder::Descending,
			filter: Filter::NextObject,
			fill: None,
			properties_wanted: true,
		};

		let encoded = encode_message(&msg, Version::Draft14);
		let decoded: Subscribe = decode_message(&encoded, Version::Draft14).unwrap();

		assert_eq!(decoded.track_namespace.as_str(), "conference/room123");
	}

	#[test]
	fn test_subscribe_ok() {
		let msg = SubscribeOk {
			request_id: Some(RequestId(42)),
			track_alias: 42,
			largest: None,
			properties: Properties::default(),
		};

		let encoded = encode_message(&msg, Version::Draft14);
		let decoded: SubscribeOk = decode_message(&encoded, Version::Draft14).unwrap();

		assert_eq!(decoded.request_id, Some(RequestId(42)));
	}

	#[test]
	fn test_subscribe_ok_accepts_largest_object() {
		let payload = [0x04, 0x04, 0x01, 0x09, 0x02, 0x05, 0x00];
		for version in [Version::Draft15, Version::Draft16] {
			let decoded: SubscribeOk = decode_message(&payload, version).unwrap();

			assert_eq!(decoded.request_id, Some(RequestId(4)));
			assert_eq!(decoded.track_alias, 4);
			assert_eq!(decoded.largest, Some(Location { group: 5, object: 0 }), "{version}");
		}
	}

	#[test]
	fn test_subscribe_ok_accepts_largest_object_draft17_on() {
		let payload = [0x04, 0x01, 0x09, 0x05, 0x00];
		for version in [Version::Draft17, Version::Draft18, Version::Draft19, Version::Draft20] {
			let decoded: SubscribeOk = decode_message(&payload, version).unwrap();

			assert_eq!(decoded.request_id, None, "{version}");
			assert_eq!(decoded.track_alias, 4, "{version}");
			assert_eq!(decoded.largest, Some(Location { group: 5, object: 0 }), "{version}");
		}
	}

	#[test]
	fn test_subscribe_ok_largest_object_multibyte_group_draft18() {
		#[rustfmt::skip]
		let payload = [
			0x04,
			0x01,
			0x09,
			0x81, 0xab,
			0x00,
		];

		let decoded: SubscribeOk = decode_message(&payload, Version::Draft18).unwrap();
		assert_eq!(decoded.largest, Some(Location { group: 427, object: 0 }));
	}

	#[test]
	fn test_subscribe_ok_largest_object_wire_vectors() {
		let largest = Some(Location { group: 9, object: 3 });

		for (version, expected) in [
			(Version::Draft14, &[7, 42, 0, 1, 1, 9, 3, 0][..]),
			(Version::Draft16, &[7, 42, 1, 0x09, 0x02, 0x09, 0x03][..]),
			(Version::Draft17, &[42, 1, 0x09, 0x09, 0x03][..]),
			(Version::Draft18, &[42, 1, 0x09, 0x09, 0x03][..]),
			(Version::Draft19, &[42, 1, 0x09, 0x09, 0x03][..]),
			(Version::Draft20, &[42, 1, 0x09, 0x09, 0x03][..]),
		] {
			let msg = SubscribeOk {
				request_id: matches!(version, Version::Draft14 | Version::Draft16).then_some(RequestId(7)),
				track_alias: 42,
				largest,
				properties: Properties::default(),
			};

			assert_eq!(encode_message(&msg, version), expected, "{version}");

			let decoded: SubscribeOk = decode_message(expected, version).unwrap();
			assert_eq!(decoded.largest, largest, "{version}");
		}
	}

	#[test]
	fn test_subscribe_ok_v15() {
		let msg = SubscribeOk {
			request_id: Some(RequestId(42)),
			track_alias: 42,
			largest: None,
			properties: Properties::default(),
		};

		let encoded = encode_message(&msg, Version::Draft15);
		let decoded: SubscribeOk = decode_message(&encoded, Version::Draft15).unwrap();

		assert_eq!(decoded.request_id, Some(RequestId(42)));
		assert_eq!(decoded.track_alias, 42);
	}

	#[test]
	fn test_subscribe_error() {
		let msg = SubscribeError {
			request_id: RequestId(123),
			error_code: 500,
			reason_phrase: "Not found".into(),
		};

		let encoded = encode_message(&msg, Version::Draft14);
		let decoded: SubscribeError = decode_message(&encoded, Version::Draft14).unwrap();

		assert_eq!(decoded.request_id, RequestId(123));
		assert_eq!(decoded.error_code, 500);
		assert_eq!(decoded.reason_phrase, "Not found");
	}

	#[test]
	fn test_unsubscribe() {
		let msg = Unsubscribe {
			request_id: RequestId(999),
		};

		let encoded = encode_message(&msg, Version::Draft14);
		let decoded: Unsubscribe = decode_message(&encoded, Version::Draft14).unwrap();

		assert_eq!(decoded.request_id, RequestId(999));
	}

	#[test]
	fn subscribe_accepts_the_delivery_timeouts() -> Result<(), EncodeError> {
		for version in [Version::Draft19, Version::Draft20] {
			let mut body = Vec::new();
			RequestId(1).encode(&mut body, version)?;
			encode_namespace(&mut body, &crate::Path::new("broadcast"), version)?;
			"video".encode(&mut body, version)?;
			encode_params!(&mut body, version,
				0x02 => 5000u64,
				0x06 => 9000u64,
			);

			let mut buf = bytes::Bytes::from(body);
			Subscribe::decode_msg(&mut buf, version).unwrap_or_else(|e| panic!("{version}: {e}"));
		}
		Ok(())
	}

	#[test]
	fn include_properties_round_trips() {
		for (wanted, version) in [
			(false, Version::Draft20),
			(true, Version::Draft20),
			(true, Version::Draft19),
		] {
			let msg = Subscribe {
				request_id: RequestId(1),
				track_namespace: crate::Path::new("broadcast"),
				track_name: "video".into(),
				subscriber_priority: 128,
				group_order: GroupOrder::Descending,
				filter: Filter::NextObject,
				fill: None,
				properties_wanted: wanted,
			};

			let encoded = encode_message(&msg, version);
			let decoded: Subscribe = decode_message(&encoded, version).unwrap();
			assert_eq!(decoded.properties_wanted, wanted, "{version}");
		}
	}

	#[test]
	fn test_subscribe_rejects_invalid_filter() {
		#[rustfmt::skip]
		let invalid_bytes = vec![
			0x01,
			0x02,
			0x01,
			0x04, 0x74, 0x65, 0x73, 0x74,
			0x05, 0x76, 0x69, 0x64, 0x65, 0x6f,
			0x80,
			0x02,
			0x99,
			0x00,
		];

		let result: Result<Subscribe, _> = decode_message(&invalid_bytes, Version::Draft14);
		assert!(result.is_err());
	}

	#[test]
	fn test_subscribe_update_v15_round_trip() {
		let msg = SubscribeUpdate {
			request_id: RequestId(10),
			subscription_request_id: Some(RequestId(5)),
			start_location: Location { group: 0, object: 0 },
			end_group: 0,
			subscriber_priority: 200,
			forward: true,
		};

		let encoded = encode_message(&msg, Version::Draft15);
		let decoded: SubscribeUpdate = decode_message(&encoded, Version::Draft15).unwrap();

		assert_eq!(decoded.request_id, RequestId(10));
		assert_eq!(decoded.subscription_request_id, Some(RequestId(5)));
		assert_eq!(decoded.subscriber_priority, 200);
		assert!(decoded.forward);
	}

	#[test]
	fn test_subscribe_update_v14_round_trip() {
		let msg = SubscribeUpdate {
			request_id: RequestId(10),
			subscription_request_id: Some(RequestId(5)),
			start_location: Location { group: 1, object: 2 },
			end_group: 100,
			subscriber_priority: 200,
			forward: true,
		};

		let encoded = encode_message(&msg, Version::Draft14);
		let decoded: SubscribeUpdate = decode_message(&encoded, Version::Draft14).unwrap();

		assert_eq!(decoded.request_id, RequestId(10));
		assert_eq!(decoded.subscription_request_id, Some(RequestId(5)));
		assert_eq!(decoded.start_location, Location { group: 1, object: 2 });
		assert_eq!(decoded.end_group, 100);
		assert_eq!(decoded.subscriber_priority, 200);
		assert!(decoded.forward);
	}

	#[test]
	fn test_subscribe_ok_ignores_expires_v14() {
		#[rustfmt::skip]
		let bytes = [
			0x01,
			0x00,
			0x05,
			0x02,
			0x00,
			0x00,
		];

		let decoded: SubscribeOk = decode_message(&bytes, Version::Draft14).unwrap();
		assert_eq!(decoded.request_id, Some(RequestId(1)));
	}

	#[test]
	fn test_subscribe_ok_ignores_expires_aiomoqt() {
		let bytes = [0x03, 0x00, 0x01, 0x08, 0x00];

		let decoded: SubscribeOk = decode_message(&bytes, Version::Draft16).unwrap();
		assert_eq!(decoded.request_id, Some(RequestId(3)));
		assert_eq!(decoded.track_alias, 0);
		assert!(decoded.largest.is_none());
	}

	#[test]
	fn test_subscribe_ok_ignores_expires_libquicr() {
		let bytes = [
			0x02, 0xde, 0x53, 0x15, 0xbf, 0xd6, 0x39, 0x31, 0x88, 0x01, 0x08, 0x00, 0x02, 0x00, 0x02, 0x00, 0x0a, 0x01,
			0x14, 0x01, 0x0e, 0x01,
		];

		let decoded: SubscribeOk = decode_message(&bytes, Version::Draft16).unwrap();
		assert_eq!(decoded.request_id, Some(RequestId(2)));
		assert_eq!(decoded.properties.priority, Some(1));
		assert_eq!(decoded.properties.group_order, Some(GroupOrder::Ascending));
	}

	#[test]
	fn test_subscribe_v17_round_trip() {
		let msg = Subscribe {
			request_id: RequestId(1),
			track_namespace: Path::new("test"),
			track_name: "video".into(),
			subscriber_priority: 128,
			group_order: GroupOrder::Descending,
			filter: Filter::NextObject,
			fill: None,
			properties_wanted: true,
		};

		let encoded = encode_message(&msg, Version::Draft17);
		let decoded: Subscribe = decode_message(&encoded, Version::Draft17).unwrap();

		assert_eq!(decoded.request_id, RequestId(1));
		assert_eq!(decoded.track_namespace.as_str(), "test");
		assert_eq!(decoded.track_name, "video");
		assert_eq!(decoded.subscriber_priority, 128);
	}

	#[test]
	fn test_subscribe_ok_v17_round_trip() {
		let msg = SubscribeOk {
			request_id: None,
			track_alias: 42,
			largest: None,
			properties: Properties::default(),
		};

		let encoded = encode_message(&msg, Version::Draft17);
		let decoded: SubscribeOk = decode_message(&encoded, Version::Draft17).unwrap();

		assert_eq!(decoded.request_id, None);
		assert_eq!(decoded.track_alias, 42);
	}

	#[test]
	fn test_subscribe_update_v17_round_trip() {
		let msg = SubscribeUpdate {
			request_id: RequestId(10),
			subscription_request_id: None,
			start_location: Location { group: 0, object: 0 },
			end_group: 0,
			subscriber_priority: 200,
			forward: true,
		};

		let encoded = encode_message(&msg, Version::Draft17);
		let decoded: SubscribeUpdate = decode_message(&encoded, Version::Draft17).unwrap();

		assert_eq!(decoded.request_id, RequestId(10));
		assert_eq!(decoded.subscription_request_id, None);
		assert_eq!(decoded.subscriber_priority, 200);
		assert!(decoded.forward);
	}

	#[test]
	fn test_subscribe_v18_round_trip() {
		let msg = Subscribe {
			request_id: RequestId(1),
			track_namespace: Path::new("test"),
			track_name: "video".into(),
			subscriber_priority: 128,
			group_order: GroupOrder::Descending,
			filter: Filter::NextObject,
			fill: None,
			properties_wanted: true,
		};

		let encoded = encode_message(&msg, Version::Draft18);
		let decoded: Subscribe = decode_message(&encoded, Version::Draft18).unwrap();

		assert_eq!(decoded.request_id, RequestId(1));
		assert_eq!(decoded.track_namespace.as_str(), "test");
		assert_eq!(decoded.track_name, "video");
		assert_eq!(decoded.subscriber_priority, 128);
	}

	#[test]
	fn test_subscribe_ok_v18_round_trip() {
		let msg = SubscribeOk {
			request_id: None,
			track_alias: 42,
			largest: None,
			properties: Properties::default(),
		};

		let encoded = encode_message(&msg, Version::Draft18);
		let decoded: SubscribeOk = decode_message(&encoded, Version::Draft18).unwrap();

		assert_eq!(decoded.request_id, None);
		assert_eq!(decoded.track_alias, 42);
	}

	#[test]
	fn subscribe_ok_priority_property_bytes_on_every_draft() {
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
			let mut msg = SubscribeOk {
				request_id: matches!(version, Version::Draft14 | Version::Draft15 | Version::Draft16)
					.then_some(RequestId(7)),
				track_alias: 42,
				largest: None,
				properties: Properties::default(),
			};
			let baseline = encode_message(&msg, version);
			msg.properties.priority = Some(37);
			let encoded = encode_message(&msg, version);
			if matches!(version, Version::Draft14 | Version::Draft15 | Version::Draft16) {
				assert_eq!(encoded, baseline, "{version}");
			} else {
				assert_eq!(encoded, [baseline, vec![0x0e, 37]].concat(), "{version}");
				assert_eq!(
					decode_message::<SubscribeOk>(&encoded, version)
						.unwrap()
						.properties
						.priority,
					Some(37)
				);
			}
		}
	}

	#[test]
	fn test_subscribe_ok_v18_group_order_is_a_property() {
		let msg = SubscribeOk {
			request_id: None,
			track_alias: 42,
			largest: None,
			properties: Properties {
				timescale: None,
				priority: None,
				group_order: Some(GroupOrder::Descending),
			},
		};

		#[rustfmt::skip]
		let expected = vec![
			42,
			0,
			0x22,
			0x02,
		];
		assert_eq!(encode_message(&msg, Version::Draft18), expected);

		let decoded: SubscribeOk = decode_message(&expected, Version::Draft18).unwrap();
		assert_eq!(decoded.properties.group_order, Some(GroupOrder::Descending));
	}

	#[test]
	fn test_subscribe_ok_v15_group_order_is_a_parameter() {
		let msg = SubscribeOk {
			request_id: Some(RequestId(7)),
			track_alias: 42,
			largest: None,
			properties: Properties {
				timescale: None,
				priority: None,
				group_order: Some(GroupOrder::Descending),
			},
		};

		#[rustfmt::skip]
		let expected = vec![
			7,
			42,
			1,
			0x22,
			0x02,
		];
		assert_eq!(encode_message(&msg, Version::Draft15), expected);

		let decoded: SubscribeOk = decode_message(&expected, Version::Draft15).unwrap();
		assert_eq!(decoded.properties.group_order, Some(GroupOrder::Descending));
	}

	#[test]
	fn test_subscribe_ok_v16_reads_track_extensions() {
		#[rustfmt::skip]
		let body = vec![
			7,
			42,
			0,
			0x22,
			0x02,
		];

		let mut buf = BytesMut::new();
		(body.len() as u16).encode(&mut buf, Version::Draft16).unwrap();
		buf.extend_from_slice(&body);

		let mut bytes = buf.freeze();
		let decoded = SubscribeOk::decode(&mut bytes, Version::Draft16).unwrap();
		assert_eq!(decoded.track_alias, 42);
		assert_eq!(decoded.properties.group_order, Some(GroupOrder::Descending));
	}

	#[test]
	fn test_subscribe_ok_v18_accepts_group_order_parameter() {
		#[rustfmt::skip]
		let bytes = vec![
			42,
			1,
			0x22,
			0x02,
		];

		let decoded: SubscribeOk = decode_message(&bytes, Version::Draft18).unwrap();
		assert_eq!(decoded.track_alias, 42);
		assert_eq!(decoded.properties.group_order, Some(GroupOrder::Descending));
	}

	#[test]
	fn test_subscribe_update_v18_round_trip() {
		let msg = SubscribeUpdate {
			request_id: RequestId(10),
			subscription_request_id: None,
			start_location: Location { group: 0, object: 0 },
			end_group: 0,
			subscriber_priority: 200,
			forward: true,
		};

		let encoded = encode_message(&msg, Version::Draft18);
		let decoded: SubscribeUpdate = decode_message(&encoded, Version::Draft18).unwrap();

		assert_eq!(decoded.request_id, RequestId(10));
		assert_eq!(decoded.subscription_request_id, None);
		assert_eq!(decoded.subscriber_priority, 200);
		assert!(decoded.forward);
	}

	#[test]
	fn test_subscribe_update_v17_v18_size_differs() {
		let v17_msg = SubscribeUpdate {
			request_id: RequestId(10),
			subscription_request_id: None,
			start_location: Location { group: 0, object: 0 },
			end_group: 0,
			subscriber_priority: 200,
			forward: true,
		};
		let v18_msg = SubscribeUpdate { ..v17_msg.clone() };

		let v17 = encode_message(&v17_msg, Version::Draft17);
		let v18 = encode_message(&v18_msg, Version::Draft18);
		assert_eq!(v17.len(), v18.len() + 1);
	}
}
