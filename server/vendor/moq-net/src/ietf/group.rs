use crate::coding::{Decode, DecodeError, Encode, EncodeError};
use crate::{Timescale, Timestamp};

use num_enum::{IntoPrimitive, TryFromPrimitive};

use super::Version;
use crate::ietf::Param;

const PROP_TIMESCALE: u64 = 0x08;
const PROP_TIMESTAMP: u64 = 0x10;

const PROP_TIMESTAMP_DRAFT03: u64 = 0x06;

pub fn encode_object_time<W: bytes::BufMut>(
	w: &mut W,
	timestamp: Timestamp,
	timescale: Timescale,
	version: Version,
) -> Result<(), EncodeError> {
	let timestamp = timestamp.convert(timescale).map_err(|_| EncodeError::BoundsExceeded)?;
	encode_object_property_type(w, PROP_TIMESTAMP, 0, version)?;
	timestamp.value().encode(w, version)?;
	Ok(())
}

fn encode_object_property_type<W: bytes::BufMut>(
	w: &mut W,
	kind: u64,
	prev: u64,
	version: Version,
) -> Result<(), EncodeError> {
	let encoded = match version {
		Version::Draft14 | Version::Draft15 => kind,
		_ => kind.checked_sub(prev).ok_or(EncodeError::BoundsExceeded)?,
	};
	encoded.encode(w, version)
}

pub fn decode_object_time<R: bytes::Buf>(
	r: &mut R,
	timescale: Timescale,
	version: Version,
) -> Result<Option<Timestamp>, DecodeError> {
	let mut timestamp: Option<u64> = None;
	let mut override_scale: Option<u64> = None;
	let mut prev_type: u64 = 0;
	let mut first = true;

	while r.has_remaining() {
		let step = u64::decode(r, version)?;
		let abs = match version {
			Version::Draft14 | Version::Draft15 => step,
			_ if first => step,
			_ => prev_type.checked_add(step).ok_or(DecodeError::BoundsExceeded)?,
		};
		first = false;
		prev_type = abs;

		if abs % 2 == 0 {
			let value = u64::decode(r, version)?;
			match abs {
				PROP_TIMESTAMP | PROP_TIMESTAMP_DRAFT03 => timestamp = Some(value),
				PROP_TIMESCALE => override_scale = Some(value),
				_ => {}
			}
		} else {
			let len = u64::decode(r, version)? as usize;
			if r.remaining() < len {
				return Err(DecodeError::Short);
			}
			r.advance(len);
		}
	}

	let Some(value) = timestamp else {
		return Ok(None);
	};
	let scale = match override_scale {
		Some(s) => Timescale::new(s).map_err(|_| DecodeError::InvalidValue)?,
		None => timescale,
	};
	Ok(Some(
		Timestamp::new(value, scale).map_err(|_| DecodeError::InvalidValue)?,
	))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, TryFromPrimitive, IntoPrimitive)]
#[repr(u8)]
pub enum GroupOrder {
	Any = 0x0,
	Ascending = 0x1,
	Descending = 0x2,
}

impl GroupOrder {
	pub fn any_to_descending(self) -> Self {
		match self {
			Self::Any => Self::Descending,
			other => other,
		}
	}
}

impl Encode<Version> for GroupOrder {
	fn encode<W: bytes::BufMut>(&self, w: &mut W, version: Version) -> Result<(), EncodeError> {
		u8::from(*self).encode(w, version)?;
		Ok(())
	}
}

impl Decode<Version> for GroupOrder {
	fn decode<R: bytes::Buf>(r: &mut R, version: Version) -> Result<Self, DecodeError> {
		Self::try_from(u8::decode(r, version)?).map_err(|_| DecodeError::InvalidValue)
	}
}

impl Param for GroupOrder {
	fn param_encode<W: bytes::BufMut>(&self, w: &mut W, version: Version) -> Result<(), EncodeError> {
		u8::from(*self).param_encode(w, version)
	}

	fn param_decode<R: bytes::Buf>(r: &mut R, version: Version) -> Result<Self, DecodeError> {
		let v = u8::param_decode(r, version)?;
		Ok(GroupOrder::try_from(v)
			.unwrap_or(GroupOrder::Descending)
			.any_to_descending())
	}
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupFlags {
	pub has_extensions: bool,

	pub has_subgroup: bool,

	pub has_subgroup_object: bool,

	pub has_end: bool,

	pub has_priority: bool,

	pub first_object: bool,
}

impl GroupFlags {
	pub const START: u64 = 0x10;
	pub const END: u64 = 0x1d;

	pub const START_NO_PRIORITY: u64 = 0x30;
	pub const END_NO_PRIORITY: u64 = 0x3d;

	pub const FIRST_OBJECT_BIT: u64 = 0x40;

	pub fn encode(&self, version: Version) -> Result<u64, EncodeError> {
		if self.has_subgroup && self.has_subgroup_object {
			return Err(EncodeError::InvalidState);
		}

		let base = if self.has_priority {
			Self::START
		} else {
			Self::START_NO_PRIORITY
		};
		let mut id: u64 = base;
		if self.has_extensions {
			id |= 0x01;
		}
		if self.has_subgroup_object {
			id |= 0x02;
		}
		if self.has_subgroup {
			id |= 0x04;
		}
		if self.has_end {
			id |= 0x08;
		}
		if self.first_object
			&& !matches!(
				version,
				Version::Draft14 | Version::Draft15 | Version::Draft16 | Version::Draft17
			) {
			id |= Self::FIRST_OBJECT_BIT;
		}
		Ok(id)
	}

	pub fn decode(id: u64, version: Version) -> Result<Self, DecodeError> {
		let legacy = matches!(
			version,
			Version::Draft14 | Version::Draft15 | Version::Draft16 | Version::Draft17
		);
		let first_object = legacy || (id & Self::FIRST_OBJECT_BIT) != 0;
		let id = if legacy { id } else { id & !Self::FIRST_OBJECT_BIT };

		let (has_priority, base_id) = if (Self::START..=Self::END).contains(&id) {
			(true, id)
		} else if (Self::START_NO_PRIORITY..=Self::END_NO_PRIORITY).contains(&id) {
			(false, id - (Self::START_NO_PRIORITY - Self::START))
		} else {
			return Err(DecodeError::InvalidValue);
		};

		let has_extensions = (base_id & 0x01) != 0;
		let has_subgroup_object = (base_id & 0x02) != 0;
		let has_subgroup = (base_id & 0x04) != 0;
		let has_end = (base_id & 0x08) != 0;

		if has_subgroup && has_subgroup_object {
			return Err(DecodeError::InvalidValue);
		}

		Ok(Self {
			first_object,
			has_extensions,
			has_subgroup,
			has_subgroup_object,
			has_end,
			has_priority,
		})
	}
}

impl Default for GroupFlags {
	fn default() -> Self {
		Self {
			has_extensions: false,
			has_subgroup: false,
			has_subgroup_object: false,
			has_end: true,
			has_priority: true,
			first_object: true,
		}
	}
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupHeader {
	pub track_alias: u64,
	pub group_id: u64,
	pub sub_group_id: u64,
	pub publisher_priority: u8,
	pub flags: GroupFlags,
}

impl Encode<Version> for GroupHeader {
	fn encode<W: bytes::BufMut>(&self, w: &mut W, version: Version) -> Result<(), EncodeError> {
		tracing::trace!(?self, "encoding group header");
		self.flags.encode(version)?.encode(w, version)?;
		self.track_alias.encode(w, version)?;
		self.group_id.encode(w, version)?;

		if !self.flags.has_subgroup && self.sub_group_id != 0 {
			return Err(EncodeError::InvalidState);
		}

		if self.flags.has_subgroup {
			self.sub_group_id.encode(w, version)?;
		}

		if self.flags.has_priority {
			self.publisher_priority.encode(w, version)?;
		}
		Ok(())
	}
}

impl Decode<Version> for GroupHeader {
	fn decode<R: bytes::Buf>(r: &mut R, version: Version) -> Result<Self, DecodeError> {
		let flags = GroupFlags::decode(u64::decode(r, version)?, version)?;
		let track_alias = u64::decode(r, version)?;
		let group_id = u64::decode(r, version)?;

		let sub_group_id = match flags.has_subgroup {
			true => u64::decode(r, version)?,
			false => 0,
		};

		let publisher_priority = if flags.has_priority {
			u8::decode(r, version)?
		} else {
			128
		};

		let result = Self {
			track_alias,
			group_id,
			sub_group_id,
			publisher_priority,
			flags,
		};
		tracing::trace!(?result, "decoded group header");
		Ok(result)
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	use bytes::Buf;

	#[test]
	fn test_object_time_roundtrip() {
		let ts = Timestamp::new(96_000, Timescale::MICRO).unwrap();
		let mut buf = bytes::BytesMut::new();
		encode_object_time(&mut buf, ts, Timescale::MICRO, Version::Draft18).unwrap();

		let mut bytes = buf.freeze();
		let decoded = decode_object_time(&mut bytes, Timescale::MICRO, Version::Draft18)
			.unwrap()
			.unwrap();
		assert_eq!(decoded.value(), 96_000);
		assert_eq!(decoded.scale(), Timescale::MICRO);
		assert!(!bytes.has_remaining());
	}

	#[test]
	fn test_object_time_converts_into_the_track_scale() {
		let ts = Timestamp::new(2_000, Timescale::MILLI).unwrap();
		let mut buf = bytes::BytesMut::new();
		encode_object_time(&mut buf, ts, Timescale::MICRO, Version::Draft18).unwrap();

		let mut bytes = buf.clone().freeze();
		assert_eq!(u64::decode(&mut bytes, Version::Draft18).unwrap(), PROP_TIMESTAMP);
		assert_eq!(u64::decode(&mut bytes, Version::Draft18).unwrap(), 2_000_000);
		assert!(!bytes.has_remaining());

		let mut bytes = buf.freeze();
		let decoded = decode_object_time(&mut bytes, Timescale::MICRO, Version::Draft18)
			.unwrap()
			.unwrap();
		assert_eq!(decoded.value(), 2_000_000);
		assert_eq!(decoded.scale(), Timescale::MICRO);
	}

	#[test]
	fn test_object_time_omits_the_timescale() {
		let ts = Timestamp::new(96_000, Timescale::MILLI).unwrap();
		let mut buf = bytes::BytesMut::new();
		encode_object_time(&mut buf, ts, Timescale::MILLI, Version::Draft16).unwrap();

		let mut bytes = buf.freeze();
		assert_eq!(u64::decode(&mut bytes, Version::Draft16).unwrap(), PROP_TIMESTAMP);
		assert_eq!(u64::decode(&mut bytes, Version::Draft16).unwrap(), 96_000);
		assert!(!bytes.has_remaining());
	}

	#[test]
	fn test_object_time_legacy_uses_absolute_types() {
		let ts = Timestamp::new(96_000, Timescale::MILLI).unwrap();
		let mut buf = bytes::BytesMut::new();
		encode_object_time(&mut buf, ts, Timescale::MILLI, Version::Draft15).unwrap();

		let mut bytes = buf.freeze();
		assert_eq!(u64::decode(&mut bytes, Version::Draft15).unwrap(), PROP_TIMESTAMP);
		assert_eq!(u64::decode(&mut bytes, Version::Draft15).unwrap(), 96_000);
		assert!(!bytes.has_remaining());
	}

	#[test]
	fn test_object_time_honors_an_object_scope_timescale() {
		let mut buf = bytes::BytesMut::new();
		PROP_TIMESCALE.encode(&mut buf, Version::Draft18).unwrap();
		u64::from(Timescale::MILLI).encode(&mut buf, Version::Draft18).unwrap();
		(PROP_TIMESTAMP - PROP_TIMESCALE)
			.encode(&mut buf, Version::Draft18)
			.unwrap();
		42u64.encode(&mut buf, Version::Draft18).unwrap();

		let mut bytes = buf.freeze();
		let decoded = decode_object_time(&mut bytes, Timescale::MICRO, Version::Draft18)
			.unwrap()
			.unwrap();
		assert_eq!(decoded.value(), 42);
		assert_eq!(decoded.scale(), Timescale::MILLI);
	}

	#[test]
	fn test_object_time_defaults_to_the_track_scale() {
		let mut buf = bytes::BytesMut::new();
		PROP_TIMESTAMP.encode(&mut buf, Version::Draft18).unwrap();
		1234u64.encode(&mut buf, Version::Draft18).unwrap();

		let mut bytes = buf.freeze();
		let decoded = decode_object_time(&mut bytes, Timescale::MILLI, Version::Draft18)
			.unwrap()
			.unwrap();
		assert_eq!(decoded.value(), 1234);
		assert_eq!(decoded.scale(), Timescale::MILLI);
	}

	#[test]
	fn test_object_time_decodes_draft03_timestamp() {
		let mut buf = bytes::BytesMut::new();
		PROP_TIMESTAMP_DRAFT03.encode(&mut buf, Version::Draft18).unwrap();
		777u64.encode(&mut buf, Version::Draft18).unwrap();

		let mut bytes = buf.freeze();
		let decoded = decode_object_time(&mut bytes, Timescale::MICRO, Version::Draft18)
			.unwrap()
			.unwrap();
		assert_eq!(decoded.value(), 777);
		assert_eq!(decoded.scale(), Timescale::MICRO);
	}

	#[test]
	fn test_object_time_absent() {
		let mut empty = bytes::Bytes::new();
		assert!(
			decode_object_time(&mut empty, Timescale::MICRO, Version::Draft18)
				.unwrap()
				.is_none()
		);
	}

	#[test]
	fn test_group_flags_spec_table() {
		let flags = GroupFlags::decode(0x10, Version::Draft14).unwrap();
		assert!(!flags.has_subgroup);
		assert!(!flags.has_subgroup_object);
		assert!(!flags.has_extensions);
		assert!(!flags.has_end);
		assert!(flags.has_priority);
		assert_eq!(flags.encode(Version::Draft14).unwrap(), 0x10);

		let flags = GroupFlags::decode(0x11, Version::Draft14).unwrap();
		assert!(!flags.has_subgroup);
		assert!(!flags.has_subgroup_object);
		assert!(flags.has_extensions);
		assert!(!flags.has_end);
		assert_eq!(flags.encode(Version::Draft14).unwrap(), 0x11);

		let flags = GroupFlags::decode(0x12, Version::Draft14).unwrap();
		assert!(!flags.has_subgroup);
		assert!(flags.has_subgroup_object);
		assert!(!flags.has_extensions);
		assert!(!flags.has_end);
		assert_eq!(flags.encode(Version::Draft14).unwrap(), 0x12);

		let flags = GroupFlags::decode(0x13, Version::Draft14).unwrap();
		assert!(!flags.has_subgroup);
		assert!(flags.has_subgroup_object);
		assert!(flags.has_extensions);
		assert!(!flags.has_end);
		assert_eq!(flags.encode(Version::Draft14).unwrap(), 0x13);

		let flags = GroupFlags::decode(0x14, Version::Draft14).unwrap();
		assert!(flags.has_subgroup);
		assert!(!flags.has_subgroup_object);
		assert!(!flags.has_extensions);
		assert!(!flags.has_end);
		assert_eq!(flags.encode(Version::Draft14).unwrap(), 0x14);

		let flags = GroupFlags::decode(0x15, Version::Draft14).unwrap();
		assert!(flags.has_subgroup);
		assert!(!flags.has_subgroup_object);
		assert!(flags.has_extensions);
		assert!(!flags.has_end);
		assert_eq!(flags.encode(Version::Draft14).unwrap(), 0x15);

		let flags = GroupFlags::decode(0x18, Version::Draft14).unwrap();
		assert!(!flags.has_subgroup);
		assert!(!flags.has_subgroup_object);
		assert!(!flags.has_extensions);
		assert!(flags.has_end);
		assert_eq!(flags.encode(Version::Draft14).unwrap(), 0x18);

		let flags = GroupFlags::decode(0x19, Version::Draft14).unwrap();
		assert!(!flags.has_subgroup);
		assert!(!flags.has_subgroup_object);
		assert!(flags.has_extensions);
		assert!(flags.has_end);
		assert_eq!(flags.encode(Version::Draft14).unwrap(), 0x19);

		let flags = GroupFlags::decode(0x1A, Version::Draft14).unwrap();
		assert!(!flags.has_subgroup);
		assert!(flags.has_subgroup_object);
		assert!(!flags.has_extensions);
		assert!(flags.has_end);
		assert_eq!(flags.encode(Version::Draft14).unwrap(), 0x1A);

		let flags = GroupFlags::decode(0x1B, Version::Draft14).unwrap();
		assert!(!flags.has_subgroup);
		assert!(flags.has_subgroup_object);
		assert!(flags.has_extensions);
		assert!(flags.has_end);
		assert_eq!(flags.encode(Version::Draft14).unwrap(), 0x1B);

		let flags = GroupFlags::decode(0x1C, Version::Draft14).unwrap();
		assert!(flags.has_subgroup);
		assert!(!flags.has_subgroup_object);
		assert!(!flags.has_extensions);
		assert!(flags.has_end);
		assert_eq!(flags.encode(Version::Draft14).unwrap(), 0x1C);

		let flags = GroupFlags::decode(0x1D, Version::Draft14).unwrap();
		assert!(flags.has_subgroup);
		assert!(!flags.has_subgroup_object);
		assert!(flags.has_extensions);
		assert!(flags.has_end);
		assert_eq!(flags.encode(Version::Draft14).unwrap(), 0x1D);

		assert!(GroupFlags::decode(0x16, Version::Draft14).is_err());
	}

	#[test]
	fn test_group_flags_no_priority_range() {
		let flags = GroupFlags::decode(0x30, Version::Draft14).unwrap();
		assert!(!flags.has_priority);
		assert!(!flags.has_subgroup);
		assert!(!flags.has_extensions);
		assert!(!flags.has_end);
		assert_eq!(flags.encode(Version::Draft14).unwrap(), 0x30);

		let flags = GroupFlags::decode(0x38, Version::Draft14).unwrap();
		assert!(!flags.has_priority);
		assert!(flags.has_end);
		assert_eq!(flags.encode(Version::Draft14).unwrap(), 0x38);

		let flags = GroupFlags::decode(0x3D, Version::Draft14).unwrap();
		assert!(!flags.has_priority);
		assert!(flags.has_subgroup);
		assert!(flags.has_extensions);
		assert!(flags.has_end);
		assert_eq!(flags.encode(Version::Draft14).unwrap(), 0x3D);

		assert!(GroupFlags::decode(0x36, Version::Draft14).is_err());
	}

	#[test]
	fn test_first_object_bit_draft18() {
		let flags = GroupFlags::default();
		let encoded = flags.encode(Version::Draft18).unwrap();
		assert_eq!(encoded & GroupFlags::FIRST_OBJECT_BIT, GroupFlags::FIRST_OBJECT_BIT);
		let v17 = flags.encode(Version::Draft17).unwrap();
		assert_eq!(encoded, v17 | GroupFlags::FIRST_OBJECT_BIT);

		let decoded = GroupFlags::decode(v17 | GroupFlags::FIRST_OBJECT_BIT, Version::Draft18).unwrap();
		assert_eq!(decoded, flags);

		assert!(GroupFlags::decode(v17 | GroupFlags::FIRST_OBJECT_BIT, Version::Draft17).is_err());
	}

	#[test]
	fn first_object_round_trips() {
		for version in [Version::Draft18, Version::Draft19, Version::Draft20] {
			for first_object in [true, false] {
				let flags = GroupFlags {
					first_object,
					..Default::default()
				};
				let encoded = flags.encode(version).unwrap();
				assert_eq!(
					(encoded & GroupFlags::FIRST_OBJECT_BIT) != 0,
					first_object,
					"{version} {first_object}"
				);
				assert_eq!(GroupFlags::decode(encoded, version).unwrap().first_object, first_object);
			}
		}
	}

	#[test]
	fn older_drafts_have_no_first_object_signal() {
		for version in [Version::Draft14, Version::Draft15, Version::Draft16, Version::Draft17] {
			let flags = GroupFlags {
				first_object: false,
				..Default::default()
			};
			let encoded = flags.encode(version).unwrap();
			assert_eq!(encoded & GroupFlags::FIRST_OBJECT_BIT, 0, "{version}");
			assert!(GroupFlags::decode(encoded, version).unwrap().first_object, "{version}");
		}
	}

	#[test]
	fn test_draft19_matches_draft18() {
		for flags in [
			GroupFlags::default(),
			GroupFlags {
				has_subgroup: true,
				has_extensions: true,
				has_end: true,
				has_subgroup_object: false,
				has_priority: false,
				first_object: true,
			},
		] {
			let v18 = flags.encode(Version::Draft18).unwrap();
			let v19 = flags.encode(Version::Draft19).unwrap();
			assert_eq!(v18, v19, "draft-19 must encode the subgroup header like draft-18");
			assert_eq!(GroupFlags::decode(v19, Version::Draft19).unwrap(), flags);
		}
	}

	#[test]
	fn test_draft18_extended_range() {
		let flags = GroupFlags::decode(0x70, Version::Draft18).unwrap();
		assert!(!flags.has_priority);
		assert!(!flags.has_subgroup);
		assert!(!flags.has_extensions);
		assert!(!flags.has_end);

		let flags = GroupFlags::decode(0x7D, Version::Draft18).unwrap();
		assert!(!flags.has_priority);
		assert!(flags.has_subgroup);
		assert!(flags.has_extensions);
		assert!(flags.has_end);
	}

	#[test]
	fn test_draft18_group_header_passes_stream_classifier() {
		let header = GroupHeader {
			track_alias: 1,
			group_id: 0,
			sub_group_id: 0,
			publisher_priority: 0,
			flags: GroupFlags::default(),
		};

		let mut buf = bytes::BytesMut::new();
		header.encode(&mut buf, Version::Draft18).unwrap();
		let type_byte = buf[0] as u64;

		assert_eq!(
			type_byte & 0x90,
			0x10,
			"draft-18 SUBGROUP_HEADER type 0x{type_byte:02x} not recognized by uni-stream classifier",
		);
	}
}
