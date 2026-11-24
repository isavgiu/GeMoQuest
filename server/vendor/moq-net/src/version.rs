use std::fmt;
use std::str::FromStr;

use crate::{coding, ietf, lite};

pub(crate) const NEGOTIATED: [Version; 3] = [
	Version::Lite(lite::Version::Lite02),
	Version::Lite(lite::Version::Lite01),
	Version::Ietf(ietf::Version::Draft14),
];

pub const ALPNS: &[&str] = &[
	ALPN_LITE_06,
	ALPN_LITE_05,
	ALPN_LITE_04,
	ALPN_LITE_03,
	ALPN_LITE,
	ALPN_22,
	ALPN_21,
	ALPN_20,
	ALPN_19,
	ALPN_18,
	ALPN_17,
	ALPN_16,
	ALPN_15,
	ALPN_14,
];

pub(crate) const ALPN_LITE: &str = "moql";
pub(crate) const ALPN_LITE_03: &str = "moq-lite-03";
pub(crate) const ALPN_LITE_04: &str = "moq-lite-04";
pub(crate) const ALPN_LITE_05: &str = "moq-lite-05";
pub(crate) const ALPN_LITE_06: &str = "moq-lite-06";
pub(crate) const ALPN_LITE_07_WIP: &str = "moq-lite-07-wip";
pub(crate) const ALPN_14: &str = "moq-00";
pub(crate) const ALPN_15: &str = "moqt-15";
pub(crate) const ALPN_16: &str = "moqt-16";
pub(crate) const ALPN_17: &str = "moqt-17";
pub(crate) const ALPN_18: &str = "moqt-18";
pub(crate) const ALPN_19: &str = "moqt-19";
pub(crate) const ALPN_20: &str = "moqt-20";
pub(crate) const ALPN_21: &str = "moqt-21";
pub(crate) const ALPN_22: &str = "moqt-22";

const ALL: [Version; 16] = [
	Version::Lite(lite::Version::Lite07),
	Version::Lite(lite::Version::Lite06),
	Version::Lite(lite::Version::Lite05),
	Version::Lite(lite::Version::Lite04),
	Version::Lite(lite::Version::Lite03),
	Version::Lite(lite::Version::Lite02),
	Version::Lite(lite::Version::Lite01),
	Version::Ietf(ietf::Version::Draft22),
	Version::Ietf(ietf::Version::Draft21),
	Version::Ietf(ietf::Version::Draft20),
	Version::Ietf(ietf::Version::Draft19),
	Version::Ietf(ietf::Version::Draft18),
	Version::Ietf(ietf::Version::Draft17),
	Version::Ietf(ietf::Version::Draft16),
	Version::Ietf(ietf::Version::Draft15),
	Version::Ietf(ietf::Version::Draft14),
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Version {
	Lite(lite::Version),
	Ietf(ietf::Version),
}

impl Version {
	pub fn names() -> impl Iterator<Item = &'static str> {
		ALL.iter().map(Self::as_str)
	}

	pub fn as_str(&self) -> &'static str {
		match self {
			Self::Lite(lite::Version::Lite01) => "moq-lite-01",
			Self::Lite(lite::Version::Lite02) => "moq-lite-02",
			Self::Lite(lite::Version::Lite03) => "moq-lite-03",
			Self::Lite(lite::Version::Lite04) => "moq-lite-04",
			Self::Lite(lite::Version::Lite05) => "moq-lite-05",
			Self::Lite(lite::Version::Lite06) => "moq-lite-06",
			Self::Lite(lite::Version::Lite07) => "moq-lite-07-wip",
			Self::Ietf(ietf::Version::Draft14) => "moq-transport-14",
			Self::Ietf(ietf::Version::Draft15) => "moq-transport-15",
			Self::Ietf(ietf::Version::Draft16) => "moq-transport-16",
			Self::Ietf(ietf::Version::Draft17) => "moq-transport-17",
			Self::Ietf(ietf::Version::Draft18) => "moq-transport-18",
			Self::Ietf(ietf::Version::Draft19) => "moq-transport-19",
			Self::Ietf(ietf::Version::Draft20) => "moq-transport-20",
			Self::Ietf(ietf::Version::Draft21) => "moq-transport-21",
			Self::Ietf(ietf::Version::Draft22) => "moq-transport-22",
		}
	}

	pub fn from_code(code: u64) -> Option<Self> {
		match code {
			0xff0dad01 => Some(Self::Lite(lite::Version::Lite01)),
			0xff0dad02 => Some(Self::Lite(lite::Version::Lite02)),
			0xff0dad03 => Some(Self::Lite(lite::Version::Lite03)),
			0xff0dad04 => Some(Self::Lite(lite::Version::Lite04)),
			0xff0dad05 => Some(Self::Lite(lite::Version::Lite05)),
			0xff0dad06 => Some(Self::Lite(lite::Version::Lite06)),
			0xff0dad07 => Some(Self::Lite(lite::Version::Lite07)),
			0xff00000e => Some(Self::Ietf(ietf::Version::Draft14)),
			0xff00000f => Some(Self::Ietf(ietf::Version::Draft15)),
			0xff000010 => Some(Self::Ietf(ietf::Version::Draft16)),
			0xff000011 => Some(Self::Ietf(ietf::Version::Draft17)),
			0xff000012 => Some(Self::Ietf(ietf::Version::Draft18)),
			0xff000013 => Some(Self::Ietf(ietf::Version::Draft19)),
			0xff000014 => Some(Self::Ietf(ietf::Version::Draft20)),
			0xff000015 => Some(Self::Ietf(ietf::Version::Draft21)),
			0xff000016 => Some(Self::Ietf(ietf::Version::Draft22)),
			_ => None,
		}
	}

	pub fn code(&self) -> u64 {
		match self {
			Self::Lite(lite::Version::Lite01) => 0xff0dad01,
			Self::Lite(lite::Version::Lite02) => 0xff0dad02,
			Self::Lite(lite::Version::Lite03) => 0xff0dad03,
			Self::Lite(lite::Version::Lite04) => 0xff0dad04,
			Self::Lite(lite::Version::Lite05) => 0xff0dad05,
			Self::Lite(lite::Version::Lite06) => 0xff0dad06,
			Self::Lite(lite::Version::Lite07) => 0xff0dad07,
			Self::Ietf(ietf::Version::Draft14) => 0xff00000e,
			Self::Ietf(ietf::Version::Draft15) => 0xff00000f,
			Self::Ietf(ietf::Version::Draft16) => 0xff000010,
			Self::Ietf(ietf::Version::Draft17) => 0xff000011,
			Self::Ietf(ietf::Version::Draft18) => 0xff000012,
			Self::Ietf(ietf::Version::Draft19) => 0xff000013,
			Self::Ietf(ietf::Version::Draft20) => 0xff000014,
			Self::Ietf(ietf::Version::Draft21) => 0xff000015,
			Self::Ietf(ietf::Version::Draft22) => 0xff000016,
		}
	}

	pub fn from_alpn(alpn: &str) -> Option<Self> {
		match alpn {
			ALPN_LITE => None,
			ALPN_LITE_03 => Some(Self::Lite(lite::Version::Lite03)),
			ALPN_LITE_04 => Some(Self::Lite(lite::Version::Lite04)),
			ALPN_LITE_05 => Some(Self::Lite(lite::Version::Lite05)),
			ALPN_LITE_06 => Some(Self::Lite(lite::Version::Lite06)),
			ALPN_LITE_07_WIP => Some(Self::Lite(lite::Version::Lite07)),
			ALPN_14 => Some(Self::Ietf(ietf::Version::Draft14)),
			ALPN_15 => Some(Self::Ietf(ietf::Version::Draft15)),
			ALPN_16 => Some(Self::Ietf(ietf::Version::Draft16)),
			ALPN_17 => Some(Self::Ietf(ietf::Version::Draft17)),
			ALPN_18 => Some(Self::Ietf(ietf::Version::Draft18)),
			ALPN_19 => Some(Self::Ietf(ietf::Version::Draft19)),
			ALPN_20 => Some(Self::Ietf(ietf::Version::Draft20)),
			ALPN_21 => Some(Self::Ietf(ietf::Version::Draft21)),
			ALPN_22 => Some(Self::Ietf(ietf::Version::Draft22)),
			_ => None,
		}
	}

	pub fn alpn(&self) -> &'static str {
		match self {
			Self::Lite(lite::Version::Lite07) => ALPN_LITE_07_WIP,
			Self::Lite(lite::Version::Lite06) => ALPN_LITE_06,
			Self::Lite(lite::Version::Lite05) => ALPN_LITE_05,
			Self::Lite(lite::Version::Lite04) => ALPN_LITE_04,
			Self::Lite(lite::Version::Lite03) => ALPN_LITE_03,
			Self::Lite(lite::Version::Lite01 | lite::Version::Lite02) => ALPN_LITE,
			Self::Ietf(ietf::Version::Draft14) => ALPN_14,
			Self::Ietf(ietf::Version::Draft15) => ALPN_15,
			Self::Ietf(ietf::Version::Draft16) => ALPN_16,
			Self::Ietf(ietf::Version::Draft17) => ALPN_17,
			Self::Ietf(ietf::Version::Draft18) => ALPN_18,
			Self::Ietf(ietf::Version::Draft19) => ALPN_19,
			Self::Ietf(ietf::Version::Draft20) => ALPN_20,
			Self::Ietf(ietf::Version::Draft21) => ALPN_21,
			Self::Ietf(ietf::Version::Draft22) => ALPN_22,
		}
	}

	pub fn uses_setup_negotiation(&self) -> bool {
		matches!(
			self,
			Self::Lite(lite::Version::Lite01 | lite::Version::Lite02) | Self::Ietf(ietf::Version::Draft14)
		)
	}

	pub fn is_lite(&self) -> bool {
		match self {
			Self::Lite(_) => true,
			Self::Ietf(_) => false,
		}
	}

	pub fn is_ietf(&self) -> bool {
		match self {
			Self::Ietf(_) => true,
			Self::Lite(_) => false,
		}
	}
}

impl fmt::Display for Version {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str(self.as_str())
	}
}

impl FromStr for Version {
	type Err = String;

	fn from_str(s: &str) -> Result<Self, Self::Err> {
		ALL.iter()
			.find(|version| version.as_str() == s)
			.copied()
			.ok_or_else(|| format!("unknown version: {s}"))
	}
}

impl serde::Serialize for Version {
	fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
		serializer.serialize_str(&self.to_string())
	}
}

impl<'de> serde::Deserialize<'de> for Version {
	fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
		let s = String::deserialize(deserializer)?;
		s.parse().map_err(serde::de::Error::custom)
	}
}

impl TryFrom<coding::Version> for Version {
	type Error = ();

	fn try_from(value: coding::Version) -> Result<Self, Self::Error> {
		Self::from_code(value.0).ok_or(())
	}
}

impl coding::Decode<Version> for Version {
	fn decode<R: bytes::Buf>(r: &mut R, version: Version) -> Result<Self, coding::DecodeError> {
		coding::Version::decode(r, version).and_then(|v| v.try_into().map_err(|_| coding::DecodeError::InvalidValue))
	}
}

impl coding::Encode<Version> for Version {
	fn encode<W: bytes::BufMut>(&self, w: &mut W, v: Version) -> Result<(), coding::EncodeError> {
		coding::Version::from(*self).encode(w, v)
	}
}

impl From<Version> for coding::Version {
	fn from(value: Version) -> Self {
		Self(value.code())
	}
}

impl From<Vec<Version>> for coding::Versions {
	fn from(value: Vec<Version>) -> Self {
		let inner: Vec<coding::Version> = value.into_iter().map(|v| v.into()).collect();
		coding::Versions::from(inner)
	}
}

#[derive(Debug, Clone)]
pub struct Versions(Vec<Version>);

impl Versions {
	pub fn all() -> Self {
		Self(
			ALL.iter()
				.filter(|version| !matches!(version, Version::Lite(lite::Version::Lite07)))
				.copied()
				.collect(),
		)
	}

	pub fn alpns(&self) -> Vec<&'static str> {
		let mut alpns = Vec::new();
		for v in &self.0 {
			let alpn = v.alpn();
			if !alpns.contains(&alpn) {
				alpns.push(alpn);
			}
		}
		alpns
	}

	pub fn filter(&self, other: &Versions) -> Option<Versions> {
		let filtered: Vec<Version> = self.0.iter().filter(|v| other.0.contains(v)).copied().collect();
		if filtered.is_empty() {
			None
		} else {
			Some(Versions(filtered))
		}
	}

	pub fn select(&self, version: Version) -> Option<Version> {
		self.0.contains(&version).then_some(version)
	}

	pub fn contains(&self, version: &Version) -> bool {
		self.0.contains(version)
	}

	pub fn iter(&self) -> impl Iterator<Item = &Version> {
		self.0.iter()
	}
}

impl Default for Versions {
	fn default() -> Self {
		Self::all()
	}
}

impl From<Version> for Versions {
	fn from(value: Version) -> Self {
		Self(vec![value])
	}
}

impl From<Vec<Version>> for Versions {
	fn from(value: Vec<Version>) -> Self {
		Self(value)
	}
}

impl<const N: usize> From<[Version; N]> for Versions {
	fn from(value: [Version; N]) -> Self {
		Self(value.to_vec())
	}
}

impl From<Versions> for coding::Versions {
	fn from(value: Versions) -> Self {
		let inner: Vec<coding::Version> = value.0.into_iter().map(|v| v.into()).collect();
		coding::Versions::from(inner)
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn default_versions_prefer_lite_06() {
		let newest = Version::Lite(lite::Version::Lite06);
		assert_eq!(newest.alpn(), "moq-lite-06");
		assert_eq!(Version::from_alpn("moq-lite-06-wip"), None);
		assert!("moq-lite-06-wip".parse::<Version>().is_err());
		assert_eq!(Versions::all().iter().next(), Some(&newest));
		assert_eq!(Versions::all().alpns().first(), Some(&newest.alpn()));
		assert_eq!(ALPNS.first(), Some(&newest.alpn()));
	}

	#[test]
	fn lite_07_wip_is_opt_in_only() {
		let wip = Version::Lite(lite::Version::Lite07);
		assert_eq!(wip.alpn(), "moq-lite-07-wip");
		assert_eq!(wip.to_string(), "moq-lite-07-wip");
		assert_eq!("moq-lite-07-wip".parse::<Version>(), Ok(wip));
		assert_eq!(Version::from_alpn("moq-lite-07-wip"), Some(wip));
		assert!("moq-lite-07".parse::<Version>().is_err());
		assert_eq!(Version::from_alpn("moq-lite-07"), None);

		assert!(!Versions::all().contains(&wip));
		assert!(!ALPNS.contains(&wip.alpn()));
		assert_eq!(Versions::from(wip).alpns(), [wip.alpn()]);
	}
}
