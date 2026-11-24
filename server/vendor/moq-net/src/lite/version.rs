use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Version {
	Lite01,
	Lite02,
	Lite03,
	Lite04,
	Lite05,
	Lite06,
	Lite07,
}

impl Version {
	#[allow(clippy::match_like_matches_macro)]
	pub fn has_stream_count(self) -> bool {
		match self {
			Self::Lite01 | Self::Lite02 | Self::Lite03 | Self::Lite04 | Self::Lite05 | Self::Lite06 => false,
			_ => true,
		}
	}

	#[allow(clippy::match_like_matches_macro)]
	pub fn has_track_stream(self) -> bool {
		match self {
			Self::Lite01 | Self::Lite02 | Self::Lite03 | Self::Lite04 => false,
			_ => true,
		}
	}

	#[allow(clippy::match_like_matches_macro)]
	pub fn has_probe_rtt(self) -> bool {
		match self {
			Self::Lite01 | Self::Lite02 | Self::Lite03 => false,
			_ => true,
		}
	}

	#[allow(clippy::match_like_matches_macro)]
	pub fn has_setup_stream(self) -> bool {
		match self {
			Self::Lite01 | Self::Lite02 | Self::Lite03 | Self::Lite04 => false,
			_ => true,
		}
	}

	#[allow(clippy::match_like_matches_macro)]
	pub fn has_datagrams(self) -> bool {
		match self {
			Self::Lite01 | Self::Lite02 | Self::Lite03 | Self::Lite04 => false,
			_ => true,
		}
	}

	#[allow(clippy::match_like_matches_macro)]
	pub fn has_announce_ok(self) -> bool {
		match self {
			Self::Lite01 | Self::Lite02 | Self::Lite03 | Self::Lite04 => false,
			_ => true,
		}
	}

	#[allow(clippy::match_like_matches_macro)]
	pub fn has_goaway(self) -> bool {
		match self {
			Self::Lite01 | Self::Lite02 | Self::Lite03 => false,
			_ => true,
		}
	}

	#[allow(clippy::match_like_matches_macro)]
	pub fn has_announce_id(self) -> bool {
		match self {
			Self::Lite01 | Self::Lite02 | Self::Lite03 | Self::Lite04 | Self::Lite05 => false,
			_ => true,
		}
	}

	pub fn has_exclude_hop(self) -> bool {
		matches!(self, Self::Lite04 | Self::Lite05)
	}

	#[allow(clippy::match_like_matches_macro)]
	pub fn has_frame_bounds(self) -> bool {
		match self {
			Self::Lite01 | Self::Lite02 | Self::Lite03 | Self::Lite04 | Self::Lite05 => false,
			_ => true,
		}
	}

	pub(crate) fn has_group_order(self) -> bool {
		match self {
			Self::Lite01 | Self::Lite02 | Self::Lite03 | Self::Lite04 | Self::Lite05 => true,
			Self::Lite06 | Self::Lite07 => false,
		}
	}

	#[allow(clippy::match_like_matches_macro)]
	pub(crate) fn resolves_start(self) -> bool {
		match self {
			Self::Lite01 | Self::Lite02 | Self::Lite03 | Self::Lite04 | Self::Lite05 => false,
			_ => true,
		}
	}

	#[allow(clippy::match_like_matches_macro)]
	pub fn has_hidden(self) -> bool {
		match self {
			Self::Lite01 | Self::Lite02 | Self::Lite03 | Self::Lite04 | Self::Lite05 | Self::Lite06 => false,
			_ => true,
		}
	}

	#[allow(clippy::match_like_matches_macro)]
	pub fn has_announce_compression(self) -> bool {
		match self {
			Self::Lite01 | Self::Lite02 | Self::Lite03 | Self::Lite04 | Self::Lite05 | Self::Lite06 => false,
			_ => true,
		}
	}

	#[allow(clippy::match_like_matches_macro)]
	pub fn has_route_cost(self) -> bool {
		match self {
			Self::Lite01 | Self::Lite02 | Self::Lite03 | Self::Lite04 | Self::Lite05 => false,
			_ => true,
		}
	}
}

impl fmt::Display for Version {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			Self::Lite01 => write!(f, "moq-lite-01"),
			Self::Lite02 => write!(f, "moq-lite-02"),
			Self::Lite03 => write!(f, "moq-lite-03"),
			Self::Lite04 => write!(f, "moq-lite-04"),
			Self::Lite05 => write!(f, "moq-lite-05"),
			Self::Lite06 => write!(f, "moq-lite-06"),
			Self::Lite07 => write!(f, "moq-lite-07-wip"),
		}
	}
}

impl From<Version> for crate::Version {
	fn from(v: Version) -> Self {
		match v {
			Version::Lite01 => crate::Version::Lite(Version::Lite01),
			Version::Lite02 => crate::Version::Lite(Version::Lite02),
			Version::Lite03 => crate::Version::Lite(Version::Lite03),
			Version::Lite04 => crate::Version::Lite(Version::Lite04),
			Version::Lite05 => crate::Version::Lite(Version::Lite05),
			Version::Lite06 => crate::Version::Lite(Version::Lite06),
			Version::Lite07 => crate::Version::Lite(Version::Lite07),
		}
	}
}

impl TryFrom<crate::Version> for Version {
	type Error = ();

	fn try_from(v: crate::Version) -> Result<Self, Self::Error> {
		match v {
			crate::Version::Lite(v) => Ok(v),
			crate::Version::Ietf(_) => Err(()),
		}
	}
}
