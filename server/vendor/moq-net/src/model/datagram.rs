use bytes::Bytes;

use crate::Timestamp;

pub(crate) const MAX_DATAGRAM_PAYLOAD: usize = u16::MAX as usize;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Datagram {
	pub sequence: u64,
	pub timestamp: Timestamp,
	pub payload: Bytes,
}
