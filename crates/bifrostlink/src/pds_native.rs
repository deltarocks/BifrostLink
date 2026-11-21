#![allow(non_snake_case)]

pub use pds_bytes_runtime::natives::{pds_bool, pds_u8, pds_u32, pds_void};
pub use pds_bytes_runtime::protobuf::natives::{
	pds_bytes as pds_restBuffer, pds_uint64 as pds_varint,
};

pub mod view {
	pub use pds_bytes_runtime::protobuf::natives::view::pds_bytes as pds_restBuffer;
}
