#![allow(non_snake_case)]

pub use pds_bytes_runtime::natives::{pds_bool, pds_u8, pds_u16, pds_u32, pds_void};
pub use pds_bytes_runtime::protobuf::natives::{
	pds_bytes as pds_restBuffer, pds_uint64 as pds_varint,
};

pub mod pds_addressIndex {
	use pds_bytes_runtime::{Input, Output, Result};

	pub type Ty = [u8; 2];
	pub fn serialize(value: &Ty, output: &mut Output) -> Result<()> {
		output.write(value);
		Ok(())
	}
	pub fn deserialize(input: &mut Input) -> Result<Ty> {
		input.exact()
	}
	pub fn size_of(_value: &Ty) -> usize {
		2
	}
}

pub mod view {
	pub use pds_bytes_runtime::protobuf::natives::view::pds_bytes as pds_restBuffer;

	pub mod pds_addressIndex {
		use pds_bytes_runtime::{Input, Output, Result};

		pub type Ty<'i> = &'i [u8; 2];
		pub fn serialize(value: &Ty, output: &mut Output) -> Result<()> {
			output.write(*value);
			Ok(())
		}
		pub fn deserialize<'i>(input: &mut Input<'i>) -> Result<Ty<'i>> {
			let bytes = input.bytes(2)?;
			Ok(bytes.try_into().expect("two bytes were read"))
		}
		pub fn size_of(_value: &Ty) -> usize {
			2
		}
		pub fn view(value: &[u8; 2]) -> Ty<'_> {
			value
		}
	}
}
