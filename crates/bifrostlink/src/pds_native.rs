#![allow(non_snake_case)]

pub use pds_bytes_runtime::natives::{pds_bool, pds_u8, pds_u16be, pds_u32be, pds_void};
pub use pds_bytes_runtime::protobuf::natives::{
	pds_bytes, pds_string, pds_uint32, pds_uint64 as pds_varu64,
};

pub trait SharedBacking:
	pds_bytes_runtime::Backing<'static, Slice: pds_restBuffer::Shared>
{
}
impl<B: pds_bytes_runtime::Backing<'static, Slice: pds_restBuffer::Shared>> SharedBacking for B {}

pub mod pds_restBuffer {
	use bytes::Bytes;
	use pds_bytes_runtime::{Input, Output, Result};

	use super::SharedBacking;

	pub trait Shared {
		fn shared(self) -> Bytes;
	}
	impl Shared for &[u8] {
		fn shared(self) -> Bytes {
			Bytes::copy_from_slice(self)
		}
	}
	impl Shared for Bytes {
		fn shared(self) -> Bytes {
			self
		}
	}

	pub type Ty = Bytes;
	pub fn serialize<S>(value: &Ty, output: &mut Output<S>) -> Result<()> {
		output.write(value);
		Ok(())
	}
	pub fn deserialize<B: SharedBacking>(input: &mut Input<'static, B>) -> Result<Ty> {
		Ok(input.rest().shared())
	}
	pub fn size_of(value: &Ty) -> usize {
		value.len()
	}
}

pub mod pds_varu32 {
	use pds_bytes_runtime::protobuf::{read_varint, varint_size, write_varint};
	use pds_bytes_runtime::{Backing, Error, Input, Output, Result};

	pub type Ty = u32;
	pub fn serialize<S>(value: &Ty, output: &mut Output<S>) -> Result<()> {
		write_varint(output, u64::from(*value));
		Ok(())
	}
	pub fn deserialize<'i, B: Backing<'i>>(input: &mut Input<'i, B>) -> Result<Ty> {
		u32::try_from(read_varint(input)?).map_err(|_| Error::from(pds_bytes_runtime::IntegerOverflow {}))
	}
	pub fn size_of(value: &Ty) -> usize {
		varint_size(u64::from(*value))
	}
}

pub mod pds_varu53 {
	use pds_bytes_runtime::protobuf::{read_varint, varint_size, write_varint};
	use pds_bytes_runtime::{Backing, Error, Input, Output, Result};

	const MAX: u64 = (1 << 53) - 1;

	pub type Ty = u64;
	pub fn serialize<S>(value: &Ty, output: &mut Output<S>) -> Result<()> {
		if *value > MAX {
			return Err(Error::from(pds_bytes_runtime::IntegerOverflow {}));
		}
		write_varint(output, *value);
		Ok(())
	}
	pub fn deserialize<'i, B: Backing<'i>>(input: &mut Input<'i, B>) -> Result<Ty> {
		let value = read_varint(input)?;
		if value > MAX {
			return Err(Error::from(pds_bytes_runtime::IntegerOverflow {}));
		}
		Ok(value)
	}
	pub fn size_of(value: &Ty) -> usize {
		varint_size(*value)
	}
}

pub mod pds_addressIndex {
	use pds_bytes_runtime::{Input, Output, Result};

	pub type Ty = [u8; 2];
	pub fn serialize<S>(value: &Ty, output: &mut Output<S>) -> Result<()> {
		output.write(value);
		Ok(())
	}
	pub fn deserialize<'i, B: pds_bytes_runtime::Backing<'i>>(
		input: &mut Input<'i, B>,
	) -> Result<Ty> {
		input.exact()
	}
	pub fn size_of(_value: &Ty) -> usize {
		2
	}
}

pub mod view {
	pub mod pds_restBuffer {
		use bytes::Bytes;
		use pds_bytes_runtime::{Input, Output, Result};

		pub type Ty<'i> = &'i [u8];
		pub fn serialize(value: &Ty, output: &mut Output) -> Result<()> {
			output.write(value);
			Ok(())
		}
		pub fn deserialize<'i>(input: &mut Input<'i>) -> Result<Ty<'i>> {
			Ok(input.rest())
		}
		pub fn size_of(value: &Ty) -> usize {
			value.len()
		}
		pub fn view(value: &Bytes) -> Ty<'_> {
			value
		}
	}

	pub mod pds_addressIndex {
		use pds_bytes_runtime::{Input, Output, Result};

		pub type Ty<'i> = &'i [u8; 2];
		pub fn serialize(value: &Ty, output: &mut Output) -> Result<()> {
			output.write(*value);
			Ok(())
		}
		pub fn deserialize<'i>(input: &mut Input<'i>) -> Result<Ty<'i>> {
			input.u8_array()
		}
		pub fn size_of(_value: &Ty) -> usize {
			2
		}
		pub fn view(value: &[u8; 2]) -> Ty<'_> {
			value
		}
	}
}
