use std::any::Any;
use std::fmt;

use pds_bytes_runtime::CodecError;

use crate::RpcError;
use crate::errors::LinkError;

pub trait AnyCodecError: std::error::Error + Send + Sync + 'static {
	fn is_not_enough_data(&self) -> bool;
	fn into_any(self: Box<Self>) -> Box<dyn Any>;
	fn as_any(&self) -> &dyn Any;
}

impl<E: CodecError + std::error::Error + Send + Sync + 'static> AnyCodecError for E {
	fn is_not_enough_data(&self) -> bool {
		CodecError::is_not_enough_data(self)
	}
	fn into_any(self: Box<Self>) -> Box<dyn Any> {
		self
	}
	fn as_any(&self) -> &dyn Any {
		self
	}
}

#[derive(Debug)]
pub struct CodecFailure(Box<dyn AnyCodecError>);

impl fmt::Display for CodecFailure {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		fmt::Display::fmt(&self.0, f)
	}
}

impl std::error::Error for CodecFailure {}

#[derive(Debug)]
pub struct WireError(pub crate::generated::BytesError);

impl fmt::Display for WireError {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		fmt::Display::fmt(&self.0, f)
	}
}

impl std::error::Error for WireError {}

pub type LinkResult<T, E = LinkError> = Result<T, E>;

impl LinkError {
	pub fn codec<E: AnyCodecError>(error: E) -> Self {
		let error: Box<dyn Any> = Box::new(error);
		match error.downcast::<LinkError>() {
			Ok(link) => *link,
			Err(error) => match error.downcast::<E>() {
				Ok(error) => Self::CodecFailure(CodecFailure(error)),
				Err(_) => unreachable!("boxed above"),
			},
		}
	}
	fn into_codec<E: 'static>(self) -> Result<E, Self> {
		match self {
			Self::CodecFailure(CodecFailure(error)) if error.as_any().is::<E>() => Ok(*error
				.into_any()
				.downcast::<E>()
				.expect("checked above")),
			other => Err(other),
		}
	}
}

pub fn codec_error<E: 'static>(error: RpcError) -> Result<E, RpcError> {
	match error {
		RpcError::Encode(e) => e.into_codec().map_err(RpcError::Encode),
		RpcError::Decode(e) => e.into_codec().map_err(RpcError::Decode),
		other => Err(other),
	}
}

impl From<crate::generated::BytesError> for LinkError {
	fn from(e: crate::generated::BytesError) -> Self {
		match e {
			crate::generated::BytesError::Error(e) => Self::Error(e),
			other => Self::WireError(WireError(other)),
		}
	}
}

impl CodecError for LinkError {
	fn is_not_enough_data(&self) -> bool {
		match self {
			Self::Error(e) => CodecError::is_not_enough_data(e),
			Self::CodecFailure(CodecFailure(e)) => e.is_not_enough_data(),
			_ => false,
		}
	}
}
