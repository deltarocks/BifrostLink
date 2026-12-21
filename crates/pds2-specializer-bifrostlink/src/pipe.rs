use anyhow::Result;
use genco::lang::{Rust, rust};
use genco::prelude::*;
use pds2_core::hir::TypeId;
use pds2_core::lang::{JavaScript, js};
use pds2_core::mir;
use pds2_core::specializer::{Names, RustCodecCx, TsCodecCx};

use crate::runtime::{Bodies, RuntimeNative};

#[derive(Clone, Copy)]
pub struct PipeNative;

#[derive(Clone, Copy)]
enum PipeDir {
	Duplex,
	Read,
	Write,
}

impl PipeDir {
	fn of(native: &mir::NativeType) -> Self {
		match native.specializer.as_ref().map(|(_, v)| v.as_str()) {
			Some("read") => Self::Read,
			Some("write") => Self::Write,
			_ => Self::Duplex,
		}
	}

	fn rust_ty(self) -> rust::Tokens {
		match self {
			Self::Duplex => quote!(::bifrostlink::Pipe),
			Self::Read => quote!(::bifrostlink::PipeReader),
			Self::Write => quote!(::bifrostlink::PipeWriter),
		}
	}

	fn rust_mod(self) -> &'static str {
		match self {
			Self::Duplex => "pipe",
			Self::Read => "pipe_reader",
			Self::Write => "pipe_writer",
		}
	}

	fn ts_ty(self) -> &'static str {
		match self {
			Self::Duplex => "Pipe",
			Self::Read => "PipeReader",
			Self::Write => "PipeWriter",
		}
	}

	fn ts_codec(self) -> &'static str {
		match self {
			Self::Duplex => "pipe",
			Self::Read => "pipeReader",
			Self::Write => "pipeWriter",
		}
	}
}

impl RuntimeNative for PipeNative {
	fn rust_ty(
		&self,
		_id: TypeId,
		native: &mir::NativeType,
		_names: &dyn Names<Rust>,
	) -> Result<rust::Tokens> {
		Ok(PipeDir::of(native).rust_ty())
	}
	fn rust_bodies(&self, ctx: &RustCodecCx) -> Result<Bodies<Rust>> {
		let module = PipeDir::of(ctx.core.native).rust_mod();
		Ok(Bodies {
			serialize: quote!(Ok(::bifrostlink::pds::$module::serialize(_0, output)?)),
			deserialize: quote!(Ok(::bifrostlink::pds::$module::deserialize(input)?)),
			size_of: quote!(::bifrostlink::pds::$module::size_of(_0)),
		})
	}
	fn ts_ty(&self, native: &mir::NativeType, names: &dyn Names<JavaScript>) -> Result<js::Tokens> {
		Ok(names.runtime_type(PipeDir::of(native).ts_ty()))
	}
	fn ts_bodies(&self, ctx: &TsCodecCx) -> Result<Bodies<JavaScript>> {
		let codec = &ctx.core.runtime(PipeDir::of(ctx.core.native).ts_codec());
		Ok(Bodies {
			serialize: quote!($codec.serialize(_0, output);),
			deserialize: quote!(return $codec.deserialize(input);),
			size_of: quote!(return $codec.size_of(_0);),
		})
	}
}
