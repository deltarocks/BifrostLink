use anyhow::Result;
use genco::lang::{Rust, rust};
use genco::prelude::*;
use pds2_core::hir::TypeId;
use pds2_core::lang::{JavaScript, js};
use pds2_core::mir;
use pds2_core::specializer::{Names, RustCodecCx, TsCodecCx};

use crate::runtime::{Bodies, RuntimeNative};

#[derive(Clone, Copy)]
pub struct CapNative;

impl RuntimeNative for CapNative {
	const INLINE: bool = false;

	fn rust_ty(
		&self,
		_id: TypeId,
		_native: &mir::NativeType,
		_names: &dyn Names<Rust>,
	) -> Result<rust::Tokens> {
		Ok(quote!(Client))
	}
	fn rust_bodies(&self, _ctx: &RustCodecCx) -> Result<Bodies<Rust>> {
		Ok(Bodies {
			serialize: quote!(Ok(::bifrostlink::pds::cap::serialize(_0.__handle(), output)?)),
			deserialize: quote! {
				::core::result::Result::Ok(Client::__from_handle(
					::bifrostlink::pds::cap::deserialize(input)?,
				))
			},
			size_of: quote!(::bifrostlink::pds::cap::size_of(_0.__handle())),
		})
	}
	fn ts_ty(
		&self,
		_native: &mir::NativeType,
		_names: &dyn Names<JavaScript>,
	) -> Result<js::Tokens> {
		Ok(quote!(Client))
	}
	fn ts_bodies(&self, ctx: &TsCodecCx) -> Result<Bodies<JavaScript>> {
		let cap = &ctx.core.runtime("cap");
		Ok(Bodies {
			serialize: quote!($cap.serialize(_0.__handle(), output);),
			deserialize: quote!(return Client.__fromHandle($cap.deserialize(input));),
			size_of: quote!(return $cap.size_of(_0.__handle());),
		})
	}
}
