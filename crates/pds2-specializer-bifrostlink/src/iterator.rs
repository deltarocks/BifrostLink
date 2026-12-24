use anyhow::{Context as _, Result, bail};
use genco::lang::{Rust, rust};
use genco::prelude::*;
use pds2_core::hir::TypeId;
use pds2_core::lang::{JavaScript, js};
use pds2_core::mir;
use pds2_core::specializer::{
	CodecCx, Embed, Names, RustCodecCx, SlotVisitor, TsCodecCx, VALUE, visit_specialization,
};

use crate::runtime::{Bodies, RuntimeNative, target};

#[derive(Clone, Copy)]
pub struct IteratorNative;

impl RuntimeNative for IteratorNative {
	fn visit(&self, native: &mir::NativeType, v: &mut dyn SlotVisitor) {
		visit_specialization(native, VALUE, Embed::Indirect, v);
	}
	fn rust_ty(
		&self,
		_id: TypeId,
		native: &mir::NativeType,
		names: &dyn Names<Rust>,
	) -> Result<rust::Tokens> {
		let value = target(native, VALUE).context("iterator item type")?;
		Ok(quote!(::bifrostlink::Stream<$(names.ty(value))>))
	}
	fn rust_bodies(&self, ctx: &RustCodecCx) -> Result<Bodies<Rust>> {
		let value_use = ctx
			.core
			.specialization_use(VALUE)
			.context("iterator item type")?;
		let item_ser = ctx.core.names.serialize(value_use.target);
		let item_de = ctx.deserialize_call(value_use);
		Ok(Bodies {
			serialize: quote! {
				Ok(::bifrostlink::pds::stream::serialize(_0, output, |v, output| {
					$item_ser(v, output).map_err(::bifrostlink::pds::LinkError::codec)
				})?)
			},
			deserialize: quote! {
				Ok(::bifrostlink::pds::stream::deserialize(input, |input| {
					$item_de.map_err(::bifrostlink::pds::LinkError::codec)
				})?)
			},
			size_of: quote!(::bifrostlink::pds::stream::size_of(_0)),
		})
	}
	fn ts_ty(&self, native: &mir::NativeType, names: &dyn Names<JavaScript>) -> Result<js::Tokens> {
		let value = target(native, VALUE).context("iterator item type")?;
		Ok(quote!($(names.runtime_type("Stream"))<$(names.ty(value))>))
	}
	fn ts_bodies(&self, ctx: &TsCodecCx) -> Result<Bodies<JavaScript>> {
		let value_use = ctx
			.core
			.specialization_use(VALUE)
			.context("iterator item type")?;
		let stream = &ctx.core.runtime("stream");
		let item_ser = ctx.core.names.serialize(value_use.target);
		Ok(Bodies {
			serialize: quote!($stream.serialize(_0, output, $item_ser);),
			deserialize: quote!(return $stream.deserialize(input, (input) => $(ctx.deserialize_call(value_use)));),
			size_of: quote!(return $stream.size_of(_0);),
		})
	}
}

/// Facet for `watch` and `collection`, which are request-response sugar and cannot appear
/// directly inside containers, unions, or error payloads.
#[derive(Clone, Copy)]
pub struct ResponseOnlyNative(pub &'static str);

impl ResponseOnlyNative {
	fn unsupported<T>(&self) -> Result<T> {
		bail!(
			"`{}` is only supported as a top-level `request` response (`=> {} => T`); use `iterator => T` inside data structures",
			self.0,
			self.0
		)
	}
}

impl RuntimeNative for ResponseOnlyNative {
	const INLINE: bool = false;

	fn visit(&self, native: &mir::NativeType, v: &mut dyn SlotVisitor) {
		visit_specialization(native, VALUE, Embed::Indirect, v);
	}
	fn rust_ty(
		&self,
		_id: TypeId,
		_native: &mir::NativeType,
		_names: &dyn Names<Rust>,
	) -> Result<rust::Tokens> {
		self.unsupported()
	}
	fn rust_bodies(&self, _ctx: &RustCodecCx) -> Result<Bodies<Rust>> {
		self.unsupported()
	}
	fn ts_ty(
		&self,
		_native: &mir::NativeType,
		_names: &dyn Names<JavaScript>,
	) -> Result<js::Tokens> {
		self.unsupported()
	}
	fn ts_bodies(&self, _ctx: &TsCodecCx) -> Result<Bodies<JavaScript>> {
		self.unsupported()
	}
}
