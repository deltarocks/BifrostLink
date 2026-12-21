use anyhow::{Context as _, Result};
use genco::lang::{Rust, rust};
use genco::prelude::*;
use pds2_core::ast::Ident;
use pds2_core::generator::layout::{self, Layout as _};
use pds2_core::hir::TypeId;
use pds2_core::lang::{JavaScript, js};
use pds2_core::mir;
use pds2_core::specializer::{
	BoxCost, CodecCx, Embed, Names, RustCodecCx, SlotVisitor, TsCodecCx, VALUE,
	visit_specialization,
};

use crate::runtime::{Bodies, RuntimeNative, target};

#[derive(Clone, Copy)]
pub struct ResourceNative;

impl RuntimeNative for ResourceNative {
	fn visit(&self, native: &mir::NativeType, v: &mut dyn SlotVisitor) {
		visit_specialization(native, VALUE, Embed::Boxable(BoxCost::Low), v);
	}
	fn rust_ty(
		&self,
		id: TypeId,
		native: &mir::NativeType,
		names: &dyn Names<Rust>,
	) -> Result<rust::Tokens> {
		let value = target(native, VALUE).context("resource payload type")?;
		Ok(quote!(::bifrostlink::Resource<$(names.slot_ty(id, &Ident::new(VALUE), value))>))
	}
	fn rust_bodies(&self, ctx: &RustCodecCx) -> Result<Bodies<Rust>> {
		let value_use = ctx
			.core
			.specialization_use(VALUE)
			.context("resource payload type")?;
		let value = value_use.target;
		let names = ctx.core.names;
		let read = ctx.core.slot_new(
			&Ident::new(VALUE),
			quote!($(ctx.deserialize_call(value_use))?),
		);
		Ok(Bodies {
			serialize: quote! {
				::bifrostlink::pds::resource::serialize(_0, output)?;
				$(names.serialize(value))(&**_0, output)
			},
			deserialize: quote! {
				let id = ::bifrostlink::pds::resource::read_id(input)?;
				let payload = $read;
				Ok(::bifrostlink::pds::resource::adopt(input, id, payload)?)
			},
			size_of: layout::binary(
				vec![
					quote!(::bifrostlink::pds::resource::id_size(_0, context)),
					quote!($(names.sized(value, quote!(&**_0)))),
				],
				"+",
				Rust::MAX_WIDTH - layout::TAB,
				quote!(),
			),
		})
	}
	fn ts_ty(&self, native: &mir::NativeType, names: &dyn Names<JavaScript>) -> Result<js::Tokens> {
		let value = target(native, VALUE).context("resource payload type")?;
		Ok(quote!($(names.runtime_type("Resource"))<$(names.ty(value))>))
	}
	fn ts_bodies(&self, ctx: &TsCodecCx) -> Result<Bodies<JavaScript>> {
		let value_use = ctx
			.core
			.specialization_use(VALUE)
			.context("resource payload type")?;
		let value = value_use.target;
		let names = ctx.core.names;
		let resource = &ctx.core.runtime("resource");
		let size = layout::fill(
			vec![
				quote!($resource.id_size(_0, context)),
				quote!($(names.sized(value, quote!(_0.value)))),
			],
			"+",
			layout::TS_TAB + 7,
			1,
			quote!(;),
		);
		Ok(Bodies {
			serialize: quote! {
				$resource.serialize(_0, output);
				$(names.serialize(value))(_0.value, output);
			},
			deserialize: quote! {
				const id = $resource.read_id(input);
				const payload = $(ctx.deserialize_call(value_use));
				return $resource.adopt(input, id, payload);
			},
			size_of: quote!(return $size),
		})
	}
}
