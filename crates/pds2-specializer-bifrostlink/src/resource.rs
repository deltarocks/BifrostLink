use anyhow::{Context as _, Result, anyhow, bail};
use genco::lang::{Rust, rust};
use genco::prelude::*;
use pds2_core::ast::Ident;
use pds2_core::generator::layout::{self, Layout as _};
use pds2_core::hir::TypeId;
use pds2_core::lang::{JavaScript, js};
use pds2_core::mir::{self, Construction};
use pds2_core::specializer::eval::{Target, Val};
use pds2_core::specializer::{
	BoxCost, Embed, Names, NativeCodegen, NativeCodegenCtx, NativeLayout, SlotVisitor, VALUE,
	pds_io, specialization_use, visit_specialization,
};
use pds2_specializer_bytes::{Encoder, Encoding, Input};

pub struct ResourceNative;

impl NativeLayout for ResourceNative {
	fn visit(&self, native: &mir::NativeType, v: &mut dyn SlotVisitor) {
		visit_specialization(native, VALUE, Embed::Boxable(BoxCost::Low), v);
	}
}

impl NativeCodegen<Rust> for ResourceNative {
	fn inline_ty(
		&self,
		id: TypeId,
		native: &mir::NativeType,
		names: &dyn Names<Rust>,
	) -> Option<rust::Tokens> {
		let value = specialization_use(native, VALUE)?.target;
		Some(quote!(::bifrostlink::Resource<$(names.slot_ty(id, &Ident::new(VALUE), value))>))
	}
	fn value_traits(&self, _native: &mir::NativeType) -> bool {
		false
	}
	fn generate(&self, ctx: &NativeCodegenCtx<Rust>) -> Result<rust::Tokens> {
		let value_use = ctx
			.specialization_use(VALUE)
			.context("resource payload type")?;
		let value = value_use.target;
		let slot = Ident::new(VALUE);
		let payload = ctx.slot_ty(&slot, value);
		let read = ctx.slot_new(&slot, quote!($(ctx.deserialize_call(value_use))?));
		let (pinput, poutput, presult) = pds_io();
		let (pinput, poutput, presult) = (&pinput, &poutput, &presult);
		let size = layout::binary(
			vec![
				quote!(::bifrostlink::__private::resource::id_size(_0)),
				quote!($(ctx.names.size_of(value))(&**_0)),
			],
			"+",
			Rust::MAX_WIDTH - layout::TAB,
			quote!(),
		);
		Ok(quote! {
			$((ctx.args_struct)())

			pub type Ty = ::bifrostlink::Resource<$payload>;

			pub fn serialize(_0: &Ty, output: &mut $poutput) -> $presult<()> {
				::bifrostlink::__private::resource::serialize(_0, output)?;
				$(ctx.names.serialize(value))(&**_0, output)
			}

			pub fn deserialize$(ctx.de_params(quote!(input: &mut $pinput))) -> $presult<Ty> {
				let id = ::bifrostlink::__private::resource::read_id(input)?;
				let payload = $read;
				::bifrostlink::__private::resource::adopt(id, payload)
			}

			pub fn size_of(_0: &Ty) -> usize {
				$size
			}
		})
	}
}

impl NativeCodegen<JavaScript> for ResourceNative {
	fn inline_ty(
		&self,
		_id: TypeId,
		native: &mir::NativeType,
		names: &dyn Names<JavaScript>,
	) -> Option<js::Tokens> {
		let value = specialization_use(native, VALUE)?.target;
		Some(quote!($(names.runtime_type("Resource"))<$(names.ty(value))>))
	}
	fn generate(&self, ctx: &NativeCodegenCtx<JavaScript>) -> Result<js::Tokens> {
		let value_use = ctx
			.specialization_use(VALUE)
			.context("resource payload type")?;
		let value = value_use.target;
		let resource = &ctx.runtime("resource");
		let (pinput, poutput) = (&ctx.runtime_type("Input"), &ctx.runtime_type("Output"));
		let names = ctx.names;
		let size = layout::fill(
			vec![
				quote!($resource.id_size(_0)),
				quote!($(names.size_of(value))(_0.value)),
			],
			"+",
			layout::TS_TAB + 7,
			1,
			quote!(;),
		);
		Ok(quote! {
			$((ctx.args_struct)())

			export type Ty = $(ctx.runtime_type("Resource"))<$(names.ty(value))>;

			export function serialize(_0: Ty, output: $poutput): void {
				$resource.serialize(_0, output);
				$(names.serialize(value))(_0.value, output);
			}

			export function deserialize$(ctx.de_params(quote!(input: $pinput))): Ty {
				const id = $resource.read_id(input);
				const payload = $(ctx.deserialize_call(value_use));
				return $resource.adopt(id, payload);
			}

			export function size_of(_0: Ty): number {
				return $size
			}
		})
	}
}

impl Encoder for ResourceNative {
	fn encode(&self, _cx: &Encoding, _v: &Val, _out: &mut Vec<u8>) -> Result<()> {
		bail!("resources exist only at runtime")
	}
	fn decode(&self, _cx: &Encoding, _t: &Target, _input: &mut Input) -> Result<Construction> {
		Err(anyhow!("resources exist only at runtime"))
	}
}
