use anyhow::{Context as _, Result, anyhow, bail};
use genco::lang::{Rust, rust};
use genco::prelude::*;
use pds2_core::hir::TypeId;
use pds2_core::lang::{JavaScript, js};
use pds2_core::mir::{self, Construction};
use pds2_core::specializer::eval::{Target, Val};
use pds2_core::specializer::{
	Embed, Names, NativeCodegen, NativeCodegenCtx, NativeLayout, SlotVisitor, VALUE, pds_io,
	specialization_use, visit_specialization,
};
use pds2_specializer_bytes::{Encoder, Encoding, Input};

pub struct IteratorNative;

impl NativeLayout for IteratorNative {
	fn visit(&self, native: &mir::NativeType, v: &mut dyn SlotVisitor) {
		visit_specialization(native, VALUE, Embed::Indirect, v);
	}
}

impl NativeCodegen<Rust> for IteratorNative {
	fn inline_ty(
		&self,
		_id: TypeId,
		native: &mir::NativeType,
		names: &dyn Names<Rust>,
	) -> Option<rust::Tokens> {
		let value = specialization_use(native, VALUE)?.target;
		Some(quote!(::bifrostlink::InputStream<$(names.ty(value))>))
	}
	fn value_traits(&self, _native: &mir::NativeType) -> bool {
		false
	}
	fn generate(&self, ctx: &NativeCodegenCtx<Rust>) -> Result<rust::Tokens> {
		let value_use = ctx
			.specialization_use(VALUE)
			.context("iterator item type")?;
		let value = value_use.target;
		let item_ty = ctx.names.ty(value);
		let item_ser = ctx.names.serialize(value);
		let item_de = ctx.deserialize_call(value_use);
		let (pinput, poutput, presult) = pds_io();
		let (pinput, poutput, presult) = (&pinput, &poutput, &presult);
		Ok(quote! {
			$((ctx.args_struct)())

			pub type Ty = ::bifrostlink::InputStream<$item_ty>;

			pub fn serialize(_0: &Ty, output: &mut $poutput) -> $presult<()> {
				::bifrostlink::__private::iterator::serialize(_0, output, |v, output| $item_ser(v, output))
			}

			pub fn deserialize$(ctx.de_params(quote!(input: &mut $pinput))) -> $presult<Ty> {
				::bifrostlink::__private::iterator::deserialize(input, |input| $item_de)
			}

			pub fn size_of(_0: &Ty) -> usize {
				::bifrostlink::__private::iterator::size_of(_0)
			}
		})
	}
}

impl NativeCodegen<JavaScript> for IteratorNative {
	fn inline_ty(
		&self,
		_id: TypeId,
		native: &mir::NativeType,
		names: &dyn Names<JavaScript>,
	) -> Option<js::Tokens> {
		let value = specialization_use(native, VALUE)?.target;
		Some(quote!($(names.runtime_type("InputStream"))<$(names.ty(value))>))
	}
	fn generate(&self, ctx: &NativeCodegenCtx<JavaScript>) -> Result<js::Tokens> {
		let value_use = ctx
			.specialization_use(VALUE)
			.context("iterator item type")?;
		let value = value_use.target;
		let iterator = &ctx.runtime("iterator");
		let (pinput, poutput) = (&ctx.runtime_type("Input"), &ctx.runtime_type("Output"));
		let names = ctx.names;
		Ok(quote! {
			$((ctx.args_struct)())

			export type Ty = $(ctx.runtime_type("InputStream"))<$(names.ty(value))>;

			export function serialize(_0: Ty, output: $poutput): void {
				$iterator.serialize(_0, output, $(names.serialize(value)));
			}

			export function deserialize$(ctx.de_params(quote!(input: $pinput))): Ty {
				return $iterator.deserialize(input, (input) => $(ctx.deserialize_call(value_use)));
			}

			export function size_of(_0: Ty): number {
				return $iterator.size_of(_0);
			}
		})
	}
}

impl Encoder for IteratorNative {
	fn encode(&self, _cx: &Encoding, _v: &Val, _out: &mut Vec<u8>) -> Result<()> {
		bail!("iterators exist only at runtime")
	}
	fn decode(&self, _cx: &Encoding, _t: &Target, _input: &mut Input) -> Result<Construction> {
		Err(anyhow!("iterators exist only at runtime"))
	}
}
