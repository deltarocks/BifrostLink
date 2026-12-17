use anyhow::{Context as _, Result, anyhow, bail};
use genco::lang::{Rust, rust};
use genco::prelude::*;
use pds2_core::hir::TypeId;
use pds2_core::lang::{JavaScript, js};
use pds2_core::mir::{self, Construction};
use pds2_core::specializer::eval::{Target, Val};
use pds2_core::specializer::{
	CodecCx, Embed, FunctionCodegen, Names, StructCodegen, TsCx, NativeLayout, SlotVisitor, VALUE,
	specialization_use, visit_specialization, RustRepr, RustCx, RustCodecCx, RustWireCodec,
	TsCodecCx, TsDefault, TsWireCodec,
};
use pds2_specializer_bytes::{Encoder, Encoding, Input};

pub struct IteratorNative;

impl NativeLayout for IteratorNative {
	fn visit(&self, native: &mir::NativeType, v: &mut dyn SlotVisitor) {
		visit_specialization(native, VALUE, Embed::Indirect, v);
	}
}

impl<R: RustRepr> StructCodegen<Rust, R> for IteratorNative {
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
	fn declare(&self, ctx: &RustCx) -> Result<rust::Tokens> {
		self.declaration(ctx)
	}
}

impl<R: RustRepr, C: RustWireCodec<R>> FunctionCodegen<Rust, C, R> for IteratorNative {
	fn functions(&self, ctx: &RustCx) -> Result<rust::Tokens> {
		self.codec_functions(&ctx.of_codec::<C, R>())
	}
}

impl IteratorNative {
	fn declaration(&self, ctx: &RustCx) -> Result<rust::Tokens> {
		let value_use = ctx
			.core
			.specialization_use(VALUE)
			.context("iterator item type")?;
		let value = value_use.target;
		let item_ty = ctx.core.names.ty(value);
		Ok(quote! {
			$((ctx.code.args_struct)())

			pub type Ty = ::bifrostlink::InputStream<$item_ty>;
		})
	}
	fn codec_functions(&self, ctx: &RustCodecCx) -> Result<rust::Tokens> {
		let value_use = ctx
			.core
			.specialization_use(VALUE)
			.context("iterator item type")?;
		let value = value_use.target;
		let item_ser = ctx.core.names.serialize(value);
		let item_de = ctx.deserialize_call(value_use);
		let (pinput, poutput, presult) = ctx.io();
		let (pinput, poutput, presult) = (&pinput, &poutput, &presult);
		Ok(quote! {
			pub fn $(ctx.func("serialize"))$(ctx.ser_generics())(_0: &Ty, output: &mut $poutput) -> $presult<()>$(ctx.ser_where()) {
				::bifrostlink::pds::iterator::serialize(_0, output, |v, output| $item_ser(v, output))
			}

			pub fn $(ctx.func("deserialize"))$(ctx.de_generics())$(ctx.de_params(quote!(input: &mut $pinput))) -> $presult<Ty>$(ctx.de_where()) {
				::bifrostlink::pds::iterator::deserialize(input, |input| $item_de)
			}

			pub fn $(ctx.func("size_of"))$(ctx.size_generics())(_0: &Ty$(ctx.size_context())) -> usize$(ctx.size_where()) {
				::bifrostlink::pds::iterator::size_of(_0)
			}
		})
	}
}

impl StructCodegen<JavaScript, TsDefault> for IteratorNative {
	fn inline_ty(
		&self,
		_id: TypeId,
		native: &mir::NativeType,
		names: &dyn Names<JavaScript>,
	) -> Option<js::Tokens> {
		let value = specialization_use(native, VALUE)?.target;
		Some(quote!($(names.runtime_type("InputStream"))<$(names.ty(value))>))
	}
	fn declare(&self, ctx: &TsCx) -> Result<js::Tokens> {
		self.ts_declaration(ctx)
	}
}

impl<C: TsWireCodec> FunctionCodegen<JavaScript, C, TsDefault> for IteratorNative {
	fn functions(&self, ctx: &TsCx) -> Result<js::Tokens> {
		self.ts_codec_functions(&ctx.of_codec::<C>())
	}
}

impl IteratorNative {
	fn ts_declaration(&self, ctx: &TsCx) -> Result<js::Tokens> {
		let value_use = ctx
			.core
			.specialization_use(VALUE)
			.context("iterator item type")?;
		let value = value_use.target;
		let names = ctx.core.names;
		Ok(quote! {
			$((ctx.code.args_struct)())

			export type Ty = $(ctx.core.runtime_type("InputStream"))<$(names.ty(value))>;
		})
	}
	fn ts_codec_functions(&self, ctx: &TsCodecCx) -> Result<js::Tokens> {
		let value_use = ctx
			.core
			.specialization_use(VALUE)
			.context("iterator item type")?;
		let value = value_use.target;
		let iterator = &ctx.core.runtime("iterator");
		let (pinput, poutput) = (&ctx.input(), &ctx.output());
		let names = ctx.core.names;
		Ok(quote! {
			export function $(ctx.func("serialize"))(_0: Ty, output: $poutput): void {
				$iterator.serialize(_0, output, $(names.serialize(value)));
			}

			export function $(ctx.func("deserialize"))$(ctx.de_params(quote!(input: $pinput))): Ty {
				return $iterator.deserialize(input, (input) => $(ctx.deserialize_call(value_use)));
			}

			export function $(ctx.func("size_of"))(_0: Ty$(ctx.size_context())): number {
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
