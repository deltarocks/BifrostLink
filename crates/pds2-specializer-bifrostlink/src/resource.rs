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
	BoxCost, CodecCx, Embed, FunctionCodegen, Names, StructCodegen, TsCx, NativeLayout, SlotVisitor, VALUE,
	specialization_use, visit_specialization, RustRepr, RustCx, RustCodecCx, RustWireCodec,
	TsCodecCx, TsDefault, TsWireCodec,
};
use pds2_specializer_bytes::{Encoder, Encoding, Input};

pub struct ResourceNative;

impl NativeLayout for ResourceNative {
	fn visit(&self, native: &mir::NativeType, v: &mut dyn SlotVisitor) {
		visit_specialization(native, VALUE, Embed::Boxable(BoxCost::Low), v);
	}
}

impl<R: RustRepr> StructCodegen<Rust, R> for ResourceNative {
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
	fn declare(&self, ctx: &RustCx) -> Result<rust::Tokens> {
		self.declaration(ctx)
	}
}

impl<R: RustRepr, C: RustWireCodec<R>> FunctionCodegen<Rust, C, R> for ResourceNative {
	fn functions(&self, ctx: &RustCx) -> Result<rust::Tokens> {
		self.codec_functions(&ctx.of_codec::<C, R>())
	}
}

impl ResourceNative {
	fn declaration(&self, ctx: &RustCx) -> Result<rust::Tokens> {
		let value_use = ctx
			.core
			.specialization_use(VALUE)
			.context("resource payload type")?;
		let value = value_use.target;
		let slot = Ident::new(VALUE);
		let payload = ctx.core.slot_ty(&slot, value);
		Ok(quote! {
			$((ctx.code.args_struct)())

			pub type Ty = ::bifrostlink::Resource<$payload>;
		})
	}
	fn codec_functions(&self, ctx: &RustCodecCx) -> Result<rust::Tokens> {
		let value_use = ctx
			.core
			.specialization_use(VALUE)
			.context("resource payload type")?;
		let value = value_use.target;
		let slot = Ident::new(VALUE);
		let read = ctx.core.slot_new(&slot, quote!($(ctx.deserialize_call(value_use))?));
		let (pinput, poutput, presult) = ctx.io();
		let (pinput, poutput, presult) = (&pinput, &poutput, &presult);
		let size = layout::binary(
			vec![
				quote!(::bifrostlink::pds::resource::id_size(_0, context)),
				quote!($(ctx.core.names.sized(value, quote!(&**_0)))),
			],
			"+",
			Rust::MAX_WIDTH - layout::TAB,
			quote!(),
		);
		Ok(quote! {
			pub fn $(ctx.func("serialize"))$(ctx.ser_generics())(_0: &Ty, output: &mut $poutput) -> $presult<()>$(ctx.ser_where()) {
				::bifrostlink::pds::resource::serialize(_0, output)?;
				$(ctx.core.names.serialize(value))(&**_0, output)
			}

			pub fn $(ctx.func("deserialize"))$(ctx.de_generics())$(ctx.de_params(quote!(input: &mut $pinput))) -> $presult<Ty>$(ctx.de_where()) {
				let id = ::bifrostlink::pds::resource::read_id(input)?;
				let payload = $read;
				Ok(::bifrostlink::pds::resource::adopt(input, id, payload)?)
			}

			pub fn $(ctx.func("size_of"))$(ctx.size_generics())(_0: &Ty$(ctx.size_context())) -> usize$(ctx.size_where()) {
				$size
			}
		})
	}
}

impl StructCodegen<JavaScript, TsDefault> for ResourceNative {
	fn inline_ty(
		&self,
		_id: TypeId,
		native: &mir::NativeType,
		names: &dyn Names<JavaScript>,
	) -> Option<js::Tokens> {
		let value = specialization_use(native, VALUE)?.target;
		Some(quote!($(names.runtime_type("Resource"))<$(names.ty(value))>))
	}
	fn declare(&self, ctx: &TsCx) -> Result<js::Tokens> {
		self.ts_declaration(ctx)
	}
}

impl<C: TsWireCodec> FunctionCodegen<JavaScript, C, TsDefault> for ResourceNative {
	fn functions(&self, ctx: &TsCx) -> Result<js::Tokens> {
		self.ts_codec_functions(&ctx.of_codec::<C>())
	}
}

impl ResourceNative {
	fn ts_declaration(&self, ctx: &TsCx) -> Result<js::Tokens> {
		let value_use = ctx
			.core
			.specialization_use(VALUE)
			.context("resource payload type")?;
		let value = value_use.target;
		let names = ctx.core.names;
		Ok(quote! {
			$((ctx.code.args_struct)())

			export type Ty = $(ctx.core.runtime_type("Resource"))<$(names.ty(value))>;
		})
	}
	fn ts_codec_functions(&self, ctx: &TsCodecCx) -> Result<js::Tokens> {
		let value_use = ctx
			.core
			.specialization_use(VALUE)
			.context("resource payload type")?;
		let value = value_use.target;
		let resource = &ctx.core.runtime("resource");
		let (pinput, poutput) = (&ctx.input(), &ctx.output());
		let names = ctx.core.names;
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
		Ok(quote! {
			export function $(ctx.func("serialize"))(_0: Ty, output: $poutput): void {
				$resource.serialize(_0, output);
				$(names.serialize(value))(_0.value, output);
			}

			export function $(ctx.func("deserialize"))$(ctx.de_params(quote!(input: $pinput))): Ty {
				const id = $resource.read_id(input);
				const payload = $(ctx.deserialize_call(value_use));
				return $resource.adopt(input, id, payload);
			}

			export function $(ctx.func("size_of"))(_0: Ty$(ctx.size_context())): number {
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
