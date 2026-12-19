use anyhow::{Result, anyhow, bail};
use genco::lang::{Rust, rust};
use genco::prelude::*;
use pds2_core::hir::TypeId;
use pds2_core::lang::{JavaScript, js};
use pds2_core::mir::{self, Construction};
use pds2_core::specializer::eval::{Target, Val};
use pds2_core::specializer::{
	CodecCx, FunctionCodegen, Names, StructCodegen, TsCx, NativeLayout, SlotVisitor, RustRepr, RustCx, RustCodecCx, RustWireCodec,
	TsCodecCx, TsDefault, TsWireCodec,
};
use pds2_specializer_bytes::{Encoder, Encoding, Input};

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

impl NativeLayout for PipeNative {
	fn visit(&self, _native: &mir::NativeType, _v: &mut dyn SlotVisitor) {}
}

impl<R: RustRepr> StructCodegen<Rust, R> for PipeNative {
	fn inline_ty(
		&self,
		_id: TypeId,
		native: &mir::NativeType,
		_names: &dyn Names<Rust>,
	) -> Option<rust::Tokens> {
		Some(PipeDir::of(native).rust_ty())
	}
	fn value_traits(&self, _native: &mir::NativeType) -> bool {
		false
	}
	fn declare(&self, ctx: &RustCx) -> Result<rust::Tokens> {
		self.declaration(ctx)
	}
}

impl<R: RustRepr, C: RustWireCodec<R>> FunctionCodegen<Rust, C, R> for PipeNative {
	fn functions(&self, ctx: &RustCx) -> Result<rust::Tokens> {
		self.codec_functions(&ctx.of_codec::<C, R>())
	}
}

impl PipeNative {
	fn declaration(&self, ctx: &RustCx) -> Result<rust::Tokens> {
		let ty = PipeDir::of(ctx.core.native).rust_ty();
		Ok(quote! {
			$((ctx.code.args_struct)())

			pub type Ty = $ty;
		})
	}
	fn codec_functions(&self, ctx: &RustCodecCx) -> Result<rust::Tokens> {
		let module = PipeDir::of(ctx.core.native).rust_mod();
		let (pinput, poutput, presult) = ctx.io();
		let (pinput, poutput, presult) = (&pinput, &poutput, &presult);
		Ok(quote! {
			pub fn $(ctx.func("serialize"))$(ctx.ser_generics())(_0: &Ty, output: &mut $poutput) -> $presult<()>$(ctx.ser_where()) {
				Ok(::bifrostlink::pds::$module::serialize(_0, output)?)
			}

			pub fn $(ctx.func("deserialize"))$(ctx.de_generics())$(ctx.de_params(quote!(input: &mut $pinput))) -> $presult<Ty>$(ctx.de_where()) {
				Ok(::bifrostlink::pds::$module::deserialize(input)?)
			}

			pub fn $(ctx.func("size_of"))$(ctx.size_generics())(_0: &Ty$(ctx.size_context())) -> usize$(ctx.size_where()) {
				::bifrostlink::pds::$module::size_of(_0)
			}
		})
	}
}

impl StructCodegen<JavaScript, TsDefault> for PipeNative {
	fn inline_ty(
		&self,
		_id: TypeId,
		native: &mir::NativeType,
		names: &dyn Names<JavaScript>,
	) -> Option<js::Tokens> {
		Some(quote!($(names.runtime_type(PipeDir::of(native).ts_ty()))))
	}
	fn declare(&self, ctx: &TsCx) -> Result<js::Tokens> {
		self.ts_declaration(ctx)
	}
}

impl<C: TsWireCodec> FunctionCodegen<JavaScript, C, TsDefault> for PipeNative {
	fn functions(&self, ctx: &TsCx) -> Result<js::Tokens> {
		self.ts_codec_functions(&ctx.of_codec::<C>())
	}
}

impl PipeNative {
	fn ts_declaration(&self, ctx: &TsCx) -> Result<js::Tokens> {
		let ty = PipeDir::of(ctx.core.native).ts_ty();
		Ok(quote! {
			$((ctx.code.args_struct)())

			export type Ty = $(ctx.core.runtime_type(ty));
		})
	}
	fn ts_codec_functions(&self, ctx: &TsCodecCx) -> Result<js::Tokens> {
		let codec = &ctx.core.runtime(PipeDir::of(ctx.core.native).ts_codec());
		let (pinput, poutput) = (&ctx.input(), &ctx.output());
		Ok(quote! {
			export function $(ctx.func("serialize"))(_0: Ty, output: $poutput): void {
				$codec.serialize(_0, output);
			}

			export function $(ctx.func("deserialize"))$(ctx.de_params(quote!(input: $pinput))): Ty {
				return $codec.deserialize(input);
			}

			export function $(ctx.func("size_of"))(_0: Ty$(ctx.size_context())): number {
				return $codec.size_of(_0);
			}
		})
	}
}

impl Encoder for PipeNative {
	fn encode(&self, _cx: &Encoding, _v: &Val, _out: &mut Vec<u8>) -> Result<()> {
		bail!("pipes exist only at runtime")
	}
	fn decode(&self, _cx: &Encoding, _t: &Target, _input: &mut Input) -> Result<Construction> {
		Err(anyhow!("pipes exist only at runtime"))
	}
}
