use anyhow::{Context as _, Result};
use genco::Tokens;
use genco::lang::{Lang, Rust, rust};
use genco::prelude::*;
use pds2_core::codec::{CodecError, CodecIr, CodecLowering, LoweringCx};
use pds2_core::hir::TypeId;
use pds2_core::lang::{JavaScript, js};
use pds2_core::mir;
use pds2_core::specializer::{
	CodecCx, Facets, FunctionCodegen, Names, NativeLayout, RustCodecCx, RustCx, RustRepr,
	RustWireCodec, SlotVisitor, StructCodegen, TsCodecCx, TsCx, TsDefault, TsWireCodec,
	specialization_use,
};
use pds2_specializer_bytes::Bytes;

pub struct Bodies<L: Lang> {
	pub serialize: Tokens<L>,
	pub deserialize: Tokens<L>,
	pub size_of: Tokens<L>,
}

pub trait RuntimeNative: Copy + 'static {
	const INLINE: bool = true;
	const VALUE_TRAITS: bool = false;

	fn visit(&self, _native: &mir::NativeType, _v: &mut dyn SlotVisitor) {}
	fn rust_ty(
		&self,
		id: TypeId,
		native: &mir::NativeType,
		names: &dyn Names<Rust>,
	) -> Result<rust::Tokens>;
	fn rust_bodies(&self, ctx: &RustCodecCx) -> Result<Bodies<Rust>>;
	fn ts_ty(&self, native: &mir::NativeType, names: &dyn Names<JavaScript>) -> Result<js::Tokens>;
	fn ts_alias(&self, ctx: &TsCx) -> Result<js::Tokens> {
		let ty = self.ts_ty(ctx.core.native, ctx.core.names)?;
		Ok(quote!($ty;))
	}
	fn ts_bodies(&self, ctx: &TsCodecCx) -> Result<Bodies<JavaScript>>;
}

pub fn target(native: &mir::NativeType, name: &str) -> Result<TypeId> {
	Ok(specialization_use(native, name)
		.with_context(|| format!("generic {name:?} is not bound"))?
		.target)
}

#[derive(Clone, Copy)]
struct Runtime<T>(T);

impl<T: RuntimeNative> NativeLayout for Runtime<T> {
	fn visit(&self, native: &mir::NativeType, v: &mut dyn SlotVisitor) {
		self.0.visit(native, v);
	}
}

impl<R: RustRepr, T: RuntimeNative> StructCodegen<Rust, R> for Runtime<T> {
	fn inline_ty(
		&self,
		id: TypeId,
		native: &mir::NativeType,
		names: &dyn Names<Rust>,
	) -> Option<rust::Tokens> {
		T::INLINE
			.then(|| self.0.rust_ty(id, native, names).ok())
			.flatten()
	}
	fn value_traits(&self, _native: &mir::NativeType) -> bool {
		T::VALUE_TRAITS
	}
	fn declare(&self, ctx: &RustCx) -> Result<rust::Tokens> {
		let ty = self
			.0
			.rust_ty(ctx.core.id, ctx.core.native, ctx.core.names)?;
		Ok(quote! {
			$((ctx.code.args_struct)())

			pub type Ty = $ty;
		})
	}
}

impl<R: RustRepr, C: RustWireCodec<R>, T: RuntimeNative> FunctionCodegen<Rust, C, R>
	for Runtime<T>
{
	fn functions(&self, ctx: &RustCx) -> Result<rust::Tokens> {
		let ctx = &ctx.of_codec::<C, R>();
		let Bodies {
			serialize,
			deserialize,
			size_of,
		} = self.0.rust_bodies(ctx)?;
		let (pinput, poutput, presult) = ctx.io();
		let presult = &presult;
		Ok(quote! {
			pub fn $(ctx.func("serialize"))$(ctx.ser_generics())(_0: &Ty, output: &mut $poutput) -> $presult<()>$(ctx.ser_where()) {
				$serialize
			}

			pub fn $(ctx.func("deserialize"))$(ctx.de_generics())$(ctx.de_params(quote!(input: &mut $pinput))) -> $presult<Ty>$(ctx.de_where()) {
				$deserialize
			}

			pub fn $(ctx.func("size_of"))$(ctx.size_generics())(_0: &Ty$(ctx.size_context())) -> usize$(ctx.size_where()) {
				$size_of
			}
		})
	}
}

impl<T: RuntimeNative> StructCodegen<JavaScript, TsDefault> for Runtime<T> {
	fn inline_ty(
		&self,
		_id: TypeId,
		native: &mir::NativeType,
		names: &dyn Names<JavaScript>,
	) -> Option<js::Tokens> {
		T::INLINE
			.then(|| self.0.ts_ty(native, names).ok())
			.flatten()
	}
	fn declare(&self, ctx: &TsCx) -> Result<js::Tokens> {
		Ok(quote! {
			$((ctx.code.args_struct)())

			export type Ty = $(self.0.ts_alias(ctx)?)
		})
	}
}

impl<C: TsWireCodec, T: RuntimeNative> FunctionCodegen<JavaScript, C, TsDefault> for Runtime<T> {
	fn functions(&self, ctx: &TsCx) -> Result<js::Tokens> {
		let ctx = &ctx.of_codec::<C>();
		let Bodies {
			serialize,
			deserialize,
			size_of,
		} = self.0.ts_bodies(ctx)?;
		let (pinput, poutput) = (ctx.input(), ctx.output());
		Ok(quote! {
			export function $(ctx.func("serialize"))(_0: Ty, output: $poutput): void {
				$serialize
			}

			export function $(ctx.func("deserialize"))$(ctx.de_params(quote!(input: $pinput))): Ty {
				$deserialize
			}

			export function $(ctx.func("size_of"))(_0: Ty$(ctx.size_context())): number {
				$size_of
			}
		})
	}
}

struct RuntimeOnly(&'static str);

impl CodecLowering for RuntimeOnly {
	fn lower(&self, cx: &LoweringCx) -> Result<CodecIr> {
		let mut enc = cx.block();
		enc.fail(CodecError::message(self.0));
		let mut dec = cx.block();
		dec.fail(CodecError::message(self.0));
		Ok(cx.ir(enc.finish_unit(), dec.finish_unit()))
	}
}

pub fn register(
	reg: &mut Facets,
	name: &str,
	native: impl RuntimeNative,
	runtime_only: &'static str,
) {
	let native = Runtime(native);
	reg.register_layout(name, native);
	reg.register_rust_codegen(name, native);
	reg.register_rust_functions::<Bytes>(name, native);
	reg.register_codegen::<TsDefault>(name, native);
	reg.register_functions::<Bytes, TsDefault>(name, native);
	reg.register_codec_lowering(name, "bytes", RuntimeOnly(runtime_only));
}
