use anyhow::{Result, anyhow, bail};
use genco::lang::{Rust, rust};
use genco::prelude::*;
use pds2_core::lang::{JavaScript, js};
use pds2_core::mir::{self, Construction};
use pds2_core::specializer::eval::{Target, Val};
use pds2_core::specializer::{
	NativeCodegen, NativeCodegenCtx, NativeLayout, SlotVisitor, pds_io,
};
use pds2_specializer_bytes::{Encoder, Encoding, Input};

pub struct CapNative;

impl NativeLayout for CapNative {
	fn visit(&self, _native: &mir::NativeType, _v: &mut dyn SlotVisitor) {}
}

impl NativeCodegen<Rust> for CapNative {
	fn value_traits(&self, _native: &mir::NativeType) -> bool {
		false
	}
	fn generate(&self, ctx: &NativeCodegenCtx<Rust>) -> Result<rust::Tokens> {
		let (pinput, poutput, presult) = pds_io();
		let (pinput, poutput, presult) = (&pinput, &poutput, &presult);
		Ok(quote! {
			$((ctx.args_struct)())

			pub type Ty = Client;

			pub fn serialize(_0: &Ty, output: &mut $poutput) -> $presult<()> {
				::bifrostlink::__private::cap::serialize(_0.__handle(), output)
			}

			pub fn deserialize$(ctx.de_params(quote!(input: &mut $pinput))) -> $presult<Ty> {
				::core::result::Result::Ok(Client::__from_handle(
					::bifrostlink::__private::cap::deserialize(input)?,
				))
			}

			pub fn size_of(_0: &Ty) -> usize {
				::bifrostlink::__private::cap::size_of(_0.__handle())
			}
		})
	}
}

impl NativeCodegen<JavaScript> for CapNative {
	fn generate(&self, ctx: &NativeCodegenCtx<JavaScript>) -> Result<js::Tokens> {
		let cap = &ctx.runtime("cap");
		let (pinput, poutput) = (&ctx.runtime_type("Input"), &ctx.runtime_type("Output"));
		Ok(quote! {
			$((ctx.args_struct)())

			export type Ty = Client;

			export function serialize(_0: Ty, output: $poutput): void {
				$cap.serialize(_0.__handle(), output);
			}

			export function deserialize$(ctx.de_params(quote!(input: $pinput))): Ty {
				return Client.__fromHandle($cap.deserialize(input));
			}

			export function size_of(_0: Ty): number {
				return $cap.size_of(_0.__handle());
			}
		})
	}
}

impl Encoder for CapNative {
	fn encode(&self, _cx: &Encoding, _v: &Val, _out: &mut Vec<u8>) -> Result<()> {
		bail!("capabilities exist only at runtime")
	}
	fn decode(&self, _cx: &Encoding, _t: &Target, _input: &mut Input) -> Result<Construction> {
		Err(anyhow!("capabilities exist only at runtime"))
	}
}
