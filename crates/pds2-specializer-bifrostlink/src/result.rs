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
	BoxCost, Embed, Names, NativeCodegen, NativeCodegenCtx, NativeLayout, SlotVisitor, pds_io,
	specialization_use, visit_specialization,
};
use pds2_specializer_bytes::{Encoder, Encoding, Input};

pub struct ResultNative;

const OK: &str = "Ok";
const ERR: &str = "Err";

impl NativeLayout for ResultNative {
	fn visit(&self, native: &mir::NativeType, v: &mut dyn SlotVisitor) {
		visit_specialization(native, OK, Embed::Boxable(BoxCost::Low), v);
		visit_specialization(native, ERR, Embed::Boxable(BoxCost::Low), v);
	}
}

impl NativeCodegen<Rust> for ResultNative {
	fn inline_ty(
		&self,
		id: TypeId,
		native: &mir::NativeType,
		names: &dyn Names<Rust>,
	) -> Option<rust::Tokens> {
		let ok = specialization_use(native, OK)?.target;
		let err = specialization_use(native, ERR)?.target;
		let ok = names.slot_ty(id, &Ident::new(OK), ok);
		let err = names.slot_ty(id, &Ident::new(ERR), err);
		Some(quote!(::core::result::Result<$ok, $err>))
	}
	fn generate(&self, ctx: &NativeCodegenCtx<Rust>) -> Result<rust::Tokens> {
		let ok_use = ctx.specialization_use(OK).context("result ok type")?;
		let err_use = ctx.specialization_use(ERR).context("result err type")?;
		let (ok, err) = (ok_use.target, err_use.target);
		let (ok_slot, err_slot) = (Ident::new(OK), Ident::new(ERR));
		let tag = (ctx.resolve)("u8").ok_or_else(|| anyhow!("result needs the `u8` native"))?;
		let read_ok = ctx.slot_new(&ok_slot, quote!($(ctx.deserialize_call(ok_use))?));
		let read_err = ctx.slot_new(&err_slot, quote!($(ctx.deserialize_call(err_use))?));
		let (pinput, poutput, presult) = pds_io();
		let (pinput, poutput, presult) = (&pinput, &poutput, &presult);
		let names = ctx.names;
		let wrap = |variant: &str, value: rust::Tokens| {
			let inner = layout::call(quote!(::core::result::Result::$variant), vec![value]);
			layout::call(quote!(::core::result::Result::Ok), vec![inner])
		};
		let serialize = |pat: rust::Tokens, n: &str, slot: TypeId, v: &str| {
			layout::arm(
				pat,
				vec![quote!($(names.serialize(tag))(&$n, output)?;)],
				quote!($(names.serialize(slot))($v, output)),
				2,
			)
		};
		let deserialize = [
			layout::arm(quote!(0), vec![], wrap(OK, read_ok), 2),
			layout::arm(quote!(1), vec![], wrap(ERR, read_err), 2),
			layout::arm(
				quote!(_),
				vec![],
				quote!(::core::result::Result::Err($(ctx.runtime("Error"))::InvalidValue)),
				2,
			),
		];
		let size = layout::binary(
			vec![
				quote!($(names.size_of(tag))(&0)),
				quote!(match _0 $(layout::block(vec![
					layout::arm(quote!(::core::result::Result::Ok(v)), vec![], quote!($(names.size_of(ok))(v)), 2),
					layout::arm(quote!(::core::result::Result::Err(e)), vec![], quote!($(names.size_of(err))(e)), 2),
				]))),
			],
			"+",
			Rust::MAX_WIDTH - layout::TAB,
			quote!(),
		);
		Ok(quote! {
			$((ctx.args_struct)())

			pub type Ty = ::core::result::Result<$(ctx.slot_ty(&ok_slot, ok)), $(ctx.slot_ty(&err_slot, err))>;

			pub fn serialize(_0: &Ty, output: &mut $poutput) -> $presult<()> {
				match _0 {
					$(serialize(quote!(::core::result::Result::Ok(v)), "0", ok, "v"))
					$(serialize(quote!(::core::result::Result::Err(e)), "1", err, "e"))
				}
			}

			pub fn deserialize$(ctx.de_params(quote!(input: &mut $pinput))) -> $presult<Ty> {
				match $(names.deserialize(tag))(input)? $(layout::block(deserialize.into_iter().collect()))
			}

			pub fn size_of(_0: &Ty) -> usize {
				$size
			}
		})
	}
}

impl NativeCodegen<JavaScript> for ResultNative {
	fn inline_ty(
		&self,
		_id: TypeId,
		native: &mir::NativeType,
		names: &dyn Names<JavaScript>,
	) -> Option<js::Tokens> {
		let ok = specialization_use(native, OK)?.target;
		let err = specialization_use(native, ERR)?.target;
		Some(
			quote!({ kind: "ok"; value: $(names.ty(ok)) } | { kind: "err"; value: $(names.ty(err)) }),
		)
	}
	fn generate(&self, ctx: &NativeCodegenCtx<JavaScript>) -> Result<js::Tokens> {
		let ok_use = ctx.specialization_use(OK).context("result ok type")?;
		let err_use = ctx.specialization_use(ERR).context("result err type")?;
		let (ok, err) = (ok_use.target, err_use.target);
		let tag = (ctx.resolve)("u8").ok_or_else(|| anyhow!("result needs the `u8` native"))?;
		let (pinput, poutput) = (&ctx.runtime_type("Input"), &ctx.runtime_type("Output"));
		let perror = &ctx.runtime("PdsError");
		let names = ctx.names;
		let arms = [
			quote!({ kind: "ok"; value: $(names.ty(ok)) }),
			quote!({ kind: "err"; value: $(names.ty(err)) }),
		];
		let flat = quote!($(for a in &arms join ( | ) => $a));
		let ty = if layout::width(&flat).is_some_and(|w| w + 18 <= JavaScript::MAX_WIDTH) {
			quote!($flat;)
		} else {
			let mut ty = Tokens::new();
			ty.indent();
			for (i, a) in arms.into_iter().enumerate() {
				ty.append(quote!(| $a));
				if i == 1 {
					ty.append(";");
				}
				ty.push();
			}
			ty.unindent();
			ty
		};
		let value = |kind: &str, read: js::Tokens| {
			layout::record_within(
				quote!(),
				vec![quote!(kind: $(quoted(kind))), quote!(value: $read)],
				JavaScript::MAX_WIDTH - 3 * layout::TS_TAB - 12,
			)
		};
		let size = layout::fill(
			vec![
				quote!($(names.size_of(tag))(0)),
				quote!((_0.kind === "ok" ? $(names.size_of(ok))(_0.value) : $(names.size_of(err))(_0.value))),
			],
			"+",
			layout::TS_TAB + 7,
			1,
			quote!(;),
		);
		Ok(quote! {
			$((ctx.args_struct)())

			export type Ty = $ty

			export function serialize(_0: Ty, output: $poutput): void {
				if (_0.kind === "ok") {
					$(names.serialize(tag))(0, output);
					$(names.serialize(ok))(_0.value, output);
				} else {
					$(names.serialize(tag))(1, output);
					$(names.serialize(err))(_0.value, output);
				}
			}

			export function deserialize$(ctx.de_params(quote!(input: $pinput))): Ty {
				switch ($(names.deserialize(tag))(input)) {
					case 0:
						return $(value("ok", ctx.deserialize_call(ok_use)));
					case 1:
						return $(value("err", ctx.deserialize_call(err_use)));
					default:
						throw new $perror("InvalidValue", "result tag");
				}
			}

			export function size_of(_0: Ty): number {
				return $size
			}
		})
	}
}

impl Encoder for ResultNative {
	fn encode(&self, _cx: &Encoding, _v: &Val, _out: &mut Vec<u8>) -> Result<()> {
		bail!("result values exist only at runtime")
	}
	fn decode(&self, _cx: &Encoding, _t: &Target, _input: &mut Input) -> Result<Construction> {
		Err(anyhow!("result values exist only at runtime"))
	}
}
