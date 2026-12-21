use anyhow::{Context as _, Result};
use genco::lang::{Rust, rust};
use genco::prelude::*;
use pds2_core::ast::Ident;
use pds2_core::generator::layout::{self, Layout as _};
use pds2_core::hir::TypeId;
use pds2_core::lang::{JavaScript, js};
use pds2_core::mir;
use pds2_core::specializer::{
	BoxCost, CodecCx, Embed, Names, RustCodecCx, SlotVisitor, TsCodecCx, TsCx,
	visit_specialization,
};

use crate::runtime::{Bodies, RuntimeNative, target};

#[derive(Clone, Copy)]
pub struct ResultNative;

const OK: &str = "Ok";
const ERR: &str = "Err";
const TAG: &str = "Tag";

fn targets(native: &mir::NativeType) -> Result<(TypeId, TypeId)> {
	let ok = target(native, OK).context("result ok type")?;
	let err = target(native, ERR).context("result err type")?;
	target(native, TAG)?;
	Ok((ok, err))
}

fn ts_arms(native: &mir::NativeType, names: &dyn Names<JavaScript>) -> Result<[js::Tokens; 2]> {
	let (ok, err) = targets(native)?;
	Ok([
		quote!({ kind: "ok"; value: $(names.ty(ok)) }),
		quote!({ kind: "err"; value: $(names.ty(err)) }),
	])
}

impl RuntimeNative for ResultNative {
	const VALUE_TRAITS: bool = true;

	fn visit(&self, native: &mir::NativeType, v: &mut dyn SlotVisitor) {
		visit_specialization(native, OK, Embed::Boxable(BoxCost::Low), v);
		visit_specialization(native, ERR, Embed::Boxable(BoxCost::Low), v);
	}
	fn rust_ty(
		&self,
		id: TypeId,
		native: &mir::NativeType,
		names: &dyn Names<Rust>,
	) -> Result<rust::Tokens> {
		let (ok, err) = targets(native)?;
		let ok = names.slot_ty(id, &Ident::new(OK), ok);
		let err = names.slot_ty(id, &Ident::new(ERR), err);
		Ok(quote!(::core::result::Result<$ok, $err>))
	}
	fn rust_bodies(&self, ctx: &RustCodecCx) -> Result<Bodies<Rust>> {
		let ok_use = ctx.core.specialization_use(OK).context("result ok type")?;
		let err_use = ctx
			.core
			.specialization_use(ERR)
			.context("result err type")?;
		let (ok, err) = (ok_use.target, err_use.target);
		let tag = ctx.core.specialization(TAG)?;
		let read_ok = ctx
			.core
			.slot_new(&Ident::new(OK), quote!($(ctx.deserialize_call(ok_use))?));
		let read_err = ctx
			.core
			.slot_new(&Ident::new(ERR), quote!($(ctx.deserialize_call(err_use))?));
		let names = ctx.core.names;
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
		let deserialize = vec![
			layout::arm(quote!(0), vec![], wrap(OK, read_ok), 2),
			layout::arm(quote!(1), vec![], wrap(ERR, read_err), 2),
			layout::arm(
				quote!(_),
				vec![],
				quote!(::core::result::Result::Err($(rust::import("crate::pds", "Error"))::from($(rust::import("crate::pds", "NoArmMatched")) {}).into())),
				2,
			),
		];
		Ok(Bodies {
			serialize: quote! {
				match _0 {
					$(serialize(quote!(::core::result::Result::Ok(v)), "0", ok, "v"))
					$(serialize(quote!(::core::result::Result::Err(e)), "1", err, "e"))
				}
			},
			deserialize: quote!(match $(names.deserialize(tag))(input)? $(layout::block(deserialize))),
			size_of: layout::binary(
				vec![
					quote!($(names.sized(tag, quote!(&0)))),
					quote!(match _0 $(layout::block(vec![
						layout::arm(quote!(::core::result::Result::Ok(v)), vec![], quote!($(names.sized(ok, quote!(v)))), 2),
						layout::arm(quote!(::core::result::Result::Err(e)), vec![], quote!($(names.sized(err, quote!(e)))), 2),
					]))),
				],
				"+",
				Rust::MAX_WIDTH - layout::TAB,
				quote!(),
			),
		})
	}
	fn ts_ty(&self, native: &mir::NativeType, names: &dyn Names<JavaScript>) -> Result<js::Tokens> {
		let [ok, err] = ts_arms(native, names)?;
		Ok(quote!($ok | $err))
	}
	fn ts_alias(&self, ctx: &TsCx) -> Result<js::Tokens> {
		let flat = self.ts_ty(ctx.core.native, ctx.core.names)?;
		if layout::width(&flat).is_some_and(|w| w + 18 <= JavaScript::MAX_WIDTH) {
			return Ok(quote!($flat;));
		}
		let [ok, err] = ts_arms(ctx.core.native, ctx.core.names)?;
		let mut ty = Tokens::new();
		ty.indent();
		ty.append(quote!(| $ok));
		ty.push();
		ty.append(quote!(| $err;));
		ty.push();
		ty.unindent();
		Ok(ty)
	}
	fn ts_bodies(&self, ctx: &TsCodecCx) -> Result<Bodies<JavaScript>> {
		let ok_use = ctx.core.specialization_use(OK).context("result ok type")?;
		let err_use = ctx
			.core
			.specialization_use(ERR)
			.context("result err type")?;
		let (ok, err) = (ok_use.target, err_use.target);
		let tag = ctx.core.specialization(TAG)?;
		let perror = &ctx.core.runtime("errors");
		let names = ctx.core.names;
		let value = |kind: &str, read: js::Tokens| {
			layout::record_within(
				quote!(),
				vec![quote!(kind: $(quoted(kind))), quote!(value: $read)],
				JavaScript::MAX_WIDTH - 3 * layout::TS_TAB - 12,
			)
		};
		let size = layout::fill(
			vec![
				quote!($(names.sized(tag, quote!(0)))),
				quote!((_0.kind === "ok" ? $(names.sized(ok, quote!(_0.value))) : $(names.sized(err, quote!(_0.value))))),
			],
			"+",
			layout::TS_TAB + 7,
			1,
			quote!(;),
		);
		Ok(Bodies {
			serialize: quote! {
				if (_0.kind === "ok") {
					$(names.serialize(tag))(0, output);
					$(names.serialize(ok))(_0.value, output);
				} else {
					$(names.serialize(tag))(1, output);
					$(names.serialize(err))(_0.value, output);
				}
			},
			deserialize: quote! {
				switch ($(names.deserialize(tag))(input)) {
					case 0:
						return $(value("ok", ctx.deserialize_call(ok_use)));
					case 1:
						return $(value("err", ctx.deserialize_call(err_use)));
					default:
						throw new $perror.NoArmMatched.Error();
				}
			},
			size_of: quote!(return $size),
		})
	}
}
