use std::path::PathBuf;

use pds2_core::generator::rust;
use pds2_core::specializer::Registry;
use pds2_core::{ast, hir, mir};

const SCHEMA: &str = r#"
@scalar u8 @encoding bytes::be
def_native(u8);
@specializer protodef::container
def_native(container) {
	body {
		item(field) { type(Value); };
		item(virtual_field) { argument(value); type(Value); };
	};
};
@specializer protodef::union
def_native(union) {
	body {
		item(variant) { argument(match); type(Value) => void; };
		item(default) { anonymous; type(Value) => void; };
	};
	variant(external) { argument(tag); };
	variant(inline) { type(Tag); };
};
def_native(void) {
	is_void;
};
@specializer bifrostlink::iterator
def_native(iterator) {
	type(Value);
};
def(Holder) => container {
	field(chunks) => iterator => u8;
	field(tag) => u8;
};
def(Choice) => union(Tag: u8) {
	variant(none, match: 0);
	variant(stream, match: 1) => iterator => u8;
};
def(Plain) => container {
	field(tag) => u8;
};
"#;

fn types(reg: &Registry) -> mir::TypeMap {
	mir::from_hir(
		&hir::parse_ast(ast::parse(SCHEMA).unwrap(), reg).unwrap(),
		reg,
	)
	.unwrap()
}

fn registry() -> Registry {
	let mut reg = Registry::default();
	pds2_specializer_bytes::register(&mut reg);
	pds2_specializer_protodef::register(&mut reg);
	pds2_specializer_bifrostlink::register(&mut reg);
	reg
}

fn generated() -> std::collections::HashMap<PathBuf, String> {
	let reg = registry();
	let mut out = Default::default();
	rust::generate(&types(&reg), &mut out, &reg, None, None, &[]).unwrap();
	out
}

fn move_only(file: &str) {
	assert!(file.contains("#[derive(Debug)]"), "{file}");
	assert!(!file.contains("Clone"), "{file}");
	assert!(!file.contains("PartialEq"), "{file}");
}

#[test]
fn iterator_holders_are_move_only() {
	let out = generated();
	let holder = &out[&PathBuf::from("holder.rs")];
	assert!(
		holder.contains("pub chunks: ::bifrostlink::InputStream<super::U8>"),
		"{holder}"
	);
	move_only(holder);
	move_only(&out[&PathBuf::from("choice.rs")]);
	let plain = &out[&PathBuf::from("plain.rs")];
	assert!(plain.contains("Clone"), "{plain}");
}

#[test]
fn views_reject_iterators() {
	let reg = registry();
	let mut out = Default::default();
	let e = rust::generate(&types(&reg), &mut out, &reg, Some(""), None, &[]).unwrap_err();
	assert!(format!("{e:#}").contains("move-only"), "{e:#}");
}

#[test]
fn typescript_iterators_go_through_the_runtime() {
	let reg = registry();
	let mut out = Default::default();
	pds2_core::generator::typescript::generator(&types(&reg), &mut out, &reg).unwrap();
	let holder = &out[&PathBuf::from("Holder.ts")];
	assert!(holder.contains("chunks: InputStream<pds$u8.Ty>;"), "{holder}");
	let choice = &out[&PathBuf::from("Choice.ts")];
	assert!(
		choice.contains("{ kind: \"stream\"; value: InputStream<pds$u8.Ty> }"),
		"{choice}"
	);
}
