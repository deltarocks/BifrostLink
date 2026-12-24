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
@specializer bifrostlink::pipe
def_native(pipe);
output() { repr(rust::default) { codec(bytes) { def(Holder); }; }; repr(ts::default) { codec(bytes) { def(Holder); }; }; }; def(Holder) => container {
	field(io) => pipe;
	field(tag) => u8;
};
def(Stdio) => union(Tag: u8) {
	variant(null, match: 0);
	variant(pipe, match: 1) => pipe;
};
def(Spec) => container {
	field(stdin) => Stdio;
	field(tag) => u8;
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
	rust::generate(&types(&reg), &mut out, &reg, None, &[]).unwrap();
	out
}

fn snapshot_files(out: &std::collections::HashMap<PathBuf, String>, names: &[&str]) -> String {
	names
		.iter()
		.map(|name| format!("=== {name} ===\n{}", out[&PathBuf::from(name)]))
		.collect::<Vec<_>>()
		.join("\n")
}

#[test]
fn holders_and_unions_are_move_only() {
	let out = generated();
	insta::assert_snapshot!(snapshot_files(
		&out,
		&["holder.rs", "pipe.rs", "stdio.rs", "spec.rs", "plain.rs"]
	));
}

#[test]
fn views_reject_pipes() {
	let reg = registry();
	let schema = format!("{SCHEMA}\noutput(view) {{ repr(rust::view) {{ codec(bytes) {{ def(Holder); }}; }}; }};");
	let types = mir::from_hir(
		&hir::parse_ast(ast::parse(&schema).unwrap(), &reg).unwrap(),
		&reg,
	)
	.unwrap();
	let mut out = Default::default();
	let e = rust::generate(&types, &mut out, &reg, None, &[]).unwrap_err();
	insta::assert_snapshot!(format!("{e:#}"));
}

#[test]
fn typescript_pipes_go_through_the_runtime() {
	let reg = registry();
	let mut out = Default::default();
	pds2_core::generator::typescript::generator(&types(&reg), &mut out, &reg).unwrap();
	insta::assert_snapshot!(snapshot_files(&out, &["Holder.ts", "Stdio.ts", "pipe.ts"]));
}

#[test]
fn directional_pipes_in_rust_and_typescript() {
	let schema = r#"
import("specializer:bytes", u8);
import("specializer:protodef", container);
import("specializer:bifrostlink", pipe);

output() {
	repr(rust::default) { codec(bytes) { def(Transfer); }; };
	repr(ts::default) { codec(bytes) { def(Transfer); }; };
};

def(Transfer) => container {
	field(duplex) => pipe;
	field(explicit_duplex) => pipe(duplex);
	field(reader) => pipe(read);
	field(writer) => pipe(write);
	field(tag) => u8;
};
"#;
	let reg = registry();
	let hir = hir::parse_ast(ast::parse(schema).unwrap(), &reg).unwrap();
	let mir = mir::from_hir(&hir, &reg).unwrap();

	let mut rs_out = Default::default();
	rust::generate(&mir, &mut rs_out, &reg, None, &[]).unwrap();
	insta::assert_snapshot!(
		"directional_pipes_rust",
		snapshot_files(
			&rs_out,
			&[
				"transfer.rs",
				"pipe/duplex.rs",
				"pipe/read.rs",
				"pipe/write.rs",
			]
		)
	);

	let mut ts_out = Default::default();
	pds2_core::generator::typescript::generator(&mir, &mut ts_out, &reg).unwrap();
	insta::assert_snapshot!(
		"directional_pipes_ts",
		snapshot_files(
			&ts_out,
			&[
				"Transfer.ts",
				"pipe/duplex.ts",
				"pipe/read.ts",
				"pipe/write.ts",
			]
		)
	);
}

#[test]
fn invalid_pipe_variant_is_rejected() {
	let schema = r#"
import("specializer:protodef", container);
import("specializer:bifrostlink", pipe);

def(Bad) => container {
	field(x) => pipe(bogus);
};
"#;
	let reg = registry();
	let err = hir::parse_ast(ast::parse(schema).unwrap(), &reg).unwrap_err();
	insta::assert_snapshot!(format!("{err:#}"));
}
