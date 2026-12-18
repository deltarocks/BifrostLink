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
	rust::generate(&types(&reg), &mut out, &reg, None, None, &[]).unwrap();
	out
}

fn move_only(file: &str) {
	assert!(file.contains("#[derive(Debug)]"), "{file}");
	assert!(!file.contains("Clone"), "{file}");
	assert!(!file.contains("PartialEq"), "{file}");
}

#[test]
fn holders_are_move_only() {
	let out = generated();
	let holder = &out[&PathBuf::from("holder.rs")];
	assert!(holder.contains("pub io: ::bifrostlink::Pipe"), "{holder}");
	move_only(holder);
	let pipe = &out[&PathBuf::from("pipe.rs")];
	assert!(
		pipe.contains("::bifrostlink::pds::pipe::serialize"),
		"{pipe}"
	);
}

#[test]
fn unions_inside_containers_are_move_only() {
	let out = generated();
	move_only(&out[&PathBuf::from("stdio.rs")]);
	move_only(&out[&PathBuf::from("spec.rs")]);
	let plain = &out[&PathBuf::from("plain.rs")];
	assert!(plain.contains("Clone"), "{plain}");
}

#[test]
fn views_reject_pipes() {
	let reg = registry();
	let mut out = Default::default();
	let e = rust::generate(&types(&reg), &mut out, &reg, Some(""), None, &[]).unwrap_err();
	assert!(format!("{e:#}").contains("move-only"), "{e:#}");
}

#[test]
fn typescript_pipes_go_through_the_runtime() {
	let reg = registry();
	let mut out = Default::default();
	pds2_core::generator::typescript::generator(&types(&reg), &mut out, &reg).unwrap();
	let holder = &out[&PathBuf::from("Holder.ts")];
	assert!(holder.contains("io: Pipe;"), "{holder}");
	let stdio = &out[&PathBuf::from("Stdio.ts")];
	assert!(stdio.contains("{ kind: \"pipe\"; value: Pipe }"), "{stdio}");
	let pipe = &out[&PathBuf::from("pipe.ts")];
	for expected in [
		"import { type DecodeInput, type EncodeOutput, type Input, type Output, type Pipe, pipe } from \"../pds.ts\";",
		"export type Ty = Pipe;",
		"pipe.serialize(_0, output);",
		"return pipe.deserialize(input);",
	] {
		assert!(pipe.contains(expected), "{expected:?} missing from {pipe}");
	}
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
	rust::generate(&mir, &mut rs_out, &reg, None, None, &[]).unwrap();
	let transfer_rs = &rs_out[&PathBuf::from("transfer.rs")];
	assert!(transfer_rs.contains("pub duplex: ::bifrostlink::Pipe,"), "{transfer_rs}");
	assert!(
		transfer_rs.contains("pub explicit_duplex: ::bifrostlink::Pipe,"),
		"{transfer_rs}"
	);
	assert!(
		transfer_rs.contains("pub reader: ::bifrostlink::PipeReader,"),
		"{transfer_rs}"
	);
	assert!(
		transfer_rs.contains("pub writer: ::bifrostlink::PipeWriter,"),
		"{transfer_rs}"
	);
	move_only(transfer_rs);
	assert!(
		rs_out[&PathBuf::from("pipe/duplex.rs")].contains("::bifrostlink::pds::pipe::serialize")
	);
	assert!(
		rs_out[&PathBuf::from("pipe/read.rs")]
			.contains("::bifrostlink::pds::pipe_reader::serialize")
	);
	assert!(
		rs_out[&PathBuf::from("pipe/write.rs")]
			.contains("::bifrostlink::pds::pipe_writer::serialize")
	);

	let mut ts_out = Default::default();
	pds2_core::generator::typescript::generator(&mir, &mut ts_out, &reg).unwrap();
	let transfer_ts = &ts_out[&PathBuf::from("Transfer.ts")];
	assert!(transfer_ts.contains("duplex: Pipe;"), "{transfer_ts}");
	assert!(transfer_ts.contains("explicit_duplex: Pipe;"), "{transfer_ts}");
	assert!(transfer_ts.contains("reader: PipeReader;"), "{transfer_ts}");
	assert!(transfer_ts.contains("writer: PipeWriter;"), "{transfer_ts}");
	assert!(ts_out[&PathBuf::from("pipe/duplex.ts")].contains("pipe.serialize(_0, output);"));
	assert!(ts_out[&PathBuf::from("pipe/read.ts")].contains("pipeReader.serialize(_0, output);"));
	assert!(ts_out[&PathBuf::from("pipe/write.ts")].contains("pipeWriter.serialize(_0, output);"));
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
	assert!(format!("{err:#}").contains("unknown variant"), "{err:#}");
}
