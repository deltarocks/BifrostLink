use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};

use anyhow::Result;
use pds2_core::generator::split::Split;
use pds2_core::generator::{rust, typescript};
use pds2_core::module::{ModuleSpec, NoFiles, parse_program};
use pds2_core::specializer::Registry;
use pds2_core::{ast, definition, hir, mir};
use pds2_specializer_bifrostlink::service_id;

const SCHEMA: &str = include_str!("remowt.pds");

const NATIVES: &str = r#"
@scalar u8 @encoding bytes::be
def_native(u8);
@specializer protodef::container
def_native(container) {
	body {
		item(field) { type(Value); };
		item(virtual_field) { argument(value); type(Value); };
	};
};
"#;

fn registry() -> Registry {
	let mut reg = Registry::default();
	pds2_specializer_bytes::register(&mut reg);
	pds2_specializer_generic::register(&mut reg);
	pds2_specializer_protodef::register(&mut reg);
	pds2_specializer_bifrostlink::register(&mut reg);
	reg
}

fn types(schema: &str) -> Result<mir::TypeMap> {
	let reg = registry();
	mir::from_hir(&hir::parse_ast(ast::parse(schema)?, &reg)?, &reg)
}

fn program(schema: &str, reg: &Registry) -> Result<(mir::TypeMap, Vec<definition::DefinitionUse>)> {
	let root = ModuleSpec::File("schema.pds".to_owned());
	let program = parse_program(&root, Some(ast::parse(schema)?), &NoFiles, reg)?;
	Ok((mir::from_hir(&program.ns, reg)?, program.definitions))
}

fn compile(schema: &str) -> Result<BTreeMap<PathBuf, String>> {
	let reg = registry();
	let (types, uses) = program(schema, &reg)?;
	let mut out = Default::default();
	rust::generate(&types, &mut out, &reg, None, &uses)?;
	Ok(out.into_iter().collect())
}

fn compile_ts(schema: &str) -> Result<BTreeMap<PathBuf, String>> {
	let reg = registry();
	let (types, uses) = program(schema, &reg)?;
	let mut out = Default::default();
	typescript::generator(&types, &mut out, &reg)?;
	definition::generate_typescript(&types, &uses, &reg, &mut out)?;
	Ok(out.into_iter().collect())
}

fn compile_split(
	schema: &str,
	packages: &[&str],
	module: &str,
) -> Result<BTreeMap<PathBuf, String>> {
	let reg = registry();
	let (types, uses) = program(schema, &reg)?;
	let split = Split {
		name: "app".to_owned(),
		prelude: String::new(),
		dependencies: vec![],
		root_doc: None,
		namespace_docs: BTreeMap::new(),
		versions: BTreeMap::new(),
		packages: packages.iter().map(|p| (*p).to_owned()).collect(),
		modules: [(module.to_owned(), PathBuf::from("/host/src/link"))].into(),
	};
	let mut out = Default::default();
	rust::generate(&types, &mut out, &reg, Some(&split), &uses)?;
	Ok(out.into_iter().collect())
}

fn err(schema: &str) -> String {
	match compile(&format!("{NATIVES}{schema}")) {
		Ok(_) => panic!("schema compiled: {schema}"),
		Err(e) => format!("{e:#}"),
	}
}

fn snapshot_files(out: &BTreeMap<PathBuf, String>, names: &[&str]) -> String {
	names
		.iter()
		.map(|name| {
			let text = out
				.get(&PathBuf::from(name))
				.unwrap_or_else(|| panic!("{name} missing from {:?}", out.keys()));
			format!("=== {name} ===\n{text}")
		})
		.collect::<Vec<_>>()
		.join("\n")
}

#[test]
fn service_id_is_sha3_prefix() {
	assert_eq!(service_id("abc"), 0x3a985da7);
}

#[test]
fn lowers_to_request_and_response_types() {
	let types = types(SCHEMA).unwrap();
	let mut names: Vec<String> = types.0.values().map(|d| format!("{:?}", d.name)).collect();
	names.sort();
	insta::assert_snapshot!(names.join("\n"));
}

#[test]
fn generates_server_and_client() {
	let out = compile(SCHEMA).unwrap();
	assert!(out.contains_key(&PathBuf::from("remowt/pty/open_shell/request.rs")));
	insta::assert_snapshot!(out[&PathBuf::from("remowt/pty/mod.rs")]);
}

#[test]
fn generates_typescript_server_and_client() {
	let out = compile_ts(SCHEMA).unwrap();
	insta::assert_snapshot!(snapshot_files(
		&out,
		&["remowt/Pty/service.ts", "remowt/Pty/mod.ts"]
	));
}

#[test]
fn client_decodes_a_generic_native_response_through_a_closure() {
	let out = compile(
		"import(\"specializer:bytes\", u8, void);\nimport(\"specializer:protodef\", container);\nservice(S) { request(a, id: 1) { field(b) => u8; } => void; };",
	)
	.unwrap();
	insta::assert_snapshot!(out[&PathBuf::from("s/mod.rs")]);
}

#[test]
fn typescript_client_omits_empty_requests() {
	let out = compile_ts(&format!(
		"{NATIVES}service(S) {{ request(a, id: 1) {{}} => u8; notification(b, id: 2) {{}}; }};"
	))
	.unwrap();
	insta::assert_snapshot!(out[&PathBuf::from("S/service.ts")]);
}

#[test]
fn service_validation_errors() {
	let mut seen = HashMap::new();
	let (a, b) = (0u32..)
		.find_map(|n| {
			let name = format!("S{n}");
			seen.insert(service_id(&name), name.clone())
				.map(|other| (other, name))
		})
		.unwrap();
	let collision = format!(
		"service({a}) {{ notification(x, id: 0) {{}}; }}; service({b}) {{ notification(x, id: 0) {{}}; }};"
	);
	let ts_reserved = format!(
		"{:#}",
		compile_ts(&format!(
			"{NATIVES}service(S) {{ notification(remote, id: 1) {{}}; }};"
		))
		.expect_err("should be rejected")
	);
	let mut cases: Vec<(&str, String)> = [
		("ts_reserved_name", ts_reserved),
		(
			"missing_id",
			err("service(S) { request(a) { field(x) => u8; }; };"),
		),
		(
			"duplicate_id",
			err("service(S) { request(a, id: 1) {}; notification(b, id: 1) {}; };"),
		),
		(
			"duplicate_name",
			err("service(S) { request(a, id: 1) {}; request(a, id: 2) {}; };"),
		),
		(
			"notification_response",
			err("service(S) { notification(a, id: 1) {} => u8; };"),
		),
		(
			"unused_flag",
			err("service(S) { request(a, id: 1, blocking: true) {}; };"),
		),
		(
			"shadowed_request",
			err(
				"def(Request) => container { field(x) => u8; }; service(S) { request(a, id: 1) { field(x) => Request; }; };",
			),
		),
		("empty_service", err("service(S) {};")),
		(
			"reserved_method_name",
			err("service(S) { request(method, id: 1) {}; };"),
		),
		("unknown_statement", err("service(S) { bogus(x); };")),
		(
			"reserved_field_from",
			err("service(S) { request(a, id: 1) { field(from) => u8; }; };"),
		),
		("service_id_collision", err(&collision)),
	]
	.into_iter()
	.collect();
	let rendered = cases
		.drain(..)
		.map(|(label, msg)| format!("[{label}]\n{msg}"))
		.collect::<Vec<_>>()
		.join("\n\n");
	insta::assert_snapshot!(rendered);
}

const PACKAGED: &str = "def(Thing) { export; } => container { field(x) => u8; }; package(link) { service(Front) { request(ask, id: 1) { field(thing) => Thing; } => u8; }; };";

#[test]
fn service_types_live_in_a_module_package() {
	let out = compile_split(&format!("{NATIVES}{PACKAGED}"), &["link"], "link").unwrap();
	assert!(
		!out.contains_key(&PathBuf::from("app-link/Cargo.toml")),
		"{:?}",
		out.keys()
	);
	let at = |file: &str| -> &str {
		out.get(Path::new("/host/src/link").join(file).as_path())
			.unwrap_or_else(|| panic!("{file} missing from {:?}", out.keys()))
	};
	insta::assert_snapshot!(format!(
		"=== /host/src/link/mod.rs ===\n{}\n=== /host/src/link/front/ask/request.rs ===\n{}\n=== /host/src/link/front/mod.rs ===\n{}\n=== app-root/src/lib.rs ===\n{}",
		at("mod.rs"),
		at("front/ask/request.rs"),
		at("front/mod.rs"),
		out[&PathBuf::from("app-root/src/lib.rs")],
	));
}

#[test]
fn types_using_a_module_package_follow_it() {
	let schema = format!(
		"{NATIVES}package(link) {{ def(Inner) => container {{ field(x) => u8; }}; }}; def(Outer) => container {{ field(i) => link::Inner; }};"
	);
	let out = compile_split(&schema, &["link"], "link").unwrap();
	assert!(
		out.contains_key(&PathBuf::from("/host/src/link/outer.rs")),
		"{:?}",
		out.keys()
	);
}

#[test]
fn module_package_types_stay_in_their_package() {
	let direct = format!(
		"{NATIVES}package(link) {{ def(Inner) => container {{ field(x) => u8; }}; }}; package(other) {{ def(Outer) => container {{ field(i) => link::Inner; }}; }};"
	);
	let direct_err = compile_split(&direct, &["link", "other"], "link").unwrap_err();
	let through_root = format!(
		"{NATIVES}package(link) {{ def(Inner) => container {{ field(x) => u8; }}; }}; def(Middle) => container {{ field(i) => link::Inner; }}; package(other) {{ def(Outer) => container {{ field(m) => Middle; }}; }};"
	);
	let indirect_err = compile_split(&through_root, &["link", "other"], "link").unwrap_err();
	insta::assert_snapshot!(format!(
		"[direct]\n{direct_err:#}\n\n[through_root]\n{indirect_err:#}"
	));
}

const ERR_NATIVES: &str = r#"
@scalar u8 @encoding bytes::be
def_native(u8);
@specializer protodef::container
def_native(container) {
	body {
		item(field) { type(Value); };
		item(virtual_field) { argument(value); type(Value); };
	};
};
@specializer bifrostlink::iterator
def_native(iterator) {
	type(Value);
};
"#;

#[test]
fn three_level_errors_and_throws_in_rust_and_ts() {
	let schema = format!(
		r#"{ERR_NATIVES}
		namespace(app) {{
			@display("auth denied")
			error(AuthDenied) {{ }};
			error(RateLimited) {{
				field(retry_ms) => u8;
			}};
			@display("missing code {{code}}")
			error(Missing) {{
				field(code) => u8;
			}};

			throws(AuthDenied);

			service(Plain) {{
				request(ping, id: 1) {{}} => u8;
			}};

			service(Files) {{
				throws(RateLimited);
				request(stat, id: 1) {{}} => u8;
				request(read, id: 2) {{
					throws(Missing);
				}} => u8;
			}};
		}};
	"#
	);

	let out = compile(&schema).unwrap();
	insta::assert_snapshot!(
		"three_level_errors_rust",
		snapshot_files(
			&out,
			&[
				"app/mod.rs",
				"app/plain/mod.rs",
				"app/plain/ping/mod.rs",
				"app/files/mod.rs",
				"app/files/stat/mod.rs",
				"app/files/read/mod.rs",
			]
		)
	);

	let ts = compile_ts(&schema).unwrap();
	insta::assert_snapshot!(
		"three_level_errors_ts",
		snapshot_files(
			&ts,
			&[
				"app/error.ts",
				"app/Files/service.ts",
				"app/Files/read/error.ts",
				"app/Missing.ts",
			]
		)
	);
}

#[test]
fn output_and_input_iterators_in_service() {
	let schema = format!(
		r#"{ERR_NATIVES}
		service(Stream) {{
			request(download, id: 1) {{
				field(id) => u8;
			}} => iterator => u8;
			request(upload, id: 2) {{
				field(chunks) => iterator => u8;
			}} => u8;
			request(chat, id: 3) {{
				field(incoming) => iterator => u8;
			}} => iterator => u8;
		}};
	"#
	);
	let out = compile(&schema).unwrap();
	insta::assert_snapshot!("iterators_service_rust", out[&PathBuf::from("stream/mod.rs")]);

	let ts = compile_ts(&schema).unwrap();
	insta::assert_snapshot!("iterators_service_ts", ts[&PathBuf::from("Stream/service.ts")]);
}

#[test]
fn rejects_invalid_throws_and_iterators() {
	let nested = compile(&format!(
		"{ERR_NATIVES} def(Nested) => container {{ field(xs) => iterator => u8; }}; service(S) {{ request(a, id: 1) {{}} => Nested; request(b, id: 2) {{}} => iterator => iterator => u8; }};"
	))
	.unwrap();
	insta::assert_snapshot!(
		"nested_iterators_rust",
		snapshot_files(&nested, &["nested.rs", "s/mod.rs", "s/a/mod.rs", "s/b/mod.rs"])
	);

	// Disambiguated with `as` works.
	compile(&format!(
		"{ERR_NATIVES} namespace(a) {{ error(Fail) {{ }}; }}; namespace(b) {{ error(Fail) {{ }}; }}; service(S) {{ throws(a::Fail as AFail, b::Fail as BFail); request(x, id: 1) {{}}; }};"
	))
	.unwrap();

	let errors = [
		(
			"non_error_in_throws",
			format!(
				"{ERR_NATIVES} def(NotErr) => container {{}}; service(S) {{ throws(NotErr); request(a, id: 1) {{}}; }};"
			),
		),
		(
			"throws_on_notification",
			format!(
				"{ERR_NATIVES} error(Boom) {{ }}; service(S) {{ notification(a, id: 1) {{ throws(Boom); }}; }};"
			),
		),
		(
			"uncancellable_stream",
			format!(
				"{ERR_NATIVES} service(S) {{ request(a, id: 1, cancel: false) {{}} => iterator => u8; }};"
			),
		),
		(
			"iterator_in_error",
			format!(
				"{ERR_NATIVES} error(Bad) {{ field(xs) => iterator => u8; }}; service(S) {{ request(a, id: 1) {{}}; }};"
			),
		),
		(
			"duplicate_error_variant",
			format!(
				"{ERR_NATIVES} namespace(a) {{ error(Fail) {{ }}; }}; namespace(b) {{ error(Fail) {{ }}; }}; service(S) {{ throws(a::Fail, b::Fail); request(x, id: 1) {{}}; }};"
			),
		),
		(
			"interface_in_error",
			format!(
				"{ERR_NATIVES} interface(C) {{ request(a, id: 1) {{}}; }}; error(Bad) {{ field(c) => C; }}; service(S) {{ request(x, id: 1) {{}}; }};"
			),
		),
	]
	.into_iter()
	.map(|(label, src)| format!("[{label}]\n{:#}", compile(&src).unwrap_err()))
	.collect::<Vec<_>>()
	.join("\n\n");
	insta::assert_snapshot!("invalid_throws_and_iterators_errors", errors);
}

#[test]
fn interfaces_and_pipelining_in_rust_and_ts() {
	let src = format!(
		r#"{ERR_NATIVES}
		namespace(demo) {{
			error(Overflow) {{ }};
			throws(Overflow);

			interface(Counter) {{
				request(inc, id: 1) {{ field(by) => u8; }} => u8;
				request(fork, id: 2) {{}} => Counter;
				request(ticks, id: 3) {{ field(n) => u8; }} => iterator => u8;
				notification(reset, id: 4) {{}};
			}};

			def(Pair) => container {{
				field(id) => u8;
				field(first) => Counter;
				field(second) => Counter;
			}};

			service(Factory) {{
				request(ping, id: 1) {{ field(x) => u8; }} => u8;
				request(create, id: 2) {{ field(initial) => u8; }} => Counter;
				request(create_pair, id: 3) {{}} => Pair;
				request(stream_counters, id: 4) {{}} => iterator => Counter;
			}};
		}};
		"#
	);

	let rs = compile(&src).unwrap();
	insta::assert_snapshot!(
		"interfaces_and_pipelining_rust",
		snapshot_files(
			&rs,
			&[
				"demo/counter.rs",
				"demo/factory/mod.rs",
				"demo/factory/create_pair/mod.rs",
			]
		)
	);

	let ts = compile_ts(&src).unwrap();
	insta::assert_snapshot!(
		"interfaces_and_pipelining_ts",
		snapshot_files(&ts, &["demo/Counter.ts", "demo/Factory/service.ts"])
	);
}

#[test]
fn resumable_interfaces_overflow_watch_collection_and_cursor_streams() {
	let src = format!(
		r#"{ERR_NATIVES}
		import("specializer:bifrostlink", watch, collection);

		namespace(app) {{
			error(NoGrant) {{ }};
			throws(NoGrant);

			interface(Workspace, resume) {{
				request(env, id: 1) {{}} => watch(resume) => u8;
				request(agents, id: 2) {{}} => collection(Key: u8, window: 16, max: 128, resume) => u8;
				request(build_log, id: 3) {{ field(build) => u8; }} => iterator(resume: u8) => u8;
				request(ot, id: 4) {{}} => iterator(window: 32, overflow: lag(256), resume: u8) => u8;
				request(term, id: 5) {{}} => iterator(overflow: coalesce(65536), resume: u8) => u8;
				request(plain_watch, id: 6) {{}} => watch => u8;
				request(plain_coll, id: 7) {{}} => collection(Key: u8) => u8;
			}};

			service(Hub) {{
				request(attach, id: 1) {{}} => Workspace;
			}};
		}};
		"#
	);

	let rs = compile(&src).unwrap();
	insta::assert_snapshot!("resumable_workspace_rust", rs[&PathBuf::from("app/workspace.rs")]);

	let ts = compile_ts(&src).unwrap();
	insta::assert_snapshot!("resumable_workspace_ts", ts[&PathBuf::from("app/Workspace.ts")]);
}

#[test]
fn rejects_invalid_resume_watch_collection_schemas() {
	let errors = [
		(
			"resume_on_service",
			format!("{ERR_NATIVES} service(S, resume) {{ request(a, id: 1) {{}}; }};"),
		),
		(
			"iterator_resume_missing_cursor",
			format!(
				"{ERR_NATIVES} service(S) {{ request(a, id: 1) {{}} => iterator(resume) => u8; }};"
			),
		),
		(
			"reserved_after_field",
			format!(
				"{ERR_NATIVES} service(S) {{ request(a, id: 1) {{ field(after) => u8; }} => iterator(resume: u8) => u8; }};"
			),
		),
		(
			"watch_in_error",
			format!(
				"{ERR_NATIVES} import(\"specializer:bifrostlink\", watch); error(Bad) {{ field(w) => watch => u8; }}; service(S) {{ request(a, id: 1) {{}}; }};"
			),
		),
	]
	.into_iter()
	.map(|(label, src)| format!("[{label}]\n{:#}", compile(&src).unwrap_err()))
	.collect::<Vec<_>>()
	.join("\n\n");
	insta::assert_snapshot!(errors);
}
