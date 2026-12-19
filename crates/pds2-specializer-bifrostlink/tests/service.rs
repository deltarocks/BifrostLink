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
	rust::generate(&types, &mut out, &reg, None, None, &uses)?;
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
	rust::generate(&types, &mut out, &reg, None, Some(&split), &uses)?;
	Ok(out.into_iter().collect())
}

fn err(schema: &str) -> String {
	match compile(&format!("{NATIVES}{schema}")) {
		Ok(_) => panic!("schema compiled: {schema}"),
		Err(e) => format!("{e:#}"),
	}
}

fn squash(s: &str) -> String {
	s.chars().filter(|c| !c.is_whitespace()).collect()
}

#[test]
fn service_id_is_sha3_prefix() {
	assert_eq!(service_id("abc"), 0x3a985da7);
}

#[test]
fn lowers_to_request_and_response_types() {
	let types = types(SCHEMA).unwrap();
	let names: Vec<String> = types.0.values().map(|d| format!("{:?}", d.name)).collect();
	for expected in [
		"root::remowt::Pty::open_shell::Request",
		"root::remowt::Pty::open_shell::Response",
		"root::remowt::Pty::resize::Request",
		"root::remowt::Pty::exited::Request",
	] {
		assert!(
			names.iter().any(|n| n == expected),
			"{expected} missing from {names:?}"
		);
	}
	assert!(
		!names
			.iter()
			.any(|n| n == "root::remowt::Pty::resize::Response")
	);
}

#[test]
fn generates_server_and_client() {
	let out = compile(SCHEMA).unwrap();
	let module = squash(&out[&PathBuf::from("remowt/pty/mod.rs")]);
	for expected in [
		"pub const SERVICE_NAME: &str = \"remowt::Pty\";".to_owned(),
		format!("pub const SERVICE_ID: u32 = {:#010x};", service_id("remowt::Pty")),
		"pub const OPEN_SHELL: u32 = 1;".to_owned(),
		"pub const EXITED: u32 = 3;".to_owned(),
		"pub trait Server<C: ::bifrostlink::Config>: Send + Sync + 'static".to_owned(),
		"fn open_shell(&self, from: C::Address, tunnel:".to_owned(),
		"rpc.__register_service(SERVICE_ID, SERVICE_NAME);".to_owned(),
		"rpc.__register_request(SERVICE_ID, method::OPEN_SHELL, true,".to_owned(),
		"rpc.__register_request(SERVICE_ID, method::RESIZE, false,".to_owned(),
		"rpc.__register_notification(SERVICE_ID, method::EXITED, true,".to_owned(),
		"pub struct Client<C: ::bifrostlink::Config>".to_owned(),
		"impl<C: ::bifrostlink::Config> ::core::convert::From<::bifrostlink::Remote<C>> for Client<C>".to_owned(),
		"pub async fn open_shell(&self, tunnel:".to_owned(),
		"pub fn exited(&self, id:".to_owned(),
	] {
		assert!(module.contains(&squash(&expected)), "{expected:?} missing from:\n{}", out[&PathBuf::from("remowt/pty/mod.rs")]);
	}
	assert!(out.contains_key(&PathBuf::from("remowt/pty/open_shell/request.rs")));
}

#[test]
fn generates_typescript_server_and_client() {
	let out = compile_ts(SCHEMA).unwrap();
	let service = &out[&PathBuf::from("remowt/Pty/service.ts")];
	let module = squash(service);
	for expected in [
		"import * as pds$remowt$Pty$open_shell$Request from \"./open_shell/Request.ts\";".to_owned(),
		"import type { Call, Remote, Rpc } from \"../../../pds.ts\";".to_owned(),
		"export const SERVICE_NAME = \"remowt::Pty\";".to_owned(),
		format!("export const SERVICE_ID = {:#010x};", service_id("remowt::Pty")),
		"open_shell: 1,".to_owned(),
		"exited: 3,".to_owned(),
		"open_shell(from: A, request: pds$remowt$Pty$open_shell$Request.Ty, signal: AbortSignal,): | Promise<pds$remowt$Pty$open_shell$Response.Ty> | pds$remowt$Pty$open_shell$Response.Ty;".to_owned(),
		"exited(from: A, request: pds$remowt$Pty$exited$Request.Ty,): Promise<void> | void;".to_owned(),
		"rpc.registerRequest(SERVICE_ID, method.open_shell, true,".to_owned(),
		"rpc.registerRequest(SERVICE_ID, method.resize, false,".to_owned(),
		"rpc.registerNotification(SERVICE_ID, method.exited, true,".to_owned(),
		"return call.encode(() => {});".to_owned(),
		"resize(request: pds$remowt$Pty$resize$Request.Ty, signal?: AbortSignal,): Promise<void> {".to_owned(),
		"(output) => pds$remowt$Pty$resize$Request.serialize(request, output), () => undefined, ERROR_DECODERS, signal,);".to_owned(),
		"exited(request: pds$remowt$Pty$exited$Request.Ty): void {".to_owned(),
	] {
		assert!(module.contains(&squash(&expected)), "{expected:?} missing from:\n{service}");
	}
	let index = &out[&PathBuf::from("remowt/Pty/mod.ts")];
	assert!(
		index.contains("export * as open_shell from \"./open_shell/mod.ts\";"),
		"{index}"
	);
	assert!(
		index.ends_with("export * from \"./service.ts\";\n"),
		"{index}"
	);
}

#[test]
fn client_decodes_a_generic_native_response_through_a_closure() {
	let out = compile(
		"import(\"specializer:bytes\", u8, void);\nimport(\"specializer:protodef\", container);\nservice(S) { request(a, id: 1) { field(b) => u8; } => void; };",
	)
	.unwrap();
	let module = &out[&PathBuf::from("s/mod.rs")];
	assert!(
		squash(module).contains(&squash(
			"self::a::response::deserialize_bytes(__i).map_err(::bifrostlink::pds::LinkError::codec)"
		)),
		"{module}"
	);
}

#[test]
fn typescript_client_omits_empty_requests() {
	let out = compile_ts(&format!(
		"{NATIVES}service(S) {{ request(a, id: 1) {{}} => u8; notification(b, id: 2) {{}}; }};"
	))
	.unwrap();
	let service = squash(&out[&PathBuf::from("S/service.ts")]);
	assert!(
		service.contains(&squash(
			"a(signal?: AbortSignal): Promise<pds$S$a$Response.Ty> {"
		)),
		"{service}"
	);
	assert!(
		service.contains(&squash("pds$S$a$Request.serialize({}, output)")),
		"{service}"
	);
	assert!(service.contains(&squash("b(): void {")), "{service}");
	assert!(
		service.contains(&squash(
			"import type { Call, Remote, Rpc } from \"../../pds.ts\";"
		)),
		"{service}"
	);
}

#[test]
fn typescript_client_names_are_reserved() {
	let e = match compile_ts(&format!(
		"{NATIVES}service(S) {{ notification(remote, id: 1) {{}}; }};"
	)) {
		Ok(_) => panic!("compiled"),
		Err(e) => format!("{e:#}"),
	};
	assert!(
		e.contains("the name `remote` is taken by the generated client"),
		"{e}"
	);
}

#[test]
fn method_needs_id() {
	let e = err("service(S) { request(a) { field(x) => u8; }; };");
	assert!(
		e.contains("`request a` needs an explicit `id: <number>`"),
		"{e}"
	);
}

#[test]
fn method_ids_are_unique() {
	let e = err("service(S) { request(a, id: 1) {}; notification(b, id: 1) {}; };");
	assert!(e.contains("method id 1 is used by both a and b"), "{e}");
}

#[test]
fn method_names_are_unique() {
	let e = err("service(S) { request(a, id: 1) {}; request(a, id: 2) {}; };");
	assert!(e.contains("method a is defined twice"), "{e}");
}

#[test]
fn notification_has_no_response() {
	let e = err("service(S) { notification(a, id: 1) {} => u8; };");
	assert!(e.contains("notification a has no response"), "{e}");
}

#[test]
fn flags_belong_to_their_kind() {
	let e = err("service(S) { request(a, id: 1, blocking: true) {}; };");
	assert!(e.contains("unused argument blocking"), "{e}");
}

#[test]
fn lowered_names_are_not_shadowed() {
	let e = err(
		"def(Request) => container { field(x) => u8; }; service(S) { request(a, id: 1) { field(x) => Request; }; };",
	);
	assert!(
		e.contains("would refer to the method's own lowered type"),
		"{e}"
	);
}

#[test]
fn service_has_methods() {
	let e = err("service(S) {};");
	assert!(e.contains("service S has no methods"), "{e}");
}

#[test]
fn method_name_is_not_reserved() {
	let e = err("service(S) { request(method, id: 1) {}; };");
	assert!(e.contains("the name `method` is taken"), "{e}");
}

#[test]
fn unknown_service_statement() {
	let e = err("service(S) { bogus(x); };");
	assert!(e.contains("unknown statement `bogus` in a service"), "{e}");
}

#[test]
fn request_field_is_not_from() {
	let e = err("service(S) { request(a, id: 1) { field(from) => u8; }; };");
	assert!(e.contains("a request field can't be named `from`"), "{e}");
}

#[test]
fn service_ids_are_unique() {
	let mut seen = HashMap::new();
	let (a, b) = (0u32..)
		.find_map(|n| {
			let name = format!("S{n}");
			seen.insert(service_id(&name), name.clone())
				.map(|other| (other, name))
		})
		.unwrap();
	let e = err(&format!(
		"service({a}) {{ notification(x, id: 0) {{}}; }}; service({b}) {{ notification(x, id: 0) {{}}; }};"
	));
	assert!(
		e.contains(&format!("services {a} and {b} have the same id")),
		"{e}"
	);
}

const PACKAGED: &str = "def(Thing) { export; } => container { field(x) => u8; }; package(link) { service(Front) { request(ask, id: 1) { field(thing) => Thing; } => u8; }; };";

#[test]
fn service_types_live_in_a_module_package() {
	let out = compile_split(&format!("{NATIVES}{PACKAGED}"), &["link"], "link").unwrap();
	let at = |file: &str| -> &String {
		out.get(Path::new("/host/src/link").join(file).as_path())
			.unwrap_or_else(|| panic!("{file} missing from {:?}", out.keys()))
	};
	assert!(at("mod.rs").contains("pub mod front;"), "{}", at("mod.rs"));
	let request = at("front/ask/request.rs");
	assert!(request.contains("::app::Thing"), "{request}");
	let service = squash(at("front/mod.rs"));
	assert!(
		service.contains(&squash("pub trait Server<C: ::bifrostlink::Config>")),
		"{service}"
	);
	assert!(
		!out.contains_key(&PathBuf::from("app-link/Cargo.toml")),
		"{:?}",
		out.keys()
	);
	let root = &out[&PathBuf::from("app-root/src/lib.rs")];
	assert!(!root.contains("front"), "{root}");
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
	let e = format!(
		"{:#}",
		compile_split(&direct, &["link", "other"], "link").unwrap_err()
	);
	assert!(
		e.contains("other_Outer uses link_Inner of module package link"),
		"{e}"
	);
	let through_root = format!(
		"{NATIVES}package(link) {{ def(Inner) => container {{ field(x) => u8; }}; }}; def(Middle) => container {{ field(i) => link::Inner; }}; package(other) {{ def(Outer) => container {{ field(m) => Middle; }}; }};"
	);
	let e = format!(
		"{:#}",
		compile_split(&through_root, &["link", "other"], "link").unwrap_err()
	);
	assert!(e.contains("which only that package can use"), "{e}");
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

	// Rust checks
	let out = compile(&schema).unwrap();
	let proto = squash(&out[&PathBuf::from("app/mod.rs")]);
	assert!(proto.contains(&squash("pub enum Error { AuthDenied(self::AuthDenied), Codec(super::BytesError), Rpc(::bifrostlink::RpcError), }")), "{}", out[&PathBuf::from("app/mod.rs")]);
	assert!(proto.contains(&squash("impl self::AuthDenied { pub const ERROR_ID: u32 =")), "{}", out[&PathBuf::from("app/mod.rs")]);
	assert!(proto.contains(&squash("f.write_str(\"auth denied\")")), "{}", out[&PathBuf::from("app/mod.rs")]);
	assert!(proto.contains(&squash("write!(f, \"missing code {}\", &self.code)")), "{}", out[&PathBuf::from("app/mod.rs")]);

	// Plain service inherits protocol Error via type alias
	let plain = squash(&out[&PathBuf::from("app/plain/mod.rs")]);
	assert!(plain.contains(&squash("pub type Error = super::Error;")), "{}", out[&PathBuf::from("app/plain/mod.rs")]);
	let plain_ping = squash(&out[&PathBuf::from("app/plain/ping/mod.rs")]);
	assert!(plain_ping.contains(&squash("pub type Error = super::Error;")), "{}", out[&PathBuf::from("app/plain/ping/mod.rs")]);

	// Files service gets its own enum with AuthDenied + RateLimited + Rpc and From<super::Error>
	let files = squash(&out[&PathBuf::from("app/files/mod.rs")]);
	assert!(files.contains(&squash("pub enum Error { AuthDenied(super::AuthDenied), RateLimited(super::RateLimited), Codec(super::super::BytesError), Rpc(::bifrostlink::RpcError), }")), "{}", out[&PathBuf::from("app/files/mod.rs")]);
	assert!(files.contains(&squash("impl ::core::convert::From<super::Error> for Error")), "{}", out[&PathBuf::from("app/files/mod.rs")]);

	// Files::stat inherits Files::Error
	let stat = squash(&out[&PathBuf::from("app/files/stat/mod.rs")]);
	assert!(stat.contains(&squash("pub type Error = super::Error;")), "{}", out[&PathBuf::from("app/files/stat/mod.rs")]);

	// Files::read gets its own enum with AuthDenied + RateLimited + Missing + Rpc and From<super::Error> + From<super::super::Error>
	let read = squash(&out[&PathBuf::from("app/files/read/mod.rs")]);
	assert!(read.contains(&squash("pub enum Error { AuthDenied(super::super::AuthDenied), RateLimited(super::super::RateLimited), Missing(super::super::Missing), Codec(super::super::super::BytesError), Rpc(::bifrostlink::RpcError), }")), "{}", out[&PathBuf::from("app/files/read/mod.rs")]);
	assert!(read.contains(&squash("impl ::core::convert::From<super::Error> for Error")), "{}", out[&PathBuf::from("app/files/read/mod.rs")]);
	assert!(read.contains(&squash("impl ::core::convert::From<super::super::Error> for Error")), "{}", out[&PathBuf::from("app/files/read/mod.rs")]);

	// TypeScript checks
	let ts = compile_ts(&schema).unwrap();
	let proto_err = &ts[&PathBuf::from("app/error.ts")];
	assert!(proto_err.contains("AuthDenied"), "{proto_err}");
	assert!(proto_err.contains("ERROR_DECODERS"), "{proto_err}");
	assert!(proto_err.contains("isError"), "{proto_err}");
	let files_svc = &ts[&PathBuf::from("app/Files/service.ts")];
	assert!(files_svc.contains("RateLimited"), "{files_svc}");
	assert!(files_svc.contains("pds$err$read.ERROR_DECODERS"), "{files_svc}");
	assert!(ts.contains_key(&PathBuf::from("app/Files/read/error.ts")));
	let missing_ts = &ts[&PathBuf::from("app/Missing.ts")];
	assert!(missing_ts.contains("export class Error extends BifrostError<Ty>"), "{missing_ts}");
	assert!(missing_ts.contains("\"missing code \" + String(data.code)"), "{missing_ts}");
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
	let svc = squash(&out[&PathBuf::from("stream/mod.rs")]);
	assert!(svc.contains(&squash("fn download(&self, from: C::Address, id: super::U8,) -> impl ::core::future::Future<Output = ::core::result::Result<::bifrostlink::Stream<self::download::Response, self::download::Error>, self::download::Error>,> + Send;")), "{}", out[&PathBuf::from("stream/mod.rs")]);
	assert!(svc.contains(&squash("rpc.__register_request(SERVICE_ID, method::DOWNLOAD, true,")), "{}", out[&PathBuf::from("stream/mod.rs")]);
	assert!(!svc.contains("__register_stream"), "{}", out[&PathBuf::from("stream/mod.rs")]);
	assert!(svc.contains(&squash("pub fn download(&self, id: super::U8,) -> ::bifrostlink::Stream<self::download::Response, self::download::Error>")), "{}", out[&PathBuf::from("stream/mod.rs")]);
	assert!(svc.contains(&squash("self.remote.__request_stream_cap(SERVICE_ID, method::DOWNLOAD,")), "{}", out[&PathBuf::from("stream/mod.rs")]);
	assert!(svc.contains(&squash("pub async fn upload(&self, chunks: ::bifrostlink::Stream<super::U8>,) -> ::core::result::Result<self::upload::Response, self::upload::Error>")), "{}", out[&PathBuf::from("stream/mod.rs")]);
	assert!(svc.contains(&squash("pub fn with_stream_window(self, window: u32) -> Self")), "{}", out[&PathBuf::from("stream/mod.rs")]);

	let ts = compile_ts(&schema).unwrap();
	let ts_svc = squash(&ts[&PathBuf::from("Stream/service.ts")]);
	assert!(ts_svc.contains(&squash("Promise<Stream<pds$Stream$download$Response.Ty> | AsyncIterable<pds$Stream$download$Response.Ty>>")), "{}", ts[&PathBuf::from("Stream/service.ts")]);
	assert!(ts_svc.contains(&squash("rpc.registerRequest(SERVICE_ID, method.download, true, ERROR_ENCODERS,")), "{}", ts[&PathBuf::from("Stream/service.ts")]);
	assert!(!ts_svc.contains("registerStream"), "{}", ts[&PathBuf::from("Stream/service.ts")]);
	assert!(ts_svc.contains(&squash("download(request: pds$Stream$download$Request.Ty, options?: StreamOptions,): Stream<pds$Stream$download$Response.Ty>")), "{}", ts[&PathBuf::from("Stream/service.ts")]);
	assert!(ts_svc.contains(&squash("this.remote.requestStreamCap(SERVICE_ID, method.download,")), "{}", ts[&PathBuf::from("Stream/service.ts")]);
	assert!(ts_svc.contains(&squash("withStreamWindow(window: number): Client<A>")), "{}", ts[&PathBuf::from("Stream/service.ts")]);
}

#[test]
fn rejects_invalid_throws_and_iterators() {
	// Non-error type in throws
	let e = format!(
		"{:#}",
		compile(&format!(
			"{ERR_NATIVES} def(NotErr) => container {{}}; service(S) {{ throws(NotErr); request(a, id: 1) {{}}; }};"
		))
		.unwrap_err()
	);
	assert!(e.contains("not declared with `error(...)`"), "{e}");

	// Throws on notification
	let e = format!(
		"{:#}",
		compile(&format!(
			"{ERR_NATIVES} error(Boom) {{ }}; service(S) {{ notification(a, id: 1) {{ throws(Boom); }}; }};"
		))
		.unwrap_err()
	);
	assert!(e.contains("notifications cannot declare `throws(...)`"), "{e}");

	// cancel: false on streaming response
	let e = format!(
		"{:#}",
		compile(&format!(
			"{ERR_NATIVES} service(S) {{ request(a, id: 1, cancel: false) {{}} => iterator => u8; }};"
		))
		.unwrap_err()
	);
	assert!(e.contains("streaming response requests are always cancellable"), "{e}");

	// Nested iterator in unary response and inside streaming response items is allowed (cap-backed).
	let nested = compile(&format!(
		"{ERR_NATIVES} def(Nested) => container {{ field(xs) => iterator => u8; }}; service(S) {{ request(a, id: 1) {{}} => Nested; request(b, id: 2) {{}} => iterator => iterator => u8; }};"
	))
	.unwrap();
	let nested_rs = squash(&nested[&PathBuf::from("nested.rs")]);
	assert!(nested_rs.contains(&squash("pub xs: ::bifrostlink::Stream<")), "{nested_rs}");
	let s_rs = squash(&nested[&PathBuf::from("s/mod.rs")]);
	assert!(s_rs.contains(&squash("Result<::bifrostlink::Stream<self::b::Response, self::b::Error>, self::b::Error>")), "{s_rs}");
	let a_pipe = squash(&nested[&PathBuf::from("s/a/mod.rs")]);
	assert!(a_pipe.contains(&squash("pub struct Pipeline")), "{a_pipe}");
	assert!(a_pipe.contains(&squash("pub xs: ::bifrostlink::Stream<")), "{a_pipe}");
	let b_resp = squash(&nested[&PathBuf::from("s/b/mod.rs")]);
	assert!(b_resp.contains(&squash("pub use super::super::u8_iterator as response;")), "{b_resp}");

	// Iterator inside error(...)
	let e = format!(
		"{:#}",
		compile(&format!(
			"{ERR_NATIVES} error(Bad) {{ field(xs) => iterator => u8; }}; service(S) {{ request(a, id: 1) {{}}; }};"
		))
		.unwrap_err()
	);
	assert!(e.contains("cannot contain `iterator`"), "{e}");

	// Duplicate variant name without alias
	let e = format!(
		"{:#}",
		compile(&format!(
			"{ERR_NATIVES} namespace(a) {{ error(Fail) {{ }}; }}; namespace(b) {{ error(Fail) {{ }}; }}; service(S) {{ throws(a::Fail, b::Fail); request(x, id: 1) {{}}; }};"
		))
		.unwrap_err()
	);
	assert!(e.contains("share variant name `Fail`"), "{e}");

	// Disambiguated with `as` works!
	compile(&format!(
		"{ERR_NATIVES} namespace(a) {{ error(Fail) {{ }}; }}; namespace(b) {{ error(Fail) {{ }}; }}; service(S) {{ throws(a::Fail as AFail, b::Fail as BFail); request(x, id: 1) {{}}; }};"
	))
	.unwrap();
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

	// Rust codegen checks
	let rs = compile(&src).unwrap();
	let counter_rs = squash(&rs[&PathBuf::from("demo/counter.rs")]);
	assert!(counter_rs.contains(&squash("pub type Ty = Client;")), "{counter_rs}");
	assert!(counter_rs.contains(&squash("pub const INTERFACE_NAME: &str = \"demo::Counter\";")), "{counter_rs}");
	assert!(counter_rs.contains(&squash("pub trait Server: Send + Sync + 'static")), "{counter_rs}");
	assert!(!counter_rs.contains(&squash("from: C::Address")), "{counter_rs}");
	assert!(counter_rs.contains(&squash("pub fn inc(&self, by: super::super::U8,) -> ::bifrostlink::Promised<super::counter_rpc::inc::Response, self::inc::Error>")), "{counter_rs}");
	assert!(counter_rs.contains(&squash("pub fn fork(&self,) -> ::bifrostlink::Promised<super::counter_rpc::fork::Response, self::fork::Error, super::Counter>")), "{counter_rs}");
	assert!(counter_rs.contains(&squash("pub fn as_local<")), "{counter_rs}");

	let factory_rs = squash(&rs[&PathBuf::from("demo/factory/mod.rs")]);
	// Plain non-cap method stays `pub async fn`
	assert!(factory_rs.contains(&squash("pub async fn ping(&self,")), "{factory_rs}");
	// Direct cap return uses Promised<..., Error, super::Counter>
	assert!(factory_rs.contains(&squash("pub fn create(&self,")), "{factory_rs}");
	assert!(factory_rs.contains(&squash("super::Counter>")), "{factory_rs}");
	// Struct with caps uses Promised<..., Error, self::create_pair::Pipeline>
	assert!(factory_rs.contains(&squash("self::create_pair::Pipeline>")), "{factory_rs}");
	assert!(factory_rs.contains("encode_promise"), "{factory_rs}");

	let pair_pipe_rs = squash(&rs[&PathBuf::from("demo/factory/create_pair/mod.rs")]);
	assert!(pair_pipe_rs.contains(&squash("pub struct Pipeline")), "{pair_pipe_rs}");
	assert!(pair_pipe_rs.contains(&squash("pub first: super::super::Counter")), "{pair_pipe_rs}");
	assert!(pair_pipe_rs.contains(&squash("pub second: super::super::Counter")), "{pair_pipe_rs}");

	// TypeScript codegen checks
	let ts = compile_ts(&src).unwrap();
	let counter_ts = &ts[&PathBuf::from("demo/Counter.ts")];
	assert!(counter_ts.contains("export const INTERFACE_NAME = \"demo::Counter\";"), "{counter_ts}");
	assert!(counter_ts.contains("export interface Server"), "{counter_ts}");
	assert!(counter_ts.contains("export interface Pipeline"), "{counter_ts}");
	assert!(counter_ts.contains("export class Client implements Disposable"), "{counter_ts}");
	assert!(counter_ts.contains("export function __attachPipeline"), "{counter_ts}");
	assert!(counter_ts.contains("export type Ty = Client;"), "{counter_ts}");

	let factory_ts = &ts[&PathBuf::from("demo/Factory/service.ts")];
	assert!(factory_ts.contains("this.remote.requestPipelined("), "{factory_ts}");
	assert!(factory_ts.contains("__attachPipeline"), "{factory_ts}");
	assert!(factory_ts.contains("call.encodePromise("), "{factory_ts}");
}

#[test]
fn error_cannot_contain_interface() {
	let e = format!(
		"{:#}",
		compile(&format!(
			"{ERR_NATIVES} interface(C) {{ request(a, id: 1) {{}}; }}; error(Bad) {{ field(c) => C; }}; service(S) {{ request(x, id: 1) {{}}; }};"
		))
		.unwrap_err()
	);
	assert!(e.contains("cannot contain a capability"), "{e}");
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
	let ws_rs = squash(&rs[&PathBuf::from("app/workspace.rs")]);
	assert!(ws_rs.contains(&squash("fn on_release(&self) {}")), "{ws_rs}");
	assert!(ws_rs.contains(&squash("fn resume_id(&self) -> ::core::option::Option<::std::vec::Vec<u8>>")), "{ws_rs}");
	assert!(ws_rs.contains(&squash("fn is_resumable(&self) -> bool { true }")), "{ws_rs}");
	assert!(ws_rs.contains(&squash("pub fn controlled<S: Server>")), "{ws_rs}");
	assert!(ws_rs.contains(&squash("pub async fn resume<C: ::bifrostlink::Config>")), "{ws_rs}");
	assert!(ws_rs.contains(&squash("pub fn register_resume<C, F, Fut>")), "{ws_rs}");
	assert!(ws_rs.contains(&squash("pub fn env(&self,) -> ::bifrostlink::WatchStream<")), "{ws_rs}");
	assert!(ws_rs.contains(&squash("::bifrostlink::WatchStream::__resumable(")), "{ws_rs}");
	assert!(ws_rs.contains(&squash("pub fn agents(&self,) -> ::bifrostlink::CollectionStream<")), "{ws_rs}");
	assert!(ws_rs.contains(&squash("__with_collection_compact(128usize)")), "{ws_rs}");
	assert!(ws_rs.contains(&squash("pub fn build_log(&self, build: super::super::U8,) -> ::bifrostlink::ResumableStream<")), "{ws_rs}");
	assert!(ws_rs.contains(&squash("fn build_log(&self, after: ::core::option::Option<")), "{ws_rs}");
	assert!(ws_rs.contains(&squash("::bifrostlink::Overflow::Lag(256usize)")), "{ws_rs}");
	assert!(ws_rs.contains(&squash("__with_coalesce(65536usize)")), "{ws_rs}");
	assert!(!ws_rs.contains("dispatch_stream"), "{ws_rs}");

	let ts = compile_ts(&src).unwrap();
	let ws_ts = &ts[&PathBuf::from("app/Workspace.ts")];
	assert!(ws_ts.contains("onRelease?(): void;"), "{ws_ts}");
	assert!(ws_ts.contains("resumeId?(): Uint8Array;"), "{ws_ts}");
	assert!(ws_ts.contains("isResumable: true,"), "{ws_ts}");
	assert!(ws_ts.contains("static controlled(server: Server): [Client, CapControl<Error>]"), "{ws_ts}");
	assert!(ws_ts.contains("static async resume<A>(remote: Remote<A>, resumeId: Uint8Array): Promise<Client>"), "{ws_ts}");
	assert!(ws_ts.contains("export function registerResume<A>("), "{ws_ts}");
	assert!(ws_ts.contains("WatchStream.__resumable("), "{ws_ts}");
	assert!(ws_ts.contains("CollectionStream.__resumable("), "{ws_ts}");
	assert!(ws_ts.contains("ResumableStream.__create("), "{ws_ts}");
	assert!(ws_ts.contains("maxBytes: 65536"), "{ws_ts}");
	assert!(!ws_ts.contains("dispatchStream"), "{ws_ts}");
}

#[test]
fn rejects_invalid_resume_watch_collection_schemas() {
	let e = format!(
		"{:#}",
		compile(&format!(
			"{ERR_NATIVES} service(S, resume) {{ request(a, id: 1) {{}}; }};"
		))
		.unwrap_err()
	);
	assert!(e.contains("only valid on an `interface`"), "{e}");

	let e = format!(
		"{:#}",
		compile(&format!(
			"{ERR_NATIVES} service(S) {{ request(a, id: 1) {{}} => iterator(resume) => u8; }};"
		))
		.unwrap_err()
	);
	assert!(e.contains("requires a cursor type"), "{e}");

	let e = format!(
		"{:#}",
		compile(&format!(
			"{ERR_NATIVES} service(S) {{ request(a, id: 1) {{ field(after) => u8; }} => iterator(resume: u8) => u8; }};"
		))
		.unwrap_err()
	);
	assert!(e.contains("can't be named `after`"), "{e}");

	let e = format!(
		"{:#}",
		compile(&format!(
			"{ERR_NATIVES} import(\"specializer:bifrostlink\", watch); error(Bad) {{ field(w) => watch => u8; }}; service(S) {{ request(a, id: 1) {{}}; }};"
		))
		.unwrap_err()
	);
	assert!(e.contains("cannot contain `watch`"), "{e}");
}
