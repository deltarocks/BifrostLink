use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use anyhow::{Context as _, Result, anyhow, bail, ensure};
use genco::prelude::*;
use pds2_core::ast::{Ident, Path};
use pds2_core::definition::DefinitionUse;
use pds2_core::generator::GeneratorOutput;
use pds2_core::generator::layout::{self, Layout as _};
use pds2_core::generator::naming::{self, Modules};
use pds2_core::hir::TypeId;
use pds2_core::lang::{JavaScript, js};
use pds2_core::mir::{TypeKind, TypeMap};
use pds2_specializer_protodef::container;

use crate::error::ResolvedError;

use super::{Method, MethodKind, ResolvedService, ServiceData, resolve_plan};

const CLIENT_RESERVED: &[&str] = &["constructor", "remote", "withStreamWindow"];

struct Located<'a> {
	types: &'a TypeMap,
	modules: Modules,
	by_path: BTreeMap<&'a Path, TypeId>,
}

impl<'a> Located<'a> {
	fn new(types: &'a TypeMap) -> Result<Self> {
		Ok(Self {
			types,
			modules: naming::raw_modules(types)?,
			by_path: types.0.iter().map(|(id, def)| (&def.name, *id)).collect(),
		})
	}
	fn type_id(&self, path: &Path) -> Result<TypeId> {
		self.by_path
			.get(path)
			.copied()
			.ok_or_else(|| anyhow!("no generated type {path:?}"))
	}
	fn dir(&self, id: TypeId) -> Vec<String> {
		let path = self.modules.path(id);
		path[..path.len() - 1]
			.iter()
			.map(|m| m.stem.clone())
			.collect()
	}
	fn ns_dir(&self, ns: &[Ident]) -> Result<Vec<String>> {
		let id = self
			.types
			.0
			.iter()
			.find(|(_, def)| def.name.path.starts_with(ns))
			.map(|(id, _)| *id)
			.ok_or_else(|| {
				let path: Vec<&str> = ns.iter().map(Ident::as_str).collect();
				anyhow!("namespace {:?} has no generated directory", path.join("::"))
			})?;
		let path = self.modules.path(id);
		Ok(path[..ns.len()].iter().map(|m| m.stem.clone()).collect())
	}
	fn rel_file(
		&self,
		here: &[String],
		target_dir: &[String],
		file_stem: &str,
		alias: String,
	) -> js::Import {
		let here: Vec<&str> = here.iter().map(String::as_str).collect();
		let dir: Vec<&str> = target_dir.iter().map(String::as_str).collect();
		let (up, rest) = naming::relative(&here, &dir);
		let prefix = if up == 0 {
			"./".to_owned()
		} else {
			"../".repeat(up)
		};
		let target = rest
			.into_iter()
			.chain([file_stem])
			.collect::<Vec<_>>()
			.join("/");
		js::import(format!("{prefix}{target}.ts"), alias).into_wildcard()
	}
	fn module(&self, here: &[String], id: TypeId) -> js::Import {
		let path = self.modules.path(id);
		let (dir, file) = path.split_at(path.len() - 1);
		let dir_stems: Vec<String> = dir.iter().map(|m| m.stem.clone()).collect();
		let alias = std::iter::once("pds")
			.chain(path.iter().map(|m| m.ident.as_str()))
			.collect::<Vec<_>>()
			.join("$");
		self.rel_file(here, &dir_stems, file[0].stem.as_str(), alias)
	}
}

struct Gen {
	name: String,
	kind: MethodKind,
	id: u64,
	request: js::Import,
	empty: bool,
	response: Option<js::Import>,
	error_encoders: js::Tokens,
	error_decoders: js::Tokens,
}

pub fn generate(
	uses: &[&DefinitionUse],
	all: &[DefinitionUse],
	types: &TypeMap,
	output: &mut GeneratorOutput,
) -> Result<()> {
	let services = uses
		.iter()
		.map(|u| u.data::<ServiceData>())
		.collect::<Result<Vec<_>>>()?;
	if services.is_empty() {
		return Ok(());
	}
	let plan = resolve_plan(&services, all, types)?;
	let located = Located::new(types)?;

	// 1. Emit protocol-level error.ts at plan.protocol_ns.
	let proto_dir = located.ns_dir(&plan.protocol_ns)?;
	emit_error_file(&proto_dir, &plan.protocol_errors, &located, output)?;

	// 2. Emit each service and per-method error files.
	for (s, rs) in services.into_iter().zip(&plan.services) {
		service(s, rs, &proto_dir, &located, output)
			.with_context(|| format!("service {}", s.full_name))?;
	}
	Ok(())
}

fn dir_file(dir: &[String], name: &str) -> PathBuf {
	let joined = dir.join("/");
	if joined.is_empty() {
		name.into()
	} else {
		format!("{joined}/{name}").into()
	}
}

fn error_defs_tokens(
	here: &[String],
	errors: &[ResolvedError],
	located: &Located,
) -> js::Tokens {
	let up = "../".repeat(here.len() + 1);
	let pds_path = format!("{up}pds.ts");
	let err_decoder = &js::import(pds_path.clone(), "ErrorDecoder").into_type();
	let err_encoder = &js::import(pds_path.clone(), "ErrorEncoder").into_type();
	let rpc_error = &js::import(pds_path, "RpcError");

	let mods: Vec<js::Import> = errors
		.iter()
		.map(|e| located.module(here, e.type_id))
		.collect();

	let union_members: Vec<js::Tokens> = mods
		.iter()
		.map(|m| {
			let mt = m.clone().into_type();
			quote!($mt.Error)
		})
		.chain(std::iter::once(quote!($rpc_error)))
		.collect();

	let decoders_init = if mods.is_empty() {
		quote!(new Map())
	} else {
		let entries: Vec<js::Tokens> = mods
			.iter()
			.map(|m| {
				quote!([$(m).ERROR_ID, (input) => new $(m).Error($(m).deserialize(input))],)
			})
			.collect();
		quote! {
			new Map<number, $err_decoder>([
				$(for e in entries join ($['\r']) => $e)
			])
		}
	};

	let encoders_init = if mods.is_empty() {
		quote!(new Map())
	} else {
		let entries: Vec<js::Tokens> = mods
			.iter()
			.map(|m| {
				let mt = m.clone().into_type();
				quote!([$(m).ERROR_ID, (data, output) => $(m).serialize(data as $mt.Ty, output)],)
			})
			.collect();
		quote! {
			new Map<number, $err_encoder>([
				$(for e in entries join ($['\r']) => $e)
			])
		}
	};

	let is_checks: Vec<js::Tokens> = mods
		.iter()
		.map(|m| quote!(e instanceof $(m).Error))
		.chain(std::iter::once(quote!(e instanceof $rpc_error)))
		.collect();

	quote! {
		export type Error = $(for u in union_members join ( | ) => $u);

		export const ERROR_DECODERS: ReadonlyMap<number, $err_decoder> = $decoders_init;

		export const ERROR_ENCODERS: ReadonlyMap<number, $err_encoder> = $encoders_init;

		export function isError(e: unknown): e is Error {
			return $(for c in is_checks join ( || ) => $c);
		}
	}
}

fn emit_error_file(
	here: &[String],
	errors: &[ResolvedError],
	located: &Located,
	output: &mut GeneratorOutput,
) -> Result<()> {
	let tokens = error_defs_tokens(here, errors, located);
	let error_file = dir_file(here, "error.ts");
	ensure!(
		!output.contains_key(&error_file),
		"{} is already generated",
		error_file.display()
	);
	output.insert(
		error_file,
		pds2_core::generator::render(&tokens).context("formatting error.ts")?,
	);
	let index = output.entry(dir_file(here, "mod.ts")).or_default();
	if !index.is_empty() && !index.ends_with('\n') {
		index.push('\n');
	}
	index.push_str("export * from \"./error.ts\";\n");
	Ok(())
}

fn method(
	m: &Method,
	own_enum: bool,
	method_dir: &[String],
	here: &[String],
	located: &Located,
) -> Result<Gen> {
	ensure!(
		!CLIENT_RESERVED.contains(&m.name.as_str()),
		"the name `{}` is taken by the generated client",
		m.name
	);
	let request = located.type_id(&m.request)?;
	let def = &located.types[request];
	ensure!(
		def.params.is_empty(),
		"request of {} can't take arguments",
		m.name
	);
	let TypeKind::Native(native) = &def.kind else {
		bail!("request of {} is not a container", m.name);
	};
	let fields = container::view(native)
		.ok_or_else(|| anyhow!("request of {} must be a protodef container", m.name))?;
	let response = m
		.response
		.as_ref()
		.map(|path| -> Result<js::Import> {
			let id = located.type_id(path)?;
			ensure!(
				located.types[id].params.is_empty(),
				"response of {} can't take arguments",
				m.name
			);
			Ok(located.module(here, id))
		})
		.transpose()?;
	let (error_encoders, error_decoders) = if own_enum {
		let alias = format!("pds$err${}", m.name.as_str());
		let imp = located.rel_file(here, method_dir, "error", alias);
		(quote!($(&imp).ERROR_ENCODERS), quote!($imp.ERROR_DECODERS))
	} else {
		(quote!(ERROR_ENCODERS), quote!(ERROR_DECODERS))
	};
	Ok(Gen {
		name: m.name.as_str().to_owned(),
		kind: m.kind,
		id: m.id,
		request: located.module(here, request),
		empty: fields.iter().all(|f| f.load_from.is_some()),
		response,
		error_encoders,
		error_decoders,
	})
}

fn service(
	s: &ServiceData,
	rs: &ResolvedService,
	proto_dir: &[String],
	located: &Located,
	output: &mut GeneratorOutput,
) -> Result<()> {
	let first = s
		.methods
		.first()
		.ok_or_else(|| anyhow!("service {} has no methods", s.name))?;
	let first_dir = located.dir(located.type_id(&first.request)?);
	let here = first_dir[..first_dir.len() - 1].to_vec();
	let mut seen = BTreeSet::new();
	let mut methods = Vec::with_capacity(s.methods.len());
	for (m, rm) in s.methods.iter().zip(&rs.methods) {
		ensure!(
			seen.insert(m.name.as_str()),
			"method {} is defined twice",
			m.name
		);
		let method_dir = located.dir(located.type_id(&m.request)?);
		if matches!(m.kind, MethodKind::Request { .. }) {
			if rm.own_enum {
				emit_error_file(&method_dir, &rm.errors, located, output)?;
			} else {
				let index = output.entry(dir_file(&method_dir, "mod.ts")).or_default();
				if !index.is_empty() && !index.ends_with('\n') {
					index.push('\n');
				}
				index.push_str(
					"export { type Error, ERROR_DECODERS, ERROR_ENCODERS, isError } from \"../service.ts\";\n",
				);
			}
		}
		methods.push(
			method(m, rm.own_enum, &method_dir, &here, located)
				.with_context(|| format!("method {}", m.name))?,
		);
	}

	let up = "../".repeat(here.len() + 1);
	let runtime = |item: &str| js::import(format!("{up}pds.ts"), item).into_type();
	let rpc = &runtime("Rpc");
	let remote = &runtime("Remote");
	let call = &runtime("Call");
	let output_stream = &runtime("OutputStream");
	let stream_options = &runtime("StreamOptions");

	let error_section = if rs.own_enum {
		error_defs_tokens(&here, &rs.errors, located)
	} else {
		let proto_err = located.rel_file(&here, proto_dir, "error", "pds$protocol$error".to_owned());
		let proto_err_ty = proto_err.clone().into_type();
		quote! {
			export type Error = $proto_err_ty.Error;
			export const ERROR_DECODERS = $(&proto_err).ERROR_DECODERS;
			export const ERROR_ENCODERS = $(&proto_err).ERROR_ENCODERS;
			export const isError = $proto_err.isError;
		}
	};

	let constants = methods
		.iter()
		.map(|g| quote!($(&g.name): $(format!("{}n", g.id)),));
	let signatures = methods.iter().map(signature);
	let registrations = methods.iter().map(|g| registration(g, call));
	let calls = methods
		.iter()
		.map(|g| client_call(g, output_stream, stream_options));

	let tokens: js::Tokens = quote! {
		export const SERVICE_NAME = $(quoted(s.full_name.as_str()));
		export const SERVICE_ID = $(format!("{:#010x}", s.id()));

		$error_section

		export const method = {
			$(for c in constants join ($['\r']) => $c)
		} as const;

		export interface Server<A> {
			$(for s in signatures join ($['\r']) => $s)
		}

		export function register_endpoints<A>(server: Server<A>, rpc: $rpc<A>): void {
			rpc.registerService(SERVICE_ID, SERVICE_NAME);
			$(for r in registrations join ($['\r']) => $r)
		}

		export class Client<A> {
			constructor(readonly remote: $remote<A>) {}

			withStreamWindow(window: number): Client<A> {
				return new Client(this.remote.withStreamWindow(window));
			}

			$(for c in calls join ($['\n']) => $c)
		}
	};
	let service_file = dir_file(&here, "service.ts");
	ensure!(
		!output.contains_key(&service_file),
		"{} is already generated",
		service_file.display()
	);
	output.insert(
		service_file,
		pds2_core::generator::render(&tokens).context("formatting the service")?,
	);
	let index = output.entry(dir_file(&here, "mod.ts")).or_default();
	if !index.is_empty() && !index.ends_with('\n') {
		index.push('\n');
	}
	index.push_str("export * from \"./service.ts\";\n");
	Ok(())
}

const TAB: usize = layout::TS_TAB;

fn fits(col: usize, t: &js::Tokens, tail: usize) -> bool {
	layout::width(t).is_some_and(|w| col + w + tail <= JavaScript::MAX_WIDTH)
}

enum Arg {
	Plain(js::Tokens),
	Arrow(js::Tokens, js::Tokens),
}

impl Arg {
	fn flat(&self) -> js::Tokens {
		match self {
			Arg::Plain(t) => t.clone(),
			Arg::Arrow(params, body) => quote!($params => $body),
		}
	}
}

fn call(
	indent: usize,
	prefix: usize,
	callee: js::Tokens,
	args: Vec<Arg>,
	tail: usize,
) -> js::Tokens {
	let flat = quote!($(&callee)($(for a in &args join (, ) => $(a.flat()))));
	if fits(indent * TAB + prefix, &flat, tail) {
		return flat;
	}
	let mut out = callee;
	out.append("(");
	if let [Arg::Arrow(params, body)] = args.as_slice() {
		out.append(quote!($params =>));
		out.indent();
		out.append(body.clone());
		out.unindent();
		out.append(")");
		return out;
	}
	out.indent();
	for a in args {
		match a {
			Arg::Plain(t) => {
				out.append(t);
				out.append(",");
			}
			Arg::Arrow(params, body) => {
				let flat = quote!($(&params) => $(&body));
				if fits((indent + 1) * TAB, &flat, 1) {
					out.append(flat);
					out.append(",");
				} else {
					out.append(quote!($params =>));
					out.indent();
					out.append(body);
					out.append(",");
					out.unindent();
				}
			}
		}
		out.push();
	}
	out.unindent();
	out.append(")");
	out
}

fn method_signature(
	head: js::Tokens,
	params: Vec<js::Tokens>,
	ret: Vec<js::Tokens>,
	tail: &'static str,
	extra: usize,
) -> js::Tokens {
	let union = quote!($(for r in &ret join ( | ) => $r));
	let flat = quote!($(&head)($(for p in &params join (, ) => $p)): $(&union)$tail);
	if fits(TAB, &flat, extra) {
		return flat;
	}
	let mut out = head;
	out.append("(");
	out.indent();
	for p in params {
		out.append(p);
		out.append(",");
		out.push();
	}
	out.unindent();
	out.append(")");
	let close = quote!($(")"): $(&union)$tail);
	if fits(TAB, &close, extra) || ret.len() < 2 {
		out.append(quote!(: $union$tail));
		return out;
	}
	out.append(":");
	out.indent();
	let last = ret.len() - 1;
	for (i, r) in ret.into_iter().enumerate() {
		out.append(quote!(| $r));
		if i == last {
			out.append(tail);
		}
		out.push();
	}
	out.unindent();
	out
}

fn ty(module: &js::Import) -> js::Tokens {
	let module = module.clone().into_type();
	quote!($module.Ty)
}

fn response_ty(g: &Gen) -> js::Tokens {
	match &g.response {
		Some(r) => ty(r),
		None => quote!(void),
	}
}

fn signature(g: &Gen) -> js::Tokens {
	let name = &g.name;
	let request = ty(&g.request);
	match g.kind {
		MethodKind::Request { stream: false, .. } => {
			let response = response_ty(g);
			method_signature(
				quote!($name),
				vec![
					quote!(from: A),
					quote!(request: $request),
					quote!(signal: AbortSignal),
				],
				vec![quote!(Promise<$(&response)>), response],
				";",
				0,
			)
		}
		MethodKind::Request { stream: true, .. } => {
			let response = response_ty(g);
			method_signature(
				quote!($name),
				vec![
					quote!(from: A),
					quote!(request: $request),
					quote!(signal: AbortSignal),
				],
				vec![quote!(AsyncIterable<$response>)],
				";",
				0,
			)
		}
		MethodKind::Notification { .. } => method_signature(
			quote!($name),
			vec![quote!(from: A), quote!(request: $request)],
			vec![quote!(Promise<void>), quote!(void)],
			";",
			0,
		),
	}
}

fn registration(g: &Gen, call_ty: &js::Import) -> js::Tokens {
	let name = &g.name;
	let request = &g.request;
	match g.kind {
		MethodKind::Request {
			cancel,
			stream: false,
		} => {
			let params = quote!((from: A, call: $call_ty<A>, signal: AbortSignal));
			let head = vec![
				quote!(SERVICE_ID),
				quote!(method.$name),
				quote!($(cancel.to_string())),
				g.error_encoders.clone(),
			];
			let handler = quote!(async $params =>);
			let open =
				quote!(rpc.registerRequest($(for h in &head join (, ) => $h), $(&handler) $("{")));
			let overflow = fits(TAB, &open, 0);
			let indent = if overflow { 2 } else { 3 };
			let decode = call(
				indent,
				16,
				quote!(call.decode),
				vec![Arg::Plain(quote!($request.deserialize))],
				1,
			);
			let invoke = call(
				indent,
				23,
				quote!(server.$name),
				vec![
					Arg::Plain(quote!(from)),
					Arg::Plain(quote!(request)),
					Arg::Plain(quote!(signal)),
				],
				1,
			);
			let encode = match &g.response {
				Some(r) => call(
					indent,
					7,
					quote!(call.encode),
					vec![Arg::Arrow(
						quote!((output)),
						quote!($r.serialize(response, output)),
					)],
					1,
				),
				None => quote!(call.encode(() => {})),
			};
			let body = vec![
				quote!(const request = $decode;),
				quote!(const response = await $invoke;),
				quote!(return $encode;),
			];
			let handler = quote!($handler $(layout::block(body)));
			if overflow {
				return quote!(rpc.registerRequest($(for h in head join (, ) => $h), $handler););
			}
			let mut out = quote!(rpc.registerRequest$("("));
			out.indent();
			for h in head {
				out.append(h);
				out.append(",");
				out.push();
			}
			out.append(handler);
			out.append(",");
			out.unindent();
			out.append(");");
			out
		}
		MethodKind::Request { stream: true, .. } => {
			let resp = g.response.as_ref().expect("stream request has item type");
			let params = quote!((from: A, call: $call_ty<A>, signal: AbortSignal));
			let decode = call(
				3,
				16,
				quote!(call.decode),
				vec![Arg::Plain(quote!($request.deserialize))],
				1,
			);
			let invoke = call(
				3,
				7,
				quote!(server.$name),
				vec![
					Arg::Plain(quote!(from)),
					Arg::Plain(quote!(request)),
					Arg::Plain(quote!(signal)),
				],
				1,
			);
			let body = vec![quote!(const request = $decode;), quote!(return $invoke;)];
			let handler = quote!($params => $(layout::block(body)));
			let encode_item = quote!((item, output) => $resp.serialize(item, output));
			let mut out = quote!(rpc.registerStream$("("));
			out.indent();
			for h in [
				quote!(SERVICE_ID),
				quote!(method.$name),
				g.error_encoders.clone(),
				handler,
				encode_item,
			] {
				out.append(h);
				out.append(",");
				out.push();
			}
			out.unindent();
			out.append(");");
			out
		}
		MethodKind::Notification { blocking } => {
			let params = quote!((from: A, call: $call_ty<A>));
			let head = vec![
				quote!(SERVICE_ID),
				quote!(method.$name),
				quote!($(blocking.to_string())),
			];
			let handler = quote!(async $params =>);
			let open = quote!(rpc.registerNotification($(for h in &head join (, ) => $h), $(&handler) $("{")));
			let overflow = fits(TAB, &open, 0);
			let indent = if overflow { 2 } else { 3 };
			let decode = call(
				indent,
				16,
				quote!(call.decode),
				vec![Arg::Plain(quote!($request.deserialize))],
				1,
			);
			let invoke = call(
				indent,
				6,
				quote!(server.$name),
				vec![Arg::Plain(quote!(from)), Arg::Plain(quote!(request))],
				1,
			);
			let body = vec![quote!(const request = $decode;), quote!(await $invoke;)];
			let handler = quote!($handler $(layout::block(body)));
			if overflow {
				return quote!(rpc.registerNotification($(for h in head join (, ) => $h), $handler););
			}
			let mut out = quote!(rpc.registerNotification$("("));
			out.indent();
			for h in head {
				out.append(h);
				out.append(",");
				out.push();
			}
			out.append(handler);
			out.append(",");
			out.unindent();
			out.append(");");
			out
		}
	}
}

fn client_call(
	g: &Gen,
	output_stream: &js::Import,
	stream_options: &js::Import,
) -> js::Tokens {
	let name = &g.name;
	let request = &g.request;
	let (mut params, value) = if g.empty {
		(vec![], quote!({}))
	} else {
		(vec![quote!(request: $(ty(request)))], quote!(request))
	};
	let encode = Arg::Arrow(quote!((output)), quote!($request.serialize($value, output)));
	match g.kind {
		MethodKind::Request { stream: false, .. } => {
			let decode = match &g.response {
				Some(r) => quote!($r.deserialize),
				None => quote!(() => undefined),
			};
			params.push(quote!(signal?: AbortSignal));
			let sig = method_signature(
				quote!($name),
				params,
				vec![quote!(Promise<$(response_ty(g))>)],
				"",
				2,
			);
			let send = call(
				2,
				7,
				quote!(this.remote.request),
				vec![
					Arg::Plain(quote!(SERVICE_ID)),
					Arg::Plain(quote!(method.$name)),
					encode,
					Arg::Plain(decode),
					Arg::Plain(g.error_decoders.clone()),
					Arg::Plain(quote!(signal)),
				],
				1,
			);
			quote! {
				$sig {
					return $send;
				}
			}
		}
		MethodKind::Request { stream: true, .. } => {
			let resp = g.response.as_ref().expect("stream request has item type");
			params.push(quote!(options?: $stream_options));
			let sig = method_signature(
				quote!($name),
				params,
				vec![quote!($output_stream<$(ty(resp))>)],
				"",
				2,
			);
			let send = call(
				2,
				7,
				quote!(this.remote.requestStream),
				vec![
					Arg::Plain(quote!(SERVICE_ID)),
					Arg::Plain(quote!(method.$name)),
					encode,
					Arg::Plain(quote!($resp.deserialize)),
					Arg::Plain(g.error_decoders.clone()),
					Arg::Plain(quote!(options)),
				],
				1,
			);
			quote! {
				$sig {
					return $send;
				}
			}
		}
		MethodKind::Notification { .. } => {
			let sig = method_signature(quote!($name), params, vec![quote!(void)], "", 2);
			let send = call(
				2,
				0,
				quote!(this.remote.notify),
				vec![
					Arg::Plain(quote!(SERVICE_ID)),
					Arg::Plain(quote!(method.$name)),
					encode,
				],
				1,
			);
			quote! {
				$sig {
					$send;
				}
			}
		}
	}
}
