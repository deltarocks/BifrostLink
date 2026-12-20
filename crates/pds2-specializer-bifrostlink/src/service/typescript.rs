use std::path::PathBuf;

use anyhow::{Context as _, Result, anyhow, ensure};
use genco::prelude::*;
use pds2_core::ast::Ident;
use pds2_core::definition::DefinitionUse;
use pds2_core::generator::GeneratorOutput;
use pds2_core::generator::layout::{self, Layout as _};
use pds2_core::generator::naming::{self, Modules};
use pds2_core::hir::TypeId;
use pds2_core::lang::{JavaScript, js};
use pds2_core::mir::TypeMap;

use crate::error::ResolvedError;

use super::OverflowSpec;
use super::ir::{
	self, PipelineLeaf, PipelineShape, RpcCall, RpcMethod, RpcService, RpcStream, StreamShape,
};

const SERVICE_CLIENT_RESERVED: &[&str] = &["constructor", "remote", "withStreamWindow"];
const INTERFACE_CLIENT_RESERVED: &[&str] = &[
	"constructor",
	"local",
	"controlled",
	"asLocal",
	"withStreamWindow",
	"resumeId",
	"resume",
	"dispose",
	"__fromHandle",
	"__handle",
];

struct Located<'a> {
	types: &'a TypeMap,
	modules: Modules,
}

impl<'a> Located<'a> {
	fn new(types: &'a TypeMap) -> Result<Self> {
		Ok(Self {
			types,
			modules: naming::raw_modules(types)?,
		})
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
			.or_else(|| {
				self.types
					.0
					.iter()
					.find(|(_, def)| def.name.segments() == ns)
			})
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

struct Gen<'a> {
	method: &'a RpcMethod,
	request: js::Import,
	response: Option<js::Import>,
	error_encoders: js::Tokens,
	error_decoders: js::Tokens,
}

impl Gen<'_> {
	fn name(&self) -> &str {
		self.method.name.as_str()
	}
	fn empty(&self) -> bool {
		self.method.request.is_empty()
	}
}

struct TsRuntime {
	pds_path: String,
}

impl TsRuntime {
	fn new(here: &[String]) -> Self {
		let up = "../".repeat(here.len() + 1);
		Self {
			pds_path: format!("{up}pds.ts"),
		}
	}
	fn ty(&self, item: &str) -> js::Import {
		js::import(self.pds_path.clone(), item).into_type()
	}
	fn val(&self, item: &str) -> js::Import {
		js::import(self.pds_path.clone(), item)
	}
}

pub fn generate(
	uses: &[&DefinitionUse],
	all: &[DefinitionUse],
	types: &TypeMap,
	output: &mut GeneratorOutput,
	is_interface: bool,
) -> Result<()> {
	if uses.is_empty() {
		return Ok(());
	}
	let plan = ir::resolve(all, types)?;
	let located = Located::new(types)?;

	let proto_dir = located.ns_dir(&plan.protocol_ns)?;
	if plan.emit_protocol_errors(is_interface) {
		emit_error_file(&proto_dir, &plan.protocol_errors, &located, output)?;
	}

	for svc in &plan.services {
		if svc.is_interface != is_interface {
			continue;
		}
		if svc.is_interface {
			interface(svc, &proto_dir, &located, output)
				.with_context(|| format!("interface {}", svc.full_name))?;
		} else {
			service(svc, &proto_dir, &located, output)
				.with_context(|| format!("service {}", svc.full_name))?;
		}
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
	let rt = TsRuntime::new(here);
	let err_decoder = &rt.ty("ErrorDecoder");
	let err_encoder = &rt.ty("ErrorEncoder");
	let rpc_error = &rt.val("RpcError");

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

fn prepare_method<'a>(
	m: &'a RpcMethod,
	is_interface: bool,
	method_dir: &[String],
	here: &[String],
	located: &Located,
) -> Result<Gen<'a>> {
	let reserved = if is_interface {
		INTERFACE_CLIENT_RESERVED
	} else {
		SERVICE_CLIENT_RESERVED
	};
	ensure!(
		!reserved.contains(&m.name.as_str()),
		"the name `{}` is taken by the generated client",
		m.name
	);
	let own_enum = m.call.error().is_some_and(|e| e.own_enum);
	let (error_encoders, error_decoders) = if own_enum {
		let alias = format!("pds$err${}", m.name.as_str());
		let imp = located.rel_file(here, method_dir, "error", alias);
		(quote!($(&imp).ERROR_ENCODERS), quote!($imp.ERROR_DECODERS))
	} else {
		(quote!(ERROR_ENCODERS), quote!(ERROR_DECODERS))
	};
	Ok(Gen {
		method: m,
		request: located.module(here, m.request.type_id),
		response: m.call.response_type().map(|id| located.module(here, id)),
		error_encoders,
		error_decoders,
	})
}

fn ts_pipeline_leaf_expr(leaf: &PipelineLeaf, root: &str) -> js::Tokens {
	let mut expr = quote!($root);
	for (_, field_name) in &leaf.fields {
		let fname = field_name.as_str();
		expr = quote!($expr.$fname);
	}
	expr
}

fn ts_pipeline_type(
	shape: &PipelineShape,
	here: &[String],
	self_type: Option<TypeId>,
	located: &Located,
	rt: &TsRuntime,
) -> js::Tokens {
	match shape {
		PipelineShape::None => quote!(Record<never, never>),
		PipelineShape::Direct { cap_type } => {
			if self_type == Some(*cap_type) {
				quote!(Pipeline)
			} else {
				let m = located.module(here, *cap_type).into_type();
				quote!($m.Pipeline)
			}
		}
		PipelineShape::DirectStream { item_type } => {
			let stream_ty = rt.ty("Stream");
			let m = located.module(here, *item_type).into_type();
			quote!($stream_ty<$m.Ty>)
		}
		PipelineShape::Struct { fields, .. } => {
			let entries: Vec<js::Tokens> = fields
				.iter()
				.map(|f| {
					let fname = f.name.as_str();
					let fty = match &f.shape {
						PipelineShape::Direct { cap_type } => {
							if self_type == Some(*cap_type) {
								quote!(Client)
							} else {
								let m = located.module(here, *cap_type).into_type();
								quote!($m.Client)
							}
						}
						PipelineShape::DirectStream { item_type } => {
							let stream_ty = rt.ty("Stream");
							let m = located.module(here, *item_type).into_type();
							quote!($stream_ty<$m.Ty>)
						}
						PipelineShape::Struct { .. } => {
							ts_pipeline_type(&f.shape, here, self_type, located, rt)
						}
						PipelineShape::None => unreachable!(),
					};
					quote!(readonly $fname: $fty;)
				})
				.collect();
			quote!({ $(for e in entries join ( ) => $e) })
		}
	}
}

fn ts_pipeline_struct_value(
	shape: &PipelineShape,
	here: &[String],
	self_type: Option<TypeId>,
	located: &Located,
	rt: &TsRuntime,
	path: &mut Vec<u32>,
) -> js::Tokens {
	match shape {
		PipelineShape::None => quote!({}),
		PipelineShape::Direct { cap_type } => {
			let elems: Vec<js::Tokens> = path.iter().map(|i| quote!($(i.to_string()))).collect();
			let handle = quote!(__call.__capAt([$(for e in elems join (, ) => $e)]));
			if self_type == Some(*cap_type) {
				quote!(Client.__fromHandle($handle))
			} else {
				let m = located.module(here, *cap_type);
				quote!($m.Client.__fromHandle($handle))
			}
		}
		PipelineShape::DirectStream { item_type } => {
			let stream_val = rt.val("Stream");
			let m = located.module(here, *item_type);
			let elems: Vec<js::Tokens> = path.iter().map(|i| quote!($(i.to_string()))).collect();
			let handle = quote!(__call.__capAt([$(for e in elems join (, ) => $e)]));
			quote!($stream_val.__fromHandle($handle, $m.deserialize))
		}
		PipelineShape::Struct { fields, .. } => {
			let entries: Vec<js::Tokens> = fields
				.iter()
				.map(|f| {
					let fname = f.name.as_str();
					path.push(f.index);
					let val = ts_pipeline_struct_value(&f.shape, here, self_type, located, rt, path);
					path.pop();
					quote!($fname: $val,)
				})
				.collect();
			quote!({
				$(for e in entries join ($['\r']) => $e)
			})
		}
	}
}

fn ts_resolve_caps_fn(shape: &PipelineShape, resp_var: &str, cb_var: &str) -> js::Tokens {
	let stmts: Vec<js::Tokens> = shape
		.leaves()
		.iter()
		.map(|leaf| {
			let elems: Vec<js::Tokens> =
				leaf.path.iter().map(|i| quote!($(i.to_string()))).collect();
			let expr = ts_pipeline_leaf_expr(leaf, resp_var);
			quote!($cb_var([$(for e in elems join (, ) => $e)], $expr.__handle());)
		})
		.collect();
	quote! {
		($resp_var, $cb_var) => {
			$(for s in stmts join ($['\r']) => $s)
		}
	}
}

fn ts_server_stream_item_ty(
	stream: &RpcStream,
	here: &[String],
	located: &Located,
	rt: &TsRuntime,
) -> js::Tokens {
	let resp = located.module(here, stream.item);
	match &stream.shape {
		StreamShape::Collection { key, .. } => {
			let key = located.module(here, *key);
			let frame = rt.ty("CollectionFrame");
			quote!($frame<$(ty(&key)), $(ty(&resp))>)
		}
		StreamShape::ResumableIterator { cursor } => {
			let cur = located.module(here, *cursor);
			quote!(readonly [$(ty(&cur)), $(ty(&resp))])
		}
		StreamShape::Iterator | StreamShape::Watch { .. } => ty(&resp),
	}
}

fn ts_stream_overflow_expr(stream: &RpcStream, rt: &TsRuntime) -> js::Tokens {
	match &stream.overflow {
		OverflowSpec::Block => quote!({ kind: "block" }),
		OverflowSpec::Conflate => quote!({ kind: "conflate" }),
		OverflowSpec::Lag(n) => {
			let max = match n.or(stream.window) {
				Some(v) => quote!($(v.to_string())),
				None => quote!($(rt.val("DEFAULT_STREAM_WINDOW"))),
			};
			quote!({ kind: "lag", max: $max })
		}
		OverflowSpec::Compact(n) => {
			let max = match n.or(stream.window) {
				Some(v) => quote!($(v.to_string())),
				None => quote!($(rt.val("DEFAULT_COMPACT_MAX"))),
			};
			if stream.shape.is_collection() {
				quote!({ kind: "compact", max: $max, collection: true })
			} else {
				quote!({ kind: "compact", max: $max })
			}
		}
		OverflowSpec::Coalesce(n) => {
			let max = match n {
				Some(v) => quote!($(v.to_string())),
				None => quote!($(rt.val("DEFAULT_COALESCE_BYTES"))),
			};
			quote!({ kind: "coalesce", maxBytes: $max })
		}
	}
}

fn ts_stream_encode_item_fn(
	stream: &RpcStream,
	here: &[String],
	located: &Located,
	rt: &TsRuntime,
) -> js::Tokens {
	let resp = located.module(here, stream.item);
	match &stream.shape {
		StreamShape::Collection { key, .. } => {
			let key = located.module(here, *key);
			let coll = rt.val("collection");
			let frame = rt.ty("CollectionFrame");
			quote!((item, output) => $coll.serializeFrame(item as $frame<$(ty(&key)), $(ty(&resp))>, output, $key.serialize, $resp.serialize))
		}
		StreamShape::ResumableIterator { cursor } => {
			let cur = located.module(here, *cursor);
			quote!((item, output) => {
				const [__c, __v] = item as readonly [$(ty(&cur)), $(ty(&resp))];
				$cur.serialize(__c, output);
				$resp.serialize(__v, output);
			})
		}
		StreamShape::Iterator | StreamShape::Watch { .. } => {
			quote!((item, output) => $(&resp).serialize(item as $(ty(&resp)), output))
		}
	}
}

fn ts_stream_decode_item_fn(
	stream: &RpcStream,
	here: &[String],
	located: &Located,
	rt: &TsRuntime,
) -> js::Tokens {
	let resp = located.module(here, stream.item);
	match &stream.shape {
		StreamShape::Collection { key, .. } => {
			let key = located.module(here, *key);
			let coll = rt.val("collection");
			quote!((input) => $coll.deserializeFrame(input, $key.deserialize, $resp.deserialize))
		}
		StreamShape::ResumableIterator { cursor } => {
			let cur = located.module(here, *cursor);
			quote!((input) => [$cur.deserialize(input), $resp.deserialize(input)] as const)
		}
		StreamShape::Iterator | StreamShape::Watch { .. } => quote!($resp.deserialize),
	}
}

fn ts_server_encode_stream_body(
	stream: &RpcStream,
	error_encoders: &js::Tokens,
	here: &[String],
	located: &Located,
	rt: &TsRuntime,
) -> js::Tokens {
	let stream_val = rt.val("Stream");
	let cap_rt = rt.val("cap");
	let overflow = ts_stream_overflow_expr(stream, rt);
	let encode_item = ts_stream_encode_item_fn(stream, here, located, rt);
	let cursor_stmt = match stream.shape.cursor() {
		Some(cur) => {
			let cur = located.module(here, cur);
			quote!(__stream.__withCursorEncoder((__c, __output) => $(&cur).serialize(__c as $(ty(&cur)), __output));)
		}
		None => quote!(),
	};
	quote! {
		const __stream = $stream_val.from(__response);
		__stream.__linkAbort(__streamAbort);
		__stream.__withDefaultOverflow($overflow);
		$cursor_stmt
		const __handle = __stream.__intoServerHandle($encode_item, $error_encoders);
		return call.encodePromise(
			(output) => $cap_rt.serialize(__handle, output),
			(collect) => collect([], __handle),
		);
	}
}

fn ts_client_stream_options_ty(
	stream: &RpcStream,
	here: &[String],
	located: &Located,
	rt: &TsRuntime,
) -> js::Tokens {
	match &stream.shape {
		StreamShape::Iterator => quote!($(rt.ty("StreamOptions"))),
		StreamShape::ResumableIterator { cursor } => {
			let cur = located.module(here, *cursor);
			quote!($(rt.ty("ResumableStreamOptions"))<$(ty(&cur))>)
		}
		StreamShape::Watch { .. } => quote!($(rt.ty("WatchStreamOptions"))),
		StreamShape::Collection { .. } => quote!($(rt.ty("CollectionStreamOptions"))),
	}
}

fn ts_client_stream_return_ty(
	stream: &RpcStream,
	here: &[String],
	located: &Located,
	rt: &TsRuntime,
) -> js::Tokens {
	let resp = located.module(here, stream.item);
	match &stream.shape {
		StreamShape::Iterator => quote!($(rt.ty("Stream"))<$(ty(&resp))>),
		StreamShape::ResumableIterator { cursor } => {
			let cur = located.module(here, *cursor);
			quote!($(rt.ty("ResumableStream"))<$(ty(&resp)), $(ty(&cur))>)
		}
		StreamShape::Watch { .. } => quote!($(rt.ty("WatchStream"))<$(ty(&resp))>),
		StreamShape::Collection { key, .. } => {
			let key = located.module(here, *key);
			quote!($(rt.ty("CollectionStream"))<$(ty(&key)), $(ty(&resp))>)
		}
	}
}

fn service(
	svc: &RpcService,
	proto_dir: &[String],
	located: &Located,
	output: &mut GeneratorOutput,
) -> Result<()> {
	let first = svc
		.methods
		.first()
		.ok_or_else(|| anyhow!("service {} has no methods", svc.name))?;
	let first_dir = located.dir(first.request.type_id);
	let here = first_dir[..first_dir.len() - 1].to_vec();
	let mut methods = Vec::with_capacity(svc.methods.len());
	for m in &svc.methods {
		let method_dir = located.dir(m.request.type_id);
		if let Some(err) = m.call.error() {
			if err.own_enum {
				emit_error_file(&method_dir, &err.errors, located, output)?;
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
			prepare_method(m, false, &method_dir, &here, located)
				.with_context(|| format!("method {}", m.name))?,
		);
	}

	let rt = TsRuntime::new(&here);
	let rpc = &rt.ty("Rpc");
	let remote = &rt.ty("Remote");
	let call_ty = &rt.ty("Call");

	let error_section = if svc.error.own_enum {
		error_defs_tokens(&here, &svc.error.errors, located)
	} else {
		let proto_err =
			located.rel_file(&here, proto_dir, "error", "pds$protocol$error".to_owned());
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
		.map(|g| quote!($(g.name()): $(g.method.id.to_string()),));
	let signatures = methods
		.iter()
		.map(|g| signature(g, false, &here, located, &rt));
	let registrations = methods
		.iter()
		.map(|g| registration(g, call_ty, &here, located, &rt));
	let calls = methods
		.iter()
		.map(|g| client_call(g, false, &here, None, located, &rt));

	let tokens: js::Tokens = quote! {
		export const SERVICE_NAME = $(quoted(svc.full_name.as_str()));
		export const SERVICE_ID = $(format!("{:#010x}", svc.id));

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

fn interface(
	svc: &RpcService,
	proto_dir: &[String],
	located: &Located,
	output: &mut GeneratorOutput,
) -> Result<()> {
	let cap_id = svc
		.cap_type
		.ok_or_else(|| anyhow!("interface {} has no cap type", svc.full_name))?;
	let path_segs = located.modules.path(cap_id);
	let (dir_mods, file_mod) = path_segs.split_at(path_segs.len() - 1);
	let here: Vec<String> = dir_mods.iter().map(|m| m.stem.clone()).collect();
	let file_name = format!("{}.ts", file_mod[0].stem);
	let iface_file = dir_file(&here, &file_name);

	let mut methods = Vec::with_capacity(svc.methods.len());
	for m in &svc.methods {
		let method_dir = located.dir(m.request.type_id);
		if let Some(err) = m.call.error()
			&& err.own_enum
		{
			emit_error_file(&method_dir, &err.errors, located, output)?;
		}
		methods.push(
			prepare_method(m, true, &method_dir, &here, located)
				.with_context(|| format!("method {}", m.name))?,
		);
	}

	let rt = TsRuntime::new(&here);
	let pinput = &quote!($(rt.ty("Input")) & $(rt.ty("DecodeInput")));
	let poutput = &quote!($(rt.ty("Output")) & $(rt.ty("EncodeOutput")));
	let cap_rt = &rt.val("cap");
	let cap_handle = &rt.val("CapHandle");
	let cap_handle_ty = &rt.ty("CapHandle");
	let cap_control = &rt.val("CapControl");
	let cap_control_ty = &rt.ty("CapControl");
	let cap_promise = &rt.ty("CapPromise");
	let dyn_cap_server = &rt.ty("DynCapServer");
	let dyn_call = &rt.ty("DynCall");
	let cap_method_flags = &rt.ty("CapMethodFlags");
	let error_encoder = &rt.ty("ErrorEncoder");
	let encoded_ty = &rt.ty("Encoded");
	let default_window = &rt.val("DEFAULT_STREAM_WINDOW");
	let rpc_error = &rt.val("RpcError");

	let error_section = if svc.error.own_enum {
		error_defs_tokens(&here, &svc.error.errors, located)
	} else {
		let proto_err =
			located.rel_file(&here, proto_dir, "error", "pds$protocol$error".to_owned());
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
		.map(|g| quote!($(g.name()): $(g.method.id.to_string()),));
	let signatures = methods
		.iter()
		.map(|g| signature(g, true, &here, located, &rt));
	let pipeline_sigs = methods
		.iter()
		.map(|g| pipeline_method_signature(g, &here, Some(cap_id), located, &rt));
	let calls = methods
		.iter()
		.map(|g| client_call(g, true, &here, Some(cap_id), located, &rt));

	let attach_assigns: Vec<js::Tokens> = methods
		.iter()
		.map(|g| {
			let name = g.name();
			match &g.method.call {
				RpcCall::Request { .. } => {
					if g.empty() {
						quote!(__target.$name = (signal?: AbortSignal) => __client.$name(signal);)
					} else {
						quote!(__target.$name = (request: $(ty(&g.request)), signal?: AbortSignal) => __client.$name(request, signal);)
					}
				}
				RpcCall::Stream { stream, .. } => {
					let opts_ty = ts_client_stream_options_ty(stream, &here, located, &rt);
					if g.empty() {
						quote!(__target.$name = (options?: $opts_ty) => __client.$name(options);)
					} else {
						quote!(__target.$name = (request: $(ty(&g.request)), options?: $opts_ty) => __client.$name(request, options);)
					}
				}
				RpcCall::Notification { .. } => {
					if g.empty() {
						quote!(__target.$name = () => __client.$name();)
					} else {
						quote!(__target.$name = (request: $(ty(&g.request))) => __client.$name(request);)
					}
				}
			}
		})
		.collect();

	let flag_cases: Vec<js::Tokens> = methods
		.iter()
		.map(|g| {
			let name = g.name();
			let val = match &g.method.call {
				RpcCall::Request { cancel, bulk, .. } | RpcCall::Stream { cancel, bulk, .. } => {
					quote!({ kind: "request", cancel: $(cancel.to_string()), bulk: $(bulk.to_string()) })
				}
				RpcCall::Notification { blocking, bulk } => {
					quote!({ kind: "notification", blocking: $(blocking.to_string()), bulk: $(bulk.to_string()) })
				}
			};
			quote!(case method.$name: return $val;)
		})
		.collect();

	let err_enc_cases: Vec<js::Tokens> = methods
		.iter()
		.filter(|g| g.method.call.is_request())
		.map(|g| {
			let name = g.name();
			quote!(case method.$name: return $(&g.error_encoders);)
		})
		.collect();

	let req_cases: Vec<js::Tokens> = methods
		.iter()
		.filter(|g| g.method.call.is_request())
		.map(|g| {
			let name = g.name();
			let req = &g.request;
			match &g.method.call {
				RpcCall::Stream { stream, .. } => {
					let encode_stream =
						ts_server_encode_stream_body(stream, &g.error_encoders, &here, located, &rt);
					if let Some(cur_id) = stream.shape.cursor() {
						let cur = located.module(&here, cur_id);
						let decode_opt_cursor = rt.val("decodeOptCursor");
						quote! {
							case method.$name: {
								const [after, request] = call.decode((input) => {
									const __after = $decode_opt_cursor(input, $cur.deserialize);
									const __req = $req.deserialize(input);
									return [__after, __req] as const;
								});
								const __streamAbort = new AbortController();
								if (signal.aborted) __streamAbort.abort(signal.reason);
								else signal.addEventListener("abort", () => __streamAbort.abort(signal.reason), { once: true });
								const __response = await server.$name(request, after, __streamAbort.signal);
								$encode_stream
							}
						}
					} else {
						quote! {
							case method.$name: {
								const request = call.decode($req.deserialize);
								const __streamAbort = new AbortController();
								if (signal.aborted) __streamAbort.abort(signal.reason);
								else signal.addEventListener("abort", () => __streamAbort.abort(signal.reason), { once: true });
								const __response = await server.$name(request, __streamAbort.signal);
								$encode_stream
							}
						}
					}
				}
				RpcCall::Request { .. } => {
					let pipeline = g.method.call.pipeline();
					let encode = match &g.response {
						Some(r) if !pipeline.is_none() => {
							let collect = ts_resolve_caps_fn(pipeline, "response", "collect");
							quote!(call.encodePromise((output) => $r.serialize(response, output), (collect) => ($collect)(response, collect)))
						}
						Some(r) => quote!(call.encode((output) => $r.serialize(response, output))),
						None => quote!(call.encode(() => {})),
					};
					quote! {
						case method.$name: {
							const request = call.decode($req.deserialize);
							const response = await server.$name(request, signal);
							return $encode;
						}
					}
				}
				RpcCall::Notification { .. } => unreachable!("filtered to requests"),
			}
		})
		.collect();

	let notify_cases: Vec<js::Tokens> = methods
		.iter()
		.filter(|g| !g.method.call.is_request())
		.map(|g| {
			let name = g.name();
			let req = &g.request;
			quote! {
				case method.$name: {
					const request = call.decode($req.deserialize);
					await server.$name(request);
					return;
				}
			}
		})
		.collect();

	let server_resume_field = if svc.resumable {
		quote!(resumeId?(): Uint8Array;)
	} else {
		quote!()
	};

	let dyn_resume_fields = if svc.resumable {
		quote! {
			isResumable: true,
			resumeId(): Uint8Array | undefined {
				return server.resumeId?.();
			},
		}
	} else {
		quote!()
	};

	let client_resume_methods = if svc.resumable {
		let remote_ty = rt.ty("Remote");
		quote! {
			resumeId(): Uint8Array | undefined {
				return this.handle.resumeId();
			}

			static async resume<A>(remote: $remote_ty<A>, resumeId: Uint8Array): Promise<Client> {
				const handle = await remote.resumeCap(INTERFACE_ID, resumeId, ERROR_DECODERS);
				return Client.__fromHandle(handle);
			}
		}
	} else {
		quote!()
	};

	let register_resume_fn = if svc.resumable {
		let rpc_ty = rt.ty("Rpc");
		let rpc_err_val = rt.val("RpcError");
		quote! {
			export function registerResume<A>(
				rpc: $rpc_ty<A>,
				handler: (
					from: A,
					resumeId: Uint8Array,
				) =>
					| Promise<Client | Server | null | undefined>
					| Client
					| Server
					| null
					| undefined,
			): void {
				rpc.registerResumeCap(INTERFACE_ID, ERROR_ENCODERS, async (from, resumeId) => {
					const resolved = await handler(from, resumeId);
					if (resolved === null || resolved === undefined) {
						throw new $rpc_err_val("revoked", "capability could not be resumed");
					}
					const client = resolved instanceof Client ? resolved : Client.local(resolved);
					return client.__handle();
				});
			}
		}
	} else {
		quote!()
	};

	let tokens: js::Tokens = quote! {
		export const INTERFACE_NAME = $(quoted(svc.full_name.as_str()));
		export const INTERFACE_ID = $(format!("{:#010x}", svc.id));

		$error_section

		export const method = {
			$(for c in constants join ($['\r']) => $c)
		} as const;

		export interface Server {
			$(for s in signatures join ($['\r']) => $s)
			onRelease?(): void;
			$server_resume_field
		}

		export interface Pipeline {
			$(for s in pipeline_sigs join ($['\r']) => $s)
		}

		function createDynServer(server: Server): $dyn_cap_server {
			return {
				interfaceId: INTERFACE_ID,
				interfaceName: INTERFACE_NAME,
				onRelease(): void {
					server.onRelease?.();
				},
				$dyn_resume_fields
				methodFlags(id: number): $cap_method_flags | undefined {
					switch (id) {
						$(for c in flag_cases join ($['\r']) => $c)
						default:
							return undefined;
					}
				},
				errorEncoders(id: number): ReadonlyMap<number, $error_encoder> {
					switch (id) {
						$(for c in err_enc_cases join ($['\r']) => $c)
						default:
							return ERROR_ENCODERS;
					}
				},
				async dispatchRequest(id: number, call: $dyn_call, signal: AbortSignal): Promise<$encoded_ty> {
					switch (id) {
						$(for c in req_cases join ($['\r']) => $c)
						default:
							throw new $rpc_error("unknown_method", "unknown method");
					}
				},
				async dispatchNotification(id: number, call: $dyn_call): Promise<void> {
					switch (id) {
						$(for c in notify_cases join ($['\r']) => $c)
						default:
							return;
					}
				},
			};
		}

		export class Client implements Disposable {
			private readonly handle: $cap_handle_ty;
			private readonly streamWindow: number;

			private constructor(handle: $cap_handle_ty, streamWindow: number = $default_window) {
				this.handle = handle;
				this.streamWindow = Math.max(1, streamWindow);
			}

			static local(server: Server): Client {
				return new Client($cap_handle.local(createDynServer(server), server));
			}

			static controlled(server: Server): [Client, $cap_control_ty<Error>] {
				const [handle, rawCtrl] = $cap_handle.localControlled(createDynServer(server), server);
				return [new Client(handle), new $cap_control<Error>(rawCtrl, ERROR_ENCODERS)];
			}

			static __fromHandle(handle: $cap_handle_ty): Client {
				return new Client(handle);
			}

			__handle(): $cap_handle_ty {
				return this.handle;
			}

			asLocal<S = Server>(): S | undefined {
				return this.handle.asLocal<S>();
			}

			withStreamWindow(window: number): Client {
				return new Client(this.handle, window);
			}

			$client_resume_methods

			dispose(): void {
				this.handle.dispose();
			}

			[Symbol.dispose](): void {
				this.handle.dispose();
			}

			$(for c in calls join ($['\n']) => $c)
		}

		export function createClient(server: Server): Client {
			return Client.local(server);
		}

		$register_resume_fn

		export function __attachPipeline<T>(
			promise: $cap_promise<T>,
			handle: $cap_handle_ty,
		): $cap_promise<T> & Pipeline {
			const __client = Client.__fromHandle(handle);
			const __target = promise as $cap_promise<T> & Record<string, unknown>;
			$(for a in attach_assigns join ($['\r']) => $a)
			return promise as $cap_promise<T> & Pipeline;
		}

		export type Ty = Client;

		export function serialize(_0: Ty, output: $poutput): void {
			$cap_rt.serialize(_0.__handle(), output);
		}

		export function deserialize(input: $pinput): Ty {
			return Client.__fromHandle($cap_rt.deserialize(input));
		}

		export function size_of(_0: Ty): number {
			return $cap_rt.size_of(_0.__handle());
		}

		export {
			deserialize as deserialize_bytes,
			serialize as serialize_bytes,
			size_of as size_of_bytes,
		};
	};

	output.insert(
		iface_file,
		pds2_core::generator::render(&tokens).context("formatting the interface")?,
	);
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

fn signature(
	g: &Gen,
	is_interface: bool,
	here: &[String],
	located: &Located,
	rt: &TsRuntime,
) -> js::Tokens {
	let name = g.name();
	let request = ty(&g.request);
	match &g.method.call {
		RpcCall::Request { .. } => {
			let response = response_ty(g);
			let mut params = Vec::new();
			if !is_interface {
				params.push(quote!(from: A));
			}
			params.push(quote!(request: $request));
			params.push(quote!(signal: AbortSignal));
			method_signature(
				quote!($name),
				params,
				vec![quote!(Promise<$(&response)>), response],
				";",
				0,
			)
		}
		RpcCall::Stream { stream, .. } => {
			let item_ty = ts_server_stream_item_ty(stream, here, located, rt);
			let stream_ty = rt.ty("Stream");
			let ret_inner = quote!($stream_ty<$(&item_ty)> | AsyncIterable<$item_ty>);
			let mut params = Vec::new();
			if !is_interface {
				params.push(quote!(from: A));
			}
			params.push(quote!(request: $request));
			if let Some(cur) = stream.shape.cursor() {
				let cur = located.module(here, cur);
				params.push(quote!(after: $(ty(&cur)) | undefined));
			}
			params.push(quote!(signal: AbortSignal));
			method_signature(
				quote!($name),
				params,
				vec![quote!(Promise<$(&ret_inner)>), ret_inner],
				";",
				0,
			)
		}
		RpcCall::Notification { .. } => {
			let mut params = Vec::new();
			if !is_interface {
				params.push(quote!(from: A));
			}
			params.push(quote!(request: $request));
			method_signature(
				quote!($name),
				params,
				vec![quote!(Promise<void>), quote!(void)],
				";",
				0,
			)
		}
	}
}

fn pipeline_method_signature(
	g: &Gen,
	here: &[String],
	self_type: Option<TypeId>,
	located: &Located,
	rt: &TsRuntime,
) -> js::Tokens {
	let name = g.name();
	let request = &g.request;
	let cap_promise = rt.ty("CapPromise");
	let mut params = if g.empty() {
		vec![]
	} else {
		vec![quote!(request: $(ty(request)))]
	};
	match &g.method.call {
		RpcCall::Request { .. } => {
			params.push(quote!(signal?: AbortSignal));
			let pipeline = g.method.call.pipeline();
			let ret = if !pipeline.is_none() {
				let pty = ts_pipeline_type(pipeline, here, self_type, located, rt);
				quote!($cap_promise<$(response_ty(g))> & $pty)
			} else {
				quote!(Promise<$(response_ty(g))>)
			};
			method_signature(quote!($name), params, vec![ret], ";", 0)
		}
		RpcCall::Stream { stream, .. } => {
			let opts_ty = ts_client_stream_options_ty(stream, here, located, rt);
			let ret_ty = ts_client_stream_return_ty(stream, here, located, rt);
			params.push(quote!(options?: $opts_ty));
			method_signature(quote!($name), params, vec![ret_ty], ";", 0)
		}
		RpcCall::Notification { .. } => {
			method_signature(quote!($name), params, vec![quote!(void)], ";", 0)
		}
	}
}

fn registration(
	g: &Gen,
	call_ty: &js::Import,
	here: &[String],
	located: &Located,
	rt: &TsRuntime,
) -> js::Tokens {
	let name = g.name();
	let request = &g.request;
	match &g.method.call {
		RpcCall::Request { cancel, .. } => {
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
			let pipeline = g.method.call.pipeline();
			let encode = match &g.response {
				Some(r) if !pipeline.is_none() => {
					let collect = ts_resolve_caps_fn(pipeline, "response", "collect");
					quote!(call.encodePromise((output) => $r.serialize(response, output), (collect) => ($collect)(response, collect)))
				}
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
		RpcCall::Stream { cancel, stream, .. } => {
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
			let encode_stream =
				ts_server_encode_stream_body(stream, &g.error_encoders, here, located, rt);
			let body = if let Some(cur) = stream.shape.cursor() {
				let cur = located.module(here, cur);
				let decode_opt_cursor = rt.val("decodeOptCursor");
				vec![
					quote! {
						const [after, request] = call.decode((input) => {
							const __after = $decode_opt_cursor(input, $cur.deserialize);
							const __req = $request.deserialize(input);
							return [__after, __req] as const;
						});
					},
					quote! {
						const __streamAbort = new AbortController();
						if (signal.aborted) __streamAbort.abort(signal.reason);
						else signal.addEventListener("abort", () => __streamAbort.abort(signal.reason), { once: true });
					},
					quote!(const __response = await server.$name(from, request, after, __streamAbort.signal);),
					encode_stream,
				]
			} else {
				let decode = call(
					indent,
					16,
					quote!(call.decode),
					vec![Arg::Plain(quote!($request.deserialize))],
					1,
				);
				let invoke = call(
					indent,
					25,
					quote!(server.$name),
					vec![
						Arg::Plain(quote!(from)),
						Arg::Plain(quote!(request)),
						Arg::Plain(quote!(__streamAbort.signal)),
					],
					1,
				);
				vec![
					quote!(const request = $decode;),
					quote! {
						const __streamAbort = new AbortController();
						if (signal.aborted) __streamAbort.abort(signal.reason);
						else signal.addEventListener("abort", () => __streamAbort.abort(signal.reason), { once: true });
					},
					quote!(const __response = await $invoke;),
					encode_stream,
				]
			};
			let handler = quote!($handler $(layout::block(body)));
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
		RpcCall::Notification { blocking, .. } => {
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

fn client_stream_call(
	g: &Gen,
	stream: &RpcStream,
	is_interface: bool,
	here: &[String],
	located: &Located,
	rt: &TsRuntime,
) -> js::Tokens {
	let name = g.name();
	let request = &g.request;
	let (mut params, value) = if g.empty() {
		(vec![], quote!({}))
	} else {
		(vec![quote!(request: $(ty(request)))], quote!(request))
	};
	let opts_ty = ts_client_stream_options_ty(stream, here, located, rt);
	let ret_ty = ts_client_stream_return_ty(stream, here, located, rt);
	params.push(quote!(options?: $opts_ty));
	let sig = method_signature(quote!($name), params, vec![ret_ty], "", 2);
	let decode_item = ts_stream_decode_item_fn(stream, here, located, rt);
	let default_window = match stream.window {
		Some(w) => quote!($(w.to_string())),
		None => {
			if is_interface {
				quote!(this.streamWindow)
			} else {
				quote!(this.remote.streamWindow)
			}
		}
	};

	let make_open = |enc_fn: js::Tokens, opts_expr: js::Tokens| {
		if is_interface {
			quote! {
				this.handle.requestStreamCap(
					method.$name,
					$default_window,
					$enc_fn,
					$decode_item,
					$(&g.error_decoders),
					$opts_expr,
				)
			}
		} else {
			quote! {
				this.remote.requestStreamCap(
					SERVICE_ID,
					method.$name,
					$default_window,
					$enc_fn,
					$decode_item,
					$(&g.error_decoders),
					$opts_expr,
				)
			}
		}
	};

	let waiter = if is_interface {
		quote!(this.handle.reconnectWaiter())
	} else {
		quote!(this.remote.reconnectWaiter())
	};

	match &stream.shape {
		StreamShape::Iterator => {
			let open = make_open(
				quote!((output) => $request.serialize($value, output)),
				quote!(options),
			);
			quote! {
				$sig {
					return $open;
				}
			}
		}
		StreamShape::ResumableIterator { cursor } => {
			let cur = located.module(here, *cursor);
			let res_stream = rt.val("ResumableStream");
			let enc_opt_cursor = rt.val("encodeOptCursor");
			let dec_cursor = rt.val("decodeCursor");
			let open = make_open(
				quote!((output) => {
					$enc_opt_cursor(__after, output, $(&cur).serialize);
					$request.serialize($value, output);
				}),
				quote!(__opts),
			);
			quote! {
				$sig {
					return $res_stream.__create(
						$waiter,
						(__after, __opts) => $open,
						(__bytes) => $dec_cursor(__bytes, $cur.deserialize),
						$(&g.error_decoders),
						options,
					);
				}
			}
		}
		StreamShape::Watch { resumable: false } => {
			let watch_stream = rt.val("WatchStream");
			let open = make_open(
				quote!((output) => $request.serialize($value, output)),
				quote!(options),
			);
			quote! {
				$sig {
					return $watch_stream.__fromStream($open);
				}
			}
		}
		StreamShape::Watch { resumable: true } => {
			let watch_stream = rt.val("WatchStream");
			let open = make_open(
				quote!((output) => $request.serialize($value, output)),
				quote!(__opts),
			);
			quote! {
				$sig {
					return $watch_stream.__resumable($waiter, (__opts) => $open, $(&g.error_decoders), options);
				}
			}
		}
		StreamShape::Collection {
			resumable: false, ..
		} => {
			let coll_stream = rt.val("CollectionStream");
			let open = make_open(
				quote!((output) => $request.serialize($value, output)),
				quote!(options),
			);
			quote! {
				$sig {
					return $coll_stream.__fromStream($open);
				}
			}
		}
		StreamShape::Collection {
			resumable: true, ..
		} => {
			let coll_stream = rt.val("CollectionStream");
			let open = make_open(
				quote!((output) => $request.serialize($value, output)),
				quote!(__opts),
			);
			quote! {
				$sig {
					return $coll_stream.__resumable($waiter, (__opts) => $open, $(&g.error_decoders), options);
				}
			}
		}
	}
}

fn client_call(
	g: &Gen,
	is_interface: bool,
	here: &[String],
	self_type: Option<TypeId>,
	located: &Located,
	rt: &TsRuntime,
) -> js::Tokens {
	if let RpcCall::Stream { stream, .. } = &g.method.call {
		return client_stream_call(g, stream, is_interface, here, located, rt);
	}
	let name = g.name();
	let request = &g.request;
	let cap_promise = rt.ty("CapPromise");
	let (mut params, value) = if g.empty() {
		(vec![], quote!({}))
	} else {
		(vec![quote!(request: $(ty(request)))], quote!(request))
	};
	let encode = Arg::Arrow(quote!((output)), quote!($request.serialize($(&value), output)));
	match &g.method.call {
		RpcCall::Stream { .. } => unreachable!(),
		RpcCall::Request { bulk, .. } => {
			let decode = match &g.response {
				Some(r) => quote!($r.deserialize),
				None => quote!(() => undefined),
			};
			params.push(quote!(signal?: AbortSignal));
			let pipeline = g.method.call.pipeline();
			if !pipeline.is_none() {
				let pty = ts_pipeline_type(pipeline, here, self_type, located, rt);
				let sig = method_signature(
					quote!($name),
					params,
					vec![quote!($(&cap_promise)<$(response_ty(g))> & $(&pty))],
					"",
					2,
				);
				let resolve_caps = ts_resolve_caps_fn(pipeline, "__resp", "__resolve");
				let req_call = if is_interface {
					if *bulk {
						quote!(this.handle.requestPipelined(
							method.$name,
							(output) => $request.serialize($value, output),
							$decode,
							$(&g.error_decoders),
							$resolve_caps,
							signal,
							true,
						))
					} else {
						quote!(this.handle.requestPipelined(
							method.$name,
							(output) => $request.serialize($value, output),
							$decode,
							$(&g.error_decoders),
							$resolve_caps,
							signal,
						))
					}
				} else if *bulk {
					quote!(this.remote.requestPipelined(
						SERVICE_ID,
						method.$name,
						(output) => $request.serialize($value, output),
						$decode,
						$(&g.error_decoders),
						$resolve_caps,
						signal,
						true,
					))
				} else {
					quote!(this.remote.requestPipelined(
						SERVICE_ID,
						method.$name,
						(output) => $request.serialize($value, output),
						$decode,
						$(&g.error_decoders),
						$resolve_caps,
						signal,
					))
				};
				let attach = match pipeline {
					PipelineShape::Direct { cap_type } => {
						if self_type == Some(*cap_type) {
							quote!(return __attachPipeline(__call, __call.__capAt([]));)
						} else {
							let m = located.module(here, *cap_type);
							quote!(return $m.__attachPipeline(__call, __call.__capAt([]));)
						}
					}
					PipelineShape::DirectStream { .. } => {
						quote!(return __call as $cap_promise<$(response_ty(g))> & $pty;)
					}
					PipelineShape::Struct { .. } => {
						let obj = ts_pipeline_struct_value(
							pipeline,
							here,
							self_type,
							located,
							rt,
							&mut Vec::new(),
						);
						quote!(return Object.assign(__call, $obj);)
					}
					PipelineShape::None => unreachable!(),
				};
				return quote! {
					$sig {
						const __call = $req_call;
						$attach
					}
				};
			}
			let sig = method_signature(
				quote!($name),
				params,
				vec![quote!(Promise<$(response_ty(g))>)],
				"",
				2,
			);
			let send = if is_interface {
				let mut args = vec![
					Arg::Plain(quote!(method.$name)),
					encode,
					Arg::Plain(decode),
					Arg::Plain(g.error_decoders.clone()),
					Arg::Plain(quote!(signal)),
				];
				if *bulk {
					args.push(Arg::Plain(quote!(true)));
				}
				call(2, 7, quote!(this.handle.request), args, 1)
			} else {
				let mut args = vec![
					Arg::Plain(quote!(SERVICE_ID)),
					Arg::Plain(quote!(method.$name)),
					encode,
					Arg::Plain(decode),
					Arg::Plain(g.error_decoders.clone()),
					Arg::Plain(quote!(signal)),
				];
				if *bulk {
					args.push(Arg::Plain(quote!(true)));
				}
				call(2, 7, quote!(this.remote.request), args, 1)
			};
			quote! {
				$sig {
					return $send;
				}
			}
		}
		RpcCall::Notification { bulk, .. } => {
			let sig = method_signature(quote!($name), params, vec![quote!(void)], "", 2);
			let send = if is_interface {
				let mut args = vec![Arg::Plain(quote!(method.$name)), encode];
				if *bulk {
					args.push(Arg::Plain(quote!(true)));
				}
				call(2, 0, quote!(this.handle.notify), args, 1)
			} else {
				let mut args = vec![
					Arg::Plain(quote!(SERVICE_ID)),
					Arg::Plain(quote!(method.$name)),
					encode,
				];
				if *bulk {
					args.push(Arg::Plain(quote!(true)));
				}
				call(2, 0, quote!(this.remote.notify), args, 1)
			};
			quote! {
				$sig {
					$send;
				}
			}
		}
	}
}
