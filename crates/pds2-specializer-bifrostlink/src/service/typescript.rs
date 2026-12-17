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

use super::{
	Method, MethodKind, PipelineShape, ResolvedService, ServiceData, analyze_pipeline,
	collect_all_services, resolve_plan,
};

const SERVICE_CLIENT_RESERVED: &[&str] = &["constructor", "remote", "withStreamWindow"];
const INTERFACE_CLIENT_RESERVED: &[&str] = &[
	"constructor",
	"local",
	"asLocal",
	"withStreamWindow",
	"dispose",
	"__fromHandle",
	"__handle",
];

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

struct Gen {
	name: String,
	kind: MethodKind,
	id: u32,
	request: js::Import,
	empty: bool,
	response: Option<js::Import>,
	pipeline: PipelineShape,
	error_encoders: js::Tokens,
	error_decoders: js::Tokens,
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
	let all_services = collect_all_services(all)?;
	let plan = resolve_plan(&all_services, all, types)?;
	let located = Located::new(types)?;

	let proto_dir = located.ns_dir(&plan.protocol_ns)?;
	let has_services = all_services.iter().any(|s| !s.is_interface);
	if !is_interface || !has_services {
		emit_error_file(&proto_dir, &plan.protocol_errors, &located, output)?;
	}

	for (s, rs) in all_services.iter().zip(&plan.services) {
		if s.is_interface != is_interface {
			continue;
		}
		if s.is_interface {
			interface(s, rs, &proto_dir, &located, output)
				.with_context(|| format!("interface {}", s.full_name))?;
		} else {
			service(s, rs, &proto_dir, &located, output)
				.with_context(|| format!("service {}", s.full_name))?;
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
	is_interface: bool,
	method_dir: &[String],
	here: &[String],
	located: &Located,
) -> Result<Gen> {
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
	let is_stream = matches!(m.kind, MethodKind::Request { stream: true, .. });
	let (response, pipeline) = match m.response.as_ref() {
		Some(path) => {
			let id = located.type_id(path)?;
			ensure!(
				located.types[id].params.is_empty(),
				"response of {} can't take arguments",
				m.name
			);
			let pipe = if is_stream {
				PipelineShape::None
			} else {
				analyze_pipeline(located.types, id)
			};
			(Some(located.module(here, id)), pipe)
		}
		None => (None, PipelineShape::None),
	};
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
		pipeline,
		error_encoders,
		error_decoders,
	})
}

fn ts_pipeline_collect_leaves(
	shape: &PipelineShape,
	expr: js::Tokens,
	path: &mut Vec<u32>,
	out: &mut Vec<(Vec<u32>, js::Tokens)>,
) {
	match shape {
		PipelineShape::None => {}
		PipelineShape::Direct { .. } => {
			out.push((path.clone(), expr));
		}
		PipelineShape::Struct { fields, .. } => {
			for f in fields {
				let fname = f.name.as_str();
				path.push(f.index);
				ts_pipeline_collect_leaves(&f.shape, quote!($(&expr).$fname), path, out);
				path.pop();
			}
		}
	}
}

fn ts_pipeline_type(
	shape: &PipelineShape,
	here: &[String],
	self_type: Option<TypeId>,
	located: &Located,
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
						PipelineShape::Struct { .. } => {
							ts_pipeline_type(&f.shape, here, self_type, located)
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
		PipelineShape::Struct { fields, .. } => {
			let entries: Vec<js::Tokens> = fields
				.iter()
				.map(|f| {
					let fname = f.name.as_str();
					path.push(f.index);
					let val = ts_pipeline_struct_value(&f.shape, here, self_type, located, path);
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
	let mut leaves = Vec::new();
	ts_pipeline_collect_leaves(shape, quote!($resp_var), &mut Vec::new(), &mut leaves);
	let stmts: Vec<js::Tokens> = leaves
		.into_iter()
		.map(|(path, expr)| {
			let elems: Vec<js::Tokens> = path.iter().map(|i| quote!($(i.to_string()))).collect();
			quote!($cb_var([$(for e in elems join (, ) => $e)], $expr.__handle());)
		})
		.collect();
	quote! {
		($resp_var, $cb_var) => {
			$(for s in stmts join ($['\r']) => $s)
		}
	}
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
			method(m, rm.own_enum, false, &method_dir, &here, located)
				.with_context(|| format!("method {}", m.name))?,
		);
	}

	let up = "../".repeat(here.len() + 1);
	let runtime = |item: &str| js::import(format!("{up}pds.ts"), item).into_type();
	let rpc = &runtime("Rpc");
	let remote = &runtime("Remote");
	let call_ty = &runtime("Call");
	let output_stream = &runtime("OutputStream");
	let stream_options = &runtime("StreamOptions");
	let cap_promise = &runtime("CapPromise");

	let error_section = if rs.own_enum {
		error_defs_tokens(&here, &rs.errors, located)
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
		.map(|g| quote!($(&g.name): $(g.id.to_string()),));
	let signatures = methods.iter().map(|g| signature(g, false));
	let registrations = methods.iter().map(|g| registration(g, call_ty));
	let calls = methods.iter().map(|g| {
		client_call(
			g,
			false,
			&here,
			None,
			located,
			output_stream,
			stream_options,
			cap_promise,
		)
	});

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

fn interface(
	s: &ServiceData,
	rs: &ResolvedService,
	proto_dir: &[String],
	located: &Located,
	output: &mut GeneratorOutput,
) -> Result<()> {
	let cap_path = s
		.cap_type
		.as_ref()
		.ok_or_else(|| anyhow!("interface {} has no cap type", s.full_name))?;
	let cap_id = located.type_id(cap_path)?;
	let path_segs = located.modules.path(cap_id);
	let (dir_mods, file_mod) = path_segs.split_at(path_segs.len() - 1);
	let here: Vec<String> = dir_mods.iter().map(|m| m.stem.clone()).collect();
	let file_name = format!("{}.ts", file_mod[0].stem);
	let iface_file = dir_file(&here, &file_name);

	let mut seen = BTreeSet::new();
	let mut methods = Vec::with_capacity(s.methods.len());
	for (m, rm) in s.methods.iter().zip(&rs.methods) {
		ensure!(
			seen.insert(m.name.as_str()),
			"method {} is defined twice",
			m.name
		);
		let method_dir = located.dir(located.type_id(&m.request)?);
		if matches!(m.kind, MethodKind::Request { .. }) && rm.own_enum {
			emit_error_file(&method_dir, &rm.errors, located, output)?;
		}
		methods.push(
			method(m, rm.own_enum, true, &method_dir, &here, located)
				.with_context(|| format!("method {}", m.name))?,
		);
	}

	let up = "../".repeat(here.len() + 1);
	let pds_path = format!("{up}pds.ts");
	let runtime_ty = |item: &str| js::import(pds_path.clone(), item).into_type();
	let runtime_val = |item: &str| js::import(pds_path.clone(), item);
	let pinput = &quote!($(runtime_ty("Input")) & $(runtime_ty("DecodeInput")));
	let poutput = &quote!($(runtime_ty("Output")) & $(runtime_ty("EncodeOutput")));
	let cap_rt = &runtime_val("cap");
	let cap_handle = &runtime_val("CapHandle");
	let cap_handle_ty = &runtime_ty("CapHandle");
	let cap_promise = &runtime_ty("CapPromise");
	let dyn_cap_server = &runtime_ty("DynCapServer");
	let dyn_call = &runtime_ty("DynCall");
	let cap_method_flags = &runtime_ty("CapMethodFlags");
	let error_encoder = &runtime_ty("ErrorEncoder");
	let encoded_ty = &runtime_ty("Encoded");
	let output_stream = &runtime_ty("OutputStream");
	let stream_options = &runtime_ty("StreamOptions");
	let default_window = &runtime_val("DEFAULT_STREAM_WINDOW");
	let rpc_error = &runtime_val("RpcError");

	let error_section = if rs.own_enum {
		error_defs_tokens(&here, &rs.errors, located)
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
		.map(|g| quote!($(&g.name): $(g.id.to_string()),));
	let signatures = methods.iter().map(|g| signature(g, true));
	let pipeline_sigs = methods.iter().map(|g| {
		pipeline_method_signature(g, &here, Some(cap_id), located, output_stream, stream_options, cap_promise)
	});
	let calls = methods.iter().map(|g| {
		client_call(
			g,
			true,
			&here,
			Some(cap_id),
			located,
			output_stream,
			stream_options,
			cap_promise,
		)
	});

	let attach_assigns: Vec<js::Tokens> = methods
		.iter()
		.map(|g| {
			let name = &g.name;
			match g.kind {
				MethodKind::Request { stream: false, .. } => {
					if g.empty {
						quote!(__target.$name = (signal?: AbortSignal) => __client.$name(signal);)
					} else {
						quote!(__target.$name = (request: $(ty(&g.request)), signal?: AbortSignal) => __client.$name(request, signal);)
					}
				}
				MethodKind::Request { stream: true, .. } => {
					if g.empty {
						quote!(__target.$name = (options?: $stream_options) => __client.$name(options);)
					} else {
						quote!(__target.$name = (request: $(ty(&g.request)), options?: $stream_options) => __client.$name(request, options);)
					}
				}
				MethodKind::Notification { .. } => {
					if g.empty {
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
			let name = &g.name;
			let val = match g.kind {
				MethodKind::Request {
					cancel,
					stream: false,
				} => quote!({ kind: "request", cancel: $(cancel.to_string()) }),
				MethodKind::Request { stream: true, .. } => quote!({ kind: "stream" }),
				MethodKind::Notification { blocking } => {
					quote!({ kind: "notification", blocking: $(blocking.to_string()) })
				}
			};
			quote!(case method.$name: return $val;)
		})
		.collect();

	let err_enc_cases: Vec<js::Tokens> = methods
		.iter()
		.filter(|g| matches!(g.kind, MethodKind::Request { .. }))
		.map(|g| {
			let name = &g.name;
			quote!(case method.$name: return $(&g.error_encoders);)
		})
		.collect();

	let req_cases: Vec<js::Tokens> = methods
		.iter()
		.filter(|g| matches!(g.kind, MethodKind::Request { stream: false, .. }))
		.map(|g| {
			let name = &g.name;
			let req = &g.request;
			let encode = match &g.response {
				Some(r) if !g.pipeline.is_none() => {
					let collect = ts_resolve_caps_fn(&g.pipeline, "response", "collect");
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
		})
		.collect();

	let stream_cases: Vec<js::Tokens> = methods
		.iter()
		.filter(|g| matches!(g.kind, MethodKind::Request { stream: true, .. }))
		.map(|g| {
			let name = &g.name;
			let req = &g.request;
			let resp = g.response.as_ref().expect("stream request has item type");
			quote! {
				case method.$name: {
					const request = call.decode($req.deserialize);
					return {
						items: server.$name(request, signal),
						encodeItem: (item, output) => $resp.serialize(item as $(ty(resp)), output),
						errorEncoders: $(&g.error_encoders),
					};
				}
			}
		})
		.collect();

	let notify_cases: Vec<js::Tokens> = methods
		.iter()
		.filter(|g| matches!(g.kind, MethodKind::Notification { .. }))
		.map(|g| {
			let name = &g.name;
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

	let tokens: js::Tokens = quote! {
		export const INTERFACE_NAME = $(quoted(s.full_name.as_str()));
		export const INTERFACE_ID = $(format!("{:#010x}", s.id()));

		$error_section

		export const method = {
			$(for c in constants join ($['\r']) => $c)
		} as const;

		export interface Server {
			$(for s in signatures join ($['\r']) => $s)
		}

		export interface Pipeline {
			$(for s in pipeline_sigs join ($['\r']) => $s)
		}

		function createDynServer(server: Server): $dyn_cap_server {
			return {
				interfaceId: INTERFACE_ID,
				interfaceName: INTERFACE_NAME,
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
				dispatchStream(id: number, call: $dyn_call, signal: AbortSignal) {
					switch (id) {
						$(for c in stream_cases join ($['\r']) => $c)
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

fn signature(g: &Gen, is_interface: bool) -> js::Tokens {
	let name = &g.name;
	let request = ty(&g.request);
	match g.kind {
		MethodKind::Request { stream: false, .. } => {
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
		MethodKind::Request { stream: true, .. } => {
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
				vec![quote!(AsyncIterable<$response>)],
				";",
				0,
			)
		}
		MethodKind::Notification { .. } => {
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
	output_stream: &js::Import,
	stream_options: &js::Import,
	cap_promise: &js::Import,
) -> js::Tokens {
	let name = &g.name;
	let request = &g.request;
	let mut params = if g.empty {
		vec![]
	} else {
		vec![quote!(request: $(ty(request)))]
	};
	match g.kind {
		MethodKind::Request { stream: false, .. } => {
			params.push(quote!(signal?: AbortSignal));
			let ret = if !g.pipeline.is_none() {
				let pty = ts_pipeline_type(&g.pipeline, here, self_type, located);
				quote!($cap_promise<$(response_ty(g))> & $pty)
			} else {
				quote!(Promise<$(response_ty(g))>)
			};
			method_signature(quote!($name), params, vec![ret], ";", 0)
		}
		MethodKind::Request { stream: true, .. } => {
			let resp = g.response.as_ref().expect("stream request has item type");
			params.push(quote!(options?: $stream_options));
			method_signature(
				quote!($name),
				params,
				vec![quote!($output_stream<$(ty(resp))>)],
				";",
				0,
			)
		}
		MethodKind::Notification { .. } => {
			method_signature(quote!($name), params, vec![quote!(void)], ";", 0)
		}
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
				Some(r) if !g.pipeline.is_none() => {
					let collect = ts_resolve_caps_fn(&g.pipeline, "response", "collect");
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

#[allow(clippy::too_many_arguments)]
fn client_call(
	g: &Gen,
	is_interface: bool,
	here: &[String],
	self_type: Option<TypeId>,
	located: &Located,
	output_stream: &js::Import,
	stream_options: &js::Import,
	cap_promise: &js::Import,
) -> js::Tokens {
	let name = &g.name;
	let request = &g.request;
	let (mut params, value) = if g.empty {
		(vec![], quote!({}))
	} else {
		(vec![quote!(request: $(ty(request)))], quote!(request))
	};
	let encode = Arg::Arrow(quote!((output)), quote!($request.serialize($(&value), output)));
	match g.kind {
		MethodKind::Request { stream: false, .. } => {
			let decode = match &g.response {
				Some(r) => quote!($r.deserialize),
				None => quote!(() => undefined),
			};
			params.push(quote!(signal?: AbortSignal));
			if !g.pipeline.is_none() {
				let pty = ts_pipeline_type(&g.pipeline, here, self_type, located);
				let sig = method_signature(
					quote!($name),
					params,
					vec![quote!($cap_promise<$(response_ty(g))> & $pty)],
					"",
					2,
				);
				let resolve_caps = ts_resolve_caps_fn(&g.pipeline, "__resp", "__resolve");
				let req_call = if is_interface {
					quote!(this.handle.requestPipelined(
						method.$name,
						(output) => $request.serialize($value, output),
						$decode,
						$(&g.error_decoders),
						$resolve_caps,
						signal,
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
				let attach = match &g.pipeline {
					PipelineShape::Direct { cap_type } => {
						if self_type == Some(*cap_type) {
							quote!(return __attachPipeline(__call, __call.__capAt([]));)
						} else {
							let m = located.module(here, *cap_type);
							quote!(return $m.__attachPipeline(__call, __call.__capAt([]));)
						}
					}
					PipelineShape::Struct { .. } => {
						let obj = ts_pipeline_struct_value(
							&g.pipeline,
							here,
							self_type,
							located,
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
				call(
					2,
					7,
					quote!(this.handle.request),
					vec![
						Arg::Plain(quote!(method.$name)),
						encode,
						Arg::Plain(decode),
						Arg::Plain(g.error_decoders.clone()),
						Arg::Plain(quote!(signal)),
					],
					1,
				)
			} else {
				call(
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
				)
			};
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
			let send = if is_interface {
				call(
					2,
					7,
					quote!(this.handle.requestStream),
					vec![
						Arg::Plain(quote!(method.$name)),
						Arg::Plain(quote!(this.streamWindow)),
						encode,
						Arg::Plain(quote!($resp.deserialize)),
						Arg::Plain(g.error_decoders.clone()),
						Arg::Plain(quote!(options)),
					],
					1,
				)
			} else {
				call(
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
				)
			};
			quote! {
				$sig {
					return $send;
				}
			}
		}
		MethodKind::Notification { .. } => {
			let sig = method_signature(quote!($name), params, vec![quote!(void)], "", 2);
			let send = if is_interface {
				call(
					2,
					0,
					quote!(this.handle.notify),
					vec![Arg::Plain(quote!(method.$name)), encode],
					1,
				)
			} else {
				call(
					2,
					0,
					quote!(this.remote.notify),
					vec![
						Arg::Plain(quote!(SERVICE_ID)),
						Arg::Plain(quote!(method.$name)),
						encode,
					],
					1,
				)
			};
			quote! {
				$sig {
					$send;
				}
			}
		}
	}
}
