use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use anyhow::{Context as _, Result, anyhow, bail, ensure};
use genco::prelude::*;
use pds2_core::ast::Path;
use pds2_core::definition::DefinitionUse;
use pds2_core::generator::GeneratorOutput;
use pds2_core::generator::layout::{self, Layout as _};
use pds2_core::generator::naming::{self, Modules};
use pds2_core::hir::TypeId;
use pds2_core::lang::{JavaScript, js};
use pds2_core::mir::{TypeKind, TypeMap};
use pds2_specializer_protodef::container;

use super::{Method, MethodKind, ServiceData};

const CLIENT_RESERVED: &[&str] = &["constructor", "remote"];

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
	fn module(&self, here: &[String], id: TypeId) -> js::Import {
		let path = self.modules.path(id);
		let (dir, file) = path.split_at(path.len() - 1);
		let here: Vec<&str> = here.iter().map(String::as_str).collect();
		let dir: Vec<&str> = dir.iter().map(|m| m.stem.as_str()).collect();
		let (up, rest) = naming::relative(&here, &dir);
		let prefix = if up == 0 {
			"./".to_owned()
		} else {
			"../".repeat(up)
		};
		let target = rest
			.into_iter()
			.chain([file[0].stem.as_str()])
			.collect::<Vec<_>>()
			.join("/");
		let alias = std::iter::once("pds")
			.chain(path.iter().map(|m| m.ident.as_str()))
			.collect::<Vec<_>>()
			.join("$");
		js::import(format!("{prefix}{target}.ts"), alias).into_wildcard()
	}
}

struct Gen {
	name: String,
	kind: MethodKind,
	id: u64,
	request: js::Import,
	empty: bool,
	response: Option<js::Import>,
}

pub fn generate(
	uses: &[&DefinitionUse],
	types: &TypeMap,
	output: &mut GeneratorOutput,
) -> Result<()> {
	let services = uses
		.iter()
		.map(|u| u.data::<ServiceData>())
		.collect::<Result<Vec<_>>>()?;
	let mut ids: BTreeMap<u32, &str> = BTreeMap::new();
	for s in &services {
		if let Some(other) = ids.insert(s.id(), &s.full_name) {
			bail!(
				"services {other} and {} have the same id {:#010x}",
				s.full_name,
				s.id()
			);
		}
	}
	let located = Located::new(types)?;
	for s in services {
		service(s, &located, output).with_context(|| format!("service {}", s.full_name))?;
	}
	Ok(())
}

fn method(m: &Method, here: &[String], located: &Located) -> Result<Gen> {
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
	Ok(Gen {
		name: m.name.as_str().to_owned(),
		kind: m.kind,
		id: m.id,
		request: located.module(here, request),
		empty: fields.iter().all(|f| f.load_from.is_some()),
		response,
	})
}

fn service(s: &ServiceData, located: &Located, output: &mut GeneratorOutput) -> Result<()> {
	let first = s
		.methods
		.first()
		.ok_or_else(|| anyhow!("service {} has no methods", s.name))?;
	let first = located.dir(located.type_id(&first.request)?);
	let here = first[..first.len() - 1].to_vec();
	let mut seen = BTreeSet::new();
	let methods = s
		.methods
		.iter()
		.map(|m| {
			ensure!(
				seen.insert(m.name.as_str()),
				"method {} is defined twice",
				m.name
			);
			method(m, &here, located).with_context(|| format!("method {}", m.name))
		})
		.collect::<Result<Vec<_>>>()?;

	let up = "../".repeat(here.len() + 1);
	let runtime = |item: &str| js::import(format!("{up}pds.ts"), item).into_type();
	let rpc = &runtime("Rpc");
	let remote = &runtime("Remote");
	let call = &runtime("Call");

	let constants = methods
		.iter()
		.map(|g| quote!($(&g.name): $(format!("{}n", g.id)),));
	let signatures = methods.iter().map(signature);
	let registrations = methods.iter().map(|g| registration(g, call));
	let calls = methods.iter().map(client_call);

	let tokens: js::Tokens = quote! {
		export const SERVICE_NAME = $(quoted(s.full_name.as_str()));
		export const SERVICE_ID = $(format!("{:#010x}", s.id()));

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

			$(for c in calls join ($['\n']) => $c)
		}
	};
	let dir = here.join("/");
	let file = |name: &str| -> PathBuf {
		if dir.is_empty() {
			name.into()
		} else {
			format!("{dir}/{name}").into()
		}
	};
	let service_file = file("service.ts");
	ensure!(
		!output.contains_key(&service_file),
		"{} is already generated",
		service_file.display()
	);
	output.insert(
		service_file,
		pds2_core::generator::render(&tokens).context("formatting the service")?,
	);
	let index = output.entry(file("mod.ts")).or_default();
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
		MethodKind::Request { .. } => {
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
	let (register, flag, params) = match g.kind {
		MethodKind::Request { cancel } => (
			"registerRequest",
			cancel,
			quote!((from: A, call: $call_ty<A>, signal: AbortSignal)),
		),
		MethodKind::Notification { blocking } => (
			"registerNotification",
			blocking,
			quote!((from: A, call: $call_ty<A>)),
		),
	};
	let head = vec![
		quote!(SERVICE_ID),
		quote!(method.$name),
		quote!($(flag.to_string())),
	];
	let handler = quote!(async $params =>);
	let open = quote!(rpc.$register($(for h in &head join (, ) => $h), $(&handler) $("{")));
	let overflow = fits(TAB, &open, 0);
	let indent = if overflow { 2 } else { 3 };
	let decode = call(
		indent,
		16,
		quote!(call.decode),
		vec![Arg::Plain(quote!($request.deserialize))],
		1,
	);
	let body = match g.kind {
		MethodKind::Request { .. } => {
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
			vec![
				quote!(const request = $decode;),
				quote!(const response = await $invoke;),
				quote!(return $encode;),
			]
		}
		MethodKind::Notification { .. } => {
			let invoke = call(
				indent,
				6,
				quote!(server.$name),
				vec![Arg::Plain(quote!(from)), Arg::Plain(quote!(request))],
				1,
			);
			vec![quote!(const request = $decode;), quote!(await $invoke;)]
		}
	};
	let handler = quote!($handler $(layout::block(body)));
	if overflow {
		return quote!(rpc.$register($(for h in head join (, ) => $h), $handler););
	}
	let mut out = quote!(rpc.$register$("("));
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

fn client_call(g: &Gen) -> js::Tokens {
	let name = &g.name;
	let request = &g.request;
	let (mut params, value) = if g.empty {
		(vec![], quote!({}))
	} else {
		(vec![quote!(request: $(ty(request)))], quote!(request))
	};
	let encode = Arg::Arrow(quote!((output)), quote!($request.serialize($value, output)));
	match g.kind {
		MethodKind::Request { .. } => {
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
