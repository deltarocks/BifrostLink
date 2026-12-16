use anyhow::{Context as _, Result, anyhow, bail, ensure};
use genco::lang::{Rust, rust};
use genco::prelude::*;
use pds2_core::ast::Ident;
use pds2_core::definition::{DefinitionUse, ExtraModule};
use pds2_core::generator::layout::{self, Layout as _};
use pds2_core::generator::naming::{Case, Scope};
use pds2_core::generator::rust::{DefinitionRustCtx, RustNames};
use pds2_core::mir::TypeKind;
use pds2_specializer_protodef::container;

use crate::error::ResolvedError;

use super::{
	Method, MethodKind, PipelineShape, ResolvedMethod, ResolvedService, ServiceData,
	analyze_pipeline, collect_all_services, resolve_plan,
};

const SERVICE_RESERVED: &[&str] = &["register_endpoints", "new", "clone", "with_stream_window"];
const INTERFACE_RESERVED: &[&str] = &[
	"new",
	"from_arc",
	"as_local",
	"clone",
	"with_stream_window",
	"serialize",
	"deserialize",
	"size_of",
];

struct Param {
	name: String,
	ty: rust::Tokens,
	boxed: bool,
}

struct Response {
	ty: rust::Tokens,
	serialize: rust::Tokens,
	deserialize: rust::Tokens,
	pipeline: PipelineShape,
}

struct Gen {
	name: String,
	constant: String,
	kind: MethodKind,
	request: rust::Tokens,
	serialize: rust::Tokens,
	deserialize: rust::Tokens,
	params: Vec<Param>,
	response: Option<Response>,
	error_ty: Option<rust::Tokens>,
	pipeline_ty: Option<rust::Tokens>,
	pipeline_mod: Option<rust::Tokens>,
}

pub fn generate(
	uses: &[&DefinitionUse],
	ctx: &DefinitionRustCtx,
	is_interface: bool,
) -> Result<Vec<ExtraModule>> {
	if uses.is_empty() {
		return Ok(vec![]);
	}
	let all_services = collect_all_services(ctx.all_definitions())?;
	let plan = resolve_plan(&all_services, ctx.all_definitions(), ctx.types())?;
	let mut out = Vec::new();

	// Emit protocol-level Error enum ONCE:
	// - Always when generating services (is_interface == false)
	// - When generating interfaces ONLY if there are no services at all.
	let has_services = all_services.iter().any(|s| !s.is_interface);
	if !is_interface || !has_services {
		let proto_names = ctx.names_in(&plan.protocol_ns)?;
		out.push(ExtraModule {
			namespace: plan.protocol_ns.clone(),
			tokens: error_enum_tokens(&plan.protocol_errors, &proto_names, &[]),
			file: None,
		});
	}

	for (s, rs) in all_services.iter().zip(&plan.services) {
		if s.is_interface != is_interface {
			continue;
		}
		if s.is_interface {
			let iface_ns: Vec<Ident> = s
				.namespace
				.iter()
				.cloned()
				.chain([s.name.clone()])
				.collect();
			let tokens = interface(s, rs, &iface_ns, &plan.protocol_ns, &plan.protocol_errors, ctx)
				.with_context(|| format!("interface {}", s.full_name))?;
			out.push(ExtraModule {
				namespace: iface_ns,
				tokens,
				file: None,
			});
		} else {
			let service_ns: Vec<Ident> = s
				.namespace
				.iter()
				.cloned()
				.chain([s.name.clone()])
				.collect();
			let (svc_tokens, method_extras) =
				service(s, rs, &service_ns, &plan.protocol_ns, &plan.protocol_errors, ctx)
					.with_context(|| format!("service {}", s.full_name))?;
			out.push(ExtraModule {
				namespace: service_ns,
				tokens: svc_tokens,
				file: None,
			});
			out.extend(method_extras);
		}
	}
	Ok(out)
}

fn error_enum_tokens(
	errors: &[ResolvedError],
	names: &RustNames,
	parents: &[(rust::Tokens, &[ResolvedError])],
) -> rust::Tokens {
	let variant_defs: Vec<rust::Tokens> = errors
		.iter()
		.map(|e| {
			let var = e.variant.as_str();
			let ty = names.ty(e.type_id);
			quote!($var($ty),)
		})
		.collect();

	let display_arms: Vec<rust::Tokens> = errors
		.iter()
		.map(|e| {
			let var = e.variant.as_str();
			quote!(Self::$var(__e) => ::core::fmt::Display::fmt(__e, f),)
		})
		.collect();

	let source_arms: Vec<rust::Tokens> = errors
		.iter()
		.map(|e| {
			let var = e.variant.as_str();
			quote!(Self::$var(__e) => ::core::error::Error::source(__e),)
		})
		.collect();

	let from_variants: Vec<rust::Tokens> = errors
		.iter()
		.map(|e| {
			let var = e.variant.as_str();
			let ty = names.ty(e.type_id);
			quote! {
				impl ::core::convert::From<$(&ty)> for Error {
					fn from(__e: $ty) -> Self {
						Self::$var(__e)
					}
				}
			}
		})
		.collect();

	let from_parents: Vec<rust::Tokens> = parents
		.iter()
		.map(|(parent_ty, parent_errors)| {
			let arms: Vec<rust::Tokens> = parent_errors
				.iter()
				.map(|e| {
					let var = e.variant.as_str();
					quote!($parent_ty::$var(__e) => Self::$var(__e),)
				})
				.collect();
			quote! {
				impl ::core::convert::From<$parent_ty> for Error {
					fn from(__e: $parent_ty) -> Self {
						match __e {
							$(for a in arms join ($['\r']) => $a)
							$parent_ty::Rpc(__e) => Self::Rpc(__e),
						}
					}
				}
			}
		})
		.collect();

	let into_wire_arms: Vec<rust::Tokens> = errors
		.iter()
		.map(|e| {
			let var = e.variant.as_str();
			let ty = names.ty(e.type_id);
			let ser = names.serialize(e.type_id);
			quote! {
				Self::$var(__e) => ::bifrostlink::__private::HandlerError::thrown(
					$(&ty)::ERROR_ID,
					$ty::ERROR_NAME,
					&__e,
					|__v, __output| $ser(__v, __output),
				),
			}
		})
		.collect();

	let from_thrown_body = if errors.is_empty() {
		quote! {
			Self::Rpc(::bifrostlink::RpcError::UnknownError {
				id,
				name,
				message,
				body,
			})
		}
	} else {
		let arms: Vec<rust::Tokens> = errors
			.iter()
			.map(|e| {
				let var = e.variant.as_str();
				let ty = names.ty(e.type_id);
				let de = names.deserialize(e.type_id);
				quote! {
					$ty::ERROR_ID => match ::bifrostlink::__private::decode_error(body.as_ref(), |__input| $de(__input)) {
						::core::result::Result::Ok(__e) => Self::$var(__e),
						::core::result::Result::Err(()) => {
							Self::Rpc(::bifrostlink::RpcError::MalformedError { id, name, message })
						}
					},
				}
			})
			.collect();
		quote! {
			match id {
				$(for a in arms join ($['\r']) => $a)
				_ => Self::Rpc(::bifrostlink::RpcError::UnknownError {
					id,
					name,
					message,
					body,
				}),
			}
		}
	};

	let mut blocks = vec![
		quote! {
			#[derive(Debug)]
			pub enum Error {
				$(for v in variant_defs join ($['\r']) => $v)
				Rpc(::bifrostlink::RpcError),
			}
		},
		quote! {
			impl ::core::fmt::Display for Error {
				fn fmt(&self, f: &mut ::core::fmt::Formatter<'_>) -> ::core::fmt::Result {
					match self {
						$(for a in display_arms join ($['\r']) => $a)
						Self::Rpc(__e) => ::core::fmt::Display::fmt(__e, f),
					}
				}
			}
		},
		quote! {
			impl ::core::error::Error for Error {
				fn source(&self) -> ::core::option::Option<&(dyn ::core::error::Error + 'static)> {
					match self {
						$(for a in source_arms join ($['\r']) => $a)
						Self::Rpc(__e) => ::core::error::Error::source(__e),
					}
				}
			}
		},
	];
	blocks.extend(from_variants);
	blocks.push(quote! {
		impl ::core::convert::From<::bifrostlink::RpcError> for Error {
			fn from(__e: ::bifrostlink::RpcError) -> Self {
				Self::Rpc(__e)
			}
		}
	});
	blocks.extend(from_parents);
	blocks.push(quote! {
		impl Error {
			#[doc(hidden)]
			pub fn __into_wire(self) -> ::bifrostlink::__private::HandlerError {
				match self {
					$(for a in into_wire_arms join ($['\r']) => $a)
					Self::Rpc(__e) => ::bifrostlink::__private::HandlerError::Rpc(__e),
				}
			}

			#[doc(hidden)]
			pub fn __from_thrown(
				id: u32,
				name: ::std::string::String,
				message: ::std::string::String,
				body: ::bifrostlink::__private::Bytes,
			) -> Self {
				$from_thrown_body
			}
		}
	});
	layout::paragraphs(blocks)
}

fn pipeline_struct_defs(
	shape: &PipelineShape,
	struct_name: &str,
	names: &RustNames,
	out: &mut Vec<rust::Tokens>,
) {
	let PipelineShape::Struct {
		struct_type,
		fields,
	} = shape
	else {
		return;
	};
	let mut field_decls = Vec::new();
	for f in fields {
		let rust_field = names.field(*struct_type, f.name.as_str());
		match &f.shape {
			PipelineShape::Direct { cap_type } => {
				let ty = names.ty(*cap_type);
				field_decls.push(quote!(pub $rust_field: $ty,));
			}
			PipelineShape::Struct { .. } => {
				let sub_name = format!("{struct_name}_{}", rust_field.trim_start_matches("r#"));
				pipeline_struct_defs(&f.shape, &sub_name, names, out);
				field_decls.push(quote!(pub $rust_field: $sub_name,));
			}
			PipelineShape::None => {}
		}
	}
	out.push(quote! {
		#[derive(Clone, Debug)]
		pub struct $struct_name {
			$(for d in field_decls join ($['\r']) => $d)
		}
	});
}

fn pipeline_build_expr(
	shape: &PipelineShape,
	mod_prefix: &rust::Tokens,
	struct_name: &str,
	path: &mut Vec<u32>,
	names: &RustNames,
) -> rust::Tokens {
	match shape {
		PipelineShape::None => quote!(()),
		PipelineShape::Direct { cap_type } => {
			let ty = names.ty(*cap_type);
			let elems: Vec<rust::Tokens> = path.iter().map(|i| quote!($(i.to_string())u32)).collect();
			quote! {
				$ty::__from_handle(__ctx.cap_at(&[$(for e in elems join (, ) => $e)]))
			}
		}
		PipelineShape::Struct {
			struct_type,
			fields,
		} => {
			let mut inits = Vec::new();
			for f in fields {
				let rust_field = names.field(*struct_type, f.name.as_str());
				path.push(f.index);
				let sub_name = format!("{struct_name}_{}", rust_field.trim_start_matches("r#"));
				let val = pipeline_build_expr(&f.shape, mod_prefix, &sub_name, path, names);
				path.pop();
				inits.push(quote!($rust_field: $val,));
			}
			quote! {
				$mod_prefix::$struct_name {
					$(for i in inits join ($['\r']) => $i)
				}
			}
		}
	}
}

fn pipeline_collect_leaves(
	shape: &PipelineShape,
	expr: rust::Tokens,
	path: &mut Vec<u32>,
	names: &RustNames,
	out: &mut Vec<(Vec<u32>, rust::Tokens)>,
) {
	match shape {
		PipelineShape::None => {}
		PipelineShape::Direct { .. } => {
			out.push((path.clone(), expr));
		}
		PipelineShape::Struct {
			struct_type,
			fields,
		} => {
			for f in fields {
				let rust_field = names.field(*struct_type, f.name.as_str());
				path.push(f.index);
				pipeline_collect_leaves(
					&f.shape,
					quote!($(&expr).$rust_field),
					path,
					names,
					out,
				);
				path.pop();
			}
		}
	}
}

fn method(
	m: &Method,
	name: String,
	is_interface: bool,
	service_ns: &[Ident],
	names: &RustNames,
	ctx: &DefinitionRustCtx,
) -> Result<Gen> {
	let types = ctx.types();
	let request = ctx.type_id(&m.request)?;
	let def = &types[request];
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
	let params = fields
		.iter()
		.filter(|f| f.load_from.is_none())
		.map(|f| {
			let field = names.field(request, f.name.as_str());
			if !is_interface {
				ensure!(
					field != "from",
					"{}: a request field can't be named `from`",
					m.name
				);
			}
			if is_stream {
				ensure!(
					field != "sink",
					"{}: a streaming request field can't be named `sink`",
					m.name
				);
			}
			Ok(Param {
				name: field,
				ty: names.ty(f.ty.target),
				boxed: names.boxed(request, f.name),
			})
		})
		.collect::<Result<Vec<_>>>()?;
	let response = m
		.response
		.as_ref()
		.map(|path| -> Result<Response> {
			let id = ctx.type_id(path)?;
			ensure!(
				types[id].params.is_empty(),
				"response of {} can't take arguments",
				m.name
			);
			let pipeline = if is_stream {
				PipelineShape::None
			} else {
				analyze_pipeline(types, id)
			};
			Ok(Response {
				ty: names.ty(id),
				serialize: names.serialize(id),
				deserialize: names.deserialize(id),
				pipeline,
			})
		})
		.transpose()?;
	let error_ty = match m.kind {
		MethodKind::Request { .. } => {
			if is_interface {
				Some(quote!(self::$(&name)::Error))
			} else {
				let method_ns: Vec<Ident> = service_ns
					.iter()
					.cloned()
					.chain([m.name.clone()])
					.collect();
				Some(ctx.item_in(service_ns, &method_ns, "Error")?)
			}
		}
		MethodKind::Notification { .. } => None,
	};
	let (pipeline_ty, pipeline_mod) = match response.as_ref().map(|r| &r.pipeline) {
		Some(PipelineShape::Direct { cap_type }) => (Some(names.ty(*cap_type)), None),
		Some(PipelineShape::Struct { .. }) => {
			if is_interface {
				(
					Some(quote!(self::$(&name)::Pipeline)),
					Some(quote!(self::$(&name))),
				)
			} else {
				let method_ns: Vec<Ident> = service_ns
					.iter()
					.cloned()
					.chain([m.name.clone()])
					.collect();
				let pipe_ty = ctx.item_in(service_ns, &method_ns, "Pipeline")?;
				// Extract the module prefix by trimming `::Pipeline`.
				let mod_path = ctx.item_in(service_ns, service_ns, &name)?;
				// Actually compute exact module path from `item_in` if method name differs from snake_case:
				let pipe_str = Rust::text(&pipe_ty);
				let mod_prefix = pipe_str
					.strip_suffix("::Pipeline")
					.map(|s| quote!($s))
					.unwrap_or(mod_path);
				(Some(pipe_ty), Some(mod_prefix))
			}
		}
		_ => (None, None),
	};
	Ok(Gen {
		constant: name.trim_start_matches("r#").to_uppercase(),
		name,
		kind: m.kind,
		request: names.ty(request),
		serialize: names.serialize(request),
		deserialize: names.deserialize(request),
		params,
		response,
		error_ty,
		pipeline_ty,
		pipeline_mod,
	})
}

fn service(
	s: &ServiceData,
	rs: &ResolvedService,
	service_ns: &[Ident],
	protocol_ns: &[Ident],
	protocol_errors: &[ResolvedError],
	ctx: &DefinitionRustCtx,
) -> Result<(rust::Tokens, Vec<ExtraModule>)> {
	let names = ctx.names_in(service_ns)?;
	let scope = Scope::new(
		Case::Snake,
		s.methods.iter().map(|m| m.name.as_str()),
		SERVICE_RESERVED,
	)
	.context("naming methods")?;
	let methods = s
		.methods
		.iter()
		.map(|m| {
			method(m, scope.get(m.name.as_str()), false, service_ns, &names, ctx)
				.with_context(|| format!("method {}", m.name))
		})
		.collect::<Result<Vec<_>>>()?;

	// Service-level Error enum or type alias to protocol::Error.
	let proto_error_ty = ctx.item_in(service_ns, protocol_ns, "Error")?;
	let service_error = if rs.own_enum {
		error_enum_tokens(&rs.errors, &names, &[(proto_error_ty, protocol_errors)])
	} else {
		quote!(pub type Error = $proto_error_ty;)
	};

	// Per-method Error enum/alias and Pipeline struct inside each request's module.
	let mut method_extras = Vec::new();
	for ((m, rm), g) in s.methods.iter().zip(&rs.methods).zip(&methods) {
		if !matches!(m.kind, MethodKind::Request { .. }) {
			continue;
		}
		let method_ns: Vec<Ident> = service_ns
			.iter()
			.cloned()
			.chain([m.name.clone()])
			.collect();
		let mut parts = vec![method_error_tokens(
			rm,
			rs,
			&method_ns,
			protocol_ns,
			protocol_errors,
			ctx,
		)?];
		if let Some(resp) = &g.response
			&& matches!(resp.pipeline, PipelineShape::Struct { .. })
		{
			let m_names = ctx.names_in(&method_ns)?;
			pipeline_struct_defs(&resp.pipeline, "Pipeline", &m_names, &mut parts);
		}
		method_extras.push(ExtraModule {
			namespace: method_ns,
			tokens: layout::paragraphs(parts),
			file: None,
		});
	}

	let constants = s
		.methods
		.iter()
		.zip(&methods)
		.map(|(m, g)| quote!(pub const $(&g.constant): u32 = $(m.id.to_string());));
	let signatures = methods.iter().map(|g| signature(g, false));
	let registrations = methods.iter().map(|g| registration(g, &names));
	let calls = methods.iter().map(|g| service_call(g, &names));

	let tokens = quote! {
		pub const SERVICE_NAME: &str = $(quoted(s.full_name.as_str()));
		pub const SERVICE_ID: u32 = $(format!("{:#010x}", s.id()));

		$service_error

		pub mod method {
			$(for c in constants join ($['\r']) => $c)
		}

		pub trait Server<C: ::bifrostlink::Config>: Send + Sync + 'static {
			$(for s in signatures join ($['\r']) => $s)

			fn register_endpoints(self, rpc: &::bifrostlink::Rpc<C>)
			where
				Self: Sized,
			{
				let __this = ::std::sync::Arc::new(self);
				rpc.__register_service(SERVICE_ID, SERVICE_NAME);
				$(for r in registrations join ($['\r']) => $r)
			}
		}

		pub struct Client<C: ::bifrostlink::Config> {
			remote: ::bifrostlink::Remote<C>,
		}

		impl<C: ::bifrostlink::Config> ::core::clone::Clone for Client<C> {
			fn clone(&self) -> Self {
				Self {
					remote: self.remote.clone(),
				}
			}
		}

		impl<C: ::bifrostlink::Config> ::core::convert::From<::bifrostlink::Remote<C>> for Client<C> {
			fn from(remote: ::bifrostlink::Remote<C>) -> Self {
				Self { remote }
			}
		}

		impl<C: ::bifrostlink::Config> Client<C> {
			pub fn new(remote: ::bifrostlink::Remote<C>) -> Self {
				Self { remote }
			}

			pub fn with_stream_window(self, window: u32) -> Self {
				Self {
					remote: self.remote.with_stream_window(window),
				}
			}

			$(for c in calls join ($['\n']) => $c)
		}
	};
	Ok((tokens, method_extras))
}

fn interface(
	s: &ServiceData,
	rs: &ResolvedService,
	iface_ns: &[Ident],
	protocol_ns: &[Ident],
	protocol_errors: &[ResolvedError],
	ctx: &DefinitionRustCtx,
) -> Result<rust::Tokens> {
	let names = ctx.names_in(iface_ns)?;
	let rpc_ns: Vec<Ident> = s
		.namespace
		.iter()
		.cloned()
		.chain([s.rpc_ns_ident.clone()])
		.collect();
	let scope = Scope::new(
		Case::Snake,
		s.methods.iter().map(|m| m.name.as_str()),
		INTERFACE_RESERVED,
	)
	.context("naming interface methods")?;
	let methods = s
		.methods
		.iter()
		.map(|m| {
			method(m, scope.get(m.name.as_str()), true, iface_ns, &names, ctx)
				.with_context(|| format!("method {}", m.name))
		})
		.collect::<Result<Vec<_>>>()?;

	// Interface-level Error enum or type alias to protocol::Error.
	let proto_error_ty = ctx.item_in(iface_ns, protocol_ns, "Error")?;
	let iface_error = if rs.own_enum {
		error_enum_tokens(&rs.errors, &names, &[(proto_error_ty, protocol_errors)])
	} else {
		quote!(pub type Error = $proto_error_ty;)
	};

	// Per-method modules emitted inline inside `counter.rs` (`pub mod inc { ... }`).
	let mut method_mods = Vec::new();
	for ((m, rm), g) in s.methods.iter().zip(&rs.methods).zip(&methods) {
		let rpc_method_ns: Vec<Ident> = rpc_ns.iter().cloned().chain([m.name.clone()]).collect();
		let mut parts = Vec::new();
		if matches!(m.kind, MethodKind::Request { .. }) {
			parts.push(method_error_tokens(
				rm,
				rs,
				&rpc_method_ns,
				protocol_ns,
				protocol_errors,
				ctx,
			)?);
		}
		if let Some(resp) = &g.response {
			let resp_ty = ctx.item_in(iface_ns, &rpc_method_ns, "Response")?;
			parts.push(quote!(pub type Response = super::$resp_ty;));
			if matches!(resp.pipeline, PipelineShape::Struct { .. }) {
				let m_names = ctx.names_in(&rpc_method_ns)?;
				pipeline_struct_defs(&resp.pipeline, "Pipeline", &m_names, &mut parts);
			}
		}
		if !parts.is_empty() {
			method_mods.push(quote! {
				pub mod $(&g.name) {
					$(layout::paragraphs(parts))
				}
			});
		}
	}

	let constants = s
		.methods
		.iter()
		.zip(&methods)
		.map(|(m, g)| quote!(pub const $(&g.constant): u32 = $(m.id.to_string());));
	let signatures = methods.iter().map(|g| signature(g, true));
	let calls = methods.iter().map(|g| interface_call(g, &names));

	let flag_arms: Vec<rust::Tokens> = methods
		.iter()
		.map(|g| {
			let constant = &g.constant;
			let val = match g.kind {
				MethodKind::Request {
					cancel,
					stream: false,
				} => quote!(::bifrostlink::__private::CapMethodFlags::Request { cancel: $(cancel.to_string()) }),
				MethodKind::Request { stream: true, .. } => {
					quote!(::bifrostlink::__private::CapMethodFlags::Stream)
				}
				MethodKind::Notification { blocking } => quote!(::bifrostlink::__private::CapMethodFlags::Notification { blocking: $(blocking.to_string()) }),
			};
			quote!(method::$constant => ::core::option::Option::Some($val),)
		})
		.collect();

	let req_arms: Vec<rust::Tokens> = methods
		.iter()
		.filter(|g| matches!(g.kind, MethodKind::Request { stream: false, .. }))
		.map(|g| interface_dispatch_request_arm(g, &names))
		.collect();

	let stream_arms: Vec<rust::Tokens> = methods
		.iter()
		.filter(|g| matches!(g.kind, MethodKind::Request { stream: true, .. }))
		.map(interface_dispatch_stream_arm)
		.collect();

	let notify_arms: Vec<rust::Tokens> = methods
		.iter()
		.filter(|g| matches!(g.kind, MethodKind::Notification { .. }))
		.map(interface_dispatch_notify_arm)
		.collect();

	Ok(quote! {
		pub const INTERFACE_NAME: &str = $(quoted(s.full_name.as_str()));
		pub const INTERFACE_ID: u32 = $(format!("{:#010x}", s.id()));

		$iface_error

		pub mod method {
			$(for c in constants join ($['\r']) => $c)
		}

		$(for mm in method_mods join ($['\n']) => $mm)

		pub trait Server: Send + Sync + 'static {
			$(for s in signatures join ($['\r']) => $s)
		}

		struct __Server<S>(::std::sync::Arc<S>);

		impl<S: Server> ::bifrostlink::__private::DynCapServer for __Server<S> {
			fn interface_id(&self) -> u32 {
				INTERFACE_ID
			}

			fn interface_name(&self) -> &'static str {
				INTERFACE_NAME
			}

			fn method_flags(&self, method: u32) -> ::core::option::Option<::bifrostlink::__private::CapMethodFlags> {
				match method {
					$(for a in flag_arms join ($['\r']) => $a)
					_ => ::core::option::Option::None,
				}
			}

			fn dispatch_request(
				&self,
				method: u32,
				__call: ::bifrostlink::__private::DynCall,
			) -> ::bifrostlink::__private::BoxFuture<
				'static,
				::core::result::Result<
					::bifrostlink::__private::Encoded,
					::bifrostlink::__private::HandlerError,
				>,
			> {
				let __this = self.0.clone();
				match method {
					$(for a in req_arms join ($['\r']) => $a)
					_ => ::std::boxed::Box::pin(async {
						::core::result::Result::Err(::bifrostlink::__private::HandlerError::Rpc(
							::bifrostlink::RpcError::UnknownMethod,
						))
					}),
				}
			}

			fn dispatch_stream(
				&self,
				method: u32,
				__call: ::bifrostlink::__private::DynCall,
				__sink: ::bifrostlink::__private::DynRawSink,
			) -> ::bifrostlink::__private::BoxFuture<
				'static,
				::core::result::Result<(), ::bifrostlink::__private::HandlerError>,
			> {
				let __this = self.0.clone();
				match method {
					$(for a in stream_arms join ($['\r']) => $a)
					_ => ::std::boxed::Box::pin(async {
						::core::result::Result::Err(::bifrostlink::__private::HandlerError::Rpc(
							::bifrostlink::RpcError::UnknownMethod,
						))
					}),
				}
			}

			fn dispatch_notification(
				&self,
				method: u32,
				__call: ::bifrostlink::__private::DynCall,
			) -> ::bifrostlink::__private::BoxFuture<'static, ()> {
				let __this = self.0.clone();
				match method {
					$(for a in notify_arms join ($['\r']) => $a)
					_ => ::std::boxed::Box::pin(async {}),
				}
			}
		}

		#[derive(Clone, Debug)]
		pub struct Client {
			handle: ::bifrostlink::CapHandle,
			stream_window: u32,
		}

		impl Client {
			pub fn new<S: Server>(server: S) -> Self {
				Self::from_arc(::std::sync::Arc::new(server))
			}

			pub fn from_arc<S: Server>(server: ::std::sync::Arc<S>) -> Self {
				let concrete: ::std::sync::Arc<dyn ::core::any::Any + Send + Sync> = server.clone();
				let dyn_server: ::std::sync::Arc<dyn ::bifrostlink::__private::DynCapServer> =
					::std::sync::Arc::new(__Server(server));
				Self {
					handle: ::bifrostlink::CapHandle::__local(dyn_server, concrete),
					stream_window: ::bifrostlink::DEFAULT_STREAM_WINDOW,
				}
			}

			pub fn as_local<S: ::core::any::Any + Send + Sync + 'static>(
				&self,
			) -> ::core::option::Option<::std::sync::Arc<S>> {
				self.handle.as_local::<S>()
			}

			pub fn with_stream_window(mut self, window: u32) -> Self {
				self.stream_window = window.max(1);
				self
			}

			#[doc(hidden)]
			pub fn __from_handle(handle: ::bifrostlink::CapHandle) -> Self {
				Self {
					handle,
					stream_window: ::bifrostlink::DEFAULT_STREAM_WINDOW,
				}
			}

			#[doc(hidden)]
			pub fn __handle(&self) -> &::bifrostlink::CapHandle {
				&self.handle
			}

			$(for c in calls join ($['\n']) => $c)
		}
	})
}

fn method_error_tokens(
	rm: &ResolvedMethod,
	rs: &ResolvedService,
	method_ns: &[Ident],
	protocol_ns: &[Ident],
	protocol_errors: &[ResolvedError],
	ctx: &DefinitionRustCtx,
) -> Result<rust::Tokens> {
	if !rm.own_enum {
		return Ok(quote!(pub type Error = super::Error;));
	}
	let m_names = ctx.names_in(method_ns)?;
	let mut parents: Vec<(rust::Tokens, &[ResolvedError])> = vec![(quote!(super::Error), &rs.errors)];
	if rs.own_enum {
		let proto_ty = ctx.item_in(method_ns, protocol_ns, "Error")?;
		parents.push((proto_ty, protocol_errors));
	}
	Ok(error_enum_tokens(&rm.errors, &m_names, &parents))
}

fn params(g: &Gen, receiver: Vec<rust::Tokens>) -> Vec<rust::Tokens> {
	receiver
		.into_iter()
		.chain(g.params.iter().map(|p| quote!($(&p.name): $(&p.ty))))
		.collect()
}

fn response_ty(g: &Gen) -> rust::Tokens {
	match &g.response {
		Some(r) => r.ty.clone(),
		None => quote!(()),
	}
}

fn fits(indent: usize, width: usize) -> bool {
	indent * layout::TAB + width <= Rust::MAX_WIDTH
}

fn closure(params: &rust::Tokens, body: rust::Tokens, block: bool) -> rust::Tokens {
	if block {
		quote!(|$params| $(layout::block(vec![body])))
	} else {
		quote!(|$params| $body)
	}
}

fn closure_arg(params: &rust::Tokens, body: rust::Tokens, indent: usize) -> rust::Tokens {
	let flat = closure(params, body.clone(), false);
	if layout::width(&flat).is_some_and(|w| fits(indent, w + 1)) {
		flat
	} else {
		closure(params, body, true)
	}
}

fn closure_call(
	callee: rust::Tokens,
	init: Vec<rust::Tokens>,
	params: rust::Tokens,
	body: rust::Tokens,
	indent: usize,
) -> rust::Tokens {
	let mut all = init.clone();
	all.push(closure(&params, body.clone(), false));
	if layout::flat_width(&all, 2).is_some_and(|w| w <= Rust::CALL_WIDTH) {
		return layout::call(callee, all);
	}
	let open = layout::width(&quote!(|$(&params)| $("{"))).unwrap_or(Rust::MAX_WIDTH);
	let head = layout::flat_width(&init, 2).map(|w| if init.is_empty() { w } else { w + 2 });
	let mut all = init;
	if head.is_some_and(|h| h + open <= Rust::CALL_WIDTH) {
		all.push(closure(&params, body, true));
	} else {
		all.push(closure_arg(&params, body, indent + 1));
	}
	layout::call(callee, all)
}

fn signature(g: &Gen, is_interface: bool) -> rust::Tokens {
	let (output, extra_param) = match g.kind {
		MethodKind::Request { stream: false, .. } => {
			let err = g.error_ty.as_ref().expect("request has error_ty");
			(quote!(::core::result::Result<$(response_ty(g)), $err>), None)
		}
		MethodKind::Request { stream: true, .. } => {
			let err = g.error_ty.as_ref().expect("request has error_ty");
			(
				quote!(::core::result::Result<(), $err>),
				Some(quote!(sink: ::bifrostlink::ResponseSink<$(response_ty(g))>)),
			)
		}
		MethodKind::Notification { .. } => (quote!(()), None),
	};
	let head = quote!(fn $(&g.name));
	let receiver = if is_interface {
		vec![quote!(&self)]
	} else {
		vec![quote!(&self), quote!(from: C::Address)]
	};
	let mut params = params(g, receiver);
	if let Some(sink) = extra_param {
		params.push(sink);
	}
	let future = quote!(impl ::core::future::Future<Output = $(&output)> + Send);
	let tail = quote!($[' ']-> $(&future););
	let inline = match (
		layout::width(&head),
		layout::flat_width(&params, 2),
		layout::width(&tail),
	) {
		(Some(h), Some(p), Some(t)) => fits(1, h + p + t + 2),
		_ => false,
	};
	let tail = if inline || layout::width(&tail).is_some_and(|t| fits(1, t + 1)) {
		tail
	} else {
		let mut broken = quote!($[' ']-> impl ::core::future::Future<);
		broken.indent();
		broken.append(quote!(Output = $output,));
		broken.unindent();
		broken.append(quote!(> + Send;));
		broken
	};
	layout::signature(head, params, tail, 1)
}

fn server_encode_response(r: &Response, names: &RustNames) -> rust::Tokens {
	if r.pipeline.is_none() {
		closure_call(
			quote!(__call.encode),
			vec![],
			quote!(__output),
			quote!($(&r.serialize)(&__response, __output)),
			6,
		)
	} else {
		let mut leaves = Vec::new();
		pipeline_collect_leaves(&r.pipeline, quote!(__response), &mut Vec::new(), names, &mut leaves);
		let pushes: Vec<rust::Tokens> = leaves
			.into_iter()
			.map(|(path, expr)| {
				let elems: Vec<rust::Tokens> =
					path.iter().map(|i| quote!($(i.to_string())u32)).collect();
				quote!(__caps.push((::std::vec![$(for e in elems join (, ) => $e)], $expr.__handle().clone()));)
			})
			.collect();
		quote! {
			__call.encode_promise(
				|__output| $(&r.serialize)(&__response, __output),
				|__caps| {
					$(for p in pushes join ($['\r']) => $p)
				},
			)
		}
	}
}

fn registration(g: &Gen, names: &RustNames) -> rust::Tokens {
	let locals: Vec<String> = (0..g.params.len()).map(|i| format!("__{i}")).collect();
	let fields: Vec<rust::Tokens> = g
		.params
		.iter()
		.zip(&locals)
		.map(|(p, l)| layout::field(&p.name, quote!($l)))
		.collect();
	let pattern = |wrap: bool, init: &rust::Tokens| {
		let record = layout::record(g.request.clone(), fields.clone());
		let record = if wrap {
			quote!(::core::result::Result::Ok($record))
		} else {
			record
		};
		let line = quote!(let $(&record) = $init);
		if layout::width(&line).is_some_and(|w| fits(6, w + 2)) {
			return record;
		}
		let record = layout::record_within(g.request.clone(), fields.clone(), 0);
		if wrap {
			quote!(::core::result::Result::Ok($record))
		} else {
			record
		}
	};
	let constant = &g.constant;
	let deserialize = &g.deserialize;
	let decode = quote!(__call.decode($deserialize));
	let register = match g.kind {
		MethodKind::Request {
			cancel,
			stream: false,
		} => {
			let args = std::iter::once(quote!(__from))
				.chain(
					g.params
						.iter()
						.zip(&locals)
						.map(|(p, l)| quote!($(if p.boxed => *)$l)),
				)
				.collect();
			let invoke = layout::call(quote!(__this.$(&g.name)), args);
			let err = g.error_ty.as_ref().expect("request has error_ty");
			let map_err = quote!(.map_err($err::__into_wire));
			let body = match &g.response {
				Some(r) => {
					let encode = server_encode_response(r, names);
					quote! {
						let $(pattern(false, &decode)) = $decode?;
						let __response = $invoke.await$map_err?;
						$encode
					}
				}
				None => quote! {
					let $(pattern(false, &decode)) = $decode?;
					$invoke.await$map_err?;
					__call.encode(|_| ::core::result::Result::Ok(()))
				},
			};
			let handler = quote! {
				move |__from: C::Address, __call: ::bifrostlink::__private::Call<C>| {
					let __this = __this.clone();
					async move {
						$body
					}
				}
			};
			layout::call(
				quote!(rpc.__register_request),
				vec![
					quote!(SERVICE_ID),
					quote!(method::$constant),
					quote!($(cancel.to_string())),
					handler,
				],
			)
		}
		MethodKind::Request { stream: true, .. } => {
			let args = std::iter::once(quote!(__from))
				.chain(
					g.params
						.iter()
						.zip(&locals)
						.map(|(p, l)| quote!($(if p.boxed => *)$l)),
				)
				.chain(std::iter::once(quote!(__sink)))
				.collect();
			let invoke = layout::call(quote!(__this.$(&g.name)), args);
			let err = g.error_ty.as_ref().expect("request has error_ty");
			let resp = g.response.as_ref().expect("stream request has item type");
			let handler = quote! {
				move |__from: C::Address, __call: ::bifrostlink::__private::Call<C>, __sink: ::bifrostlink::__private::RawSink<C>| {
					let __this = __this.clone();
					async move {
						let $(pattern(false, &decode)) = $decode?;
						let __sink = ::bifrostlink::__private::into_response_sink(__sink, |__v, __output| $(&resp.serialize)(__v, __output));
						$invoke.await.map_err($err::__into_wire)
					}
				}
			};
			layout::call(
				quote!(rpc.__register_stream),
				vec![quote!(SERVICE_ID), quote!(method::$constant), handler],
			)
		}
		MethodKind::Notification { blocking } => {
			let args = std::iter::once(quote!(__from))
				.chain(
					g.params
						.iter()
						.zip(&locals)
						.map(|(p, l)| quote!($(if p.boxed => *)$l)),
				)
				.collect();
			let invoke = layout::call(quote!(__this.$(&g.name)), args);
			let pattern = pattern(true, &decode);
			let head = quote!(let $(&pattern) = $(&decode) else $("{"));
			let mut bind = if layout::width(&head).is_some_and(|w| fits(6, w)) {
				quote!(let $pattern = $decode else)
			} else {
				quote!(let $pattern = $decode$['\r']else)
			};
			bind.space();
			bind.append(layout::block(vec![quote!(return;)]));
			bind.append(";");
			let handler = quote! {
				move |__from: C::Address, __call: ::bifrostlink::__private::Call<C>| {
					let __this = __this.clone();
					async move {
						$bind
						$invoke.await
					}
				}
			};
			layout::call(
				quote!(rpc.__register_notification),
				vec![
					quote!(SERVICE_ID),
					quote!(method::$constant),
					quote!($(blocking.to_string())),
					handler,
				],
			)
		}
	};
	quote! {
		{
			let __this = __this.clone();
			$register;
		}
	}
}

fn interface_dispatch_request_arm(g: &Gen, names: &RustNames) -> rust::Tokens {
	let locals: Vec<String> = (0..g.params.len()).map(|i| format!("__{i}")).collect();
	let fields: Vec<rust::Tokens> = g
		.params
		.iter()
		.zip(&locals)
		.map(|(p, l)| layout::field(&p.name, quote!($l)))
		.collect();
	let record = layout::record(g.request.clone(), fields);
	let args: Vec<rust::Tokens> = g
		.params
		.iter()
		.zip(&locals)
		.map(|(p, l)| quote!($(if p.boxed => *)$l))
		.collect();
	let invoke = layout::call(quote!(__this.$(&g.name)), args);
	let err = g.error_ty.as_ref().expect("request has error_ty");
	let constant = &g.constant;
	let deserialize = &g.deserialize;
	let body = match &g.response {
		Some(r) => {
			let encode = server_encode_response(r, names);
			quote! {
				let $record = __call.decode($deserialize)?;
				let __response = $invoke.await.map_err($err::__into_wire)?;
				$encode
			}
		}
		None => quote! {
			let $record = __call.decode($deserialize)?;
			$invoke.await.map_err($err::__into_wire)?;
			__call.encode(|_| ::core::result::Result::Ok(()))
		},
	};
	quote! {
		method::$constant => ::std::boxed::Box::pin(async move {
			$body
		}),
	}
}

fn interface_dispatch_stream_arm(g: &Gen) -> rust::Tokens {
	let locals: Vec<String> = (0..g.params.len()).map(|i| format!("__{i}")).collect();
	let fields: Vec<rust::Tokens> = g
		.params
		.iter()
		.zip(&locals)
		.map(|(p, l)| layout::field(&p.name, quote!($l)))
		.collect();
	let record = layout::record(g.request.clone(), fields);
	let args: Vec<rust::Tokens> = g
		.params
		.iter()
		.zip(&locals)
		.map(|(p, l)| quote!($(if p.boxed => *)$l))
		.chain(std::iter::once(quote!(__sink)))
		.collect();
	let invoke = layout::call(quote!(__this.$(&g.name)), args);
	let err = g.error_ty.as_ref().expect("request has error_ty");
	let resp = g.response.as_ref().expect("stream request has item type");
	let constant = &g.constant;
	let deserialize = &g.deserialize;
	quote! {
		method::$constant => ::std::boxed::Box::pin(async move {
			let $record = __call.decode($deserialize)?;
			let __sink = ::bifrostlink::__private::into_dyn_response_sink(
				__sink,
				|__v, __output| $(&resp.serialize)(__v, __output),
			);
			$invoke.await.map_err($err::__into_wire)
		}),
	}
}

fn interface_dispatch_notify_arm(g: &Gen) -> rust::Tokens {
	let locals: Vec<String> = (0..g.params.len()).map(|i| format!("__{i}")).collect();
	let fields: Vec<rust::Tokens> = g
		.params
		.iter()
		.zip(&locals)
		.map(|(p, l)| layout::field(&p.name, quote!($l)))
		.collect();
	let record = layout::record(g.request.clone(), fields);
	let args: Vec<rust::Tokens> = g
		.params
		.iter()
		.zip(&locals)
		.map(|(p, l)| quote!($(if p.boxed => *)$l))
		.collect();
	let invoke = layout::call(quote!(__this.$(&g.name)), args);
	let constant = &g.constant;
	let deserialize = &g.deserialize;
	quote! {
		method::$constant => ::std::boxed::Box::pin(async move {
			let ::core::result::Result::Ok($record) = __call.decode($deserialize) else {
				return;
			};
			$invoke.await
		}),
	}
}

fn pipeline_resolve_body(shape: &PipelineShape, names: &RustNames) -> rust::Tokens {
	let mut leaves = Vec::new();
	pipeline_collect_leaves(shape, quote!(__resp), &mut Vec::new(), names, &mut leaves);
	let stmts: Vec<rust::Tokens> = leaves
		.into_iter()
		.map(|(path, expr)| {
			let elems: Vec<rust::Tokens> =
				path.iter().map(|i| quote!($(i.to_string())u32)).collect();
			quote!(__anchor.resolve_path(&[$(for e in elems join (, ) => $e)], $expr.__handle().clone());)
		})
		.collect();
	quote! {
		|__resp, __anchor| {
			$(for s in stmts join ($['\r']) => $s)
		}
	}
}

fn request_build_stmt(g: &Gen) -> rust::Tokens {
	let build = g
		.params
		.iter()
		.map(|p| {
			let value = if p.boxed {
				quote!(::std::boxed::Box::new($(&p.name)))
			} else {
				quote!($(&p.name))
			};
			layout::field(&p.name, value)
		})
		.collect();
	quote!(let __request = $(layout::record(g.request.clone(), build));)
}

fn service_call(g: &Gen, names: &RustNames) -> rust::Tokens {
	let request = request_build_stmt(g);
	let constant = &g.constant;
	let serialize = &g.serialize;
	let name = &g.name;
	let encode = quote!($serialize(&__request, __output));
	let params = params(g, vec![quote!(&self)]);
	match g.kind {
		MethodKind::Request { stream: false, .. } => {
			let err = g.error_ty.as_ref().expect("request has error_ty");
			if let (Some(resp), Some(pipe_ty)) = (&g.response, &g.pipeline_ty) {
				let mod_prefix = g
					.pipeline_mod
					.clone()
					.unwrap_or_else(|| quote!(self::$(&g.name)));
				let build_pipe = pipeline_build_expr(
					&resp.pipeline,
					&mod_prefix,
					"Pipeline",
					&mut Vec::new(),
					names,
				);
				let resolve_pipe = pipeline_resolve_body(&resp.pipeline, names);
				let sig = layout::signature(
					quote!(pub fn $name),
					params,
					quote!($[' ']-> ::bifrostlink::Promised<$(&resp.ty), $err, $pipe_ty>),
					1,
				);
				return quote! {
					$sig {
						$request
						self.remote.__request_pipelined(
							SERVICE_ID,
							method::$constant,
							|__output| $encode,
							|__input| $(&resp.deserialize)(__input),
							$err::__from_thrown,
							|__ctx| $build_pipe,
							$resolve_pipe,
						)
					}
				};
			}
			let decode = match &g.response {
				Some(r) => closure_arg(&quote!(__input), quote!($(&r.deserialize)(__input)), 4),
				None => quote!(|_| ::core::result::Result::Ok(())),
			};
			let send = layout::call(
				quote!(.__request),
				vec![
					quote!(SERVICE_ID),
					quote!(method::$constant),
					closure_arg(&quote!(__output), encode, 4),
					decode,
					quote!($err::__from_thrown),
				],
			);
			let sig = layout::signature(
				quote!(pub async fn $name),
				params,
				quote!($[' ']-> ::core::result::Result<$(response_ty(g)), $err>),
				1,
			);
			quote! {
				$sig {
					$request
					$(layout::chain(quote!(self.remote), vec![send, quote!(.await)], quote!()))
				}
			}
		}
		MethodKind::Request { stream: true, .. } => {
			let err = g.error_ty.as_ref().expect("request has error_ty");
			let resp = g.response.as_ref().expect("stream request has item type");
			let send = layout::call(
				quote!(.__request_stream),
				vec![
					quote!(SERVICE_ID),
					quote!(method::$constant),
					closure_arg(&quote!(__output), encode, 4),
					closure_arg(&quote!(__input), quote!($(&resp.deserialize)(__input)), 4),
					quote!($err::__from_thrown),
				],
			);
			let sig = layout::signature(
				quote!(pub fn $name),
				params,
				quote!($[' ']-> ::bifrostlink::OutputStream<$(&resp.ty), $err>),
				1,
			);
			quote! {
				$sig {
					$request
					$(layout::chain(quote!(self.remote), vec![send], quote!()))
				}
			}
		}
		MethodKind::Notification { .. } => {
			let send = closure_call(
				quote!(.__notify),
				vec![quote!(SERVICE_ID), quote!(method::$constant)],
				quote!(__output),
				encode,
				3,
			);
			let sig = layout::signature(
				quote!(pub fn $name),
				params,
				quote!($[' ']-> ::core::result::Result<(), ::bifrostlink::RpcError>),
				1,
			);
			quote! {
				$sig {
					$request
					$(layout::chain(quote!(self.remote), vec![send], quote!()))
				}
			}
		}
	}
}

fn interface_call(g: &Gen, names: &RustNames) -> rust::Tokens {
	let request = request_build_stmt(g);
	let constant = &g.constant;
	let serialize = &g.serialize;
	let name = &g.name;
	let encode = quote!($serialize(&__request, __output));
	let params = params(g, vec![quote!(&self)]);
	match g.kind {
		MethodKind::Request { stream: false, .. } => {
			let err = g.error_ty.as_ref().expect("request has error_ty");
			if let (Some(resp), Some(pipe_ty)) = (&g.response, &g.pipeline_ty) {
				let mod_prefix = g
					.pipeline_mod
					.clone()
					.unwrap_or_else(|| quote!(self::$(&g.name)));
				let build_pipe = pipeline_build_expr(
					&resp.pipeline,
					&mod_prefix,
					"Pipeline",
					&mut Vec::new(),
					names,
				);
				let resolve_pipe = pipeline_resolve_body(&resp.pipeline, names);
				let sig = layout::signature(
					quote!(pub fn $name),
					params,
					quote!($[' ']-> ::bifrostlink::Promised<$(&resp.ty), $err, $pipe_ty>),
					1,
				);
				return quote! {
					$sig {
						$request
						self.handle.__request_pipelined(
							method::$constant,
							|__output| $encode,
							|__input| $(&resp.deserialize)(__input),
							$err::__from_thrown,
							|__ctx| $build_pipe,
							$resolve_pipe,
						)
					}
				};
			}
			let decode = match &g.response {
				Some(r) => quote!(|__input| $(&r.deserialize)(__input)),
				None => quote!(::bifrostlink::__private::decode_unit),
			};
			let sig = layout::signature(
				quote!(pub fn $name),
				params,
				quote!($[' ']-> ::bifrostlink::Promised<$(response_ty(g)), $err>),
				1,
			);
			quote! {
				$sig {
					$request
					self.handle.__request(
						method::$constant,
						|__output| $encode,
						$decode,
						$err::__from_thrown,
					)
				}
			}
		}
		MethodKind::Request { stream: true, .. } => {
			let err = g.error_ty.as_ref().expect("request has error_ty");
			let resp = g.response.as_ref().expect("stream request has item type");
			let sig = layout::signature(
				quote!(pub fn $name),
				params,
				quote!($[' ']-> ::bifrostlink::OutputStream<$(&resp.ty), $err>),
				1,
			);
			quote! {
				$sig {
					$request
					self.handle.__request_stream(
						method::$constant,
						self.stream_window,
						|__output| $encode,
						|__input| $(&resp.deserialize)(__input),
						$err::__from_thrown,
					)
				}
			}
		}
		MethodKind::Notification { .. } => {
			let sig = layout::signature(
				quote!(pub fn $name),
				params,
				quote!($[' ']-> ::core::result::Result<(), ::bifrostlink::RpcError>),
				1,
			);
			quote! {
				$sig {
					$request
					self.handle.__notify(method::$constant, |__output| $encode)
				}
			}
		}
	}
}
