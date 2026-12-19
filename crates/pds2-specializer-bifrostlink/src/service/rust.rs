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
	Method, MethodKind, OverflowSpec, PipelineShape, ResolvedMethod, ResolvedService, ResumeSpec,
	ServiceData, StreamKind, analyze_pipeline, collect_all_services, resolve_plan,
};

const SERVICE_RESERVED: &[&str] = &["register_endpoints", "new", "clone", "with_stream_window"];
const INTERFACE_RESERVED: &[&str] = &[
	"new",
	"from_arc",
	"controlled",
	"controlled_arc",
	"as_local",
	"clone",
	"with_stream_window",
	"resume_id",
	"resume",
	"register_resume",
	"serialize",
	"deserialize",
	"size_of",
];

struct Param {
	name: String,
	ty: rust::Tokens,
	boxed: bool,
}

struct TypeCodec {
	ty: rust::Tokens,
	serialize: rust::Tokens,
	deserialize: rust::Tokens,
}

struct GenStream {
	kind: StreamKind,
	window: Option<u32>,
	overflow: OverflowSpec,
	resume: ResumeSpec,
	key: Option<TypeCodec>,
	cursor: Option<TypeCodec>,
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
	stream: Option<GenStream>,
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
			tokens: error_enum_tokens(
				&plan.protocol_errors,
				&proto_names,
				&[],
				&ctx.item_in(&plan.protocol_ns, &[], "BytesError")?,
			),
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

fn ser_fn(serialize: rust::Tokens) -> rust::Tokens {
	quote!((|__v, __o| $serialize(__v, __o).map_err(::bifrostlink::pds::LinkError::codec)))
}

fn de_fn(deserialize: rust::Tokens) -> rust::Tokens {
	quote!((|__i| $deserialize(__i).map_err(::bifrostlink::pds::LinkError::codec)))
}

fn error_enum_tokens(
	errors: &[ResolvedError],
	names: &RustNames,
	parents: &[(rust::Tokens, &[ResolvedError])],
	codec: &rust::Tokens,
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
							$parent_ty::Codec(__e) => Self::Codec(__e),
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
			let ser = ser_fn(names.serialize(e.type_id));
			quote! {
				Self::$var(__e) => ::bifrostlink::pds::HandlerError::thrown(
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
				let de = de_fn(names.deserialize(e.type_id));
				quote! {
					$ty::ERROR_ID => match ::bifrostlink::pds::decode_error(body.as_ref(), |__input| $de(__input)) {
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
				Codec($codec),
				Rpc(::bifrostlink::RpcError),
			}
		},
		quote! {
			impl ::core::fmt::Display for Error {
				fn fmt(&self, f: &mut ::core::fmt::Formatter<'_>) -> ::core::fmt::Result {
					match self {
						$(for a in display_arms join ($['\r']) => $a)
						Self::Codec(__e) => ::core::fmt::Display::fmt(__e, f),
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
						Self::Codec(__e) => ::core::option::Option::Some(__e),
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
				match ::bifrostlink::pds::codec_error::<$codec>(__e) {
					::core::result::Result::Ok(__e) => Self::Codec(__e),
					::core::result::Result::Err(__e) => Self::Rpc(__e),
				}
			}
		}

		impl ::core::convert::From<$codec> for Error {
			fn from(__e: $codec) -> Self {
				Self::Codec(__e)
			}
		}
	});
	blocks.extend(from_parents);
	blocks.push(quote! {
		impl Error {
			#[doc(hidden)]
			pub fn __into_wire(self) -> ::bifrostlink::pds::HandlerError {
				match self {
					$(for a in into_wire_arms join ($['\r']) => $a)
					Self::Codec(__e) => ::bifrostlink::pds::HandlerError::Rpc(::bifrostlink::RpcError::Encode(
						::bifrostlink::pds::LinkError::codec(__e),
					)),
					Self::Rpc(__e) => ::bifrostlink::pds::HandlerError::Rpc(__e),
				}
			}

			#[doc(hidden)]
			pub fn __from_thrown(
				id: u32,
				name: ::std::string::String,
				message: ::std::string::String,
				body: ::bifrostlink::pds::Bytes,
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
			PipelineShape::DirectStream { item_type } => {
				let ty = names.ty(*item_type);
				field_decls.push(quote!(pub $rust_field: ::bifrostlink::Stream<$ty>,));
			}
			PipelineShape::Struct { .. } => {
				let sub_name = format!("{struct_name}_{}", rust_field.trim_start_matches("r#"));
				pipeline_struct_defs(&f.shape, &sub_name, names, out);
				field_decls.push(quote!(pub $rust_field: $sub_name,));
			}
			PipelineShape::None => {}
		}
	}
	let derive = if shape.contains_stream() {
		quote!(#[derive(Debug)])
	} else {
		quote!(#[derive(Clone, Debug)])
	};
	out.push(quote! {
		$derive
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
		PipelineShape::DirectStream { item_type } => {
			let de = de_fn(names.deserialize(*item_type));
			let elems: Vec<rust::Tokens> = path.iter().map(|i| quote!($(i.to_string())u32)).collect();
			quote! {
				::bifrostlink::Stream::__from_promised_handle(
					__ctx.cap_at(&[$(for e in elems join (, ) => $e)]),
					|__input| $de(__input),
				)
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
		PipelineShape::Direct { .. } | PipelineShape::DirectStream { .. } => {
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
	let stream_meta = match &m.kind {
		MethodKind::Request { stream, .. } => stream.as_ref(),
		MethodKind::Notification { .. } => None,
	};
	let is_stream = stream_meta.is_some();
	let has_cursor = stream_meta
		.is_some_and(|sm| matches!(sm.resume, ResumeSpec::Cursor(_)));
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
			if has_cursor {
				ensure!(
					field != "after",
					"{}: a cursor-resumable request field can't be named `after`",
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
	let gen_stream = match stream_meta {
		Some(sm) => {
			let key = match &sm.kind {
				StreamKind::Collection { key } => {
					let id = ctx.type_id(key)?;
					ensure!(
						types[id].params.is_empty(),
						"collection Key of {} can't take arguments",
						m.name
					);
					Some(TypeCodec {
						ty: names.ty(id),
						serialize: ser_fn(names.serialize(id)),
						deserialize: de_fn(names.deserialize(id)),
					})
				}
				_ => None,
			};
			let cursor = match &sm.resume {
				ResumeSpec::Cursor(cursor) => {
					let id = ctx.type_id(cursor)?;
					ensure!(
						types[id].params.is_empty(),
						"resume cursor of {} can't take arguments",
						m.name
					);
					Some(TypeCodec {
						ty: names.ty(id),
						serialize: ser_fn(names.serialize(id)),
						deserialize: de_fn(names.deserialize(id)),
					})
				}
				_ => None,
			};
			Some(GenStream {
				kind: sm.kind.clone(),
				window: sm.window,
				overflow: sm.overflow.clone(),
				resume: sm.resume.clone(),
				key,
				cursor,
			})
		}
		None => None,
	};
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
				serialize: ser_fn(names.serialize(id)),
				deserialize: de_fn(names.deserialize(id)),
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
		Some(PipelineShape::DirectStream { item_type }) => (
			Some(quote!(::bifrostlink::Stream<$(names.ty(*item_type))>)),
			None,
		),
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
				let mod_path = ctx.item_in(service_ns, service_ns, &name)?;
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
		kind: m.kind.clone(),
		stream: gen_stream,
		request: names.ty(request),
		serialize: ser_fn(names.serialize(request)),
		deserialize: de_fn(names.deserialize(request)),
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
	let codec_error = ctx.item_in(service_ns, &[], "BytesError")?;
	let service_error = if rs.own_enum {
		error_enum_tokens(
			&rs.errors,
			&names,
			&[(proto_error_ty, protocol_errors)],
			&codec_error,
		)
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
	let codec_error = ctx.item_in(iface_ns, &[], "BytesError")?;
	let iface_error = if rs.own_enum {
		error_enum_tokens(
			&rs.errors,
			&names,
			&[(proto_error_ty, protocol_errors)],
			&codec_error,
		)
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
				MethodKind::Request { cancel, bulk, .. } => {
					quote!(::bifrostlink::pds::CapMethodFlags::Request { cancel: $(cancel.to_string()), bulk: $(bulk.to_string()) })
				}
				MethodKind::Notification { blocking, bulk } => {
					quote!(::bifrostlink::pds::CapMethodFlags::Notification { blocking: $(blocking.to_string()), bulk: $(bulk.to_string()) })
				}
			};
			quote!(method::$constant => ::core::option::Option::Some($val),)
		})
		.collect();

	let req_arms: Vec<rust::Tokens> = methods
		.iter()
		.filter(|g| matches!(g.kind, MethodKind::Request { .. }))
		.map(|g| interface_dispatch_request_arm(g, &names))
		.collect();

	let notify_arms: Vec<rust::Tokens> = methods
		.iter()
		.filter(|g| matches!(g.kind, MethodKind::Notification { .. }))
		.map(interface_dispatch_notify_arm)
		.collect();

	let server_resume_method = if s.resumable {
		quote! {
			fn resume_id(&self) -> ::core::option::Option<::std::vec::Vec<u8>> {
				::core::option::Option::None
			}
		}
	} else {
		quote!()
	};

	let dyn_resume_methods = if s.resumable {
		quote! {
			fn is_resumable(&self) -> bool {
				true
			}

			fn resume_id(&self) -> ::core::option::Option<::std::vec::Vec<u8>> {
				self.0.resume_id()
			}
		}
	} else {
		quote!()
	};

	let client_resume_methods = if s.resumable {
		quote! {
			pub fn resume_id(&self) -> ::core::option::Option<::bifrostlink::pds::Bytes> {
				self.handle.resume_id()
			}

			pub async fn resume<C: ::bifrostlink::Config>(
				remote: &::bifrostlink::Remote<C>,
				resume_id: impl ::core::convert::Into<::bifrostlink::pds::Bytes>,
			) -> ::core::result::Result<Self, Error> {
				let handle = remote
					.__resume_cap(INTERFACE_ID, resume_id.into(), Error::__from_thrown)
					.await?;
				::core::result::Result::Ok(Self::__from_handle(handle))
			}

			pub fn register_resume<C, F, Fut>(rpc: &::bifrostlink::Rpc<C>, handler: F)
			where
				C: ::bifrostlink::Config,
				F: Fn(C::Address, ::bifrostlink::pds::Bytes) -> Fut + Send + Sync + 'static,
				Fut: ::core::future::Future<Output = ::core::result::Result<Self, Error>> + Send + 'static,
			{
				rpc.__register_resume_cap(INTERFACE_ID, move |__from, __resume_id| {
					let __fut = handler(__from, __resume_id);
					::std::boxed::Box::pin(async move {
						match __fut.await {
							::core::result::Result::Ok(__client) => {
								::core::result::Result::Ok(__client.__handle().clone())
							}
							::core::result::Result::Err(__e) => {
								::core::result::Result::Err(__e.__into_wire())
							}
						}
					})
				});
			}
		}
	} else {
		quote!()
	};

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

			fn on_release(&self) {}

			$server_resume_method
		}

		struct __Server<S>(::std::sync::Arc<S>);

		impl<S: Server> ::bifrostlink::pds::DynCapServer for __Server<S> {
			fn interface_id(&self) -> u32 {
				INTERFACE_ID
			}

			fn interface_name(&self) -> &'static str {
				INTERFACE_NAME
			}

			fn on_release(&self) {
				self.0.on_release();
			}

			$dyn_resume_methods

			fn method_flags(&self, method: u32) -> ::core::option::Option<::bifrostlink::pds::CapMethodFlags> {
				match method {
					$(for a in flag_arms join ($['\r']) => $a)
					_ => ::core::option::Option::None,
				}
			}

			fn dispatch_request(
				&self,
				method: u32,
				__call: ::bifrostlink::pds::DynCall,
			) -> ::bifrostlink::pds::BoxFuture<
				'static,
				::core::result::Result<
					::bifrostlink::pds::Encoded,
					::bifrostlink::pds::HandlerError,
				>,
			> {
				let __this = self.0.clone();
				match method {
					$(for a in req_arms join ($['\r']) => $a)
					_ => ::std::boxed::Box::pin(async {
						::core::result::Result::Err(::bifrostlink::pds::HandlerError::Rpc(
							::bifrostlink::RpcError::UnknownMethod,
						))
					}),
				}
			}

			fn dispatch_notification(
				&self,
				method: u32,
				__call: ::bifrostlink::pds::DynCall,
			) -> ::bifrostlink::pds::BoxFuture<'static, ()> {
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
				let dyn_server: ::std::sync::Arc<dyn ::bifrostlink::pds::DynCapServer> =
					::std::sync::Arc::new(__Server(server));
				Self {
					handle: ::bifrostlink::CapHandle::__local(dyn_server, concrete),
					stream_window: ::bifrostlink::DEFAULT_STREAM_WINDOW,
				}
			}

			pub fn controlled<S: Server>(server: S) -> (Self, ::bifrostlink::CapControl<Error>) {
				Self::controlled_arc(::std::sync::Arc::new(server))
			}

			pub fn controlled_arc<S: Server>(
				server: ::std::sync::Arc<S>,
			) -> (Self, ::bifrostlink::CapControl<Error>) {
				let concrete: ::std::sync::Arc<dyn ::core::any::Any + Send + Sync> = server.clone();
				let dyn_server: ::std::sync::Arc<dyn ::bifrostlink::pds::DynCapServer> =
					::std::sync::Arc::new(__Server(server));
				let (handle, raw_ctrl) =
					::bifrostlink::CapHandle::__local_controlled(dyn_server, concrete);
				(
					Self {
						handle,
						stream_window: ::bifrostlink::DEFAULT_STREAM_WINDOW,
					},
					::bifrostlink::CapControl::__new(raw_ctrl, Error::__into_wire),
				)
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

			$client_resume_methods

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
	Ok(error_enum_tokens(
		&rm.errors,
		&m_names,
		&parents,
		&ctx.item_in(method_ns, &[], "BytesError")?,
	))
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

fn server_stream_item_ty(gs: &GenStream, resp: &Response) -> rust::Tokens {
	match &gs.kind {
		StreamKind::Collection { .. } => {
			let key = gs.key.as_ref().expect("collection has key");
			quote!(::bifrostlink::CollectionFrame<$(&key.ty), $(&resp.ty)>)
		}
		StreamKind::Iterator => match &gs.cursor {
			Some(cur) => quote!(($(&cur.ty), $(&resp.ty))),
			None => resp.ty.clone(),
		},
		StreamKind::Watch => resp.ty.clone(),
	}
}

fn server_stream_item_ser(gs: &GenStream, resp: &Response) -> rust::Tokens {
	match &gs.kind {
		StreamKind::Collection { .. } => {
			let key = gs.key.as_ref().expect("collection has key");
			quote! {
				|__v, __output| ::bifrostlink::pds::collection::serialize_frame(
					__v,
					__output,
					|__k, __output| $(&key.serialize)(__k, __output),
					|__val, __output| $(&resp.serialize)(__val, __output),
				)
			}
		}
		StreamKind::Iterator => match &gs.cursor {
			Some(cur) => quote! {
				|__v, __output| {
					$(&cur.serialize)(&__v.0, __output)?;
					$(&resp.serialize)(&__v.1, __output)
				}
			},
			None => quote!(|__v, __output| $(&resp.serialize)(__v, __output)),
		},
		StreamKind::Watch => quote!(|__v, __output| $(&resp.serialize)(__v, __output)),
	}
}

fn client_stream_item_de(gs: &GenStream, resp: &Response) -> rust::Tokens {
	match &gs.kind {
		StreamKind::Collection { .. } => {
			let key = gs.key.as_ref().expect("collection has key");
			quote! {
				|__input| ::bifrostlink::pds::collection::deserialize_frame(
					__input,
					|__input| $(&key.deserialize)(__input),
					|__input| $(&resp.deserialize)(__input),
				)
			}
		}
		StreamKind::Iterator => match &gs.cursor {
			Some(cur) => quote! {
				|__input| {
					let __c = $(&cur.deserialize)(__input)?;
					let __v = $(&resp.deserialize)(__input)?;
					::core::result::Result::Ok((__c, __v))
				}
			},
			None => quote!(|__input| $(&resp.deserialize)(__input)),
		},
		StreamKind::Watch => quote!(|__input| $(&resp.deserialize)(__input)),
	}
}

fn server_stream_encode(gs: &GenStream, resp: &Response, err: &rust::Tokens) -> rust::Tokens {
	let item_ser = server_stream_item_ser(gs, resp);
	let apply_overflow = match &gs.overflow {
		OverflowSpec::Block => {
			quote!(let __response = __response.__with_default_overflow(::bifrostlink::Overflow::Block);)
		}
		OverflowSpec::Conflate => {
			quote!(let __response = __response.__with_default_overflow(::bifrostlink::Overflow::Conflate);)
		}
		OverflowSpec::Lag(n) => {
			let max = match n.or(gs.window) {
				Some(v) => quote!($(v.to_string())usize),
				None => quote!(::bifrostlink::DEFAULT_STREAM_WINDOW as usize),
			};
			quote!(let __response = __response.__with_default_overflow(::bifrostlink::Overflow::Lag($max));)
		}
		OverflowSpec::Compact(n) => {
			let max = match n.or(gs.window) {
				Some(v) => quote!($(v.to_string())usize),
				None => quote!(::bifrostlink::DEFAULT_COMPACT_MAX),
			};
			if matches!(gs.kind, StreamKind::Collection { .. }) {
				quote!(let __response = __response.__with_collection_compact($max);)
			} else {
				quote!(let __response = __response.__with_default_overflow(::bifrostlink::Overflow::Compact($max));)
			}
		}
		OverflowSpec::Coalesce(n) => {
			let max = match n {
				Some(v) => quote!($(v.to_string())usize),
				None => quote!(::bifrostlink::DEFAULT_COALESCE_BYTES),
			};
			quote!(let __response = __response.__with_coalesce($max);)
		}
	};
	let apply_cursor = match &gs.cursor {
		Some(cur) => quote! {
			let __response = __response.__with_cursor_encoder(|__c, __output| $(&cur.serialize)(__c, __output));
		},
		None => quote!(),
	};
	quote! {
		$apply_overflow
		$apply_cursor
		let __stream_handle = __response.__into_server_handle($item_ser, $err::__into_wire);
		__call.encode_promise(
			|__output| ::bifrostlink::pds::cap::serialize(&__stream_handle, __output),
			|__caps| {
				__caps.push((::std::vec![], __stream_handle.clone()));
			},
		)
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
	let output = match &g.kind {
		MethodKind::Request { .. } => {
			let err = g.error_ty.as_ref().expect("request has error_ty");
			match &g.stream {
				Some(gs) => {
					let resp = g.response.as_ref().expect("stream request has item type");
					let item_ty = server_stream_item_ty(gs, resp);
					quote!(::core::result::Result<::bifrostlink::Stream<$item_ty, $err>, $err>)
				}
				None => quote!(::core::result::Result<$(response_ty(g)), $err>),
			}
		}
		MethodKind::Notification { .. } => quote!(()),
	};
	let head = quote!(fn $(&g.name));
	let mut receiver = if is_interface {
		vec![quote!(&self)]
	} else {
		vec![quote!(&self), quote!(from: C::Address)]
	};
	if let Some(cur) = g.stream.as_ref().and_then(|gs| gs.cursor.as_ref()) {
		receiver.push(quote!(after: ::core::option::Option<$(&cur.ty)>));
	}
	let params = params(g, receiver);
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
	let register = match &g.kind {
		MethodKind::Request { cancel, .. } => {
			let mut args = vec![quote!(__from)];
			if g.stream.as_ref().and_then(|gs| gs.cursor.as_ref()).is_some() {
				args.push(quote!(__after));
			}
			args.extend(
				g.params
					.iter()
					.zip(&locals)
					.map(|(p, l)| quote!($(if p.boxed => *)$l)),
			);
			let invoke = layout::call(quote!(__this.$(&g.name)), args);
			let err = g.error_ty.as_ref().expect("request has error_ty");
			let map_err = quote!(.map_err($err::__into_wire));
			let decode_stmt = match g.stream.as_ref().and_then(|gs| gs.cursor.as_ref()) {
				Some(cur) => {
					let record = layout::record(g.request.clone(), fields.clone());
					quote! {
						let (__after, $record) = __call.decode(|__input| {
							let __after = ::bifrostlink::pds::decode_opt_cursor(__input, |__input| $(&cur.deserialize)(__input))?;
							let __req = $deserialize(__input)?;
							::bifrostlink::pds::LinkResult::<_>::Ok((__after, __req))
						})?;
					}
				}
				None => quote!(let $(pattern(false, &decode)) = $decode?;),
			};
			let body = match (&g.stream, &g.response) {
				(Some(gs), Some(r)) => {
					let encode = server_stream_encode(gs, r, err);
					quote! {
						$decode_stmt
						let __response = $invoke.await$map_err?;
						$encode
					}
				}
				(None, Some(r)) => {
					let encode = server_encode_response(r, names);
					quote! {
						$decode_stmt
						let __response = $invoke.await$map_err?;
						$encode
					}
				}
				(_, None) => quote! {
					$decode_stmt
					$invoke.await$map_err?;
					__call.encode(|_| ::core::result::Result::Ok(()))
				},
			};
			let handler = quote! {
				move |__from: C::Address, __call: ::bifrostlink::pds::Call<C>| {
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
		MethodKind::Notification { blocking, .. } => {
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
				move |__from: C::Address, __call: ::bifrostlink::pds::Call<C>| {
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
	let mut args: Vec<rust::Tokens> = Vec::new();
	if g.stream.as_ref().and_then(|gs| gs.cursor.as_ref()).is_some() {
		args.push(quote!(__after));
	}
	args.extend(
		g.params
			.iter()
			.zip(&locals)
			.map(|(p, l)| quote!($(if p.boxed => *)$l)),
	);
	let invoke = layout::call(quote!(__this.$(&g.name)), args);
	let err = g.error_ty.as_ref().expect("request has error_ty");
	let constant = &g.constant;
	let deserialize = &g.deserialize;
	let decode_stmt = match g.stream.as_ref().and_then(|gs| gs.cursor.as_ref()) {
		Some(cur) => quote! {
			let (__after, $record) = __call.decode(|__input| {
				let __after = ::bifrostlink::pds::decode_opt_cursor(__input, |__input| $(&cur.deserialize)(__input))?;
				let __req = $deserialize(__input)?;
				::bifrostlink::pds::LinkResult::<_>::Ok((__after, __req))
			})?;
		},
		None => quote!(let $record = __call.decode($deserialize)?;),
	};
	let body = match (&g.stream, &g.response) {
		(Some(gs), Some(r)) => {
			let encode = server_stream_encode(gs, r, err);
			quote! {
				$decode_stmt
				let __response = $invoke.await.map_err($err::__into_wire)?;
				$encode
			}
		}
		(None, Some(r)) => {
			let encode = server_encode_response(r, names);
			quote! {
				$decode_stmt
				let __response = $invoke.await.map_err($err::__into_wire)?;
				$encode
			}
		}
		(_, None) => quote! {
			$decode_stmt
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

fn client_stream_call(g: &Gen, gs: &GenStream, is_interface: bool) -> rust::Tokens {
	let request = request_build_stmt(g);
	let constant = &g.constant;
	let serialize = &g.serialize;
	let name = &g.name;
	let encode = quote!($serialize(&__request, __output));
	let params = params(g, vec![quote!(&self)]);
	let err = g.error_ty.as_ref().expect("request has error_ty");
	let resp = g.response.as_ref().expect("stream request has item type");
	let item_de = client_stream_item_de(gs, resp);
	let default_window = match gs.window {
		Some(w) => quote!($(w.to_string())u32),
		None => {
			if is_interface {
				quote!(self.stream_window)
			} else {
				quote!(self.remote.stream_window())
			}
		}
	};

	let make_stream_expr = |target: rust::Tokens, win_expr: rust::Tokens, enc_body: rust::Tokens| {
		if is_interface {
			quote! {
				$target.__request_stream_cap(
					method::$constant,
					$win_expr,
					|__output| $enc_body,
					$item_de,
					$err::__from_thrown,
				)
			}
		} else {
			quote! {
				$target.__request_stream_cap(
					SERVICE_ID,
					method::$constant,
					$win_expr,
					|__output| $enc_body,
					$item_de,
					$err::__from_thrown,
				)
			}
		}
	};

	match (&gs.kind, &gs.resume) {
		(StreamKind::Iterator, ResumeSpec::None) => {
			let sig = layout::signature(
				quote!(pub fn $name),
				params,
				quote!($[' ']-> ::bifrostlink::Stream<$(&resp.ty), $err>),
				1,
			);
			let target = if is_interface {
				quote!(self.handle)
			} else {
				quote!(self.remote)
			};
			let call = make_stream_expr(target, default_window, encode);
			quote! {
				$sig {
					$request
					$call
				}
			}
		}
		(StreamKind::Iterator, ResumeSpec::Cursor(_)) => {
			let cur = gs.cursor.as_ref().expect("cursor resume has cursor");
			let sig = layout::signature(
				quote!(pub fn $name),
				params,
				quote!($[' ']-> ::bifrostlink::ResumableStream<$(&resp.ty), $(&cur.ty), $err>),
				1,
			);
			let (clone_stmt, waiter_stmt, target_var) = if is_interface {
				(
					quote!(let __target = self.handle.clone();),
					quote!(let __waiter = __target.__reconnect_waiter();),
					quote!(__target),
				)
			} else {
				(
					quote!(let __target = self.remote.clone();),
					quote!(let __waiter = __target.__reconnect_waiter();),
					quote!(__target),
				)
			};
			let enc_body = quote! {
				{
					::bifrostlink::pds::encode_opt_cursor(__after, __output, |__c, __o| $(&cur.serialize)(__c, __o))?;
					$encode
				}
			};
			let call = make_stream_expr(target_var, quote!(__win), enc_body);
			quote! {
				$sig {
					$request
					$clone_stmt
					$waiter_stmt
					::bifrostlink::ResumableStream::__new(
						__waiter,
						$default_window,
						move |__after, __win| $call,
						|__bytes| ::bifrostlink::pds::decode_cursor(__bytes, |__input| $(&cur.deserialize)(__input)),
						$err::__from_thrown,
					)
				}
			}
		}
		(StreamKind::Watch, ResumeSpec::None) => {
			let sig = layout::signature(
				quote!(pub fn $name),
				params,
				quote!($[' ']-> ::bifrostlink::WatchStream<$(&resp.ty), $err>),
				1,
			);
			let target = if is_interface {
				quote!(self.handle)
			} else {
				quote!(self.remote)
			};
			let call = make_stream_expr(target, default_window, encode);
			quote! {
				$sig {
					$request
					::bifrostlink::WatchStream::__from_stream($call)
				}
			}
		}
		(StreamKind::Watch, ResumeSpec::Stateless) => {
			let sig = layout::signature(
				quote!(pub fn $name),
				params,
				quote!($[' ']-> ::bifrostlink::WatchStream<$(&resp.ty), $err>),
				1,
			);
			let (clone_stmt, waiter_stmt, target_var) = if is_interface {
				(
					quote!(let __target = self.handle.clone();),
					quote!(let __waiter = __target.__reconnect_waiter();),
					quote!(__target),
				)
			} else {
				(
					quote!(let __target = self.remote.clone();),
					quote!(let __waiter = __target.__reconnect_waiter();),
					quote!(__target),
				)
			};
			let call = make_stream_expr(target_var, quote!(__win), encode);
			quote! {
				$sig {
					$request
					$clone_stmt
					$waiter_stmt
					::bifrostlink::WatchStream::__resumable(
						__waiter,
						$default_window,
						move |__win| $call,
						$err::__from_thrown,
					)
				}
			}
		}
		(StreamKind::Collection { .. }, ResumeSpec::None) => {
			let key = gs.key.as_ref().expect("collection has key");
			let sig = layout::signature(
				quote!(pub fn $name),
				params,
				quote!($[' ']-> ::bifrostlink::CollectionStream<$(&key.ty), $(&resp.ty), $err>),
				1,
			);
			let target = if is_interface {
				quote!(self.handle)
			} else {
				quote!(self.remote)
			};
			let call = make_stream_expr(target, default_window, encode);
			quote! {
				$sig {
					$request
					::bifrostlink::CollectionStream::__from_stream($call)
				}
			}
		}
		(StreamKind::Collection { .. }, ResumeSpec::Stateless) => {
			let key = gs.key.as_ref().expect("collection has key");
			let sig = layout::signature(
				quote!(pub fn $name),
				params,
				quote!($[' ']-> ::bifrostlink::CollectionStream<$(&key.ty), $(&resp.ty), $err>),
				1,
			);
			let (clone_stmt, waiter_stmt, target_var) = if is_interface {
				(
					quote!(let __target = self.handle.clone();),
					quote!(let __waiter = __target.__reconnect_waiter();),
					quote!(__target),
				)
			} else {
				(
					quote!(let __target = self.remote.clone();),
					quote!(let __waiter = __target.__reconnect_waiter();),
					quote!(__target),
				)
			};
			let call = make_stream_expr(target_var, quote!(__win), encode);
			quote! {
				$sig {
					$request
					$clone_stmt
					$waiter_stmt
					::bifrostlink::CollectionStream::__resumable(
						__waiter,
						$default_window,
						move |__win| $call,
						$err::__from_thrown,
					)
				}
			}
		}
		_ => unreachable!("invalid stream/resume combination"),
	}
}

fn service_call(g: &Gen, names: &RustNames) -> rust::Tokens {
	if let Some(gs) = &g.stream {
		return client_stream_call(g, gs, false);
	}
	let request = request_build_stmt(g);
	let constant = &g.constant;
	let serialize = &g.serialize;
	let name = &g.name;
	let encode = quote!($serialize(&__request, __output));
	let params = params(g, vec![quote!(&self)]);
	match &g.kind {
		MethodKind::Request { bulk, .. } => {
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
				let req_fn = if *bulk {
					quote!(__request_pipelined_bulk)
				} else {
					quote!(__request_pipelined)
				};
				return quote! {
					$sig {
						$request
						self.remote.$req_fn(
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
			let req_fn = if *bulk {
				quote!(.__request_bulk)
			} else {
				quote!(.__request)
			};
			let send = layout::call(
				req_fn,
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
		MethodKind::Notification { bulk, .. } => {
			let notify_fn = if *bulk {
				quote!(.__notify_bulk)
			} else {
				quote!(.__notify)
			};
			let send = closure_call(
				notify_fn,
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
	if let Some(gs) = &g.stream {
		return client_stream_call(g, gs, true);
	}
	let request = request_build_stmt(g);
	let constant = &g.constant;
	let serialize = &g.serialize;
	let name = &g.name;
	let encode = quote!($serialize(&__request, __output));
	let params = params(g, vec![quote!(&self)]);
	match &g.kind {
		MethodKind::Request { bulk, .. } => {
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
				let req_fn = if *bulk {
					quote!(__request_pipelined_bulk)
				} else {
					quote!(__request_pipelined)
				};
				return quote! {
					$sig {
						$request
						self.handle.$req_fn(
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
				None => quote!(::bifrostlink::pds::decode_unit),
			};
			let sig = layout::signature(
				quote!(pub fn $name),
				params,
				quote!($[' ']-> ::bifrostlink::Promised<$(response_ty(g)), $err>),
				1,
			);
			let req_fn = if *bulk {
				quote!(__request_bulk)
			} else {
				quote!(__request)
			};
			quote! {
				$sig {
					$request
					self.handle.$req_fn(
						method::$constant,
						|__output| $encode,
						$decode,
						$err::__from_thrown,
					)
				}
			}
		}
		MethodKind::Notification { bulk, .. } => {
			let sig = layout::signature(
				quote!(pub fn $name),
				params,
				quote!($[' ']-> ::core::result::Result<(), ::bifrostlink::RpcError>),
				1,
			);
			let notify_fn = if *bulk {
				quote!(__notify_bulk)
			} else {
				quote!(__notify)
			};
			quote! {
				$sig {
					$request
					self.handle.$notify_fn(method::$constant, |__output| $encode)
				}
			}
		}
	}
}
