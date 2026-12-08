use std::collections::BTreeMap;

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

use super::{Method, MethodKind, ServiceData};

const RESERVED: &[&str] = &["register_endpoints", "new", "clone"];

struct Param {
	name: String,
	ty: rust::Tokens,
	boxed: bool,
}

struct Response {
	ty: rust::Tokens,
	serialize: rust::Tokens,
	deserialize: rust::Tokens,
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
}

pub fn generate(uses: &[&DefinitionUse], ctx: &DefinitionRustCtx) -> Result<Vec<ExtraModule>> {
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
	services
		.into_iter()
		.map(|s| {
			let namespace: Vec<Ident> = s
				.namespace
				.iter()
				.cloned()
				.chain([s.name.clone()])
				.collect();
			let tokens =
				service(s, &namespace, ctx).with_context(|| format!("service {}", s.full_name))?;
			Ok(ExtraModule {
				namespace,
				tokens,
				file: None,
			})
		})
		.collect()
}

fn method(m: &Method, name: String, names: &RustNames, ctx: &DefinitionRustCtx) -> Result<Gen> {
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
	let params = fields
		.iter()
		.filter(|f| f.load_from.is_none())
		.map(|f| {
			let field = names.field(request, f.name.as_str());
			ensure!(
				field != "from",
				"{}: a request field can't be named `from`",
				m.name
			);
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
			Ok(Response {
				ty: names.ty(id),
				serialize: names.serialize(id),
				deserialize: names.deserialize(id),
			})
		})
		.transpose()?;
	Ok(Gen {
		constant: name.trim_start_matches("r#").to_uppercase(),
		name,
		kind: m.kind,
		request: names.ty(request),
		serialize: names.serialize(request),
		deserialize: names.deserialize(request),
		params,
		response,
	})
}

fn service(s: &ServiceData, namespace: &[Ident], ctx: &DefinitionRustCtx) -> Result<rust::Tokens> {
	let names = ctx.names_in(namespace)?;
	let scope = Scope::new(
		Case::Snake,
		s.methods.iter().map(|m| m.name.as_str()),
		RESERVED,
	)
	.context("naming methods")?;
	let methods = s
		.methods
		.iter()
		.map(|m| {
			method(m, scope.get(m.name.as_str()), &names, ctx)
				.with_context(|| format!("method {}", m.name))
		})
		.collect::<Result<Vec<_>>>()?;

	let constants = s
		.methods
		.iter()
		.zip(&methods)
		.map(|(m, g)| quote!(pub const $(&g.constant): u64 = $(m.id.to_string());));
	let signatures = methods.iter().map(signature);
	let registrations = methods.iter().map(registration);
	let calls = methods.iter().map(call);

	Ok(quote! {
		pub const SERVICE_NAME: &str = $(quoted(s.full_name.as_str()));
		pub const SERVICE_ID: u32 = $(format!("{:#010x}", s.id()));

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

			$(for c in calls join ($['\n']) => $c)
		}
	})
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

fn signature(g: &Gen) -> rust::Tokens {
	let output = match g.kind {
		MethodKind::Request { .. } => {
			quote!(::core::result::Result<$(response_ty(g)), C::Error>)
		}
		MethodKind::Notification { .. } => quote!(()),
	};
	let head = quote!(fn $(&g.name));
	let params = params(g, vec![quote!(&self), quote!(from: C::Address)]);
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

fn registration(g: &Gen) -> rust::Tokens {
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
	let args = std::iter::once(quote!(__from))
		.chain(
			g.params
				.iter()
				.zip(&locals)
				.map(|(p, l)| quote!($(if p.boxed => *)$l)),
		)
		.collect();
	let invoke = layout::call(quote!(__this.$(&g.name)), args);
	let constant = &g.constant;
	let deserialize = &g.deserialize;
	let decode = quote!(__call.decode($deserialize));
	let (register, flag, body) = match g.kind {
		MethodKind::Request { cancel } => {
			let encode = match &g.response {
				Some(r) => closure_call(
					quote!(__call.encode),
					vec![],
					quote!(__output),
					quote!($(&r.serialize)(&__response, __output)),
					6,
				),
				None => quote!(__call.encode(|_| ::core::result::Result::Ok(()))),
			};
			(
				"__register_request",
				cancel,
				quote! {
					let $(pattern(false, &decode)) = $decode?;
					let __response = $invoke.await?;
					$encode
				},
			)
		}
		MethodKind::Notification { blocking } => {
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
			(
				"__register_notification",
				blocking,
				quote! {
					$bind
					$invoke.await
				},
			)
		}
	};
	let handler = quote! {
		move |__from: C::Address, __call: ::bifrostlink::__private::Call<C>| {
			let __this = __this.clone();
			async move {
				$body
			}
		}
	};
	let register = layout::call(
		quote!(rpc.$register),
		vec![
			quote!(SERVICE_ID),
			quote!(method::$constant),
			quote!($(flag.to_string())),
			handler,
		],
	);
	quote! {
		{
			let __this = __this.clone();
			$register;
		}
	}
}

fn call(g: &Gen) -> rust::Tokens {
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
	let request = quote!(let __request = $(layout::record(g.request.clone(), build)););
	let constant = &g.constant;
	let serialize = &g.serialize;
	let name = &g.name;
	let encode = quote!($serialize(&__request, __output));
	let params = params(g, vec![quote!(&self)]);
	match g.kind {
		MethodKind::Request { .. } => {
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
				],
			);
			let sig = layout::signature(
				quote!(pub async fn $name),
				params,
				quote!($[' ']-> ::core::result::Result<$(response_ty(g)), C::Error>),
				1,
			);
			quote! {
				$sig {
					$request
					$(layout::chain(quote!(self.remote), vec![send, quote!(.await)], quote!()))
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
				quote!($[' ']-> ::core::result::Result<(), C::Error>),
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
