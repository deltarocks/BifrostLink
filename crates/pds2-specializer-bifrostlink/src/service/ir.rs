use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Context as _, Result, anyhow, bail, ensure};
use pds2_core::ast::{Ident, Path};
use pds2_core::definition::DefinitionUse;
use pds2_core::hir::TypeId;
use pds2_core::mir::{self, TypeKind, TypeMap};
use pds2_core::specializer::{VALUE, specialization_use};
use pds2_specializer_protodef::container;

use crate::error::{ErrorCatalog, ResolvedError, ThrowsData, merge_errors};

use super::{Method, MethodKind, OverflowSpec, ResumeSpec, ServiceData, StreamKind};

#[derive(Debug, Clone)]
pub(crate) enum PipelineShape {
	None,
	Direct {
		cap_type: TypeId,
	},
	DirectStream {
		item_type: TypeId,
	},
	Struct {
		struct_type: TypeId,
		fields: Vec<PipelineField>,
	},
}

#[derive(Debug, Clone)]
pub(crate) struct PipelineField {
	pub index: u32,
	pub name: Ident,
	pub shape: PipelineShape,
}

#[derive(Debug, Clone)]
pub(crate) struct PipelineLeaf {
	pub path: Vec<u32>,
	pub fields: Vec<(TypeId, Ident)>,
}

impl PipelineShape {
	pub(crate) fn is_none(&self) -> bool {
		matches!(self, PipelineShape::None)
	}
	pub(crate) fn contains_stream(&self) -> bool {
		match self {
			PipelineShape::None | PipelineShape::Direct { .. } => false,
			PipelineShape::DirectStream { .. } => true,
			PipelineShape::Struct { fields, .. } => {
				fields.iter().any(|f| f.shape.contains_stream())
			}
		}
	}
	pub(crate) fn leaves(&self) -> Vec<PipelineLeaf> {
		fn walk(
			shape: &PipelineShape,
			path: &mut Vec<u32>,
			fields: &mut Vec<(TypeId, Ident)>,
			out: &mut Vec<PipelineLeaf>,
		) {
			match shape {
				PipelineShape::None => {}
				PipelineShape::Direct { .. } | PipelineShape::DirectStream { .. } => {
					out.push(PipelineLeaf {
						path: path.clone(),
						fields: fields.clone(),
					});
				}
				PipelineShape::Struct {
					struct_type,
					fields: pfields,
				} => {
					for f in pfields {
						path.push(f.index);
						fields.push((*struct_type, f.name.clone()));
						walk(&f.shape, path, fields, out);
						fields.pop();
						path.pop();
					}
				}
			}
		}
		let mut out = Vec::new();
		walk(self, &mut Vec::new(), &mut Vec::new(), &mut out);
		out
	}
}

#[derive(Debug, Clone)]
pub(crate) struct ErrorScope {
	pub own_enum: bool,
	pub errors: Vec<ResolvedError>,
}

#[derive(Debug, Clone)]
pub(crate) struct RpcRequest {
	pub type_id: TypeId,
	pub fields: Vec<(Ident, TypeId)>,
}

impl RpcRequest {
	pub(crate) fn is_empty(&self) -> bool {
		self.fields.is_empty()
	}
}

#[derive(Debug, Clone)]
pub(crate) struct RpcResponse {
	pub type_id: TypeId,
	pub pipeline: PipelineShape,
}

#[derive(Debug, Clone)]
pub(crate) enum StreamShape {
	Iterator,
	ResumableIterator { cursor: TypeId },
	Watch { resumable: bool },
	Collection { key: TypeId, resumable: bool },
}

impl StreamShape {
	pub(crate) fn cursor(&self) -> Option<TypeId> {
		match self {
			Self::ResumableIterator { cursor } => Some(*cursor),
			_ => None,
		}
	}
	pub(crate) fn is_collection(&self) -> bool {
		matches!(self, Self::Collection { .. })
	}
}

#[derive(Debug, Clone)]
pub(crate) struct RpcStream {
	pub item: TypeId,
	pub shape: StreamShape,
	pub window: Option<u32>,
	pub overflow: OverflowSpec,
}

#[derive(Debug, Clone)]
pub(crate) enum RpcCall {
	Request {
		cancel: bool,
		bulk: bool,
		response: Option<RpcResponse>,
		error: ErrorScope,
	},
	Stream {
		cancel: bool,
		bulk: bool,
		stream: RpcStream,
		error: ErrorScope,
	},
	Notification {
		blocking: bool,
		bulk: bool,
	},
}

impl RpcCall {
	pub(crate) fn is_request(&self) -> bool {
		matches!(self, Self::Request { .. } | Self::Stream { .. })
	}
	pub(crate) fn error(&self) -> Option<&ErrorScope> {
		match self {
			Self::Request { error, .. } | Self::Stream { error, .. } => Some(error),
			Self::Notification { .. } => None,
		}
	}
	pub(crate) fn cursor(&self) -> Option<TypeId> {
		match self {
			Self::Stream { stream, .. } => stream.shape.cursor(),
			_ => None,
		}
	}
	pub(crate) fn response_type(&self) -> Option<TypeId> {
		match self {
			Self::Request { response, .. } => response.as_ref().map(|r| r.type_id),
			Self::Stream { stream, .. } => Some(stream.item),
			Self::Notification { .. } => None,
		}
	}
	pub(crate) fn pipeline(&self) -> &PipelineShape {
		match self {
			Self::Request {
				response: Some(resp),
				..
			} => &resp.pipeline,
			_ => &PipelineShape::None,
		}
	}
}

#[derive(Debug, Clone)]
pub(crate) struct RpcMethod {
	pub name: Ident,
	pub id: u32,
	pub request: RpcRequest,
	pub call: RpcCall,
}

#[derive(Debug, Clone)]
pub(crate) struct RpcService {
	pub name: Ident,
	pub service_ns: Vec<Ident>,
	pub rpc_ns: Vec<Ident>,
	pub full_name: String,
	pub id: u32,
	pub is_interface: bool,
	pub resumable: bool,
	pub cap_type: Option<TypeId>,
	pub error: ErrorScope,
	pub methods: Vec<RpcMethod>,
}

impl RpcService {
	pub(crate) fn method_ns(&self, method: &Ident) -> Vec<Ident> {
		let base = if self.is_interface {
			&self.rpc_ns
		} else {
			&self.service_ns
		};
		base.iter().cloned().chain([method.clone()]).collect()
	}
}

#[derive(Debug, Clone)]
pub(crate) struct RpcPlan {
	pub protocol_ns: Vec<Ident>,
	pub protocol_errors: Vec<ResolvedError>,
	pub has_services: bool,
	pub services: Vec<RpcService>,
}

impl RpcPlan {
	/// Emit protocol-level Error once: always when generating services,
	/// or when generating interfaces if there are no services at all.
	pub(crate) fn emit_protocol_errors(&self, is_interface: bool) -> bool {
		!is_interface || !self.has_services
	}
}

fn is_bifrost_native(n: &mir::NativeType, spec: &str) -> bool {
	n.specializer.as_ref().is_some_and(|(s, _)| s.as_str() == spec)
		&& n.library
			.as_ref()
			.is_none_or(|l| l.as_str() == "bifrostlink")
}

fn analyze_pipeline(types: &TypeMap, id: TypeId) -> PipelineShape {
	fn walk(types: &TypeMap, id: TypeId, seen: &mut BTreeSet<TypeId>) -> PipelineShape {
		if !seen.insert(id) {
			return PipelineShape::None;
		}
		let out = match &types[id].kind {
			TypeKind::Alias(t) => walk(types, t.target, seen),
			TypeKind::Native(n) => {
				if is_bifrost_native(n, "cap") {
					PipelineShape::Direct { cap_type: id }
				} else if is_bifrost_native(n, "iterator") {
					match specialization_use(n, VALUE) {
						Some(u) => PipelineShape::DirectStream {
							item_type: u.target,
						},
						None => PipelineShape::None,
					}
				} else if let Some(fields) = container::view(n) {
					let mut pfields = Vec::new();
					for (idx, f) in fields.iter().filter(|f| f.load_from.is_none()).enumerate() {
						let shape = walk(types, f.ty.target, seen);
						if !shape.is_none() {
							pfields.push(PipelineField {
								index: idx as u32,
								name: f.name.clone(),
								shape,
							});
						}
					}
					if pfields.is_empty() {
						PipelineShape::None
					} else {
						PipelineShape::Struct {
							struct_type: id,
							fields: pfields,
						}
					}
				} else {
					PipelineShape::None
				}
			}
		};
		seen.remove(&id);
		out
	}
	walk(types, id, &mut BTreeSet::new())
}

fn contains_native(types: &TypeMap, id: TypeId, target_spec: &str) -> bool {
	fn walk(types: &TypeMap, id: TypeId, target_spec: &str, seen: &mut BTreeSet<TypeId>) -> bool {
		if !seen.insert(id) {
			return false;
		}
		match &types[id].kind {
			TypeKind::Alias(t) => walk(types, t.target, target_spec, seen),
			TypeKind::Native(n) => {
				if is_bifrost_native(n, target_spec) {
					return true;
				}
				n.specialization
					.iter()
					.chain(&n.fields)
					.any(|(_, t)| walk(types, t.target, target_spec, seen))
			}
		}
	}
	walk(types, id, target_spec, &mut BTreeSet::new())
}

fn collect_all_services(all: &[DefinitionUse]) -> Result<Vec<&ServiceData>> {
	all.iter()
		.filter(|u| matches!(u.definition.as_str(), "service" | "interface"))
		.map(|u| u.data::<ServiceData>())
		.collect()
}

fn common_namespace(services: &[&ServiceData]) -> Vec<Ident> {
	let Some((first, rest)) = services.split_first() else {
		return vec![];
	};
	let mut prefix = first.namespace.clone();
	for s in rest {
		let len = prefix
			.iter()
			.zip(&s.namespace)
			.take_while(|(a, b)| a == b)
			.count();
		prefix.truncate(len);
	}
	prefix
}

fn lookup_type(by_path: &BTreeMap<&Path, TypeId>, path: &Path) -> Result<TypeId> {
	by_path
		.get(path)
		.copied()
		.ok_or_else(|| anyhow!("no generated type {path:?}"))
}

fn resolve_method(
	m: &Method,
	error: ErrorScope,
	by_path: &BTreeMap<&Path, TypeId>,
	types: &TypeMap,
) -> Result<RpcMethod> {
	let request_id = lookup_type(by_path, &m.request)?;
	let def = &types[request_id];
	ensure!(
		def.params.is_empty(),
		"request of {} can't take arguments",
		m.name
	);
	let TypeKind::Native(native) = &def.kind else {
		bail!("request of {} is not a container", m.name);
	};
	let view = container::view(native)
		.ok_or_else(|| anyhow!("request of {} must be a protodef container", m.name))?;
	let fields = view
		.iter()
		.filter(|f| f.load_from.is_none())
		.map(|f| (f.name.clone(), f.ty.target))
		.collect();
	let request = RpcRequest {
		type_id: request_id,
		fields,
	};

	let call = match &m.kind {
		MethodKind::Notification { blocking, bulk } => RpcCall::Notification {
			blocking: *blocking,
			bulk: *bulk,
		},
		MethodKind::Request {
			cancel,
			bulk,
			stream: Some(sm),
		} => {
			let resp_path = m
				.response
				.as_ref()
				.ok_or_else(|| anyhow!("stream method {} has no item response type", m.name))?;
			let item = lookup_type(by_path, resp_path)?;
			ensure!(
				types[item].params.is_empty(),
				"response of {} can't take arguments",
				m.name
			);
			let shape = match (&sm.kind, &sm.resume) {
				(StreamKind::Iterator, ResumeSpec::None) => StreamShape::Iterator,
				(StreamKind::Iterator, ResumeSpec::Cursor(cursor_path)) => {
					let cursor = lookup_type(by_path, cursor_path)?;
					ensure!(
						types[cursor].params.is_empty(),
						"resume cursor of {} can't take arguments",
						m.name
					);
					StreamShape::ResumableIterator { cursor }
				}
				(StreamKind::Watch, ResumeSpec::None) => StreamShape::Watch { resumable: false },
				(StreamKind::Watch, ResumeSpec::Stateless) => {
					StreamShape::Watch { resumable: true }
				}
				(StreamKind::Collection { key }, ResumeSpec::None) => {
					let key_id = lookup_type(by_path, key)?;
					ensure!(
						types[key_id].params.is_empty(),
						"collection Key of {} can't take arguments",
						m.name
					);
					StreamShape::Collection {
						key: key_id,
						resumable: false,
					}
				}
				(StreamKind::Collection { key }, ResumeSpec::Stateless) => {
					let key_id = lookup_type(by_path, key)?;
					ensure!(
						types[key_id].params.is_empty(),
						"collection Key of {} can't take arguments",
						m.name
					);
					StreamShape::Collection {
						key: key_id,
						resumable: true,
					}
				}
				_ => bail!(
					"invalid stream/resume combination on method {}",
					m.name
				),
			};
			RpcCall::Stream {
				cancel: *cancel,
				bulk: *bulk,
				stream: RpcStream {
					item,
					shape,
					window: sm.window,
					overflow: sm.overflow.clone(),
				},
				error,
			}
		}
		MethodKind::Request {
			cancel,
			bulk,
			stream: None,
		} => {
			let response = m
				.response
				.as_ref()
				.map(|path| -> Result<RpcResponse> {
					let id = lookup_type(by_path, path)?;
					ensure!(
						types[id].params.is_empty(),
						"response of {} can't take arguments",
						m.name
					);
					Ok(RpcResponse {
						type_id: id,
						pipeline: analyze_pipeline(types, id),
					})
				})
				.transpose()?;
			RpcCall::Request {
				cancel: *cancel,
				bulk: *bulk,
				response,
				error,
			}
		}
	};

	Ok(RpcMethod {
		name: m.name.clone(),
		id: m.id,
		request,
		call,
	})
}

pub(crate) fn resolve(all: &[DefinitionUse], types: &TypeMap) -> Result<RpcPlan> {
	let services = collect_all_services(all)?;

	let mut ids: BTreeMap<u32, (&str, bool)> = BTreeMap::new();
	for s in &services {
		if let Some((other, other_iface)) = ids.insert(s.id(), (&s.full_name, s.is_interface)) {
			let kind = match (other_iface, s.is_interface) {
				(false, false) => "services",
				(true, true) => "interfaces",
				_ => "service and interface",
			};
			bail!(
				"{kind} {other} and {} have the same id {:#010x}",
				s.full_name,
				s.id()
			);
		}
	}

	let catalog = ErrorCatalog::build(all, types)?;
	let type_by_path: BTreeMap<&Path, TypeId> =
		types.0.iter().map(|(id, def)| (&def.name, *id)).collect();

	// Reject `iterator`, `watch`, `collection`, and `cap` (interface) inside any `error(...)` definition.
	for u in all {
		if u.definition.as_str() == "error" {
			let data = u.data::<crate::error::ErrorData>()?;
			let Some(tid) = type_by_path.get(&u.paths[0]).copied() else {
				continue;
			};
			for (spec, desc) in [
				("iterator", "`iterator`"),
				("watch", "`watch`"),
				("collection", "`collection`"),
				("cap", "a capability (`interface`)"),
			] {
				ensure!(
					!contains_native(types, tid, spec),
					"error {} cannot contain {desc}",
					data.full_name
				);
			}
		}
	}

	let protocol_ns = common_namespace(&services);
	let throws_uses: Vec<&ThrowsData> = all
		.iter()
		.filter(|u| u.definition.as_str() == "throws")
		.map(|u| u.data::<ThrowsData>())
		.collect::<Result<Vec<_>>>()?;

	for t in &throws_uses {
		ensure!(
			services.iter().any(|s| s.namespace.starts_with(&t.namespace)),
			"top-level `throws(...)` in namespace `{}` does not enclose any service or interface",
			t.namespace
				.iter()
				.map(Ident::as_str)
				.collect::<Vec<_>>()
				.join("::")
		);
	}

	let mut protocol_raw = Vec::new();
	for t in &throws_uses {
		if protocol_ns.starts_with(&t.namespace) {
			for entry in &t.entries {
				protocol_raw.push(catalog.resolve(&t.namespace, entry, types)?);
			}
		}
	}
	let (protocol_errors, _) = merge_errors(&[], protocol_raw, "protocol")?;

	let has_services = services.iter().any(|s| !s.is_interface);
	let mut resolved_services = Vec::with_capacity(services.len());
	for s in &services {
		let label = if s.is_interface { "interface" } else { "service" };
		let mut svc_raw = Vec::new();
		for t in &throws_uses {
			if s.namespace.starts_with(&t.namespace) && !protocol_ns.starts_with(&t.namespace) {
				for entry in &t.entries {
					svc_raw.push(catalog.resolve(&t.namespace, entry, types)?);
				}
			}
		}
		for entry in &s.throws {
			svc_raw.push(
				catalog
					.resolve(&s.namespace, entry, types)
					.with_context(|| format!("in {label} {}", s.full_name))?,
			);
		}
		let (svc_errors, svc_own) =
			merge_errors(&protocol_errors, svc_raw, &format!("{label} {}", s.full_name))?;

		let cap_type = if s.is_interface {
			let cap_path = s
				.cap_type
				.as_ref()
				.ok_or_else(|| anyhow!("interface {} has no cap type", s.full_name))?;
			Some(lookup_type(&type_by_path, cap_path)?)
		} else {
			None
		};

		let mut seen_methods = BTreeSet::new();
		let mut resolved_methods = Vec::with_capacity(s.methods.len());
		for m in &s.methods {
			ensure!(
				seen_methods.insert(m.name.as_str()),
				"method {} is defined twice",
				m.name
			);
			let mut m_raw = Vec::new();
			for entry in &m.throws {
				m_raw.push(
					catalog
						.resolve(&s.namespace, entry, types)
						.with_context(|| format!("in {label} {} method {}", s.full_name, m.name))?,
				);
			}
			let (m_errors, m_own) = merge_errors(
				&svc_errors,
				m_raw,
				&format!("{label} {} method {}", s.full_name, m.name),
			)?;
			let resolved = resolve_method(
				m,
				ErrorScope {
					own_enum: m_own,
					errors: m_errors,
				},
				&type_by_path,
				types,
			)
			.with_context(|| format!("{label} {}: method {}", s.full_name, m.name))?;
			resolved_methods.push(resolved);
		}

		let service_ns: Vec<Ident> = s
			.namespace
			.iter()
			.cloned()
			.chain([s.name.clone()])
			.collect();
		let rpc_ns: Vec<Ident> = s
			.namespace
			.iter()
			.cloned()
			.chain([s.rpc_ns_ident.clone()])
			.collect();

		resolved_services.push(RpcService {
			name: s.name.clone(),
			service_ns,
			rpc_ns,
			full_name: s.full_name.clone(),
			id: s.id(),
			is_interface: s.is_interface,
			resumable: s.resumable,
			cap_type,
			error: ErrorScope {
				own_enum: svc_own,
				errors: svc_errors,
			},
			methods: resolved_methods,
		});
	}

	Ok(RpcPlan {
		protocol_ns,
		protocol_errors,
		has_services,
		services: resolved_services,
	})
}
