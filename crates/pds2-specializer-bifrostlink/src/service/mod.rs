use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Context as _, Result, anyhow, bail, ensure};
use pds2_core::ast::{Attributes, Ident, Item, Path, Value};
use pds2_core::definition::{Definition, DefinitionUse, ExtraModule, LowerCtx, Lowered};
use pds2_core::generator::GeneratorOutput;
use pds2_core::generator::rust::DefinitionRustCtx;
use pds2_core::hir::TypeId;
use pds2_core::mir::{self, TypeKind, TypeMap};
use pds2_core::specializer::{Registry, VALUE, specialization_use};
use pds2_specializer_protodef::container;
use sha3::{Digest, Sha3_256};

use crate::error::{ErrorCatalog, ResolvedError, ThrowsData, ThrowsEntry, merge_errors};

pub(crate) mod lower;
mod rust;
mod typescript;

pub struct Service;
pub struct Interface;

#[derive(Debug)]
pub struct ServiceData {
	pub name: Ident,
	pub namespace: Vec<Ident>,
	pub full_name: String,
	pub is_interface: bool,
	pub resumable: bool,
	pub rpc_ns_ident: Ident,
	pub cap_type: Option<Path>,
	pub throws: Vec<ThrowsEntry>,
	pub methods: Vec<Method>,
}

impl ServiceData {
	pub fn id(&self) -> u32 {
		service_id(&self.full_name)
	}
}

#[derive(Debug)]
pub struct Method {
	pub name: Ident,
	pub id: u32,
	pub kind: MethodKind,
	pub request: Path,
	pub response: Option<Path>,
	pub throws: Vec<ThrowsEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OverflowSpec {
	Block,
	Lag(Option<u32>),
	Conflate,
	Compact(Option<u32>),
	Coalesce(Option<u32>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamKind {
	Iterator,
	Watch,
	Collection { key: Path },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResumeSpec {
	None,
	Stateless,
	Cursor(Path),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamMeta {
	pub kind: StreamKind,
	pub window: Option<u32>,
	pub overflow: OverflowSpec,
	pub resume: ResumeSpec,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MethodKind {
	Request {
		cancel: bool,
		bulk: bool,
		stream: Option<StreamMeta>,
	},
	Notification {
		blocking: bool,
		bulk: bool,
	},
}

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
}

pub(crate) fn is_cap_native(n: &mir::NativeType) -> bool {
	n.specializer
		.as_ref()
		.is_some_and(|(s, _)| s.as_str() == "cap")
		&& n.library
			.as_ref()
			.is_none_or(|l| l.as_str() == "bifrostlink")
}

pub(crate) fn is_iterator_native(n: &mir::NativeType) -> bool {
	n.specializer
		.as_ref()
		.is_some_and(|(s, _)| s.as_str() == "iterator")
		&& n.library
			.as_ref()
			.is_none_or(|l| l.as_str() == "bifrostlink")
}

pub(crate) fn analyze_pipeline(types: &TypeMap, id: TypeId) -> PipelineShape {
	fn walk(types: &TypeMap, id: TypeId, seen: &mut BTreeSet<TypeId>) -> PipelineShape {
		if !seen.insert(id) {
			return PipelineShape::None;
		}
		let out = match &types[id].kind {
			TypeKind::Alias(t) => walk(types, t.target, seen),
			TypeKind::Native(n) => {
				if is_cap_native(n) {
					PipelineShape::Direct { cap_type: id }
				} else if is_iterator_native(n) {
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

pub fn service_id(full_name: &str) -> u32 {
	let digest = Sha3_256::digest(full_name.as_bytes());
	u32::from_be_bytes([digest[0], digest[1], digest[2], digest[3]])
}

pub(crate) struct ResolvedPlan {
	pub protocol_ns: Vec<Ident>,
	pub protocol_errors: Vec<ResolvedError>,
	pub services: Vec<ResolvedService>,
}

pub(crate) struct ResolvedService {
	pub own_enum: bool,
	pub errors: Vec<ResolvedError>,
	pub methods: Vec<ResolvedMethod>,
}

pub(crate) struct ResolvedMethod {
	pub own_enum: bool,
	pub errors: Vec<ResolvedError>,
}

pub(crate) fn collect_all_services(all: &[DefinitionUse]) -> Result<Vec<&ServiceData>> {
	all.iter()
		.filter(|u| matches!(u.definition.as_str(), "service" | "interface"))
		.map(|u| u.data::<ServiceData>())
		.collect()
}

pub(crate) fn common_namespace(services: &[&ServiceData]) -> Vec<Ident> {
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

pub(crate) fn contains_native(types: &TypeMap, id: TypeId, target_spec: &str) -> bool {
	fn walk(types: &TypeMap, id: TypeId, target_spec: &str, seen: &mut BTreeSet<TypeId>) -> bool {
		if !seen.insert(id) {
			return false;
		}
		match &types[id].kind {
			TypeKind::Alias(t) => walk(types, t.target, target_spec, seen),
			TypeKind::Native(n) => {
				if n.specializer
					.as_ref()
					.is_some_and(|(s, _)| s.as_str() == target_spec)
					&& n.library
						.as_ref()
						.is_none_or(|l| l.as_str() == "bifrostlink")
				{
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

pub(crate) fn resolve_plan(
	services: &[&ServiceData],
	all: &[DefinitionUse],
	types: &TypeMap,
) -> Result<ResolvedPlan> {
	let mut ids: BTreeMap<u32, (&str, bool)> = BTreeMap::new();
	for s in services {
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

	// Reject `iterator` and `cap` (interface) inside any `error(...)` definition.
	for u in all {
		if u.definition.as_str() == "error" {
			let data = u.data::<crate::error::ErrorData>()?;
			let tid = *type_by_path
				.get(&u.paths[0])
				.ok_or_else(|| anyhow!("no generated type for error {}", data.full_name))?;
			ensure!(
				!contains_native(types, tid, "iterator"),
				"error {} cannot contain `iterator`",
				data.full_name
			);
			ensure!(
				!contains_native(types, tid, "watch"),
				"error {} cannot contain `watch`",
				data.full_name
			);
			ensure!(
				!contains_native(types, tid, "collection"),
				"error {} cannot contain `collection`",
				data.full_name
			);
			ensure!(
				!contains_native(types, tid, "cap"),
				"error {} cannot contain a capability (`interface`)",
				data.full_name
			);
		}
	}

	let protocol_ns = common_namespace(services);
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

	let mut resolved_services = Vec::with_capacity(services.len());
	for s in services {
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

		let mut resolved_methods = Vec::with_capacity(s.methods.len());
		for m in &s.methods {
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
			resolved_methods.push(ResolvedMethod {
				own_enum: m_own,
				errors: m_errors,
			});
		}
		resolved_services.push(ResolvedService {
			own_enum: svc_own,
			errors: svc_errors,
			methods: resolved_methods,
		});
	}

	Ok(ResolvedPlan {
		protocol_ns,
		protocol_errors,
		services: resolved_services,
	})
}

impl Definition for Service {
	fn lower(
		&self,
		attributes: Attributes,
		item: Item,
		chain: Vec<Value>,
		ctx: &LowerCtx,
	) -> Result<Lowered> {
		lower::lower(attributes, item, chain, ctx, false)
	}
	fn check(
		&self,
		_uses: &[&DefinitionUse],
		all: &[DefinitionUse],
		types: &mir::TypeMap,
		_reg: &Registry,
	) -> Result<()> {
		let services = collect_all_services(all)?;
		resolve_plan(&services, all, types)?;
		Ok(())
	}
	fn generate_rust(
		&self,
		uses: &[&DefinitionUse],
		ctx: &DefinitionRustCtx,
	) -> Result<Vec<ExtraModule>> {
		rust::generate(uses, ctx, false)
	}
	fn generate_typescript(
		&self,
		uses: &[&DefinitionUse],
		all: &[DefinitionUse],
		types: &mir::TypeMap,
		_reg: &Registry,
		output: &mut GeneratorOutput,
	) -> Result<()> {
		typescript::generate(uses, all, types, output, false)
	}
}

impl Definition for Interface {
	fn lower(
		&self,
		attributes: Attributes,
		item: Item,
		chain: Vec<Value>,
		ctx: &LowerCtx,
	) -> Result<Lowered> {
		lower::lower(attributes, item, chain, ctx, true)
	}
	fn check(
		&self,
		_uses: &[&DefinitionUse],
		all: &[DefinitionUse],
		types: &mir::TypeMap,
		_reg: &Registry,
	) -> Result<()> {
		let services = collect_all_services(all)?;
		resolve_plan(&services, all, types)?;
		Ok(())
	}
	fn generate_rust(
		&self,
		uses: &[&DefinitionUse],
		ctx: &DefinitionRustCtx,
	) -> Result<Vec<ExtraModule>> {
		rust::generate(uses, ctx, true)
	}
	fn generate_typescript(
		&self,
		uses: &[&DefinitionUse],
		all: &[DefinitionUse],
		types: &mir::TypeMap,
		_reg: &Registry,
		output: &mut GeneratorOutput,
	) -> Result<()> {
		typescript::generate(uses, all, types, output, true)
	}
}
