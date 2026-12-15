use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Context as _, Result, anyhow, bail, ensure};
use pds2_core::ast::{Attributes, Ident, Item, Path, Value};
use pds2_core::definition::{Definition, DefinitionUse, ExtraModule, LowerCtx, Lowered};
use pds2_core::generator::GeneratorOutput;
use pds2_core::generator::rust::DefinitionRustCtx;
use pds2_core::hir::TypeId;
use pds2_core::mir::{self, TypeKind, TypeMap};
use pds2_core::specializer::Registry;
use sha3::{Digest, Sha3_256};

use crate::error::{ErrorCatalog, ResolvedError, ThrowsData, ThrowsEntry, merge_errors};

mod lower;
mod rust;
mod typescript;

pub struct Service;

#[derive(Debug)]
pub struct ServiceData {
	pub name: Ident,
	pub namespace: Vec<Ident>,
	pub full_name: String,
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
	pub id: u64,
	pub kind: MethodKind,
	pub request: Path,
	pub response: Option<Path>,
	pub throws: Vec<ThrowsEntry>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MethodKind {
	Request { cancel: bool, stream: bool },
	Notification { blocking: bool },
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

pub(crate) fn contains_iterator(types: &TypeMap, id: TypeId) -> bool {
	fn walk(types: &TypeMap, id: TypeId, seen: &mut BTreeSet<TypeId>) -> bool {
		if !seen.insert(id) {
			return false;
		}
		match &types[id].kind {
			TypeKind::Alias(t) => walk(types, t.target, seen),
			TypeKind::Native(n) => {
				if n.specializer
					.as_ref()
					.is_some_and(|(s, _)| s.as_str() == "iterator")
					&& n.library
						.as_ref()
						.is_none_or(|l| l.as_str() == "bifrostlink")
				{
					return true;
				}
				n.specialization
					.iter()
					.chain(&n.fields)
					.any(|(_, t)| walk(types, t.target, seen))
			}
		}
	}
	walk(types, id, &mut BTreeSet::new())
}

pub(crate) fn resolve_plan(
	services: &[&ServiceData],
	all: &[DefinitionUse],
	types: &TypeMap,
) -> Result<ResolvedPlan> {
	let mut ids: BTreeMap<u32, &str> = BTreeMap::new();
	for s in services {
		if let Some(other) = ids.insert(s.id(), &s.full_name) {
			bail!(
				"services {other} and {} have the same id {:#010x}",
				s.full_name,
				s.id()
			);
		}
	}

	let catalog = ErrorCatalog::build(all, types)?;
	let type_by_path: BTreeMap<&Path, TypeId> =
		types.0.iter().map(|(id, def)| (&def.name, *id)).collect();

	// Reject `iterator` inside any `error(...)` definition.
	for u in all {
		if u.definition.as_str() == "error" {
			let data = u.data::<crate::error::ErrorData>()?;
			let tid = *type_by_path
				.get(&u.paths[0])
				.ok_or_else(|| anyhow!("no generated type for error {}", data.full_name))?;
			ensure!(
				!contains_iterator(types, tid),
				"error {} cannot contain `iterator`",
				data.full_name
			);
		}
	}

	// Reject nested `iterator` inside any response type.
	for s in services {
		for m in &s.methods {
			if let Some(resp) = &m.response {
				let tid = *type_by_path
					.get(resp)
					.ok_or_else(|| anyhow!("no generated type {resp:?}"))?;
				ensure!(
					!contains_iterator(types, tid),
					"service {} method {}: nested `iterator` is not allowed in responses; `iterator` must be top-level (`=> iterator => T`)",
					s.full_name,
					m.name
				);
			}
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
			"top-level `throws(...)` in namespace `{}` does not enclose any service",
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
					.with_context(|| format!("in service {}", s.full_name))?,
			);
		}
		let (svc_errors, svc_own) =
			merge_errors(&protocol_errors, svc_raw, &format!("service {}", s.full_name))?;

		let mut resolved_methods = Vec::with_capacity(s.methods.len());
		for m in &s.methods {
			let mut m_raw = Vec::new();
			for entry in &m.throws {
				m_raw.push(
					catalog
						.resolve(&s.namespace, entry, types)
						.with_context(|| format!("in service {} method {}", s.full_name, m.name))?,
				);
			}
			let (m_errors, m_own) = merge_errors(
				&svc_errors,
				m_raw,
				&format!("service {} method {}", s.full_name, m.name),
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
		lower::lower(attributes, item, chain, ctx)
	}
	fn check(
		&self,
		uses: &[&DefinitionUse],
		all: &[DefinitionUse],
		types: &mir::TypeMap,
		_reg: &Registry,
	) -> Result<()> {
		let services = uses
			.iter()
			.map(|u| u.data::<ServiceData>())
			.collect::<Result<Vec<_>>>()?;
		resolve_plan(&services, all, types)?;
		Ok(())
	}
	fn generate_rust(
		&self,
		uses: &[&DefinitionUse],
		ctx: &DefinitionRustCtx,
	) -> Result<Vec<ExtraModule>> {
		rust::generate(uses, ctx)
	}
	fn generate_typescript(
		&self,
		uses: &[&DefinitionUse],
		all: &[DefinitionUse],
		types: &mir::TypeMap,
		_reg: &Registry,
		output: &mut GeneratorOutput,
	) -> Result<()> {
		typescript::generate(uses, all, types, output)
	}
}
