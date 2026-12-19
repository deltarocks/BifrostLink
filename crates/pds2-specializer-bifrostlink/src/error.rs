use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Context as _, Result, anyhow, bail, ensure};
use genco::prelude::*;
use pds2_core::ast::{Attributes, Ident, Item, ItemArgs, Path, Statement, Value};
use pds2_core::definition::{Definition, DefinitionUse, ExtraModule, LowerCtx, Lowered};
use pds2_core::generator::GeneratorOutput;
use pds2_core::generator::naming::{self, Case};
use pds2_core::generator::rust::DefinitionRustCtx;
use pds2_core::hir::TypeId;
use pds2_core::mir::TypeMap;
use pds2_core::specializer::Registry;

use crate::service::service_id;

pub struct ErrorDef;
pub struct ThrowsDef;

pub use pds2_specializer_bytes::error::ErrorData;
use pds2_specializer_bytes::error::{fields, js_string, ts_display_expr, ts_module, type_of};

pub fn thrown_output(entries: &[ThrowsEntry]) -> Option<Statement> {
	let paths: Vec<Path> = entries.iter().map(|e| e.path.clone()).collect();
	(!paths.is_empty())
		.then(|| Statement::implied_output(&crate::service::lower::message_reprs(), &paths))
}

fn sent(all: &[DefinitionUse], types: &TypeMap) -> Result<BTreeSet<TypeId>> {
	let catalog = ErrorCatalog::build(all, types)?;
	let mut out = BTreeSet::new();
	for u in all {
		let (namespace, entries): (&[Ident], Vec<&ThrowsEntry>) = match u.definition.as_str() {
			"throws" => {
				let data = u.data::<ThrowsData>()?;
				(&data.namespace, data.entries.iter().collect())
			}
			"service" | "interface" => {
				let data = u.data::<crate::service::ServiceData>()?;
				(
					&data.namespace,
					data.throws
						.iter()
						.chain(data.methods.iter().flat_map(|m| m.throws.iter()))
						.collect(),
				)
			}
			_ => continue,
		};
		for entry in entries {
			out.insert(catalog.resolve(namespace, entry, types)?.type_id);
		}
	}
	Ok(out)
}


#[derive(Debug, Clone)]
pub struct ThrowsEntry {
	pub path: Path,
	pub alias: Option<Ident>,
}

#[derive(Debug, Clone)]
pub struct ThrowsData {
	pub namespace: Vec<Ident>,
	pub entries: Vec<ThrowsEntry>,
}

pub fn error_id(full_name: &str) -> u32 {
	service_id(full_name)
}

pub fn parse_throws_args(args: ItemArgs) -> Result<Vec<ThrowsEntry>> {
	let positional = args.positional();
	ensure!(!positional.is_empty(), "`throws(...)` needs at least one error");
	let mut entries = Vec::with_capacity(positional.len());
	for arg in positional {
		match arg {
			Value::Item(item) => {
				ensure!(
					item.args.is_empty() && item.block.statements.is_empty(),
					"`throws(...)` entries must be error type names"
				);
				entries.push(ThrowsEntry {
					path: item.name.clone(),
					alias: None,
				});
			}
			Value::Renamed(path, alias) => {
				entries.push(ThrowsEntry {
					path: path.clone(),
					alias: Some(alias.clone()),
				});
			}
			_ => bail!("`throws(...)` entries must be error type names"),
		}
	}
	// Mark positional args as consumed by checking there are no named args.
	let named_count = args.ordered().count() - positional.len();
	ensure!(named_count == 0, "`throws(...)` takes no named arguments");
	Ok(entries)
}

#[derive(Debug, Clone)]
pub struct ResolvedError {
	pub id: u32,
	pub full_name: String,
	pub type_id: TypeId,
	pub variant: Ident,
}

pub struct ErrorCatalog<'a> {
	by_path: BTreeMap<Path, (&'a ErrorData, TypeId)>,
}

impl<'a> ErrorCatalog<'a> {
	pub fn build(all: &'a [DefinitionUse], types: &TypeMap) -> Result<Self> {
		let type_by_path: BTreeMap<&Path, TypeId> =
			types.0.iter().map(|(id, def)| (&def.name, *id)).collect();
		let mut by_path = BTreeMap::new();
		for u in all {
			if u.definition.as_str() != "error" {
				continue;
			}
			let data = u.data::<ErrorData>()?;
			let path = u
				.paths
				.first()
				.ok_or_else(|| anyhow!("error {} has no lowered path", data.full_name))?;
			let Some(type_id) = type_by_path.get(path).copied() else {
				continue;
			};
			by_path.insert(path.clone(), (data, type_id));
		}
		Ok(Self { by_path })
	}

	pub fn resolve(
		&self,
		scope_ns: &[Ident],
		entry: &ThrowsEntry,
		types: &TypeMap,
	) -> Result<ResolvedError> {
		let lookup = |candidate: Path| -> Option<(&ErrorData, TypeId, Path)> {
			self.by_path
				.get(&candidate)
				.map(|(data, tid)| (*data, *tid, candidate))
		};
		let found = if entry.path.absolute {
			lookup(entry.path.clone())
		} else {
			let mut matched = None;
			for depth in (0..=scope_ns.len()).rev() {
				let mut path = scope_ns[..depth].to_vec();
				path.extend(entry.path.path.iter().cloned());
				let candidate = Path {
					absolute: true,
					path,
					item: entry.path.item.clone(),
				};
				if let Some(hit) = lookup(candidate) {
					matched = Some(hit);
					break;
				}
			}
			matched
		};
		let Some((data, type_id, _path)) = found else {
			// Check whether it exists as a non-`error(...)` type for a clearer diagnostic.
			let exists_as_type = if entry.path.absolute {
				types.0.values().any(|d| d.name == entry.path)
			} else {
				(0..=scope_ns.len()).rev().any(|depth| {
					let mut p = scope_ns[..depth].to_vec();
					p.extend(entry.path.path.iter().cloned());
					let cand = Path {
						absolute: true,
						path: p,
						item: entry.path.item.clone(),
					};
					types.0.values().any(|d| d.name == cand)
				})
			};
			if exists_as_type {
				bail!(
					"`{}` is not declared with `error(...)`; only `error(...)` types can be used in `throws(...)`",
					entry.path.readable_name()
				);
			}
			bail!("unknown error `{}` in `throws(...)`", entry.path.readable_name());
		};
		let raw_variant = entry
			.alias
			.as_ref()
			.map(Ident::as_str)
			.unwrap_or(data.name.as_str());
		let variant_str = naming::assign(&[(Case::Pascal, raw_variant)], &[])?
			.into_iter()
			.next()
			.expect("single entry");
		let variant = Ident::new(&variant_str);
		Ok(ResolvedError {
			id: error_id(&data.full_name),
			full_name: data.full_name.clone(),
			type_id,
			variant,
		})
	}
}

pub fn merge_errors(
	base: &[ResolvedError],
	added: Vec<ResolvedError>,
	context_label: &str,
) -> Result<(Vec<ResolvedError>, bool)> {
	let mut out = base.to_vec();
	let mut seen_types: BTreeSet<TypeId> = out.iter().map(|e| e.type_id).collect();
	let mut by_id: BTreeMap<u32, String> = out
		.iter()
		.map(|e| (e.id, e.full_name.clone()))
		.collect();
	let mut by_variant: BTreeMap<String, String> = out
		.iter()
		.map(|e| (e.variant.as_str().to_owned(), e.full_name.clone()))
		.collect();
	let mut changed = false;
	for err in added {
		ensure!(
			err.variant.as_str() != "Rpc" && err.variant.as_str() != "Self",
			"{context_label}: error variant name `{}` is reserved",
			err.variant
		);
		if !seen_types.insert(err.type_id) {
			continue;
		}
		if let Some(other) = by_id.insert(err.id, err.full_name.clone()) {
			bail!(
				"{context_label}: errors {other} and {} have the same id {:#010x}",
				err.full_name,
				err.id
			);
		}
		if let Some(other) = by_variant.insert(err.variant.as_str().to_owned(), err.full_name.clone())
		{
			bail!(
				"{context_label}: errors {other} and {} share variant name `{}`; disambiguate with `as`",
				err.full_name,
				err.variant
			);
		}
		out.push(err);
		changed = true;
	}
	Ok((out, changed))
}

impl Definition for ErrorDef {
	fn lower(
		&self,
		attributes: Attributes,
		item: Item,
		chain: Vec<Value>,
		ctx: &LowerCtx,
	) -> Result<Lowered> {
		pds2_specializer_bytes::error::ErrorDef.lower(attributes, item, chain, ctx)
	}

	fn generate_rust(
		&self,
		uses: &[&DefinitionUse],
		ctx: &DefinitionRustCtx,
	) -> Result<Vec<ExtraModule>> {
		let mut out = pds2_specializer_bytes::error::ErrorDef.generate_rust(uses, ctx)?;
		for u in uses {
			let data = u.data::<ErrorData>()?;
			let Ok(type_id) = ctx.type_id(&u.paths[0]) else {
				continue;
			};
			let ty = ctx.names_in(&u.namespace)?.ty(type_id);
			let id_hex = format!("{:#010x}", error_id(&data.full_name));
			out.push(ExtraModule {
				namespace: u.namespace.clone(),
				tokens: quote! {
					impl $ty {
						pub const ERROR_ID: u32 = $id_hex;
						pub const ERROR_NAME: &'static str = $(quoted(data.full_name.as_str()));
					}
				},
				file: None,
			});
		}
		Ok(out)
	}

	fn import_library(
		&self,
		uses: &[&DefinitionUse],
		all: &[DefinitionUse],
		types: &TypeMap,
	) -> Result<String> {
		pds2_specializer_bytes::error::ErrorDef.import_library(uses, all, types)
	}

	fn generate_typescript(
		&self,
		uses: &[&DefinitionUse],
		all: &[DefinitionUse],
		types: &TypeMap,
		_reg: &Registry,
		output: &mut GeneratorOutput,
	) -> Result<()> {
		let sent = sent(all, types)?;
		let mut plain = Vec::new();
		for u in uses {
			let data = u.data::<ErrorData>()?;
			let Ok(type_id) = type_of(types, u, data) else {
				continue;
			};
			if !sent.contains(&type_id) {
				plain.push(*u);
				continue;
			}
			let field_names = fields(types, type_id, data)?;
			let display_expr =
				ts_display_expr(data.name.as_str(), &field_names, data.display.as_deref())
					.with_context(|| format!("in error {}", data.full_name))?;
			let (file_path, up) = ts_module(types, type_id)?;
			let ctor_param = if field_names.is_empty() {
				"data: Ty = {}"
			} else {
				"data: Ty"
			};
			let existing = output
				.get_mut(&file_path)
				.ok_or_else(|| anyhow!("missing generated file {}", file_path.display()))?;
			existing.insert_str(0, &format!("import {{ BifrostError }} from \"{up}pds.ts\";\n"));
			existing.push_str(&format!(
				"\nexport const ERROR_ID = {:#010x};\nexport const ERROR_NAME = {};\n\nexport class Error extends BifrostError<Ty> {{\n\tstatic readonly ERROR_ID = ERROR_ID;\n\tstatic readonly ERROR_NAME = ERROR_NAME;\n\treadonly kind = {} as const;\n\tconstructor({ctor_param}) {{\n\t\tsuper(ERROR_ID, ERROR_NAME, {display_expr}, data);\n\t}}\n}}\n",
				error_id(&data.full_name),
				js_string(&data.full_name),
				js_string(data.name.as_str()),
			));
		}
		pds2_specializer_bytes::error::generate_typescript_plain(&plain, all, types, output)
	}
}

impl Definition for ThrowsDef {
	fn lower(
		&self,
		attributes: Attributes,
		item: Item,
		chain: Vec<Value>,
		ctx: &LowerCtx,
	) -> Result<Lowered> {
		ensure!(attributes.is_empty(), "`throws` takes no attributes");
		ensure!(chain.is_empty(), "`throws` takes no `=> type`");
		ensure!(item.block.statements.is_empty(), "`throws` takes no block");
		let entries = parse_throws_args(item.args)?;
		Ok(Lowered {
			statements: thrown_output(&entries).into_iter().collect(),
			data: Box::new(ThrowsData {
				namespace: ctx.namespace.to_vec(),
				entries,
			}),
			paths: vec![],
		})
	}

	fn generate_rust(
		&self,
		_uses: &[&DefinitionUse],
		_ctx: &DefinitionRustCtx,
	) -> Result<Vec<ExtraModule>> {
		Ok(vec![])
	}

	fn generate_typescript(
		&self,
		_uses: &[&DefinitionUse],
		_all: &[DefinitionUse],
		_types: &TypeMap,
		_reg: &Registry,
		_output: &mut GeneratorOutput,
	) -> Result<()> {
		Ok(())
	}
}
