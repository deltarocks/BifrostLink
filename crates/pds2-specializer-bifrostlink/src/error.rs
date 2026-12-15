use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use anyhow::{Context as _, Result, anyhow, bail, ensure};
use genco::prelude::*;
use pds2_core::ast::{Attributes, Block, Ident, Item, ItemArgs, Path, Statement, Value};
use pds2_core::definition::{Definition, DefinitionUse, ExtraModule, LowerCtx, Lowered};
use pds2_core::generator::GeneratorOutput;
use pds2_core::generator::naming::{self, Case};
use pds2_core::generator::rust::DefinitionRustCtx;
use pds2_core::hir::TypeId;
use pds2_core::mir::{TypeKind, TypeMap};
use pds2_core::specializer::Registry;
use pds2_specializer_protodef::container;

use crate::service::service_id;

pub struct ErrorDef;
pub struct ThrowsDef;

#[derive(Debug, Clone)]
pub struct ErrorData {
	pub name: Ident,
	pub namespace: Vec<Ident>,
	pub full_name: String,
	pub display: Option<String>,
}

impl ErrorData {
	pub fn id(&self) -> u32 {
		error_id(&self.full_name)
	}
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
			let type_id = *type_by_path
				.get(path)
				.ok_or_else(|| anyhow!("no generated type for error {}", data.full_name))?;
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
			id: data.id(),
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

fn exported() -> Block {
	Block {
		statements: vec![Statement::simple(vec![Value::new_simple_item("export")])],
		..Default::default()
	}
}

fn parse_display_template(template: &str, fields: &[String]) -> Result<Vec<DisplayPart>> {
	let mut parts = Vec::new();
	let mut lit = String::new();
	let mut chars = template.chars().peekable();
	while let Some(c) = chars.next() {
		match c {
			'{' => {
				if chars.peek() == Some(&'{') {
					chars.next();
					lit.push('{');
					continue;
				}
				if !lit.is_empty() {
					parts.push(DisplayPart::Literal(std::mem::take(&mut lit)));
				}
				let mut spec = String::new();
				let mut closed = false;
				for ch in chars.by_ref() {
					if ch == '}' {
						closed = true;
						break;
					}
					spec.push(ch);
				}
				ensure!(closed, "unclosed `{{` in `@display` template");
				let (name, debug) = if let Some(n) = spec.strip_suffix(":?") {
					(n, true)
				} else {
					(spec.as_str(), false)
				};
				ensure!(
					fields.iter().any(|f| f == name),
					"`@display` references unknown field `{name}`"
				);
				parts.push(DisplayPart::Field {
					name: name.to_owned(),
					debug,
				});
			}
			'}' => {
				if chars.peek() == Some(&'}') {
					chars.next();
					lit.push('}');
				} else {
					bail!("unmatched `}}` in `@display` template");
				}
			}
			other => lit.push(other),
		}
	}
	if !lit.is_empty() {
		parts.push(DisplayPart::Literal(lit));
	}
	Ok(parts)
}

enum DisplayPart {
	Literal(String),
	Field { name: String, debug: bool },
}

fn rust_display_body(
	error_name: &str,
	fields: &[(String, String)],
	display: Option<&str>,
) -> Result<genco::lang::rust::Tokens> {
	let pds_names: Vec<String> = fields.iter().map(|(pds, _)| pds.clone()).collect();
	if let Some(template) = display {
		let parts = parse_display_template(template, &pds_names)?;
		let mut fmt_str = String::new();
		let mut args = Vec::new();
		for part in parts {
			match part {
				DisplayPart::Literal(s) => {
					for ch in s.chars() {
						match ch {
							'{' => fmt_str.push_str("{{"),
							'}' => fmt_str.push_str("}}"),
							c => fmt_str.push(c),
						}
					}
				}
				DisplayPart::Field { name, debug } => {
					let rust_name = &fields
						.iter()
						.find(|(pds, _)| pds == &name)
						.expect("validated by parse_display_template")
						.1;
					fmt_str.push_str(if debug { "{:?}" } else { "{}" });
					args.push(quote!(&self.$rust_name));
				}
			}
		}
		if args.is_empty() {
			return Ok(quote!(f.write_str($(quoted(fmt_str.as_str())))));
		}
		return Ok(quote!(write!(f, $(quoted(fmt_str.as_str())), $(for a in args join (, ) => $a))));
	}
	if fields.is_empty() {
		return Ok(quote!(f.write_str($(quoted(error_name)))));
	}
	let fmt_fields = fields
		.iter()
		.map(|(pds, _)| format!("{pds}={{:?}}"))
		.collect::<Vec<_>>()
		.join(", ");
	let fmt_str = format!("{error_name}({fmt_fields})");
	let args: Vec<genco::lang::rust::Tokens> =
		fields.iter().map(|(_, rust_name)| quote!(&self.$rust_name)).collect();
	Ok(quote!(write!(f, $(quoted(fmt_str.as_str())), $(for a in args join (, ) => $a))))
}

fn js_string(s: &str) -> String {
	let mut out = String::with_capacity(s.len() + 2);
	out.push('"');
	for ch in s.chars() {
		match ch {
			'\\' => out.push_str("\\\\"),
			'"' => out.push_str("\\\""),
			'\n' => out.push_str("\\n"),
			'\r' => out.push_str("\\r"),
			'\t' => out.push_str("\\t"),
			c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
			c => out.push(c),
		}
	}
	out.push('"');
	out
}

fn ts_display_expr(
	error_name: &str,
	fields: &[String],
	display: Option<&str>,
) -> Result<String> {
	if let Some(template) = display {
		let parts = parse_display_template(template, fields)?;
		let mut chunks = Vec::new();
		for part in parts {
			match part {
				DisplayPart::Literal(s) => chunks.push(js_string(&s)),
				DisplayPart::Field { name, .. } => chunks.push(format!("String(data.{name})")),
			}
		}
		if chunks.is_empty() {
			return Ok("\"\"".to_owned());
		}
		return Ok(chunks.join(" + "));
	}
	if fields.is_empty() {
		return Ok(js_string(error_name));
	}
	let mut chunks = vec![js_string(&format!("{error_name}("))];
	for (i, f) in fields.iter().enumerate() {
		let prefix = if i == 0 {
			format!("{f}=")
		} else {
			format!(", {f}=")
		};
		chunks.push(js_string(&prefix));
		chunks.push(format!("String(data.{f})"));
	}
	chunks.push("\")\"".to_owned());
	Ok(chunks.join(" + "))
}

impl Definition for ErrorDef {
	fn lower(
		&self,
		mut attributes: Attributes,
		item: Item,
		chain: Vec<Value>,
		ctx: &LowerCtx,
	) -> Result<Lowered> {
		let Item { args, block, .. } = item;
		let name: Ident = args.arg(0, "error name")?;
		args.verify_unused()?;
		ensure!(chain.is_empty(), "error takes no `=> type`");
		let display = if let Some(values) = attributes.remove(&Ident::new("display")) {
			ensure!(
				values.len() == 1,
				"`@display` expects a single string argument"
			);
			match &values[0] {
				Value::String { string, .. } => Some(string.clone()),
				_ => bail!("`@display` expects a string literal"),
			}
		} else {
			None
		};
		let full_name = ctx
			.namespace
			.iter()
			.chain([&name])
			.map(Ident::as_str)
			.collect::<Vec<_>>()
			.join("::");
		let path = Path {
			absolute: true,
			path: ctx.namespace.to_vec(),
			item: name.clone(),
		};
		let def_item = Item::simple_builder("def")
			.argsb(ItemArgs::builder().arg(Value::new_simple_item(name.as_str())))
			.block(exported())
			.build();
		let container_item = Item::simple_builder("container").block(block).build();
		let stmt = Statement {
			attributes,
			items: vec![Value::Item(def_item), Value::Item(container_item)],
		};
		Ok(Lowered {
			statements: vec![stmt],
			data: Box::new(ErrorData {
				name,
				namespace: ctx.namespace.to_vec(),
				full_name,
				display,
			}),
			paths: vec![path],
		})
	}

	fn generate_rust(
		&self,
		uses: &[&DefinitionUse],
		ctx: &DefinitionRustCtx,
	) -> Result<Vec<ExtraModule>> {
		let mut out = Vec::new();
		for u in uses {
			let data = u.data::<ErrorData>()?;
			let type_id = ctx.type_id(&u.paths[0])?;
			let types = ctx.types();
			let TypeKind::Native(native) = &types[type_id].kind else {
				bail!("error {} did not lower to a container", data.full_name);
			};
			let fields_view = container::view(native)
				.ok_or_else(|| anyhow!("error {} must be a protodef container", data.full_name))?;
			let names = ctx.names_in(&u.namespace)?;
			let ty = names.ty(type_id);
			let field_names: Vec<(String, String)> = fields_view
				.iter()
				.filter(|f| f.load_from.is_none())
				.map(|f| {
					(
						f.name.as_str().to_owned(),
						names.field(type_id, f.name.as_str()),
					)
				})
				.collect();
			let display_body = rust_display_body(
				data.name.as_str(),
				&field_names,
				data.display.as_deref(),
			)
			.with_context(|| format!("in error {}", data.full_name))?;
			let id_hex = format!("{:#010x}", data.id());
			let tokens = quote! {
				impl $(&ty) {
					pub const ERROR_ID: u32 = $id_hex;
					pub const ERROR_NAME: &'static str = $(quoted(data.full_name.as_str()));
				}

				impl ::core::fmt::Display for $(&ty) {
					fn fmt(&self, f: &mut ::core::fmt::Formatter<'_>) -> ::core::fmt::Result {
						$display_body
					}
				}

				impl ::core::error::Error for $ty {}
			};
			out.push(ExtraModule {
				namespace: u.namespace.clone(),
				tokens,
				file: None,
			});
		}
		Ok(out)
	}

	fn generate_typescript(
		&self,
		uses: &[&DefinitionUse],
		_all: &[DefinitionUse],
		types: &TypeMap,
		_reg: &Registry,
		output: &mut GeneratorOutput,
	) -> Result<()> {
		let modules = naming::raw_modules(types)?;
		let by_path: BTreeMap<&Path, TypeId> =
			types.0.iter().map(|(id, def)| (&def.name, *id)).collect();
		for u in uses {
			let data = u.data::<ErrorData>()?;
			let type_id = *by_path
				.get(&u.paths[0])
				.ok_or_else(|| anyhow!("no generated type for error {}", data.full_name))?;
			let TypeKind::Native(native) = &types[type_id].kind else {
				bail!("error {} did not lower to a container", data.full_name);
			};
			let fields_view = container::view(native)
				.ok_or_else(|| anyhow!("error {} must be a protodef container", data.full_name))?;
			let field_names: Vec<String> = fields_view
				.iter()
				.filter(|f| f.load_from.is_none())
				.map(|f| f.name.as_str().to_owned())
				.collect();
			let display_expr = ts_display_expr(
				data.name.as_str(),
				&field_names,
				data.display.as_deref(),
			)
			.with_context(|| format!("in error {}", data.full_name))?;
			let path_segs = modules.path(type_id);
			let (dir, file) = path_segs.split_at(path_segs.len() - 1);
			let file_path = PathBuf::from(
				dir.iter()
					.map(|m| m.stem.as_str())
					.chain([format!("{}.ts", file[0].stem).as_str()])
					.collect::<Vec<_>>()
					.join("/"),
			);
			let up = "../".repeat(dir.len() + 1);
			let ctor_param = if field_names.is_empty() {
				"data: Ty = {}"
			} else {
				"data: Ty"
			};
			let existing = output
				.get_mut(&file_path)
				.ok_or_else(|| anyhow!("missing generated file {}", file_path.display()))?;
			let import_line = format!("import {{ BifrostError }} from \"{up}pds.ts\";\n");
			let suffix = format!(
				"\nexport const ERROR_ID = {:#010x};\nexport const ERROR_NAME = {};\n\nexport class Error extends BifrostError<Ty> {{\n\tstatic readonly ERROR_ID = ERROR_ID;\n\tstatic readonly ERROR_NAME = ERROR_NAME;\n\treadonly kind = {} as const;\n\tconstructor({ctor_param}) {{\n\t\tsuper(ERROR_ID, ERROR_NAME, {display_expr}, data);\n\t}}\n}}\n",
				data.id(),
				js_string(&data.full_name),
				js_string(data.name.as_str()),
			);
			existing.insert_str(0, &import_line);
			existing.push_str(&suffix);
		}
		Ok(())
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
			statements: vec![],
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
