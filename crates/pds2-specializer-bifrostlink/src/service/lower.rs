use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Context as _, Result, anyhow, bail, ensure};
use pds2_core::ast::{Attributes, Block, Ident, Item, ItemArgs, Path, Statement, Value};
use pds2_core::definition::{LowerCtx, Lowered};
use pds2_core::specializer::{RustShared, TsDefault, output_root};
use pds2_specializer_bytes::Bytes;

use super::{Method, MethodKind, ServiceData};
use crate::error::{ThrowsEntry, parse_throws_args};

const LOWERED: &[&str] = &["Request", "Response", "Error"];

fn item(head: &str, arg: &str, block: Block) -> Item {
	Item::simple_builder(head)
		.argsb(ItemArgs::builder().arg(Value::new_simple_item(arg)))
		.block(block)
		.build()
}

pub(crate) fn message_reprs() -> [(&'static str, &'static str, &'static str); 2] {
	[
		output_root::<Bytes, RustShared>(),
		output_root::<Bytes, TsDefault>(),
	]
}

fn check_shadowing(value: &Value) -> Result<()> {
	match value {
		Value::Item(item) => {
			if let Some(name) = item.head_name().filter(|n| LOWERED.contains(n)) {
				bail!(
					"`{name}` would refer to the method's own lowered type here, qualify the path"
				);
			}
			for (_, v) in item.args.ordered() {
				check_shadowing(v)?;
			}
			for statement in &item.block.statements {
				for v in &statement.items {
					check_shadowing(v)?;
				}
			}
			Ok(())
		}
		Value::List(items) => items.iter().try_for_each(check_shadowing),
		Value::Concat(items) => items.iter().try_for_each(check_shadowing),
		Value::Record(fields) => fields.iter().try_for_each(|(_, v)| check_shadowing(v)),
		Value::Binary(_, a, b) => {
			check_shadowing(a)?;
			check_shadowing(b)
		}
		_ => Ok(()),
	}
}

/// Detects top-level `=> iterator => T` (or `=> iterator(Value: T)`) on a request's response chain.
/// Returns `(is_stream, item_chain)`.
fn split_response_iterator(mut chain: Vec<Value>) -> Result<(bool, Vec<Value>)> {
	let Some(Value::Item(head)) = chain.first() else {
		return Ok((false, chain));
	};
	let is_iter = head.name.item.as_str() == "iterator"
		&& (head.name.path.is_empty()
			|| head.name.path.last().map(Ident::as_str) == Some("bifrostlink"));
	if !is_iter {
		return Ok((false, chain));
	}
	let Value::Item(iter_item) = chain.remove(0) else {
		unreachable!()
	};
	ensure!(
		iter_item.block.statements.is_empty(),
		"`iterator` takes no block"
	);
	if !chain.is_empty() {
		iter_item.args.verify_unused()?;
		return Ok((true, chain));
	}
	if let Some(val) = iter_item.args.named::<Option<Value>>("Value")? {
		iter_item.args.verify_unused()?;
		return Ok((true, vec![val]));
	}
	bail!("`iterator` response needs an item type (`=> iterator => T`)")
}

pub fn lower(
	attributes: Attributes,
	service: Item,
	chain: Vec<Value>,
	ctx: &LowerCtx,
	is_interface: bool,
) -> Result<Lowered> {
	let kind_label = if is_interface { "interface" } else { "service" };
	let Item { args, block, .. } = service;
	let name: Ident = args.arg(0, &format!("{kind_label} name"))?;
	args.verify_unused()?;
	ensure!(chain.is_empty(), "{kind_label} takes no `=> type`");
	let Block {
		attributes: doc,
		statements,
		..
	} = block;

	let rpc_ns_ident = if is_interface {
		Ident::new(&format!("{name}__rpc"))
	} else {
		name.clone()
	};
	let rpc_ns: Vec<Ident> = ctx
		.namespace
		.iter()
		.cloned()
		.chain([rpc_ns_ident.clone()])
		.collect();
	let logical_ns: Vec<Ident> = ctx
		.namespace
		.iter()
		.cloned()
		.chain([name.clone()])
		.collect();

	let mut methods = Vec::new();
	let mut lowered = Vec::new();
	let mut service_throws: Vec<ThrowsEntry> = Vec::new();
	let mut seen = BTreeSet::new();
	let mut ids: BTreeMap<u32, Ident> = BTreeMap::new();
	let mut messages: Vec<Path> = Vec::new();
	for statement in statements {
		let (attrs, method_item, chain) = statement
			.pop_item()
			.context("expected `request`, `notification`, or `throws`")?;
		let kind_name = method_item
			.head_name()
			.ok_or_else(|| anyhow!("expected `request`, `notification`, or `throws`"))?
			.to_owned();
		if kind_name == "throws" {
			ensure!(attrs.is_empty(), "`throws` takes no attributes");
			ensure!(chain.is_empty(), "`throws` takes no `=> type`");
			ensure!(
				method_item.block.statements.is_empty(),
				"`throws` takes no block"
			);
			service_throws.extend(parse_throws_args(method_item.args)?);
			continue;
		}
		let Item { args, block, .. } = method_item;
		let method: Ident = args.arg(0, "method name")?;
		let label = format!("{kind_name} {method}");
		let (kind, response_chain) = match kind_name.as_str() {
			"request" => {
				let (stream, resp_chain) = split_response_iterator(chain)
					.with_context(|| format!("in the response of `{label}`"))?;
				let cancel_arg = args.named::<Option<bool>>("cancel")?;
				if stream {
					ensure!(
						cancel_arg != Some(false),
						"`{label}`: streaming response requests are always cancellable"
					);
				}
				let cancel = if stream {
					true
				} else {
					cancel_arg.unwrap_or(false)
				};
				(MethodKind::Request { cancel, stream }, resp_chain)
			}
			"notification" => {
				ensure!(chain.is_empty(), "notification {method} has no response");
				(
					MethodKind::Notification {
						blocking: args.named::<Option<bool>>("blocking")?.unwrap_or(false),
					},
					vec![],
				)
			}
			other => bail!(
				"unknown statement `{other}` in a {kind_label}, expected `request`, `notification`, or `throws`"
			),
		};
		let id: Option<i128> = args.named("id")?;
		let id = id.ok_or_else(|| anyhow!("`{label}` needs an explicit `id: <number>`"))?;
		let id = u32::try_from(id).map_err(|_| anyhow!("`{label}`: id {id} is not a u32"))?;
		args.verify_unused()
			.with_context(|| format!("in `{label}`"))?;
		ensure!(
			method.as_str() != "method",
			"`{label}`: the name `method` is taken by the generated id constants"
		);
		ensure!(
			seen.insert(method.clone()),
			"method {method} is defined twice"
		);
		if let Some(other) = ids.insert(id, method.clone()) {
			bail!("method id {id} is used by both {other} and {method}");
		}

		// Extract any `throws(...)` statements from the method block; keep fields in `field_block`.
		let mut method_throws: Vec<ThrowsEntry> = Vec::new();
		let mut field_statements = Vec::new();
		for stmt in block.statements {
			if stmt.head().and_then(Item::head_name) == Some("throws") {
				ensure!(
					matches!(kind, MethodKind::Request { .. }),
					"`{label}`: notifications cannot declare `throws(...)`"
				);
				let (t_attrs, t_item, t_chain) = stmt.pop_item()?;
				ensure!(t_attrs.is_empty(), "`throws` takes no attributes");
				ensure!(t_chain.is_empty(), "`throws` takes no `=> type`");
				ensure!(t_item.block.statements.is_empty(), "`throws` takes no block");
				method_throws.extend(parse_throws_args(t_item.args)?);
			} else {
				for v in &stmt.items {
					check_shadowing(v).with_context(|| format!("in `{label}`"))?;
				}
				field_statements.push(stmt);
			}
		}
		for v in &response_chain {
			check_shadowing(v).with_context(|| format!("in the response of `{label}`"))?;
		}
		let field_block = Block {
			attributes: block.attributes,
			statements: field_statements,
			root: block.root,
		};

		let method_ns: Vec<Ident> = rpc_ns.iter().cloned().chain([method.clone()]).collect();
		let path = |item: &str| Path {
			absolute: true,
			path: method_ns.clone(),
			item: Ident::new(item),
		};
		let mut defs = vec![Statement::simple(vec![
			Value::Item(item("def", "Request", Block::default())),
			Value::Item(Item::simple_builder("container").block(field_block).build()),
		])];
		let response = if response_chain.is_empty() {
			None
		} else {
			defs.push(Statement::simple(
				std::iter::once(Value::Item(item("def", "Response", Block::default())))
					.chain(response_chain)
					.collect(),
			));
			messages.push(path("Response"));
			Some(path("Response"))
		};
		messages.push(path("Request"));
		methods.push(Method {
			name: method.clone(),
			id,
			kind,
			request: path("Request"),
			response,
			throws: method_throws,
		});
		lowered.push(Statement {
			attributes: attrs,
			items: vec![Value::Item(item(
				"namespace",
				method.as_str(),
				Block {
					statements: defs,
					..Default::default()
				},
			))],
		});
	}
	ensure!(!methods.is_empty(), "{kind_label} {name} has no methods");
	lowered.push(Statement::implied_output(&message_reprs(), &messages));

	let full_name = logical_ns
		.iter()
		.map(Ident::as_str)
		.collect::<Vec<_>>()
		.join("::");

	let mut statements = Vec::new();
	let mut paths = Vec::new();
	let cap_type = if is_interface {
		let cap_path = Path {
			absolute: true,
			path: ctx.namespace.to_vec(),
			item: name.clone(),
		};
		paths.push(cap_path.clone());
		let mut native_attrs = attributes;
		let spec_path = Path {
			absolute: false,
			path: vec![Ident::new("bifrostlink")],
			item: Ident::new("cap"),
		};
		native_attrs.insert(
			Ident::new("specializer"),
			vec![Value::Item(Item::path_builder(spec_path).build())],
		);
		statements.push(Statement {
			attributes: native_attrs,
			items: vec![Value::Item(item("def_native", name.as_str(), Block::default()))],
		});
		statements.push(Statement::simple(vec![Value::Item(item(
			"namespace",
			rpc_ns_ident.as_str(),
			Block {
				attributes: doc,
				statements: lowered,
				root: false,
			},
		))]));
		Some(cap_path)
	} else {
		statements.push(Statement {
			attributes,
			items: vec![Value::Item(item(
				"namespace",
				name.as_str(),
				Block {
					attributes: doc,
					statements: lowered,
					root: false,
				},
			))],
		});
		None
	};

	Ok(Lowered {
		statements,
		data: Box::new(ServiceData {
			name,
			namespace: ctx.namespace.to_vec(),
			full_name,
			is_interface,
			rpc_ns_ident,
			cap_type,
			throws: service_throws,
			methods,
		}),
		paths,
	})
}
