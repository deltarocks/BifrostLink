use std::collections::{BTreeMap, BTreeSet};

use anyhow::{Context as _, Result, anyhow, bail, ensure};
use pds2_core::ast::{Attributes, Block, Ident, Item, ItemArgs, Path, Statement, Value};
use pds2_core::definition::{LowerCtx, Lowered};
use pds2_core::specializer::{RustShared, TsDefault, output_root};
use pds2_specializer_bytes::Bytes;

use super::{Method, MethodKind, OverflowSpec, ResumeSpec, ServiceData, StreamKind, StreamMeta};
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

fn parse_positive_u32(val: Option<i128>, label: &str) -> Result<Option<u32>> {
	match val {
		None => Ok(None),
		Some(v) => {
			let n = u32::try_from(v)
				.map_err(|_| anyhow!("`{label}` value {v} is not a positive u32"))?;
			ensure!(n > 0, "`{label}` must be greater than 0");
			Ok(Some(n))
		}
	}
}

fn parse_opt_u32_policy_arg(args: &ItemArgs, named_key: &str, policy: &str) -> Result<Option<u32>> {
	let pos = if args.positional_count() > 0 {
		parse_positive_u32(args.arg::<Option<i128>>(0, policy)?, policy)?
	} else {
		None
	};
	let named = parse_positive_u32(args.named::<Option<i128>>(named_key)?, named_key)?;
	let named_max = if named_key != "max" {
		parse_positive_u32(args.named::<Option<i128>>("max")?, "max")?
	} else {
		None
	};
	let count = usize::from(pos.is_some())
		+ usize::from(named.is_some())
		+ usize::from(named_max.is_some());
	ensure!(count <= 1, "`{policy}` limit specified more than once");
	args.verify_unused()
		.with_context(|| format!("in overflow policy `{policy}`"))?;
	Ok(pos.or(named).or(named_max))
}

fn parse_overflow(val: Value) -> Result<OverflowSpec> {
	let item = val.into_item().ok_or_else(|| {
		anyhow!("expected overflow policy (`block`, `lag`, `conflate`, `compact`, or `coalesce`)")
	})?;
	ensure!(
		item.block.statements.is_empty(),
		"overflow policy takes no block"
	);
	let name = item
		.head_name()
		.ok_or_else(|| anyhow!("expected overflow policy name"))?;
	match name {
		"block" => {
			item.args.verify_unused()?;
			Ok(OverflowSpec::Block)
		}
		"conflate" => {
			item.args.verify_unused()?;
			Ok(OverflowSpec::Conflate)
		}
		"lag" => Ok(OverflowSpec::Lag(parse_opt_u32_policy_arg(
			&item.args, "max", "lag",
		)?)),
		"compact" => Ok(OverflowSpec::Compact(parse_opt_u32_policy_arg(
			&item.args, "max", "compact",
		)?)),
		"coalesce" => Ok(OverflowSpec::Coalesce(parse_opt_u32_policy_arg(
			&item.args,
			"max_bytes",
			"coalesce",
		)?)),
		other => bail!(
			"unknown overflow policy `{other}`, expected `block`, `lag`, `conflate`, `compact`, or `coalesce`"
		),
	}
}

fn parse_resume_flag(args: &ItemArgs, label: &str) -> Result<bool> {
	let mut resumable = false;
	if args.positional_count() > 0 {
		let flag: Ident = args.arg(0, "flag")?;
		ensure!(
			flag.as_str() == "resume",
			"unknown flag `{flag}` on `{label}`, expected `resume`"
		);
		resumable = true;
	}
	if let Some(r) = args.named::<Option<bool>>("resume")? {
		resumable |= r;
	}
	Ok(resumable)
}

struct ParsedStream {
	meta: StreamMeta,
	key_value: Option<Value>,
	cursor_value: Option<Value>,
}

/// Detects top-level `=> iterator(...) => T`, `=> watch(...) => T`, or `=> collection(Key: K, ...) => V`
/// on a request's response chain.
fn split_response_stream(
	mut chain: Vec<Value>,
	method_ns: &[Ident],
) -> Result<(Option<ParsedStream>, Vec<Value>)> {
	let Some(Value::Item(head)) = chain.first() else {
		return Ok((None, chain));
	};
	let head_name = head.name.item.as_str();
	let is_bifrost = head.name.path.is_empty()
		|| head.name.path.last().map(Ident::as_str) == Some("bifrostlink");
	if !is_bifrost || !matches!(head_name, "iterator" | "watch" | "collection") {
		return Ok((None, chain));
	}
	let Value::Item(stream_item) = chain.remove(0) else {
		unreachable!()
	};
	let kind_name = stream_item.name.item.as_str();
	ensure!(
		stream_item.block.statements.is_empty(),
		"`{kind_name}` takes no block"
	);
	let path_in_method = |item_name: &str| Path {
		absolute: true,
		path: method_ns.to_vec(),
		item: Ident::new(item_name),
	};

	let extract_value = |chain: Vec<Value>, args: &ItemArgs, label: &str| -> Result<Vec<Value>> {
		if !chain.is_empty() {
			Ok(chain)
		} else if let Some(val) = args.named::<Option<Value>>("Value")? {
			Ok(vec![val])
		} else {
			bail!("`{label}` response needs an item type (`=> {label} => T`)")
		}
	};

	match kind_name {
		"iterator" => {
			if stream_item.args.positional_count() > 0 {
				let flag: Ident = stream_item.args.arg(0, "iterator argument")?;
				if flag.as_str() == "resume" {
					bail!(
						"`iterator` requires a cursor type: `iterator(resume: CursorType)` (use `watch(resume)` or `collection(..., resume)` for cursorless resume)"
					);
				}
				bail!("unexpected positional argument `{flag}` on `iterator`");
			}
			let window = parse_positive_u32(
				stream_item.args.named::<Option<i128>>("window")?,
				"window",
			)?;
			let overflow = match stream_item.args.named::<Option<Value>>("overflow")? {
				Some(v) => parse_overflow(v)?,
				None => OverflowSpec::Block,
			};
			let cursor_value = stream_item.args.named::<Option<Value>>("resume")?;
			let resume = if cursor_value.is_some() {
				ResumeSpec::Cursor(path_in_method("StreamCursor"))
			} else {
				ResumeSpec::None
			};
			let resp_chain = extract_value(chain, &stream_item.args, "iterator")?;
			stream_item.args.verify_unused()?;
			Ok((
				Some(ParsedStream {
					meta: StreamMeta {
						kind: StreamKind::Iterator,
						window,
						overflow,
						resume,
					},
					key_value: None,
					cursor_value,
				}),
				resp_chain,
			))
		}
		"watch" => {
			let resumable = parse_resume_flag(&stream_item.args, "watch")?;
			let window = parse_positive_u32(
				stream_item.args.named::<Option<i128>>("window")?,
				"window",
			)?
			.or(Some(1));
			let resp_chain = extract_value(chain, &stream_item.args, "watch")?;
			stream_item.args.verify_unused()?;
			Ok((
				Some(ParsedStream {
					meta: StreamMeta {
						kind: StreamKind::Watch,
						window,
						overflow: OverflowSpec::Conflate,
						resume: if resumable {
							ResumeSpec::Stateless
						} else {
							ResumeSpec::None
						},
					},
					key_value: None,
					cursor_value: None,
				}),
				resp_chain,
			))
		}
		"collection" => {
			let key_value = stream_item
				.args
				.named::<Option<Value>>("Key")?
				.ok_or_else(|| {
					anyhow!("`collection` requires a `Key` type (`=> collection(Key: K) => V`)")
				})?;
			let resumable = parse_resume_flag(&stream_item.args, "collection")?;
			let window = parse_positive_u32(
				stream_item.args.named::<Option<i128>>("window")?,
				"window",
			)?;
			let max = parse_positive_u32(stream_item.args.named::<Option<i128>>("max")?, "max")?;
			let overflow = match stream_item.args.named::<Option<Value>>("overflow")? {
				Some(v) => {
					ensure!(
						max.is_none(),
						"`collection` cannot specify both `max` and `overflow`"
					);
					let spec = parse_overflow(v)?;
					ensure!(
						matches!(spec, OverflowSpec::Compact(_)),
						"`collection` only supports `overflow: compact(...)`"
					);
					spec
				}
				None => OverflowSpec::Compact(max),
			};
			let resp_chain = extract_value(chain, &stream_item.args, "collection")?;
			stream_item.args.verify_unused()?;
			Ok((
				Some(ParsedStream {
					meta: StreamMeta {
						kind: StreamKind::Collection {
							key: path_in_method("StreamKey"),
						},
						window,
						overflow,
						resume: if resumable {
							ResumeSpec::Stateless
						} else {
							ResumeSpec::None
						},
					},
					key_value: Some(key_value),
					cursor_value: None,
				}),
				resp_chain,
			))
		}
		_ => unreachable!(),
	}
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
	let mut resumable = false;
	if args.positional_count() > 1 {
		let flag: Ident = args.arg(1, &format!("{kind_label} flag"))?;
		ensure!(
			flag.as_str() == "resume",
			"unknown {kind_label} flag `{flag}`, expected `resume`"
		);
		ensure!(
			is_interface,
			"`resume` is only valid on an `interface`, not a `service`"
		);
		resumable = true;
	}
	if let Some(r) = args.named::<Option<bool>>("resume")? {
		ensure!(
			is_interface,
			"`resume` is only valid on an `interface`, not a `service`"
		);
		resumable |= r;
	}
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
		if kind_name == "resume" {
			ensure!(
				is_interface,
				"`resume` is only valid inside an `interface`, not a `service`"
			);
			ensure!(attrs.is_empty(), "`resume` takes no attributes");
			ensure!(chain.is_empty(), "`resume` takes no `=> type`");
			ensure!(
				method_item.block.statements.is_empty(),
				"`resume` takes no block"
			);
			method_item.args.verify_unused()?;
			resumable = true;
			continue;
		}
		let Item { args, block, .. } = method_item;
		let method: Ident = args.arg(0, "method name")?;
		let label = format!("{kind_name} {method}");
		let method_ns: Vec<Ident> = rpc_ns.iter().cloned().chain([method.clone()]).collect();
		let (kind, response_chain, extra_key, extra_cursor) = match kind_name.as_str() {
			"request" => {
				let (parsed_stream, resp_chain) = split_response_stream(chain, &method_ns)
					.with_context(|| format!("in the response of `{label}`"))?;
				let cancel_arg = args.named::<Option<bool>>("cancel")?;
				let is_stream = parsed_stream.is_some();
				if is_stream {
					ensure!(
						cancel_arg != Some(false),
						"`{label}`: streaming response requests are always cancellable"
					);
				}
				let cancel = if is_stream {
					true
				} else {
					cancel_arg.unwrap_or(false)
				};
				let bulk = args.named::<Option<bool>>("bulk")?.unwrap_or(false);
				let (stream_meta, key_val, cursor_val) = match parsed_stream {
					Some(ps) => (Some(ps.meta), ps.key_value, ps.cursor_value),
					None => (None, None, None),
				};
				(
					MethodKind::Request {
						cancel,
						bulk,
						stream: stream_meta,
					},
					resp_chain,
					key_val,
					cursor_val,
				)
			}
			"notification" => {
				ensure!(chain.is_empty(), "notification {method} has no response");
				(
					MethodKind::Notification {
						blocking: args.named::<Option<bool>>("blocking")?.unwrap_or(false),
						bulk: args.named::<Option<bool>>("bulk")?.unwrap_or(false),
					},
					vec![],
					None,
					None,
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
		if let Some(k) = &extra_key {
			check_shadowing(k).with_context(|| format!("in the Key type of `{label}`"))?;
		}
		if let Some(c) = &extra_cursor {
			check_shadowing(c).with_context(|| format!("in the resume cursor of `{label}`"))?;
		}
		let field_block = Block {
			attributes: block.attributes,
			statements: field_statements,
			root: block.root,
		};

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
		if let Some(key_val) = extra_key {
			defs.push(Statement::simple(vec![
				Value::Item(item("def", "StreamKey", Block::default())),
				key_val,
			]));
			messages.push(path("StreamKey"));
		}
		if let Some(cursor_val) = extra_cursor {
			defs.push(Statement::simple(vec![
				Value::Item(item("def", "StreamCursor", Block::default())),
				cursor_val,
			]));
			messages.push(path("StreamCursor"));
		}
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
	let thrown: Vec<ThrowsEntry> = service_throws
		.iter()
		.chain(methods.iter().flat_map(|m| m.throws.iter()))
		.cloned()
		.collect();
	lowered.extend(crate::error::thrown_output(&thrown));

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
			resumable,
			rpc_ns_ident,
			cap_type,
			throws: service_throws,
			methods,
		}),
		paths,
	})
}
