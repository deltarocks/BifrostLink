use anyhow::Result;
use pds2_core::ast::{Attributes, Ident, Item, Path, Value};
use pds2_core::definition::{Definition, DefinitionUse, ExtraModule, LowerCtx, Lowered};
use pds2_core::generator::typescript::TypescriptFiles;
use pds2_core::generator::rust::DefinitionRustCtx;
use pds2_core::mir;
use pds2_core::specializer::Registry;
use sha3::{Digest, Sha3_256};

use crate::error::ThrowsEntry;

pub(crate) mod ir;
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

pub fn service_id(full_name: &str) -> u32 {
	let digest = Sha3_256::digest(full_name.as_bytes());
	u32::from_be_bytes([digest[0], digest[1], digest[2], digest[3]])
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
		ir::resolve(all, types)?;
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
		files: &mut TypescriptFiles,
	) -> Result<()> {
		typescript::generate(uses, all, types, files, false)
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
		ir::resolve(all, types)?;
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
		files: &mut TypescriptFiles,
	) -> Result<()> {
		typescript::generate(uses, all, types, files, true)
	}
}
