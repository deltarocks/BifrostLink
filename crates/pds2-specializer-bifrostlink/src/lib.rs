use genco::lang::Rust;
use pds2_core::lang::JavaScript;
use pds2_core::specializer::{Facets, Registry};
use pds2_specializer_bytes::register_encoder;

mod cap;
mod error;
mod iterator;
mod pipe;
mod resource;
mod result;
mod service;

pub use error::{ErrorData, ThrowsData, ThrowsEntry, error_id};
pub use service::{Method, MethodKind, ServiceData, service_id};

fn register_facets(reg: &mut Facets) {
	reg.register_layout("resource", resource::ResourceNative);
	reg.register_codegen::<Rust>("resource", resource::ResourceNative);
	reg.register_codegen::<JavaScript>("resource", resource::ResourceNative);
	register_encoder(reg, "resource", resource::ResourceNative);
	reg.register_layout("pipe", pipe::PipeNative);
	reg.register_codegen::<Rust>("pipe", pipe::PipeNative);
	reg.register_codegen::<JavaScript>("pipe", pipe::PipeNative);
	register_encoder(reg, "pipe", pipe::PipeNative);
	reg.register_layout("iterator", iterator::IteratorNative);
	reg.register_codegen::<Rust>("iterator", iterator::IteratorNative);
	reg.register_codegen::<JavaScript>("iterator", iterator::IteratorNative);
	register_encoder(reg, "iterator", iterator::IteratorNative);
	reg.register_layout("cap", cap::CapNative);
	reg.register_codegen::<Rust>("cap", cap::CapNative);
	reg.register_codegen::<JavaScript>("cap", cap::CapNative);
	register_encoder(reg, "cap", cap::CapNative);
	reg.register_layout("result", result::ResultNative);
	reg.register_codegen::<Rust>("result", result::ResultNative);
	reg.register_codegen::<JavaScript>("result", result::ResultNative);
	register_encoder(reg, "result", result::ResultNative);
}

pub fn register(reg: &mut Registry) {
	reg.register_definition("service", service::Service);
	reg.register_definition("interface", service::Interface);
	reg.register_definition("error", error::ErrorDef);
	reg.register_definition("throws", error::ThrowsDef);
	let library = reg.library("bifrostlink");
	library.set_prelude(include_str!("../prelude.pds"));
	register_facets(library);
}
