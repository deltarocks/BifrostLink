use genco::quote;
use pds2_core::specializer::{Direction, Facets, Registry, RustShared, TsDefault};
use pds2_specializer_bytes::register_encoder;

mod cap;
mod error;
mod iterator;
mod pipe;
mod resource;
mod result;
mod service;

pub use error::{ErrorData, ThrowsData, ThrowsEntry, error_id};
pub use service::{
	Method, MethodKind, OverflowSpec, ResumeSpec, ServiceData, StreamKind, StreamMeta, service_id,
};

fn register_facets(reg: &mut Facets) {
	reg.register_layout("resource", resource::ResourceNative);
	reg.register_codegen::<pds2_core::specializer::RustDefault>("resource", resource::ResourceNative);
	reg.register_codegen::<pds2_core::specializer::RustShared>("resource", resource::ResourceNative);
	reg.register_codegen::<pds2_core::specializer::RustView>("resource", resource::ResourceNative);
	reg.register_functions::<pds2_specializer_bytes::Bytes, pds2_core::specializer::RustDefault>("resource", resource::ResourceNative);
	reg.register_functions::<pds2_specializer_bytes::Bytes, pds2_core::specializer::RustShared>("resource", resource::ResourceNative);
	reg.register_functions::<pds2_specializer_bytes::Bytes, pds2_core::specializer::RustView>("resource", resource::ResourceNative);
	reg.register_codegen::<pds2_core::specializer::TsDefault>("resource", resource::ResourceNative);
	reg.register_functions::<pds2_specializer_bytes::Bytes, pds2_core::specializer::TsDefault>("resource", resource::ResourceNative);
	register_encoder(reg, "resource", resource::ResourceNative);
	reg.register_layout("pipe", pipe::PipeNative);
	reg.register_codegen::<pds2_core::specializer::RustDefault>("pipe", pipe::PipeNative);
	reg.register_codegen::<pds2_core::specializer::RustShared>("pipe", pipe::PipeNative);
	reg.register_codegen::<pds2_core::specializer::RustView>("pipe", pipe::PipeNative);
	reg.register_functions::<pds2_specializer_bytes::Bytes, pds2_core::specializer::RustDefault>("pipe", pipe::PipeNative);
	reg.register_functions::<pds2_specializer_bytes::Bytes, pds2_core::specializer::RustShared>("pipe", pipe::PipeNative);
	reg.register_functions::<pds2_specializer_bytes::Bytes, pds2_core::specializer::RustView>("pipe", pipe::PipeNative);
	reg.register_codegen::<pds2_core::specializer::TsDefault>("pipe", pipe::PipeNative);
	reg.register_functions::<pds2_specializer_bytes::Bytes, pds2_core::specializer::TsDefault>("pipe", pipe::PipeNative);
	register_encoder(reg, "pipe", pipe::PipeNative);
	reg.register_layout("iterator", iterator::IteratorNative);
	reg.register_codegen::<pds2_core::specializer::RustDefault>("iterator", iterator::IteratorNative);
	reg.register_codegen::<pds2_core::specializer::RustShared>("iterator", iterator::IteratorNative);
	reg.register_codegen::<pds2_core::specializer::RustView>("iterator", iterator::IteratorNative);
	reg.register_functions::<pds2_specializer_bytes::Bytes, pds2_core::specializer::RustDefault>("iterator", iterator::IteratorNative);
	reg.register_functions::<pds2_specializer_bytes::Bytes, pds2_core::specializer::RustShared>("iterator", iterator::IteratorNative);
	reg.register_functions::<pds2_specializer_bytes::Bytes, pds2_core::specializer::RustView>("iterator", iterator::IteratorNative);
	reg.register_codegen::<pds2_core::specializer::TsDefault>("iterator", iterator::IteratorNative);
	reg.register_functions::<pds2_specializer_bytes::Bytes, pds2_core::specializer::TsDefault>("iterator", iterator::IteratorNative);
	register_encoder(reg, "iterator", iterator::IteratorNative);
	for name in ["watch", "collection"] {
		let facet = iterator::ResponseOnlyNative(name);
		reg.register_layout(name, facet);
		reg.register_codegen::<pds2_core::specializer::RustDefault>(name, facet);
		reg.register_codegen::<pds2_core::specializer::RustShared>(name, facet);
		reg.register_codegen::<pds2_core::specializer::RustView>(name, facet);
		reg.register_functions::<pds2_specializer_bytes::Bytes, pds2_core::specializer::RustDefault>(name, facet);
		reg.register_functions::<pds2_specializer_bytes::Bytes, pds2_core::specializer::RustShared>(name, facet);
		reg.register_functions::<pds2_specializer_bytes::Bytes, pds2_core::specializer::RustView>(name, facet);
		reg.register_codegen::<pds2_core::specializer::TsDefault>(name, facet);
		reg.register_functions::<pds2_specializer_bytes::Bytes, pds2_core::specializer::TsDefault>(name, facet);
		register_encoder(reg, name, facet);
	}
	reg.register_layout("cap", cap::CapNative);
	reg.register_codegen::<pds2_core::specializer::RustDefault>("cap", cap::CapNative);
	reg.register_codegen::<pds2_core::specializer::RustShared>("cap", cap::CapNative);
	reg.register_codegen::<pds2_core::specializer::RustView>("cap", cap::CapNative);
	reg.register_functions::<pds2_specializer_bytes::Bytes, pds2_core::specializer::RustDefault>("cap", cap::CapNative);
	reg.register_functions::<pds2_specializer_bytes::Bytes, pds2_core::specializer::RustShared>("cap", cap::CapNative);
	reg.register_functions::<pds2_specializer_bytes::Bytes, pds2_core::specializer::RustView>("cap", cap::CapNative);
	reg.register_codegen::<pds2_core::specializer::TsDefault>("cap", cap::CapNative);
	reg.register_functions::<pds2_specializer_bytes::Bytes, pds2_core::specializer::TsDefault>("cap", cap::CapNative);
	register_encoder(reg, "cap", cap::CapNative);
	for native in ["resource", "pipe", "iterator", "cap"] {
		reg.register_requirement::<pds2_specializer_bytes::Bytes, RustShared>(native, Direction::Input, |_| {
			quote!(::bifrostlink::pds::DecodeBacking)
		});
		reg.register_requirement::<pds2_specializer_bytes::Bytes, RustShared>(native, Direction::Output, |_| {
			quote!(::bifrostlink::pds::EncodeSink)
		});
		reg.register_requirement::<pds2_specializer_bytes::Bytes, TsDefault>(native, Direction::Input, |names| {
			names.runtime_type("DecodeInput")
		});
		reg.register_requirement::<pds2_specializer_bytes::Bytes, TsDefault>(native, Direction::Output, |names| {
			names.runtime_type("EncodeOutput")
		});
	}
	reg.register_requirement::<pds2_specializer_bytes::Bytes, RustShared>("resource", Direction::Size, |_| {
		quote!(::bifrostlink::pds::EncodeSink)
	});
	reg.register_requirement::<pds2_specializer_bytes::Bytes, TsDefault>("resource", Direction::Size, |names| {
		names.runtime_type("EncodeOutput")
	});
	reg.register_layout("result", result::ResultNative);
	reg.register_codegen::<pds2_core::specializer::RustDefault>("result", result::ResultNative);
	reg.register_codegen::<pds2_core::specializer::RustShared>("result", result::ResultNative);
	reg.register_codegen::<pds2_core::specializer::RustView>("result", result::ResultNative);
	reg.register_functions::<pds2_specializer_bytes::Bytes, pds2_core::specializer::RustDefault>("result", result::ResultNative);
	reg.register_functions::<pds2_specializer_bytes::Bytes, pds2_core::specializer::RustShared>("result", result::ResultNative);
	reg.register_functions::<pds2_specializer_bytes::Bytes, pds2_core::specializer::RustView>("result", result::ResultNative);
	reg.register_codegen::<pds2_core::specializer::TsDefault>("result", result::ResultNative);
	reg.register_functions::<pds2_specializer_bytes::Bytes, pds2_core::specializer::TsDefault>("result", result::ResultNative);
	register_encoder(reg, "result", result::ResultNative);
}

pub fn register(reg: &mut Registry) {
	reg.register_definition("service", service::Service);
	reg.register_definition("interface", service::Interface);
	reg.override_definition("error", error::ErrorDef);
	reg.register_definition("throws", error::ThrowsDef);
	let library = reg.library("bifrostlink");
	library.set_prelude(include_str!("../prelude.pds"));
	register_facets(library);
}
