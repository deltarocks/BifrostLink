use genco::quote;
use pds2_core::specializer::{Direction, Facets, Registry, RustShared, TsDefault};
use pds2_specializer_bytes::Bytes;

mod cap;
mod error;
mod iterator;
mod pipe;
mod resource;
mod result;
mod runtime;
mod service;

pub use error::{ErrorData, ThrowsData, ThrowsEntry, error_id};
pub use service::{
	Method, MethodKind, OverflowSpec, ResumeSpec, ServiceData, StreamKind, StreamMeta, service_id,
};

fn register_facets(reg: &mut Facets) {
	runtime::register(
		reg,
		"resource",
		resource::ResourceNative,
		"resources exist only at runtime",
	);
	runtime::register(
		reg,
		"pipe",
		pipe::PipeNative,
		"pipes exist only at runtime",
	);
	runtime::register(
		reg,
		"iterator",
		iterator::IteratorNative,
		"iterators exist only at runtime",
	);
	for name in ["watch", "collection"] {
		runtime::register(
			reg,
			name,
			iterator::ResponseOnlyNative(name),
			"response-only streams exist only at runtime",
		);
	}
	runtime::register(
		reg,
		"cap",
		cap::CapNative,
		"capabilities exist only at runtime",
	);
	runtime::register(
		reg,
		"result",
		result::ResultNative,
		"result values exist only at runtime",
	);
	for native in ["resource", "pipe", "iterator", "cap"] {
		reg.register_requirement::<Bytes, RustShared>(native, Direction::Input, |_| {
			quote!(::bifrostlink::pds::DecodeBacking)
		});
		reg.register_requirement::<Bytes, RustShared>(native, Direction::Output, |_| {
			quote!(::bifrostlink::pds::EncodeSink)
		});
		reg.register_requirement::<Bytes, TsDefault>(native, Direction::Input, |names| {
			names.runtime_type("DecodeInput")
		});
		reg.register_requirement::<Bytes, TsDefault>(native, Direction::Output, |names| {
			names.runtime_type("EncodeOutput")
		});
	}
	reg.register_requirement::<Bytes, RustShared>("resource", Direction::Size, |_| {
		quote!(::bifrostlink::pds::EncodeSink)
	});
	reg.register_requirement::<Bytes, TsDefault>("resource", Direction::Size, |names| {
		names.runtime_type("EncodeOutput")
	});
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
