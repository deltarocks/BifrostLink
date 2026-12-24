fn main() -> pds2_build::Result<()> {
	let mut reg = pds2_build::Registry::default();
	pds2_specializer_bytes::register(&mut reg);
	pds2_specializer_bits::register(&mut reg);
	pds2_specializer_generic::register(&mut reg);
	pds2_specializer_protobuf::register(&mut reg);
	pds2_specializer_protodef::register(&mut reg);
	pds2_specializer_csn1::register(&mut reg);
	pds2_specializer_bifrostlink::register(&mut reg);
	pds2_build::compile("schema/errors.pds", &reg)?;
	pds2_build::compile("schema/bifrostlink.pds", &reg)?;
	pds2_build::compile("schema/hello.pds", &reg)?;
	pds2_build::compile("src/testing/test.pds", &reg)
}
