use pds2_cli::CoreCommand;
use pds2_cli::clap::{self, Parser};
use pds2_core::specializer::Registry;

#[derive(Parser)]
enum Opts {
	#[command(flatten)]
	Core(CoreCommand),
}

fn registry() -> Registry {
	let mut reg = Registry::default();
	pds2_specializer_bytes::register(&mut reg);
	pds2_specializer_bits::register(&mut reg);
	pds2_specializer_generic::register(&mut reg);
	pds2_specializer_protodef::register(&mut reg);
	pds2_specializer_protobuf::register(&mut reg);
	pds2_specializer_csn1::register(&mut reg);
	pds2_specializer_bifrostlink::register(&mut reg);
	pds2_specializer_asn1::register(&mut reg);
	reg
}

fn main() {
	pds2_cli::main(|| {
		let Opts::Core(cmd) = Opts::parse();
		cmd.run(&registry())
	})
}
