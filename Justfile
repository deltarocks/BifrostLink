pds2 := "cargo run -q --manifest-path ../pds2/Cargo.toml --"
schema := "crates/bifrostlink/schema/bifrostlink.pds"
test_schema := "crates/bifrostlink/src/testing/test.pds"
out := "crates/bifrostlink/src/generated"
test_out := "crates/bifrostlink/src/testing/generated"

gen:
	rm -rf {{out}} {{test_out}}
	{{pds2}} compile {{schema}} rust --to {{out}} --view ''
	{{pds2}} compile {{test_schema}} rust --to {{test_out}}

check-gen:
	rm -rf target/gen-check
	mkdir -p target/gen-check/lib target/gen-check/testing
	cp .rustfmt.toml target/gen-check/rustfmt.toml
	echo 'edition = "2021"' >> target/gen-check/rustfmt.toml
	{{pds2}} compile {{schema}} rust --to target/gen-check/lib --view ''
	{{pds2}} compile {{test_schema}} rust --to target/gen-check/testing
	diff -r {{out}} target/gen-check/lib
	diff -r {{test_out}} target/gen-check/testing
