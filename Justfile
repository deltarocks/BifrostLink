pds2 := "cargo run --quiet -p bifrostlink-pds2 --"
schema := "crates/bifrostlink/schema/bifrostlink.pds"
test_schema := "crates/bifrostlink/src/testing/test.pds"
ts_out := "ts/bifrostlink/generated"
ts_test_out := "ts/bifrostlink/testing/generated"

gen:
	rm -rf {{ts_out}} {{ts_test_out}}
	{{pds2}} compile {{schema}} typescript --to {{ts_out}}
	{{pds2}} compile {{test_schema}} typescript --to {{ts_test_out}}

check-gen:
	rm -rf target/gen-check
	mkdir -p target/gen-check/ts target/gen-check/ts-testing
	{{pds2}} compile {{schema}} typescript --to target/gen-check/ts
	{{pds2}} compile {{test_schema}} typescript --to target/gen-check/ts-testing
	diff -r {{ts_out}} target/gen-check/ts
	diff -r {{ts_test_out}} target/gen-check/ts-testing

prove:
	rm -rf target/proofs
	{{pds2}} compile {{schema}} lean --to target/proofs
	lean target/proofs/model/Model.lean

remowt:
	rm -rf target/remowt
	mkdir -p target/remowt
	echo 'edition = "2024"' > target/remowt/rustfmt.toml
	{{pds2}} compile crates/pds2-specializer-bifrostlink/tests/remowt.pds rust --to target/remowt
	rustfmt --check target/remowt/mod.rs

test: prove remowt
	cargo test --workspace
	RUSTFLAGS="--cfg madsim" CARGO_TARGET_DIR=target/madsim cargo test -p bifrostlink --lib
	cargo build -p bifrostlink-interop
	deno test --allow-run --allow-read --allow-env --allow-net=127.0.0.1 ts

sim seeds="500" seed="1":
	MADSIM_TEST_SEED={{seed}} MADSIM_TEST_NUM={{seeds}} MADSIM_TEST_JOBS={{num_cpus()}} RUSTFLAGS="--cfg madsim" CARGO_TARGET_DIR=target/madsim cargo test -p bifrostlink --lib sim::

sim-determinism seed="1":
	MADSIM_TEST_SEED={{seed}} MADSIM_TEST_CHECK_DETERMINISM=1 RUSTFLAGS="--cfg madsim" CARGO_TARGET_DIR=target/madsim cargo test -p bifrostlink --lib

errors:
	rm -rf target/errors
	{{pds2}} compile crates/bifrostlink/schema/errors.pds import-library --to target/errors/import
	{{pds2}} compile crates/bifrostlink/schema/errors.pds typescript --to target/errors/ts
	rm -rf ts/bifrostlink/errors
	mv target/errors/ts ts/bifrostlink/errors
