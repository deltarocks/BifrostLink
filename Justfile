pds2 := "pds2"
schema := "crates/bifrostlink/schema/bifrostlink.pds"
test_schema := "crates/bifrostlink/src/testing/test.pds"
out := "crates/bifrostlink/src/generated"
test_out := "crates/bifrostlink/src/testing/generated"
ts_out := "ts/bifrostlink/generated"
ts_test_out := "ts/bifrostlink/testing/generated"
lean_out := "crates/bifrostlink/proofs"

gen:
	rm -rf {{out}} {{test_out}} {{ts_out}} {{ts_test_out}} {{lean_out}}
	{{pds2}} compile {{schema}} lean --to {{lean_out}}
	{{pds2}} compile {{schema}} rust --to {{out}}
	{{pds2}} compile {{test_schema}} rust --to {{test_out}}
	{{pds2}} compile {{schema}} typescript --to {{ts_out}}
	{{pds2}} compile {{test_schema}} typescript --to {{ts_test_out}}

check-gen:
	rm -rf target/gen-check
	mkdir -p target/gen-check/lib target/gen-check/testing target/gen-check/ts target/gen-check/ts-testing target/gen-check/lean
	{{pds2}} compile {{schema}} lean --to target/gen-check/lean
	diff -r {{lean_out}} target/gen-check/lean
	cp .rustfmt.toml target/gen-check/rustfmt.toml
	echo 'edition = "2021"' >> target/gen-check/rustfmt.toml
	{{pds2}} compile {{schema}} rust --to target/gen-check/lib
	{{pds2}} compile {{test_schema}} rust --to target/gen-check/testing
	{{pds2}} compile {{schema}} typescript --to target/gen-check/ts
	{{pds2}} compile {{test_schema}} typescript --to target/gen-check/ts-testing
	diff -r {{out}} target/gen-check/lib
	diff -r {{test_out}} target/gen-check/testing
	diff -r {{ts_out}} target/gen-check/ts
	diff -r {{ts_test_out}} target/gen-check/ts-testing

prove:
	lean {{lean_out}}/model/Model.lean

test: prove
	cargo test --workspace
	RUSTFLAGS="--cfg madsim" CARGO_TARGET_DIR=target/madsim cargo test -p bifrostlink --lib
	cargo build -p bifrostlink-ports --example interop_peer
	deno test --allow-run --allow-read --allow-env --allow-net=127.0.0.1 ts

sim seeds="500" seed="1":
	MADSIM_TEST_SEED={{seed}} MADSIM_TEST_NUM={{seeds}} MADSIM_TEST_JOBS={{num_cpus()}} RUSTFLAGS="--cfg madsim" CARGO_TARGET_DIR=target/madsim cargo test -p bifrostlink --lib sim::

sim-determinism seed="1":
	MADSIM_TEST_SEED={{seed}} MADSIM_TEST_CHECK_DETERMINISM=1 RUSTFLAGS="--cfg madsim" CARGO_TARGET_DIR=target/madsim cargo test -p bifrostlink --lib

errors:
	rm -rf target/errors
	{{pds2}} compile crates/bifrostlink/schema/errors.pds rust --to target/errors/rust
	{{pds2}} compile crates/bifrostlink/schema/errors.pds import-library --to target/errors/import
	{{pds2}} compile crates/bifrostlink/schema/errors.pds typescript --to target/errors/ts
	rm -rf crates/bifrostlink/src/errors ts/bifrostlink/errors
	mv target/errors/rust crates/bifrostlink/src/errors
	mv target/errors/ts ts/bifrostlink/errors
