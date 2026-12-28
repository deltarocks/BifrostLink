pds2 := "cargo run --quiet -p bifrostlink-pds2 --"
schema := "crates/bifrostlink/schema/bifrostlink.pds"

gen:
	pnpm run generate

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

test: prove remowt gen
	cargo test --workspace
	RUSTFLAGS="--cfg madsim" CARGO_TARGET_DIR=target/madsim cargo test -p bifrostlink --lib
	cargo build -p bifrostlink-interop
	pnpm -C ts/bifrostlink-noise run wasmbuild
	deno test --allow-run --allow-read --allow-write --allow-env --allow-net ts

sim seeds="500" seed="1":
	MADSIM_TEST_SEED={{seed}} MADSIM_TEST_NUM={{seeds}} MADSIM_TEST_JOBS={{num_cpus()}} RUSTFLAGS="--cfg madsim" CARGO_TARGET_DIR=target/madsim cargo test -p bifrostlink --lib sim::

sim-determinism seed="1":
	MADSIM_TEST_SEED={{seed}} MADSIM_TEST_CHECK_DETERMINISM=1 RUSTFLAGS="--cfg madsim" CARGO_TARGET_DIR=target/madsim cargo test -p bifrostlink --lib

errors:
	{{pds2}} compile crates/bifrostlink/schema/errors.pds import-library --to target/errors/import
