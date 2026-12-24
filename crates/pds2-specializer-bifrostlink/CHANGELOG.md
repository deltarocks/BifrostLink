# Changelog

<!-- bureaucrate goes here -->

## [v0.3.6] 2026-12-24

### Added features

- Optional noise encryption

## [v0.3.5] 2026-12-24

### Added features

- Bifrostlink-pds2, compiler with the service definitions

## [v0.3.4] 2026-12-23

### Other changes

- refactor: Drop remaining string builders

### Dependencies

- Updated `pds2-core` to 0.4.4
- Updated `pds2-specializer-bytes` to 0.3.4
- Updated `pds2-specializer-protodef` to 0.3.4

## [v0.3.3] 2026-12-23

### Dependencies

- Updated `pds2-core` to 0.4.3
- Updated `pds2-specializer-bytes` to 0.3.3
- Updated `pds2-specializer-protodef` to 0.3.3

## [v0.3.2] 2026-12-22

### Added features

#### Codec ir

refactor: use codec ir for lean
refactor: view rust repr
refactor: use codec ir for rust
refactor: struct ir

### Other features

- Unodirectional pipes
- Errors in pds core

### Other changes

- refactor: Drop DataShape in favor of ir
- refactor: Deduplicate logic

### Dependencies

- Updated `pds2-core` to 0.4.2
- Updated `pds2-specializer-bytes` to 0.3.2
- Updated `pds2-specializer-protodef` to 0.3.2

## [v0.3.1] 2026-12-17

### Added features

- Backed IO

### Dependencies

- Updated `pds2-core` to 0.4.1
- Updated `pds2-specializer-bytes` to 0.3.1
- Updated `pds2-specializer-protodef` to 0.3.1

## [v0.3.0] 2026-12-17

### Breaking changes

- Repr/codec split

### Added features

- Repr/codec split

### Dependencies

- Updated `pds2-core` to 0.4.0
- Updated `pds2-specializer-bytes` to 0.3.0
- Updated `pds2-specializer-protodef` to 0.3.0

## [v0.2.5] 2026-12-17

### Added features

- Le scalars, fixed arrays

### Dependencies

- Updated `pds2-core` to 0.3.5
- Updated `pds2-specializer-bytes` to 0.2.5
- Updated `pds2-specializer-protodef` to 0.2.5

## [v0.2.4] 2026-12-16

### Added features

- Capabilities

### Dependencies

- Updated `pds2-core` to 0.3.4
- Updated `pds2-specializer-bytes` to 0.2.4
- Updated `pds2-specializer-protodef` to 0.2.4

## [v0.2.3] 2026-12-16

### Added features

- Nested streams

### Dependencies

- Updated `pds2-core` to 0.3.3
- Updated `pds2-specializer-bytes` to 0.2.3
- Updated `pds2-specializer-protodef` to 0.2.3

## [v0.2.2] 2026-12-16

### Added features

- Stream and typed errors

### Dependencies

- Updated `pds2-core` to 0.3.2
- Updated `pds2-specializer-bytes` to 0.2.2
- Updated `pds2-specializer-protodef` to 0.2.2

## [v0.2.1] 2026-12-09

### Dependencies

- Updated `pds2-core` to 0.3.1
- Updated `pds2-specializer-bytes` to 0.2.1
- Updated `pds2-specializer-protodef` to 0.2.1

## [v0.2.0] 2026-12-09

### Breaking changes

- Import statement
- Namespace specializers and encodings by library
- Demote test statement to custom def

### Added features

- Bitstrings
- Import statement
- Namespace specializers and encodings by library
- Aliases forward use-site arguments, types and bodies

### Bugfixes

- Response closure

### Other changes

- refactor: Demote test statement to custom def

### Dependencies

- Updated `pds2-core` to 0.3.0
- Updated `pds2-specializer-bytes` to 0.2.0
- Updated `pds2-specializer-protodef` to 0.2.0

## [v0.1.4] 2026-12-05

### Added features

- Reduce codegen output drifts

### Dependencies

- Updated `pds2-core` to 0.2.2
- Updated `pds2-specializer-bytes` to 0.1.4
- Updated `pds2-specializer-protodef` to 0.1.4

## [v0.1.3] 2026-11-24

### Added features

- Disable fmt for codegen outut
- Pretty generated code
- Use import type for types

### Dependencies

- Updated `pds2-core` to 0.2.1
- Updated `pds2-specializer-bytes` to 0.1.3
- Updated `pds2-specializer-protodef` to 0.1.3

## [v0.1.2] 2026-11-24

### Added features

#### Types in module packages

A package written with `--module` may hold types, generated into its module
next to the definition output, which is what a `service` lowers to. Types
outside packages that use them move into the module too, and anything else
using a module package type fails to generate.

### Other features

- TypeScript codegen

### Dependencies

- Updated `pds2-core` to 0.2.0
- Updated `pds2-specializer-bytes` to 0.1.2
- Updated `pds2-specializer-protodef` to 0.1.2

## [v0.1.1] 2026-11-22

### Other changes

- refactor: Switch to 2024 edition

### Dependencies

- Updated `pds2-core` to 0.1.1
- Updated `pds2-specializer-bytes` to 0.1.1
- Updated `pds2-specializer-protodef` to 0.1.1
