# Changelog

<!-- bureaucrate goes here -->

## [v0.6.9] 2026-12-24

### Added features

- Rpc::set_pipe_grace
- Optional noise encryption

### Dependencies

- Updated `pds2-specializer-bifrostlink` to 0.3.6

## [v0.6.8] 2026-12-24

### Added features

- Codec errors

### Other changes

- Update codegenerated
- build: Generate rust code in build.rs

### Dependencies

- Updated `pds2-specializer-bifrostlink` to 0.3.5

## [v0.6.7] 2026-12-17

### Other changes

- refactor: Implement features in pds2

## [v0.6.6] 2026-12-16

### Added features

- Capabilities

## [v0.6.5] 2026-12-16

### Added features

- Stream and typed errors
- Nested streams

### Other changes

- perf: Reduce overhead of buffer serialization

## [v0.6.4] 2026-12-09

### Other changes

- build: Update dependencies

## [v0.6.3] 2026-12-09

### Other changes

- build: Update pds2

## [v0.6.2] 2026-11-30

### Added features

- Forget an address

## [v0.6.1] 2026-11-30

### Added features

- Route export policy and reachability events

### Other changes

- test: Route policy and reachability

## [v0.6.0] 2026-11-29

### Breaking changes

- Replace_direct

### Added features

- Replace_direct

### Bugfixes

- Tell the offerer when a brokered join is abandoned

### Other changes

- refactor: Switch to rand
- test: Madsim

## [v0.5.0] 2026-11-28

### Breaking changes

- Address peers by per-link index

### Added features

- Address peers by per-link index
- Route import and transit policy in Config
- Brokered pipe ends

## [v0.4.0] 2026-11-24

### Breaking changes

- Backpressure for inbound packets and slow peers

### Added features

- Backpressure for inbound packets and slow peers

## [v0.4.0] 2026-11-24

### Breaking changes

- Backpressure for inbound packets and slow peers

### Added features

- Backpressure for inbound packets and slow peers

## [v0.3.0] 2026-11-23

### Breaking changes

- Path-vector routing
- Match responses by a per-requester request id
- Pds2 wire format and generated services

### Added features

- Path-vector routing
- Pds2 wire format and generated services
- Pipes
- Sans-io pipe session
- Prioritise control messages over bulk data
- Session pipes
- Inband datagrams
- Take turns between pipes in the bulk queue
- Adaptive pipe windows
- Delay-based limit for inband pipes

### Bugfixes

- Attribute forward failure to the request target
- Do not advertise a peer to itself
- Match responses by a per-requester request id

### Other changes

- build: Update dependencies
- build: Prepare for publishing
