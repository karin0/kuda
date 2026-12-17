# Kuda

[docs/design.md](docs/design.md) records the design of the bot and the contract with
the Bot API server it relies on.

`tests/flow.rs` runs the built bot against a stand-in for the Bot API server, which
keeps the bot's files in a directory of the test and answers `getFile` when the test
says so. A test of what the owner sees or of what lands in the download directory goes
there. A test of a pure function goes beside it in its module.

## Checks

`./check.sh` runs every check. The lint levels are in `Cargo.toml`, so a bare
`cargo clippy` enforces the same set.
