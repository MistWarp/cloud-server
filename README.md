# MistWarp cloud variable server

Keeps the ☁ variables of a project in sync between everyone playing it, and remembers them for next time.

This is a Rust port of [Droplet](https://github.com/TurboWarp/cloud-variables), the cloud variable server by Thomas Weber and TurboWarp, from commit `4b7ec0c740caf2d08eaaf465d9b4337cee8ff2d4`. The design, admin page, message format and file format are theirs. It speaks the same protocol, so players and libraries made for TurboWarp's server work with it. [What is different](docs/differences.md).

Its home page shows how many people are playing right now, with live totals for the whole server and nothing about any one project or player.

## Run it

```sh
cargo build --release
PORT=9080 DATA_DIRECTORY=./data ./target/release/cloud-server
```

It only listens on this machine, so put a tunnel or a reverse proxy in front of it and set `TRUST_PROXY=true`. [Settings, saved values, installing and updating](docs/running.md).

## Test it

```sh
cargo test
DROPLET=/path/to/droplet cargo test --test compare -- --ignored --nocapture
cargo run --release --features load --bin cloud-load
```

The second command runs a real Droplet next to this server, sends both the same messages and compares every answer. The third puts a server on this machine under load.

## License

MIT, like Droplet. Copyright (c) 2020-2026 Thomas Weber. See [LICENSE](LICENSE).
