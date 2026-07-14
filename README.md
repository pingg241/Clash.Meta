# FlClash Meta Core

This repository contains the customized Meta core used by
[FlClash Fix](https://github.com/pingg241/Flclash_fix).

It is based on [MetaCubeX/mihomo](https://github.com/MetaCubeX/mihomo) and the
FlClash core integration maintained by
[chen08209/Clash.Meta](https://github.com/chen08209/Clash.Meta). It is not an
official MetaCubeX repository or release.

## Why This Fork Exists

The core is maintained separately so every FlClash build can reference an
exact, publicly available source revision. Changes focus on correctness under
failure, bounded resource usage, and reliable application lifecycle handling.

## Notable Changes

- Transactional configuration apply and rollback across proxies, rules, DNS,
  NTP, providers, listeners, TUN, routes, and Geo updaters.
- Idempotent runtime start and stop behavior with partial-start cleanup.
- Atomic TCP/UDP listener startup so partial bind failures cannot report
  success.
- Bounded controller request bodies, header/body timeouts, WebSocket write
  deadlines, and explicit connection cleanup.
- Correct propagation of updater, connection close, and runtime errors instead
  of returning successful responses containing error strings.
- Race and lifecycle fixes for Vision, AnyTLS, DNS, listeners, NTP, Geo update,
  and memory accounting.
- A local `smux` fork that fixes asynchronous caller-buffer ownership and
  blocked-write shutdown behavior.
- Hardened Darwin TUN helper protocol and file-descriptor ownership handling.

## Build

Requirements:

- Go 1.20 or newer
- Git submodules initialized when building through the FlClash repository

```bash
go mod download
go test ./...
go build ./...
```

Build with the gVisor TUN stack:

```bash
go build -tags with_gvisor
```

The FlClash application build uses the root repository's `setup.dart` and
build-tool integration rather than invoking this module directly.

## Upstream Documentation

- [Mihomo documentation](https://wiki.metacubex.one/)
- [Configuration example](https://github.com/MetaCubeX/mihomo/blob/Alpha/docs/config.yaml)
- [REST API documentation](https://wiki.metacubex.one/api/)

## License

This repository remains licensed under GPL-3.0. Original copyright, license,
and attribution files are retained. Binary distributions must continue to
provide the corresponding source under the same license.
