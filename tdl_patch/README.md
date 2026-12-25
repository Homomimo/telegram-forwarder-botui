# Bundled TDL extension

These changes to TDL are licensed under AGPL-3.0, as is upstream TDL. This is a modified version, identified as `0.20.4-relay8`.

Relay tries reusable media references by default. `--relay-upload` forces a fresh upload for media changes. A typed file-reference rejection permits one fallback using the original publication intent and random IDs. `--relay-media-pair` carries the confirmed source and destination keys for caption-only edits. Optional receipt fields describe the route and per-member media identities.

Protected source photos and documents use download and re-upload. If any album member is protected, the entire album uses this route and retains a single publication with per-member receipts.

The read-only `relay-identity verify` command checks the publisher and compares the requested source and target messages when an administrator binds a post after losing a send receipt. It does not publish or edit messages.

Upstream is pinned to commit `9d7d49eef2bcb04da720c26e33598c49c68b9ddd` (v0.20.4). The corresponding GitHub source archive is bundled as `upstream/tdl-0.20.4.tar.gz`, avoiding source-download rate limits during builds. `build.py` verifies its SHA-256 (`072039b13548f6b6e7cc38cc11ddfaeddd310d5797f6af3c44714cb460489b62`) and requires every patch context to match exactly. Dependency versions and checksums remain in upstream `go.mod` / `go.sum`.

The extension adds exclusive receipt files, exact album membership checks, strict errors instead of partial media degradation, and editing of an existing target message. Send receipts match Telegram `random_id` values, not response order or target history. Edits only call `messages.editMessage`, and verify the original sending account when one is recorded.

Bot + WebUI defaults to Kurigram for channel updates. It uses `relay-identity` to identify the TDL publisher without subscribing to updates. Selecting TDL starts the supervised `relay-listen` channel reader instead. Both readers share the durable channel cursor. The automatic clone path writes a durable send intent immediately before publishing and records explicit Telegram rate-limit rejections for restart-safe retry.

To produce the corresponding source, use Python 3.11+ to run `python tdl_patch/build.py /path/to/new-empty-directory`. In that directory, use Go 1.25.8+ to run `go test ./cmd ./core/forwarder ./core/tclient` and `go build -buildvcs=false .`. The Bot + WebUI Dockerfile compiles this source for Linux amd64 and arm64. No Telegram credentials are required for the tests.

Each image also includes the complete modified source under `/usr/share/doc/tdl/source/`, these patch files under `/usr/share/doc/tdl/patch/`, and the upstream license at `/usr/share/doc/tdl/LICENSE`.
