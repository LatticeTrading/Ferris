# Vendored crates

## ccxt-common

- Upstream: `ccxt-common` 4.5.93 from crates.io (the version `ccxt`/`ccxt-pro` are pinned to in `Cargo.toml`), wired in through `[patch.crates-io]`.
- Patch: `ccxt-common-4.5.93-mutex.patch` (kept in the local-only `docs/perf-roadmap/assets/`), applied with `patch -p1` inside `vendor/ccxt-common/`. It only touches `src/value.rs` and `src/pro/ws_client.rs`; the crate is not reformatted. To recover it: `diff -ru ~/.cargo/registry/src/*/ccxt-common-4.5.93/src vendor/ccxt-common/src`.
- Reason: 4.5.93 moved the WS state store (`store_op`, thread `ccxt-ws-store`) and the WS client store (`client_op`, thread `ccxt-ws-clients`) onto process-wide owner threads, so every book level, cache access and inbound frame costs a blocking cross-thread round trip (~25 µs) and stalls the venue runtime. The patch puts both stores behind a `std::sync::Mutex` again (as in 4.5.92). Closures stay synchronous, so the lock is never held across an await; the re-entrancy guards still turn a nested call into a panic.
- Second difference: `ThrottleHandle` in `src/exchange.rs` is `Clone`, and a clone feeds the same leaky bucket. Upstream gives every instance its own, so several REST providers of one exchange would together exceed its rate limit; Ferris puts one handle into all of them (`ProviderConfig`). `Exchange::clone` still starts a new bucket.
- On the next ccxt bump: re-derive the patch against the new `ccxt-common`, or drop this directory and the `[patch.crates-io]` entry if upstream no longer uses owner threads. See [docs/perf-roadmap/01-ccxt-store-mutex-patch.md](../docs/perf-roadmap/01-ccxt-store-mutex-patch.md).
