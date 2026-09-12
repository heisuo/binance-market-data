# Independent collector checkout validation

Date: 2026-09-12. This is source publication evidence, not a deployment record.

The collector-owned source, config, service, probe and three test modules were
copied byte-for-byte from the reviewed B3 development source at `a15c03e`.
Only this repository's root README, ignore rules and this evidence file are new.

## Windows isolated checkout

Python 3.12; run from this repository root, without strategy on PYTHONPATH:

```sh
python -m unittest discover -s tests -v
```

Result: **34 tests, 34 passed, 0 skipped, 82.991 seconds**, exit 0. The full
collector warmup/reconnect/stalled-symbol test passed in this run. Tests use
synthetic local HTTP/WS exchanges and temporary databases, not Binance or a
production server. Storage sizing output is a fixture projection, not actual
server disk usage.

## Linux qualification remains open

A previous combined-source WSL full-suite run had an unresolved collector
warmup/reconnect readiness timeout and a separate live-validation probe timing
failure. Those tests and their thresholds were not changed for publication.
This fresh Windows result does not erase those Linux failures or qualify a
production rollout. Review real host health/permissions and run an explicitly
authorized acceptance procedure before deploying.

Hard-error provenance is covered by the B3 observer integration tests using this
actual collector producer. Standalone collector tests do not imply that a
PushPlus observer has been installed or that a notification was delivered.
