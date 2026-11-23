# Realtime contract registry

This directory owns the versioned, language-neutral contracts for realtime raw facts.
The `legacy/legacy_contract_inventory.json` manifest additionally freezes the
HTTP, WebSocket, Unix-socket, retained-service, and release identities observed
on the legacy `26001` deployment. Its fixtures are compatibility inputs for the
replacement facade; they do not authorize a production cutover.

| Contract | File | Purpose |
|---|---|---|
| `raw_frame.v1` | `raw_frame.v1.schema.json` | One immutable record frozen from a QMT callback. |
| `raw_gap.v1` | `raw_gap.v1.schema.json` | An explicit, bounded discontinuity; never a synthetic data record. |
| `raw_replay_manifest.v1` | `raw_replay_manifest.v1.schema.json` | Step 1 baseline read-only description of explicitly selected replay inputs. |
| `raw_replay_manifest.v2` | `raw_replay_manifest.v2.schema.json` | Step 2 parity-bound, read-only description of explicitly selected replay inputs. |
| `subscription_parity_manifest.v1` | `subscription_parity_manifest.v1.schema.json` | Approved, static subscription scope used by replay and later production cutover. |
| `realtime_trading_calendar_manifest.v1` | `trading_calendar_manifest.v1.schema.json` | Finite, approved and deployment-pinned trading calendar publication. |
| `realtime_raw_ws_binary.v1` | `raw_ws_binary_header.schema.json` | Public raw WebSocket JSON header followed by the exact provider payload bytes. |
| `RealtimeBarQuarantined` | `realtime_bar_quarantined.schema.json` | A rejected real-time bar input that must not be interpreted as OHLC data. |

Compatibility rules:

1. A required-field removal, rename, type change, semantic change, hash-scope change, ordering change, or enum reinterpretation requires a new major contract version.
2. A backward-compatible optional field may be added only with an updated schema, golden fixture, verifier test, and release note.
3. JSON raw payload bytes are encoded in `raw_payload_base64`. Public binary raw WS frames carry the exact bytes after their bounded JSON header. The applicable payload hash always covers decoded/original bytes; file and manifest integrity use SHA-256 separately.
4. Schema validation is structural. `scripts/verify/verify_raw_contract.py` additionally validates base64, BLAKE3 equality, date/range rules, lane coverage, and replay-path safety.
5. No consumer may infer continuity from a missing frame. It must use `RawGap.v1`, generation, callback sequence, lane sequence, and record index.
6. `subscription_config_hash` is the SHA-256 of canonical UTF-8 JSON for exactly `account_reference`, `calendar_version`, and `subscriptions`, with keys sorted and separators `,` and `:`. It deliberately excludes approval metadata and source-export file hash. `raw_replay_manifest.v2` binds both this value and the exact SHA-256 of the approved parity-manifest file; v1 remains unchanged for backward compatibility and cannot be accepted by the Step 2 adapter.
7. A `SubscriptionParityManifest.v1` is static, explicitly approved input. It may contain only an account reference, never a QMT credential, token, password, SDK session value, or raw payload.
8. A production trading-calendar manifest is accepted only when its canonical body SHA-256 matches both its embedded checksum and a separately configured deployment pin. Dates outside its finite coverage are unknown and fail closed.
