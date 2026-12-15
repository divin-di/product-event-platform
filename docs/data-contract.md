# Event contracts and warehouse model

## JSON event v1

| Field | Type | Semantics |
|---|---|---|
| schema_version | integer | 1 is the only supported version |
| event_id | string | Globally stable event identity; producer reuses ID on retries |
| user_id | string | Synthetic pseudonymous user/randomization unit |
| event_time | ISO-8601 string | UTC/offset timestamps to seconds; no more than 5 min beyond ingestion |
| event_type | enum | app_open, experiment_exposure, view_item, add_to_cart, purchase |
| platform | enum | web, ios, android |
| item_id | string/null | Required for view, cart, purchase |
| revenue_cents | integer | Strictly positive purchase amount; zero for other events; synthetic USD |
| experiment_id | string/null | Required only for exposure |
| variant | enum/null | A/B only for exposure |

```json
{"schema_version":1,"event_id":"event-123","user_id":"synthetic-user","event_time":"2025-01-01T12:04:00Z","event_type":"purchase","platform":"web","item_id":"ITEM0001","revenue_cents":1299,"experiment_id":null,"variant":null}
```

Raw metadata: payload, file location or Kafka topic/partition/offset, ingestion time and date. File adapter records file path, not physical line number; Kafka adapter exposes offsets. Malformed payload stays in raw and is routed to a decision outcome. Extra JSON fields are preserved only in raw; a schema-registry compatibility policy is a production extension.

Canonical dedup is content-aware: normalize typed fields, hash projected event content, and if a single event ID has multiple **valid differing** versions, quarantine every conflicting valid row rather than choosing an arbitrary winner. Exact repeats of a consistent identity are duplicates; malformed or invalid rows retain their own reason. Canonical event IDs must be unique.

## Persisted datasets

| Dataset | Grain | Partition |
|---|---|---|
| bronze | Source record | Ingest date |
| live_events | Provisional deduped event within watermark | Event date |
| live_windows | Closed 5-minute UTC window × event type | Window date |
| event_decisions | Every raw row + decision | None |
| canonical_events | Globally accepted event ID | Event date |
| session_events | Canonical event + derived session | Event date |
| sessions | User session | Session start date |
| session_funnel | User session, ordered conversion flags | Session start date |
| daily_metrics | UTC event date | Event date |
| daily_funnel | UTC session start date | Session start date |
| experiment_users | Experiment × eligible mature user | None |
| experiment_metrics | Experiment × variant | None |
| experiment_health | Experiment | None |

### KPI definitions

- **DAU:** distinct synthetic users with any accepted event on each UTC day. Not summable across dates as a unique-user count.
- **Purchases:** number of accepted purchase event IDs (the synthetic contract assumes one ID per completed purchase). **Revenue:** sum of purchase cents, no floating-point accounting.
- **Session:** per-user ordered event stream, new session when the gap is greater than 30 minutes. Exactly 30 minutes remains one session. Tie-breaker is event ID; session IDs are snapshot-derived and can change after late events bridge sessions.
- **Ordered funnel:** a session has a view if at least one item is viewed, a cart if that same item was viewed before cart, a conversion if a same-item purchase followed that ordered cart. Strict timestamp order, no same-time ordering inference. A purchase may count toward overall revenue without qualifying for the funnel.
- **Experiment:** first accepted exposure per experiment/user, A/B variant stable across exposures. Exclude crossovers and users whose 24-hour window is not mature relative to the maximum observed event timestamp. Count eligible users once; purchases strictly after first exposure and before 24h are attributed. Use mature eligible users as denominator. The observed max timestamp is a synthetic cutoff, not proof of input completeness; production requires an explicit completeness/analysis cutoff. Do not infer causality from generated behavior or exclude post-randomization populations without checking experiment design and analysis policy.
- **SRM:** observed A/B allocation vs expected 50/50, using a simple chi-square diagnostic and minimum expected-count guard. The alert is a quality signal, not a statistical significance test for conversion lift.
- **Provisional windows:** only accepted-by-live-lane dedup events with closed event-time windows; data past watermark is not retroactively written. For finance and experiment analysis, use the canonical published snapshot instead.
