# RAM–RAM composition validation

These CacheBench workloads use the public composable Cache API. All SETs write
self-checking payloads; every GET hit verifies the key, payload size, and bytes.

| Configuration | Threads × operations | Keys | GET / SET / DELETE | Purpose |
| --- | --- | --- | --- | --- |
| `cache_framework_ram_ram_ingress_resident.json` | 4 × 5,000 | 256 | 80 / 15 / 5% | Baseline: all values fit in ingress; no tier movement. |
| `cache_framework_ram_ram_read_churn.json` | 4 × 20,000 | 64 | 90 / 10 / 0% | Repeated eviction to lower RAM and promotion on reads. |
| `cache_framework_ram_ram_mutation_churn.json` | 4 × 20,000 | 64 | 25 / 50 / 25% | Replacements and removals compete with transfers and lookups. |
| `cache_framework_ram_ram_hot_contention.json` | 8 × 10,000 | 128 | 90 / 9 / 1% | Skewed hot-key access to exercise concurrent lookup overlap. |

The churn configurations give ingress a 1 MiB allocation class for 64-byte
payloads. This deliberately creates a small number of ingress slots while lower
RAM retains the full key space. These are correctness workloads, not throughput
or memory-efficiency benchmarks. Values do not expire. The read-churn config
sets `cacheFrameworkTransferThreads` to 2 in `cache_config` to exercise two
transfer workers. It does not change the workload thread count in `test_config`.

Build CacheBench and run each configuration separately:

```sh
buck2 run fbcode//cachelib/cachebench:cachebench -- \
  --json_test_config=fbcode/cachelib/cachebench/test_configs/cache_framework_ram_ram_read_churn.json \
  --progress=1 --timeout_seconds=120
```

`cacheFrameworkValidation` enables finish-time assertions on a drained snapshot:

- `ingress`: require zero admitted evictions and started promotions.
- `tier_movement`: require completed evictions and promotions, and nonzero
  payload bytes copied in both directions.
- Both modes require every GET hit to have a verified payload, at least one
  verified hit, no framework/worker errors, no failed transfers, and no
  non-ingress lookup handles. The number of ingress read handles must equal the
  verified GET count. These configurations leave `onlySetIfMiss` disabled so
  public read-handle counts contain only GETs.
- Require zero rolled-back promotions. These counters do not establish
  exclusive visibility during promotion: ingress is published before the
  source is removed, and an unsuccessful source removal triggers rollback.
- After worker completion, drain accepted transfers and require each admitted
  eviction and started promotion to have exactly one terminal outcome. Evictions
  end published, failed, cancelled, or discarded; these non-expiring workloads
  also require zero discarded completions.

The run fails if any assertion fails. Successful runs print
`Composition validation passed: <mode>`. Counters are emitted as
`composition_<name>=<value>` in the text report and as named UserCounters:

| Counter group | Interpretation |
| --- | --- |
| `evictions_published`, `eviction_bytes` | Successful lower-tier insertions and payload bytes moved. |
| `promotions_published`, `promotion_bytes` | Successful ingress insertions and payload bytes moved back. |
| `read_ingress_handles`, `write_ingress_handles`, `non_ingress_handles` | Origin of returned public lookup handles. |
| `promotion_rollbacks` | Published ingress copies that entered rollback after the source could not be removed. |
| `lookup_owners`, `lookup_joiners` | Newly owned and coalesced lookup contexts. |
| `lookup_transfer_waits`, `lookup_mutation_waits` | Lookups that encountered unfinished transfers or mutations. |
| `mutation_transfer_cancellations`, `lookup_invalidations` | Conflicting older work invalidated by mutations. |
| `promotions_superseded`, `evictions_cancelled` | Expected terminal outcomes when newer work wins. |
| `evictions_discarded` | Admitted forwarding completions destroyed without invocation, such as expiry after admission; these workloads require zero. |
| `promotions_failed`, `evictions_failed`, `framework_errors` | Errors; these workloads require zero. |

Wait, coalescing, cancellation, and invalidation counts depend on scheduling, so
random workloads report them without requiring an arbitrary minimum. The
`composable_cache_rules_test` controlled race tests separately force those
interleavings and check which value or miss each operation returns. Payload
checks detect corruption; they do not by themselves establish the ordering of
overlapping writes and removals.

Run the controlled races and validation harness tests with:

```sh
buck2 test fbcode//cachelib/interface/tests:composable_cache_rules_test \
  fbcode//cachelib/cachebench/runner/tests:cache-framework-stressor-test \
  fbcode//cachelib/cachebench/cache/tests:cache-stats-test \
  fbcode//cachelib/cachebench/util/tests:ConfigTest
```
