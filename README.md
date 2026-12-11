# Insights OpenTelemetry ingestion SLI

An OpenTelemetry Collector distribution with an `ingestion_sli` traces-to-metrics
connector. It correlates Ingress upload starts with application completion events
to measure end-to-end ingestion latency, including queue delays and retries.
Reviewed processing errors also provide attempt counts, affected paths and recovery
metrics separately from the latency population.

Correlation state is stored in an embedded bbolt database on a persistent volume.

## Collector integration

The SLI Collector receives an unsampled OTLP copy from an existing Collector,
which continues exporting traces to Tempo. Application export endpoints stay
unchanged.

```text
Applications --OTLP/Kafka--> Existing Collector --> Tempo
                                   |
                             Unsampled OTLP copy
                                   |
                                   v
                              SLI Collector --> Prometheus --> Grafana
                                   |
                              Persistent state
```

Forward evidence from both the existing Collector's OTLP and Kafka inputs before
sampling. The SLI Collector itself receives OTLP; it does not consume the business
Kafka topics.

The included [Compose stack](compose.yaml) is a standalone development setup:
synthetic traces go directly to the SLI Collector, which also exports them to a
local Tempo. For integration with an existing Collector, remove `traces/tempo`
and the `otlp_http/tempo` exporter from the sample configuration to avoid duplicate
Tempo exports. Configure the environment and a persistent state volume.

## Run locally

Requires Go 1.26 or later, Python 3, Podman and podman-compose. Run commands from
the repository root:

```bash
make up           # Build the UBI image and start the local stack
make integration  # Check OTLP ingestion, metrics, replay and restart recovery
make fixture      # Send synthetic successful completions
```

| Component | Address |
|---|---|
| Grafana dashboard | http://localhost:13013/d/ingestion-connector |
| Prometheus | http://localhost:19096 |
| Tempo | http://localhost:13270 |
| Collector OTLP HTTP | http://localhost:14348/v1/traces |
| Collector OTLP gRPC | localhost:14347 |
| Metrics | http://localhost:19464/metrics |
| Collector health | http://localhost:19333 |

Host ports bind to localhost. Grafana allows anonymous Viewer access. Integration
tests send synthetic traces and restart the local Collector to verify recovery.

Stop the stack with `make down`. Named volumes are preserved; deleting the
Collector state volume also deletes correlation and deduplication history.

## Measurement contract

- **Start:** the start timestamp of the `POST /api/ingress/v1/upload` `SERVER`
  span from service `ingress`. Matching uses the service, span name and kind;
  no ingestion route attribute is required.
- **Identity:** configured environment, `rh.org_id` and `rh.request_id`. Each
  ingestion represents one canonical host. Host aliases are `rh.host_id`,
  `inventory.host_id` and `vulnerability.inventory_id`.
- **Completion:** an explicit `rh.ingestion.completed` span event carrying
  `rh.ingestion.application`, `rh.ingestion.milestone` and
  `rh.ingestion.outcome` (`processed` or `unchanged`). Identity can be supplied
  on the event for batch spans. The event timestamp is the completion time;
  an optional `rh.ingestion.completed_at_ns` int64 overrides it.
- **Supported milestones:** `processing` for Ingress, Puptoo, HBI, Engine, Advisor,
  Vulnerability and Patch; separate `inventory_views` milestones for Advisor,
  Vulnerability and Patch.
- **Latency:** completion time minus the original Ingress start. The earliest
  successful completion counts once per ingestion, application and milestone.
  Conflicting origins or hosts invalidate affected observations.
- **Population:** observed successful completions. Successful no-work processing
  counts without a `host-apps` message; Inventory Views requires its own completion
  event. Missing evidence remains unknown. Application clocks must be synchronized.
- **Target:** at least 99% within 60 seconds, over the completion-time window
  `(now - 1 hour, now]`. Exactly 60 seconds passes. The example alert rules require
  five consecutive minutes below target. Empty or stale windows report no data.

Applications must emit completion events after the relevant transaction commits,
required publication is acknowledged, or a successful terminal no-work decision
is made. Each milestone needs its own explicit event; supporting a milestone in
this connector does not imply its application already emits it. The connector
does not infer completion from an arbitrary span ending.
A later optional error on the enclosing span does not invalidate an explicit
successful completion event. Failed or incomplete runs are outside this latency
population.

## Observed processing errors

The connector also correlates native `ERROR` spans from explicitly reviewed
processing boundaries. These measurements describe observed processing attempts
and affected paths, not confirmed terminal ingestion failures. They remain
separate from the successful-completion latency population and its 99% target.

The default rules recognize Puptoo's `puptoo.handle_message`, HBI's initial
`mq.process platform.inventory.host-ingress-p1`, Advisor's
`process platform.engine.results`, Patch's per-host `evaluate upload`, and
Vulnerability's per-host `evaluator _evaluate_system`. Rules match service, span
name and kind together. SQL and HTTP child errors are ignored. Engine, Ingress
rejections, and Inventory Views have no default error boundary; an unsupported
path must not be interpreted as healthy. The configured rules cover observed
boundaries, not every application validation, listener, or exclusion path.
Puptoo and Advisor need the corresponding application fixes deployed to expose
their previously swallowed processing errors.

An attempt deduplicates by ingestion identity plus trace/span ID; a retry with a
different span ID is another attempt. An affected path counts once per ingestion,
application and milestone. Its recovery requires an authoritative successful
completion of that same application and milestone. An `OK` or `UNSET` span
alone does not establish recovery; the application must emit its agreed completion
marker. Evidence may arrive out of order or after a restart. A completion in another application or in Inventory
Views cannot resolve a processing error. An ERROR span ending at or after an
already established completion is reported separately and cannot revoke success.

Path counts use their latest qualifying error's end time to deduplicate within
`(now - 1h, now]`. Recovered and without-success paths partition
`processing_error_paths`. Post-completion path counts are a separate diagnostic:
a path may have both earlier recovered errors and later optional errors.
Recovery uses retained completion evidence, so a completion older than the current
latency window still prevents a later error from revoking that success. The
existing synchronized-clock requirement and bounded future tolerance also apply.

The local dashboard filters error measurements by
`ingestion_sli_error_boundary_enabled` and snapshot freshness and displays rule
coverage separately.
Identifiers, exception messages and stack traces never become metric labels;
exception payloads are not retained in correlation state.

No failure percentage or incomplete-run denominator is inferred. Those require
agreed eligibility, expected-journey and retry-finality definitions. A missing
completion may be missing telemetry, and not every upload is expected to reach
every application.

Error state shares the existing transactional embedded database. Version 1 state
upgrades atomically to version 2, preserving successful observations. Older
binaries refuse the upgraded volume; retain a pre-upgrade backup if rollback is
required. Snapshots use minute rollups and boundary-minute indexes rather than
scanning retained ingestion history. `max_error_attempts_per_request` defaults to
256 (maximum 4096); exceeding it rejects the batch for retry, as with
`max_requests`, rather than silently losing deduplication evidence. Monitor
receiver refusals and connector logs for capacity problems. State retention also
prunes error evidence and its indexes.

## Configuration and state

See [configs/collector.yaml](configs/collector.yaml) for the local configuration
and [internal/config/config.go](internal/config/config.go) for defaults and
validation. The measurement window is fixed at one hour and the latency threshold
at 60 seconds. State retention defaults to 24 hours and snapshots refresh every
five seconds. The default start selector is:

```yaml
start:
  service: ^ingress$
  name: ^POST /api/ingress/v1/upload$
  kind: SERVER
```

An optional `start.attributes` map adds filters. These attributes must actually
be emitted by Ingress; an unmet filter leaves completions without a matching
start. Ingestions without the selected Ingress start remain outside the measured
population.

Accepted evidence and deduplication state are committed before OTLP success is
returned. Storage or capacity errors propagate to the sender for retry. Delayed
and out-of-order evidence can be correlated within the retention period.

Run one active instance per environment and state file. Independent replicas do
not share correlation state. State files are tied to their environment and start
selector; use a new state file when changing either. Size the persistent volume
and `max_requests` for the expected ingestion rate and retention period.

## Metrics

All connector metrics are gauges and include the `environment` label.

| Metric | Additional labels | Meaning |
| --- | --- | --- |
| `ingestion_sli_window_completed` | `application`, `milestone` | Correlated successful completions in the rolling hour, counted once per ingestion, application and milestone. |
| `ingestion_sli_window_within_target` | `application`, `milestone` | Correlated successful completions in the rolling hour that finished in 60 seconds or less. |
| `ingestion_sli_window_duration_seconds_sum` | `application`, `milestone` | Total elapsed time in seconds across the rolling hour's successful completions. Divide by the completion count for mean latency. |
| `ingestion_sli_window_duration_seconds_bucket` | `application`, `milestone`, `le` | Cumulative count of successful completions in the rolling hour with a duration at most `le` seconds. The `+Inf` bucket includes all completions. |
| `ingestion_sli_window_processing_error_attempts` | `application`, `milestone` | Distinct reviewed `ERROR` spans ending in the rolling hour before any successful completion of the same path. |
| `ingestion_sli_window_processing_error_paths` | `application`, `milestone` | Distinct ingestion paths with at least one qualifying processing error in the rolling hour. |
| `ingestion_sli_window_recovered_error_paths` | `application`, `milestone` | Affected paths in the rolling hour with a later retained successful completion, including successful no-work processing. |
| `ingestion_sli_window_error_paths_without_success` | `application`, `milestone` | Affected paths in the rolling hour for which successful completion remains unobserved. |
| `ingestion_sli_window_post_completion_error_attempts` | `application`, `milestone` | Distinct reviewed `ERROR` spans ending in the rolling hour at or after successful completion. |
| `ingestion_sli_window_post_completion_error_paths` | `application`, `milestone` | Distinct paths with at least one post-completion error in the rolling hour. |
| `ingestion_sli_error_boundary_enabled` | `application`, `milestone` | `1` when a reviewed processing-error rule is configured for the pair, `0` otherwise. |
| `ingestion_sli_correlation_quality` | `reason` | Count of retained completions with a correlation issue, or the oldest pending completion's age in seconds. |
| `ingestion_sli_processing_error_correlation_quality` | `reason` | Count of retained reviewed error spans excluded from processing-error measurements, grouped by correlation issue. |
| `ingestion_sli_ignored_evidence` | `reason` | Persisted cumulative count of well-formed completion markers for unsupported application and milestone pairs. |
| `ingestion_sli_rejected_evidence` | `reason` | Persisted cumulative count of rejected evidence deliveries, grouped by rejection reason. |
| `ingestion_sli_snapshot_timestamp_seconds` | — | Unix timestamp in seconds of the latest successful snapshot. |
| `ingestion_sli_state_requests` | — | Number of ingestion identities retained in persistent state. |
| `ingestion_sli_state_bytes` | — | Size in bytes of the embedded bbolt database file. |

Query the rolling gauges directly in PromQL, without `rate()` or `increase()`.
The duration buckets include an exact 60-second boundary. Attainment uses exact
completion counts, and histogram quantiles are interpolated estimates.

Estimate P99 latency from the duration buckets.

```promql
histogram_quantile(0.99,
  max by (environment, application, milestone, le)
    (ingestion_sli_window_duration_seconds_bucket))
```

### Correlation and evidence diagnostics

| Quality metric `reason` | Meaning |
| --- | --- |
| `missing_start` | A retained completion or error has no matching Ingress start. |
| `conflicting_start` | The ingestion identity has conflicting Ingress start evidence. |
| `conflicting_host` | The ingestion identity has conflicting host identifiers. |
| `invalid_interval` | The completion or error ends before the matching Ingress start. |
| `pending_age_seconds` | Seconds since the oldest unmatched completion was received, or zero when none is pending. Applies to `ingestion_sli_correlation_quality`. |
| `conflicting_evidence` | Copies of the same error span disagree. Applies to `ingestion_sli_processing_error_correlation_quality`. |

`ingestion_sli_ignored_evidence{reason="unsupported_pair"}` separately counts
well-formed completion markers for unsupported application/milestone pairs, such
as HBI's `compliance / inventory_views` events. They do not enter correlation
state or SLA counts. Missing fields, invalid timestamps, conflicting identities
and other malformed evidence still appear in `ingestion_sli_rejected_evidence`.
Both metrics are persisted cumulative delivery counts exposed as gauges; retries
can increase them. They are not counts of unique hosts or failed ingestions.
Existing rejected counts survive upgrades and are not retroactively reclassified.
Missing error identity and ambiguous boundary matches use rejected-evidence
diagnostics.

`ingestion_sli_correlation_quality{reason="missing_start"}` counts retained
completion records without a matching selected Ingress start. It includes delayed
or missing start telemetry and workflows that bypass Ingress, such as direct RHSM
host updates. One ingestion can contribute multiple application/milestone records.
These records remain unknown and outside latency counts; a late matching start
can still correlate them within state retention. The marker contract does not
reliably identify the source reporter, so the connector cannot distinguish these
causes automatically. This diagnostic alone does not establish an ingestion
failure or SLA breach. Measuring RHSM paths requires an agreed start boundary.

### Prometheus recording rules

Prometheus groups these recorded series by `environment`, `application` and
`milestone`. App-interface manages the production rules. [Local rule definitions](deploy/local/rules.yaml)

| Recorded metric | Available in | Meaning |
| --- | --- | --- |
| `ingestion_sli:completed_1h` | Local and production | Successful completions in the rolling hour, derived from `ingestion_sli_window_completed`. |
| `ingestion_sli:within_60s_1h` | Local and production | Successful completions in the rolling hour that took at most 60 seconds, derived from `ingestion_sli_window_within_target`. |
| `ingestion_sli:success_ratio_1h` | Local and production | Fraction of successful completions that finished within 60 seconds. The rule emits a ratio when the window has completions and the snapshot is less than 20 seconds old. |
| `ingestion_sli:duration_seconds:p50` | Production | Estimated median end-to-end latency in seconds for successful completions in the rolling hour. |
| `ingestion_sli:duration_seconds:p95` | Production | Estimated 95th-percentile end-to-end latency in seconds for successful completions in the rolling hour. |
| `ingestion_sli:duration_seconds:p99` | Production | Estimated 99th-percentile end-to-end latency in seconds for successful completions in the rolling hour. |

The percentile rules use `histogram_quantile()` on
`ingestion_sli_window_duration_seconds_bucket`. The production Host Ingestion
Pipeline dashboard displays these estimates when there is at least one
completion in the window and the snapshot is less than 20 seconds old.

## Development and testing

GitHub Actions runs pre-commit checks and race-enabled Go unit tests on pull
requests and pushes to `main`, using Go 1.26 to match the image build toolchain.

Konflux builds the UBI image through the PR and push pipelines in `.tekton/`.
PR builds target `main`, produce temporary images and disable automatic release.
Push builds run after changes merge into `main`. These checks require the
repository's Component and Pipelines as Code integration to be provisioned
in Konflux.

Install [pre-commit](https://pre-commit.com/#install), then enable the local hooks
and check the repository:

```bash
pre-commit install
pre-commit run --all-files
```

The hooks check whitespace, YAML, JSON, merge conflicts, oversized files, private
keys, Python debug statements and Go formatting. Go vet and unit tests run through
the Makefile:

```bash
make test check   # Go race tests, vet and formatting checks
make rules        # Prometheus recording and alert rule tests
make benchmark    # Embedded storage benchmark
```

With the local stack running, generate slow or successful no-work processing:

```bash
go run ./cmd/fixture -scenario slow
go run ./cmd/fixture -scenario unchanged
go run ./cmd/fixture -scenario processing-errors
go run ./cmd/fixture -scenario error-recovery
go run ./cmd/fixture -scenario post-completion-errors
```

Run a synthetic load test and save its report in the ignored `reports/` directory:

```bash
mkdir -p reports
python3 scripts/load.py --seconds 30 --rate 100 --output reports/load.json
python3 scripts/load.py --seconds 30 --rate 100 --processing-errors --output reports/error-load.json
```

## Replay a trace

The replay tool accepts OTLP JSON or a Tempo trace response. It filters attributes
and shifts timestamps while preserving intervals. By default, it sends spans in
reverse order twice to exercise out-of-order delivery and deduplication.

```bash
mkdir -p replays
go run ./cmd/replay -input /path/to/trace.json -output replays/trace.json
go run ./cmd/replay -input replays/trace.json -shift-now=false
```

Reuse the saved timestamps when testing deduplication. Shifting the same request
to a different start creates an origin conflict. Explicit completion events are
required for milestone measurements.

Filtering does not anonymize identifiers or span names. Keep real trace captures,
replay outputs and state backups outside the repository or in the ignored
`captures/` and `replays/` directories. Use synthetic data for public fixtures.

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
