---
layout: doc
title: "KafScale Metrics and Dashboards: Prometheus and Grafana"
description: Prometheus metrics and Grafana dashboards for KafScale.
permalink: /metrics/
nav_title: Metrics
nav_order: 4
nav_group: References
---

<!--
Copyright 2025, 2026 Alexander Alten (novatechflow), NovaTechflow (novatechflow.com).
This project is supported and financed by Scalytics, Inc. (www.scalytics.io).

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# Metrics and Dashboards

Kafscale exposes Prometheus metrics on `/metrics` from both brokers and the operator.
The console UI and Grafana dashboard templates are built on the same metrics.

## Endpoints

- **Broker metrics** – `http://<broker-host>:9093/metrics`
- **Operator metrics** – `http://<operator-host>:8080/metrics`

In local development, the console can scrape broker metrics if you set
`KAFSCALE_CONSOLE_BROKER_METRICS_URL`. Operator metrics can be wired into the
console via `KAFSCALE_CONSOLE_OPERATOR_METRICS_URL`.

### Operator metrics discovery

Helm now sets `KAFSCALE_CONSOLE_OPERATOR_METRICS_DISCOVERY_URL` to the chart's
headless operator metrics Service when `operator.metrics.enabled=true`. On each
refresh, the console resolves all ready pod addresses and scrapes them concurrently
within a shared three-second deadline. It selects a pod reporting snapshot gauges;
standby-only responses do not become zero-valued snapshot data. During a handover,
newer snapshot schedule and success timestamps take precedence over older samples.
The existing three-minute cache still bridges standby-only responses, and its age
continues to advance until it expires.

The headless Service is added alongside the existing metrics Service, so Helm does
not need to change an existing Service's immutable `clusterIP`. Both use the configured
`operator.metrics.port` and the operator pod selector. Prometheus ServiceMonitor
configuration selects the existing metrics Service, not the additional discovery Service.
The existing Service's `app.kubernetes.io/name` label now matches the operator component
selector used by ServiceMonitor. Update custom scrapers that selected its previous
chart-only name label, or select by release and `app.kubernetes.io/component=operator`.

Set `console.metrics.operatorMetricsDiscoveryURL` to use another headless Service.
Without Helm, set `KAFSCALE_CONSOLE_OPERATOR_METRICS_DISCOVERY_URL` yourself. Discovery
requires DNS resolution and HTTP access from the console to each operator pod's metrics
port. HTTPS discovery preserves the Service hostname for the HTTP Host header and TLS
certificate verification while connecting separately to each pod address.

An explicit `console.metrics.operatorMetricsURL` or
`KAFSCALE_CONSOLE_OPERATOR_METRICS_URL` keeps the previous direct-scrape behavior and
takes precedence over discovery. A load-balanced Service override cannot guarantee a
leader scrape: clear that override and use discovery for reliable HA snapshot metrics.
When operator metrics are disabled, Helm supplies neither default endpoint.

## ISR Terminology

The broker advertises ISR (in-sync replica) values as part of metadata responses
and exposes related counts in metrics/UI. This reflects Kafscale's **logical**
replica set in etcd metadata, not Kafka's internal `LeaderAndIsr` protocol. We
do not implement Kafka ISR management or any internal replication APIs; ISR here
is a metadata indicator used for client compatibility and visibility.

## Broker Metrics

Broker metrics are emitted directly by the broker process.

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `kafscale_s3_health_state` | Gauge | `state` | 1 for the active S3 health state (`healthy`, `degraded`, `unavailable`). |
| `kafscale_s3_latency_ms_avg` | Gauge | - | Average S3 latency (ms) over the sliding window. |
| `kafscale_s3_error_rate` | Gauge | - | Fraction of failed S3 operations in the sliding window. |
| `kafscale_s3_state_duration_seconds` | Gauge | - | Seconds spent in the current S3 health state. |
| `kafscale_produce_rps` | Gauge | - | Produce requests per second (sliding window). |
| `kafscale_fetch_rps` | Gauge | - | Fetch requests per second (sliding window). |
| `kafscale_admin_requests_total` | Counter | `api` | Count of admin API requests by API name. |
| `kafscale_admin_request_errors_total` | Counter | `api` | Count of admin API errors by API name. |
| `kafscale_admin_request_latency_ms_avg` | Gauge | `api` | Average admin API latency (ms). |
| `kafscale_authz_denied_total` | Counter | `action`, `resource` | Count of authorization denials by action/resource. |
| `kafscale_produce_latency_ms` | Histogram | - | Produce request latency distribution (use p95 in PromQL). |
| `kafscale_consumer_lag` | Histogram | - | Consumer lag distribution (use p95 in PromQL). |
| `kafscale_consumer_lag_max` | Gauge | - | Maximum observed consumer lag. |
| `kafscale_broker_uptime_seconds` | Gauge | - | Seconds since broker start. |
| `kafscale_broker_cpu_percent` | Gauge | - | Process CPU usage percent between scrapes. |
| `kafscale_broker_mem_alloc_bytes` | Gauge | - | Allocated heap bytes. |
| `kafscale_broker_mem_sys_bytes` | Gauge | - | Memory obtained from the OS. |
| `kafscale_broker_heap_inuse_bytes` | Gauge | - | Heap in-use bytes. |
| `kafscale_broker_goroutines` | Gauge | - | Number of goroutines. |

Admin API label values are human-readable for common ops APIs
(`DescribeGroups`, `ListGroups`, `OffsetForLeaderEpoch`, `DescribeConfigs`,
`AlterConfigs`, `IncrementalAlterConfigs`). Less common keys show as `api_<id>` (for example,
`api_37` for CreatePartitions).

## Operator Metrics

Operator metrics are exported by the controller runtime metrics server.

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `kafscale_operator_clusters` | Gauge | - | Count of managed `KafscaleCluster` resources. |
| `kafscale_operator_snapshot_publish_total` | Counter | `result` | Snapshot publish attempts (`success` or `error`). |
| `kafscale_operator_etcd_snapshot_age_seconds` | Gauge | `cluster` | Seconds since last successful etcd snapshot upload. 0 when no snapshot has succeeded; the console shows that as never. |
| `kafscale_operator_etcd_snapshot_last_success_timestamp` | Gauge | `cluster` | Unix timestamp of last successful snapshot upload. |
| `kafscale_operator_etcd_snapshot_last_schedule_timestamp` | Gauge | `cluster` | Unix timestamp of last scheduled snapshot job. |
| `kafscale_operator_etcd_snapshot_stale` | Gauge | `cluster` | 1 when the snapshot age exceeds the staleness threshold. |
| `kafscale_operator_etcd_snapshot_success` | Gauge | `cluster` | 1 if at least one successful snapshot was recorded. |
| `kafscale_operator_etcd_snapshot_access_ok` | Gauge | `cluster` | 1 if the snapshot bucket preflight succeeds. |
| `kafscale_operator_etcd_snapshot_threshold_seconds` | Gauge | - | `KAFSCALE_OPERATOR_ETCD_SNAPSHOT_STALE_AFTER_SEC`, the age after which `kafscale_operator_etcd_snapshot_stale` is 1. Every replica exports it, including standby replicas. |
| `kafscale_operator_etcd_db_total_size_bytes` | Gauge | `cluster`, `member` | Physical etcd backend size per managed member. |
| `kafscale_operator_etcd_db_in_use_bytes` | Gauge | `cluster`, `member` | Logical in-use etcd backend size per managed member. |
| `kafscale_operator_etcd_db_size_high` | Gauge | `cluster` | 1 when any member exceeds the maintenance size threshold. |
| `kafscale_operator_etcd_nospace_alarm` | Gauge | `cluster` | 1 when managed etcd has an active NOSPACE alarm. |

The operator updates the `kafscale_operator_etcd_snapshot_*` gauges and the `EtcdSnapshot` condition when the snapshot CronJob status changes, when the last successful snapshot becomes older than `KAFSCALE_OPERATOR_ETCD_SNAPSHOT_STALE_AFTER_SEC`, and at least once a minute while a managed snapshot CronJob exists, including when snapshots are stale or have never succeeded.

The `cluster` label uses `namespace/name`.

Helm can emit `KafscaleEtcdBackendSizeHigh` and `KafscaleEtcdNOSPACE` PrometheusRule alerts when `operator.metrics.prometheusRule.enabled=true`.

## Grafana Dashboard

The Grafana template lives in [`docs/grafana/broker-dashboard.json`](https://github.com/KafScale/platform/blob/main/docs/grafana/broker-dashboard.json). It expects
Prometheus to scrape both broker and operator metrics endpoints.

Import it in Grafana with **Dashboards → Import** and point the Prometheus data source at the cluster scraping those `/metrics` endpoints. The dashboard includes:

- S3 health and pressure tiles backed by `kafscale_s3_health_state`
- Produce throughput (success rate per topic)
- S3 latency and error time series
- Admin API request and error rates

## Metric Coverage

Metric names and behavior evolve as the platform grows. When in doubt, consult
the `/metrics` endpoint in your environment to see the current exported series.
