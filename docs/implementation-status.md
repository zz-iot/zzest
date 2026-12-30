# zzest implementation status

The [v1 specification](zzest-v1-spec.md) records design targets. Its original
M0–M4 sequence predates the later experiments. Use the [quick start](../README.md#quick-start)
and the executable TOML files below to reproduce current behavior.

| Area | Runnable entry points |
|---|---|
| Discovery | [Join and departure](../scenarios/discovery-join.toml), [dynamic endpoints](../scenarios/discovery-dynamic-endpoints.toml), [partition changes](../scenarios/discovery-dynamic-partitions.toml) |
| Managed discovery | [UDP](../scenarios/discovery-broker-udp.toml), [TCP](../scenarios/discovery-broker-tcp.toml), [hybrid](../scenarios/discovery-hybrid.toml), [partition candidates](../scenarios/discovery-broker-partitions.toml) |
| Faults | [Broker restart](../scenarios/fault-broker-restart.toml), [worker crash and lease expiry](../scenarios/fault-worker-crash-lease.toml) |
| Data plane | [Throughput](../scenarios/dataplane-throughput-data.toml), [fragmentation](../scenarios/dataplane-throughput-frag.toml), [RTT](../scenarios/dataplane-rtt-echo.toml), [historical replay](../scenarios/dataplane-catchup-frag.toml), [keyed instances](../scenarios/dataplane-keyed-instances.toml) |
| Transport cases | [UDP 256 KiB](../scenarios/dataplane-udp-256k-frag.toml), [TCP](../scenarios/dataplane-tcp-frag.toml), [shared memory](../scenarios/dataplane-shmem-frag.toml) |

## Planning and placement

Run `zzest validate` or `zzest plan` on a scenario with `state_order`.
Keep its referenced resource files alongside it. Resource libraries alone
are not runnable scenarios. The [planner](../control/src/planner.zig)
requires one process per role instance, initially absent entities and
local monotonic measurement clocks. Use the labels in the chosen plan.
Data-plane examples generally use `writers_node` and `readers_node`.

A node hosting a managed broker needs `--broker /path/to/zzdds-broker`
in addition to `--worker`. For cross-host runs replace loopback listener
addresses with a reachable address. Check the [TCP resource bindings](../scenarios/m10-resources.toml)
as well. Keep shared-memory peers on one host.

## Reading results

Check execution, topology and measurement validity separately. Report and
compare operate on one repetition at a time. The [network sampler](../platform/src/net_stats.zig)
reads host counters. Other applications and management traffic can contribute.
Two nodes on one host can observe the same packets. Avoid summing their
counters. Linux interface byte totals exclude loopback. Unsupported counters
are unavailable, not zero. These measurements cannot attribute traffic to
individual RTPS submessages or broker freshness operations.

The [M0 script](../scripts/verify_m0.sh) checks build isolation and a live
discovery baseline. It does not run the full scenario catalog or establish
large-scale performance limits.
