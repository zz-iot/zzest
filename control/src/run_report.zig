//! Canonical run report builder, CDR1-LE codec, JSON export, and human text
//! renderer (spec §9, §10, A11).
//!
//! `report.cdr1`, `report.json`, and `report.txt` are all derived from the exact
//! same generated `zzest_report::RunReport` record so canonical CDR and JSON
//! exports never drift. All 64-bit integer timestamps, counts, durations, and
//! byte sizes are emitted as decimal strings in JSON to avoid binary64 loss.

const std = @import("std");
const builtin = @import("builtin");
const zidl_cdr = @import("zidl_cdr");
const common = @import("zzest_common");
const build_opts = @import("control_options");
const planner = @import("planner.zig");
const node_plan = @import("node_plan.zig");
const reconcile = @import("reconcile.zig");

pub const types = @import("zzest_report_gen").zzest_report;
pub const SCHEMA_VERSION_V1: u32 = 1;
pub const SCHEMA_VERSION_V2: u32 = 2;
pub const SCHEMA_VERSION_V3: u32 = 3;
pub const SCHEMA_VERSION: u32 = 4;
pub const MAX_REPORT_STATES: usize = 1024;
pub const MAX_REPORT_NODES: usize = 64;
pub const MAX_REPORT_CDR_BYTES: usize = 1024 * 1024;

const Cdr1Writer = zidl_cdr.Writer(.{ .version = .xcdr1, .order = .little, .output = .fixed });
const Cdr1Reader = zidl_cdr.Reader(.{ .version = .xcdr1, .order = .little });

pub const ReportMeta = struct {
    run_id: [16]u8,
    candidate_domain_id: u32,
    repetitions: u32,
    probe_enabled: bool,
    dry_run: bool,
};

pub const LoadedBundle = struct {
    alloc: std.mem.Allocator,
    bundle_dir: []u8,
    is_complete: bool,
    report: *types.RunReport,

    pub fn deinit(self: *LoadedBundle) void {
        self.alloc.free(self.bundle_dir);
        self.alloc.destroy(self.report);
        self.* = undefined;
    }
};

fn findStateIndex(states: []const planner.StatePlan, state_id: u32) ?usize {
    if (state_id > 0 and state_id <= states.len and states[state_id - 1].state_id == state_id) {
        return state_id - 1;
    }
    for (states, 0..) |st, si| {
        if (st.state_id == state_id) return si;
    }
    return null;
}

fn makeStr(comptime N: usize, s: []const u8) zidl_cdr.BoundedArray(u8, N) {
    const len = @min(s.len, N);
    return zidl_cdr.BoundedArray(u8, N).fromSlice(s[0..len]) catch unreachable;
}

/// Builds a canonical `RunReport` from the execution plan, collected
/// `NodeArtifact`s, and offline `ReconcileResult`.
///
/// All discovery timing deltas are computed strictly from same-process local
/// monotonic timestamps; remote monotonic clocks are never subtracted.
pub fn buildRunReport(
    alloc: std.mem.Allocator,
    plan: *const planner.ExecutionPlan,
    artifacts: []const node_plan.NodeArtifact,
    recon: *const reconcile.ReconcileResult,
    meta: ReportMeta,
) !*types.RunReport {
    const rep = try alloc.create(types.RunReport);
    errdefer alloc.destroy(rep);

    var threshold_configured = false;
    for (plan.states) |st| {
        if (st.workload.max_loss_ratio != null or
            st.workload.min_throughput_mbps != null or
            st.workload.max_p99_rtt_ms != null or
            st.workload.max_catchup_ms != null)
        {
            threshold_configured = true;
            break;
        }
    }

    rep.* = .{
        .schema_version = SCHEMA_VERSION,
        .histogram_scheme = makeStr(32, common.stats.SCHEME_NAME),
        .histogram_scheme_version = common.stats.SCHEME_VERSION,
        .histogram_subdivisions = common.stats.SUBDIVISIONS,
        .run_id = .{ .value = meta.run_id },
        .plan_hash = .{ .value = plan.plan_hash },
        .scenario_name = makeStr(128, plan.name),
        .control_zzdds_pin = makeStr(64, build_opts.control_zzdds_pin),
        .control_zidl_pin = makeStr(64, build_opts.control_zidl_pin),
        .build_mode = makeStr(32, @tagName(builtin.mode)),
        .discovery_mode = makeStr(32, plan.discovery_mode),
        .event_buffer_bytes_per_worker = plan.event_buffer_bytes_per_worker,
        .probe_enabled = meta.probe_enabled,
        .dry_run = meta.dry_run,
        .repetitions = meta.repetitions,
        .candidate_domain_id = meta.candidate_domain_id,
        .execution_ok = recon.execution_ok,
        .topology_ok = recon.topology_ok,
        .measurement_valid = recon.measurement_valid,
        .threshold_configured = threshold_configured,
        .threshold_ok = threshold_configured and (recon.workload_threshold_failures == 0),
        .overall_pass = recon.overall_pass,
        .failure_class = makeStr(64, @tagName(recon.failure_class)),
        .workers_expected = @intCast(recon.total_workers_expected),
        .workers_reported = @intCast(recon.total_workers_reported),
        .dropped_events = recon.total_dropped_events,
        .underflow_anomalies = recon.total_underflow_anomalies,
        .probe_sent = recon.total_probe_sent,
        .probe_received = recon.total_probe_received,
        .probe_failed_workers = recon.probe_failed_workers,
        .incumbent_guid_violations = recon.incumbent_guid_violations,
    };

    // 1. Per-state reconciliation summaries (never silently truncate).
    if (recon.states.len > MAX_REPORT_STATES) return error.ReportStateLimitExceeded;
    for (recon.states) |st| {
        try rep.states.append(.{
            .state_id = st.state_id,
            .state_name = makeStr(128, st.state_name),
            .expected_pairs = st.expected_pairs,
            .validated_pairs = st.validated_pairs,
            .missing_pairs = st.missing_pairs,
            .missing_ready_pairs = st.missing_ready_pairs,
            .unexpected_peers = st.unexpected_peers,
            .regressions = st.regressions,
            .departures_incomplete = st.departures_incomplete,
            .ok = st.ok,
        });
    }

    // 2. Same-process local monotonic discovery timing distributions (spec §9).
    // Track both run-wide rollups ("run") and per-state distributions (scope = state_name).
    var h_match = try common.stats.Histogram.init(alloc);
    defer h_match.deinit();
    var h_all_match = try common.stats.Histogram.init(alloc);
    defer h_all_match.deinit();
    var h_ready = try common.stats.Histogram.init(alloc);
    defer h_ready.deinit();
    var h_unmatch = try common.stats.Histogram.init(alloc);
    defer h_unmatch.deinit();

    const StateHists = struct {
        h_match: common.stats.Histogram,
        h_all_match: common.stats.Histogram,
        h_ready: common.stats.Histogram,
        h_unmatch: common.stats.Histogram,
    };
    const state_hists = try alloc.alloc(StateHists, plan.states.len);
    var state_hists_init: usize = 0;
    defer {
        for (state_hists[0..state_hists_init]) |*sh| {
            sh.h_match.deinit();
            sh.h_all_match.deinit();
            sh.h_ready.deinit();
            sh.h_unmatch.deinit();
        }
        alloc.free(state_hists);
    }
    for (0..plan.states.len) |si| {
        var sm = try common.stats.Histogram.init(alloc);
        errdefer sm.deinit();
        var sa = try common.stats.Histogram.init(alloc);
        errdefer sa.deinit();
        var sr = try common.stats.Histogram.init(alloc);
        errdefer sr.deinit();
        const su = try common.stats.Histogram.init(alloc);
        state_hists[si] = .{ .h_match = sm, .h_all_match = sa, .h_ready = sr, .h_unmatch = su };
        state_hists_init += 1;
    }

    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();

    for (artifacts) |*na| {
        for (na.workers) |*wa| {
            // Key by (entity_id, generation) so a create/delete/create sequence
            // reusing entity_id with a new generation records each generation's
            // discovery completion delay separately.
            var created_ts = std.AutoHashMapUnmanaged(u64, u64){};
            var created_epoch = std.AutoHashMapUnmanaged(u64, u64){};
            var max_match_delta = std.AutoHashMapUnmanaged(u64, u64){};
            var max_match_state = std.AutoHashMapUnmanaged(u64, usize){};
            var not_ready_ts = std.AutoHashMapUnmanaged(u64, u64){};

            for (wa.events) |ev| {
                const eg_key = entityGenKey(ev.entity_id, ev.generation);
                const ev_state_idx = findStateIndex(plan.states, ev.state_id);
                switch (ev.kind) {
                    .EVT_ENTITY_CREATED => {
                        try created_ts.put(a, eg_key, ev.local_monotonic_ns);
                        try created_epoch.put(a, eg_key, ev.occurrence_epoch);
                    },
                    .EVT_MATCHED => {
                        // Only record discovery-latency observations for entities
                        // created in this epoch (persistent incumbents do not
                        // produce fake discovery latencies on state transitions).
                        if (created_ts.get(eg_key)) |cts| {
                            if (created_epoch.get(eg_key)) |ce| {
                                if (ev.occurrence_epoch == ce and ev.local_monotonic_ns >= cts) {
                                    const dt = ev.local_monotonic_ns - cts;
                                    h_match.recordUnsigned(dt);
                                    if (ev_state_idx) |si| state_hists[si].h_match.recordUnsigned(dt);
                                    const prev = max_match_delta.get(eg_key) orelse 0;
                                    if (dt >= prev) {
                                        try max_match_delta.put(a, eg_key, dt);
                                        if (ev_state_idx) |si| try max_match_state.put(a, eg_key, si);
                                    }
                                }
                            }
                        }
                    },
                    .EVT_RELIABLE_READY => {
                        if (created_ts.get(eg_key)) |cts| {
                            if (created_epoch.get(eg_key)) |ce| {
                                if (ev.occurrence_epoch == ce and ev.local_monotonic_ns >= cts) {
                                    const dt = ev.local_monotonic_ns - cts;
                                    h_ready.recordUnsigned(dt);
                                    if (ev_state_idx) |si| state_hists[si].h_ready.recordUnsigned(dt);
                                }
                            }
                        }
                    },
                    .EVT_RELIABLE_NOT_READY => {
                        if (ev.peer_guid_known) {
                            const key = pairHashKey(ev.entity_id, ev.peer_guid);
                            try not_ready_ts.put(a, key, ev.local_monotonic_ns);
                        }
                    },
                    .EVT_UNMATCHED => {
                        if (ev.peer_guid_known) {
                            const key = pairHashKey(ev.entity_id, ev.peer_guid);
                            if (not_ready_ts.get(key)) |nrts| {
                                if (ev.local_monotonic_ns >= nrts) {
                                    const dt = ev.local_monotonic_ns - nrts;
                                    h_unmatch.recordUnsigned(dt);
                                    if (ev_state_idx) |si| state_hists[si].h_unmatch.recordUnsigned(dt);
                                }
                            }
                        }
                    },
                    else => {},
                }
            }

            var it = max_match_delta.iterator();
            while (it.next()) |kv| {
                h_all_match.recordUnsigned(kv.value_ptr.*);
                if (max_match_state.get(kv.key_ptr.*)) |si| {
                    state_hists[si].h_all_match.recordUnsigned(kv.value_ptr.*);
                }
            }
        }
    }

    // Record censored/missing observations when reconciliation detected deficits.
    var total_missing_matches: u64 = 0;
    var total_missing_ready: u64 = 0;
    for (recon.states) |st| {
        total_missing_matches +|= st.missing_pairs;
        total_missing_ready +|= st.missing_ready_pairs;
        if (findStateIndex(plan.states, st.state_id)) |si| {
            state_hists[si].h_match.recordMissing(st.missing_pairs);
            state_hists[si].h_ready.recordMissing(st.missing_ready_pairs);
        }
    }
    h_match.recordMissing(total_missing_matches);
    h_ready.recordMissing(total_missing_ready);

    const metric_specs = [_]struct { name: []const u8, hist: *const common.stats.Histogram }{
        .{ .name = "match_observation", .hist = &h_match },
        .{ .name = "all_expected_matches", .hist = &h_all_match },
        .{ .name = "reliable_ready", .hist = &h_ready },
        .{ .name = "unmatch_observation", .hist = &h_unmatch },
    };
    for (metric_specs) |ms| {
        const s = ms.hist.summarize();
        rep.metrics.append(summaryToMetricReport(ms.name, "run", s)) catch break;
    }

    // 3. Per-node resource summaries (node-agent and workers kept strictly separate).
    if (artifacts.len > MAX_REPORT_NODES) return error.ReportNodeLimitExceeded;
    for (artifacts) |*na| {
        var has_w_cpu = false;
        var w_cpu_sum: u64 = 0;
        var has_w_wall = false;
        var w_wall_max: u64 = 0;
        var has_w_peak = false;
        var w_peak_sum: u64 = 0;
        var w_build_mode: []const u8 = "unknown";
        var plan_node_label: []const u8 = na.node_label;

        if (na.workers.len > 0) {
            const first_pid = na.workers[0].process_id;
            for (plan.processes) |pp| {
                if (pp.process_id == first_pid) {
                    plan_node_label = pp.node;
                    break;
                }
            }
        }

        for (na.workers, 0..) |*w, wi| {
            if (wi == 0) {
                w_build_mode = w.worker_build_mode;
            } else if (!std.mem.eql(u8, w_build_mode, w.worker_build_mode)) {
                w_build_mode = "mixed";
            }
            if (w.worker_cpu_ns) |c| {
                has_w_cpu = true;
                w_cpu_sum +|= c;
            }
            if (w.worker_wall_ns) |wl| {
                has_w_wall = true;
                if (wl > w_wall_max) w_wall_max = wl;
            }
            if (w.worker_peak_rss_bytes orelse w.worker_rss_bytes) |r| {
                has_w_peak = true;
                w_peak_sum +|= r;
            }
        }

        try rep.nodes.append(.{
            .plan_node_label = makeStr(64, plan_node_label),
            .node_label = makeStr(64, na.node_label),
            .os_arch = makeStr(64, na.os_arch),
            .worker_version = makeStr(128, na.worker_version),
            .worker_build_mode = makeStr(32, w_build_mode),
            .worker_binary_sha256 = .{ .value = na.worker_binary_sha256 },
            .worker_count = @intCast(na.workers.len),
            .has_agent_cpu = na.node_agent_cpu_ns != null,
            .agent_cpu_ns = na.node_agent_cpu_ns orelse 0,
            .has_agent_wall = na.node_agent_wall_ns != null,
            .agent_wall_ns = na.node_agent_wall_ns orelse 0,
            .has_agent_rss = na.node_agent_rss_bytes != null,
            .agent_rss_bytes = na.node_agent_rss_bytes orelse 0,
            .has_agent_peak_rss = na.node_agent_peak_rss_bytes != null,
            .agent_peak_rss_bytes = na.node_agent_peak_rss_bytes orelse 0,
            .peak_rss_semantics = makeStr(64, na.peak_rss_semantics),
            .has_workers_cpu = has_w_cpu,
            .workers_cpu_ns = w_cpu_sum,
            .has_workers_wall = has_w_wall,
            .workers_wall_ns = w_wall_max,
            .has_workers_peak_rss = has_w_peak,
            .workers_peak_rss_bytes = w_peak_sum,
            .service_count = na.service_count,
            .has_services_cpu = na.services_cpu_ns != null,
            .services_cpu_ns = na.services_cpu_ns orelse 0,
            .has_services_wall = na.services_wall_ns != null,
            .services_wall_ns = na.services_wall_ns orelse 0,
            .has_services_peak_rss = na.services_peak_rss_bytes != null,
            .services_peak_rss_bytes = na.services_peak_rss_bytes orelse 0,
            .has_net_udp_in_datagrams = na.net_udp_in_datagrams != null,
            .net_udp_in_datagrams = na.net_udp_in_datagrams orelse 0,
            .has_net_udp_out_datagrams = na.net_udp_out_datagrams != null,
            .net_udp_out_datagrams = na.net_udp_out_datagrams orelse 0,
            .has_net_udp_rcvbuf_errors = na.net_udp_rcvbuf_errors != null,
            .net_udp_rcvbuf_errors = na.net_udp_rcvbuf_errors orelse 0,
            .has_net_rx_bytes = na.net_rx_bytes != null,
            .net_rx_bytes = na.net_rx_bytes orelse 0,
            .has_net_tx_bytes = na.net_tx_bytes != null,
            .net_tx_bytes = na.net_tx_bytes orelse 0,
        });
    }

    // 4. Per-state data-plane workload summaries + RTT / catchup A11 histograms (M6).
    for (plan.states) |st| {
        if (st.workload.kind == .none) continue;

        var total_sent: u64 = 0;
        var total_recv: u64 = 0;
        var total_bytes_sent: u64 = 0;
        var total_bytes_recv: u64 = 0;
        var total_lost: u64 = 0;
        var total_ooo: u64 = 0;
        var total_dup: u64 = 0;
        var total_corrupt: u64 = 0;
        var max_dur_ns: u64 = 0;
        var rtt_truncated = false;
        var seq_overflow = false;

        var rtt_hist = try common.stats.Histogram.init(alloc);
        defer rtt_hist.deinit();
        var catchup_first_hist = try common.stats.Histogram.init(alloc);
        defer catchup_first_hist.deinit();
        var catchup_complete_hist = try common.stats.Histogram.init(alloc);
        defer catchup_complete_hist.deinit();

        for (artifacts) |na| {
            for (na.workers) |w| {
                for (w.workloads) |wl| {
                    if (wl.state_id != st.state_id) continue;
                    total_sent +|= wl.samples_sent;
                    total_recv +|= wl.samples_received;
                    total_bytes_sent +|= wl.bytes_sent;
                    total_bytes_recv +|= wl.bytes_received;
                    total_lost +|= wl.samples_lost;
                    total_ooo +|= wl.samples_out_of_order;
                    total_dup +|= wl.samples_duplicate;
                    total_corrupt +|= wl.payload_corrupt;
                    if (wl.duration_ns > max_dur_ns) max_dur_ns = wl.duration_ns;
                    if (wl.catchup_first_ns) |v| catchup_first_hist.recordUnsigned(v);
                    if (wl.catchup_complete_ns) |v| catchup_complete_hist.recordUnsigned(v);
                    if (wl.rtt_bins_truncated) rtt_truncated = true;
                    if (wl.seq_tracking_overflow) seq_overflow = true;
                    if (wl.rtt_valid_count > 0 or wl.rtt_invalid_count > 0 or wl.rtt_overflow_count > 0) {
                        rtt_hist.mergeSparse(
                            wl.rtt_valid_count,
                            wl.rtt_invalid_count,
                            wl.rtt_overflow_count,
                            .{
                                .count = wl.rtt_valid_count,
                                .min_ns = wl.rtt_min_ns,
                                .max_ns = wl.rtt_max_ns,
                                .mean = wl.rtt_mean_ns,
                                .m2 = wl.rtt_m2,
                            },
                            wl.rtt_bins,
                        );
                    }
                }
            }
        }

        // Account for trailing dropped samples per matched reader worker using
        // the exact role-pair edges in `st.edges` (handles multi-topic states
        // and prevents one reader's extra/duplicate samples masking another's loss).
        if (st.workload.kind == .throughput or st.workload.kind == .transient_local_catchup) {
            const sent_by_role = try alloc.alloc(u64, plan.roles.len);
            defer alloc.free(sent_by_role);
            @memset(sent_by_role, 0);
            for (artifacts) |na| {
                for (na.workers) |w| {
                    if (w.role_index >= sent_by_role.len) continue;
                    for (w.workloads) |wl| {
                        if (wl.state_id != st.state_id) continue;
                        sent_by_role[w.role_index] +|= wl.samples_sent;
                    }
                }
            }

            const expected_per_reader_role = try alloc.alloc(u64, plan.roles.len);
            defer alloc.free(expected_per_reader_role);
            @memset(expected_per_reader_role, 0);
            for (st.edges) |edge| {
                if (edge.reader_role_index >= expected_per_reader_role.len or edge.writer_role_index >= sent_by_role.len) continue;
                const exp_from_edge: u64 = if (st.workload.kind == .throughput)
                    sent_by_role[edge.writer_role_index]
                else
                    std.math.mul(u64, st.workload.sample_count, plan.roles[edge.writer_role_index].count) catch std.math.maxInt(u64);
                expected_per_reader_role[edge.reader_role_index] +|= exp_from_edge;
            }

            var reader_lost_sum: u64 = 0;
            for (artifacts) |na| {
                for (na.workers) |w| {
                    if (w.role_index >= expected_per_reader_role.len) continue;
                    const expected_for_reader = expected_per_reader_role[w.role_index];
                    if (expected_for_reader == 0) continue;
                    var w_recv: u64 = 0;
                    var w_dup: u64 = 0;
                    var w_lost: u64 = 0;
                    for (w.workloads) |wl| {
                        if (wl.state_id != st.state_id) continue;
                        w_recv +|= wl.samples_received;
                        w_dup +|= wl.samples_duplicate;
                        w_lost +|= wl.samples_lost;
                    }
                    const unique_for_reader = w_recv -| w_dup;
                    const tail_lost = expected_for_reader -| unique_for_reader;
                    reader_lost_sum +|= @max(w_lost, tail_lost);
                }
            }
            if (reader_lost_sum > total_lost) total_lost = reader_lost_sum;
        }

        const dur_s: f64 = if (max_dur_ns > 0) @as(f64, @floatFromInt(max_dur_ns)) / 1_000_000_000.0 else 0.0;
        // Only intentionally sender-only workloads report send rate; workloads
        // with readers always report achieved receive rate (0 if delivery failed).
        const sender_only = st.workload.kind == .transient_local_prepopulate;
        const rate_samples: u64 = if (sender_only) total_sent else total_recv;
        const rate_bytes: u64 = if (sender_only) total_bytes_sent else total_bytes_recv;
        const samples_per_sec: f64 = if (dur_s > 0.0) @as(f64, @floatFromInt(rate_samples)) / dur_s else 0.0;
        const mib_per_sec: f64 = if (dur_s > 0.0) (@as(f64, @floatFromInt(rate_bytes)) / (1024.0 * 1024.0)) / dur_s else 0.0;

        try rep.workloads.append(.{
            .state_id = st.state_id,
            .state_name = makeStr(128, st.name),
            .workload_kind = makeStr(32, @tagName(st.workload.kind)),
            .payload_bytes = st.workload.payload_bytes,
            .duration_ns = max_dur_ns,
            .samples_sent = total_sent,
            .samples_received = total_recv,
            .bytes_sent = total_bytes_sent,
            .bytes_received = total_bytes_recv,
            .samples_lost = total_lost,
            .samples_out_of_order = total_ooo,
            .samples_duplicate = total_dup,
            .payload_corrupt = total_corrupt,
            .samples_per_sec = samples_per_sec,
            .mebibytes_per_sec = mib_per_sec,
        });

        if (rtt_truncated) {
            rtt_hist.counter_overflow = true;
            rep.measurement_valid = false;
            rep.overall_pass = false;
        }
        if (rtt_hist.valid_count > 0 or rtt_truncated) {
            rep.metrics.append(summaryToMetricReport("rtt_ns", st.name, rtt_hist.summarize())) catch {};
        }
        if (catchup_first_hist.valid_count > 0) {
            rep.metrics.append(summaryToMetricReport("catchup_first_ns", st.name, catchup_first_hist.summarize())) catch {};
        }
        if (catchup_complete_hist.valid_count > 0) {
            rep.metrics.append(summaryToMetricReport("catchup_complete_ns", st.name, catchup_complete_hist.summarize())) catch {};
        }
        if (total_corrupt > 0 or seq_overflow) {
            rep.measurement_valid = false;
            rep.overall_pass = false;
        }
    }

    // 5. Per-state discovery distributions appended after run-level and workload
    // metrics so MetricReportSeq capacity (64) never starves or fails workload metrics.
    outer_per_state: for (plan.states, 0..) |st, si| {
        const sh = &state_hists[si];
        const st_specs = [_]struct { name: []const u8, hist: *const common.stats.Histogram }{
            .{ .name = "match_observation", .hist = &sh.h_match },
            .{ .name = "all_expected_matches", .hist = &sh.h_all_match },
            .{ .name = "reliable_ready", .hist = &sh.h_ready },
            .{ .name = "unmatch_observation", .hist = &sh.h_unmatch },
        };
        for (st_specs) |ms| {
            const s = ms.hist.summarize();
            if (s.valid_count > 0 or s.missing_count > 0) {
                rep.metrics.append(summaryToMetricReport(ms.name, st.name, s)) catch break :outer_per_state;
            }
        }
    }

    return rep;
}

pub fn summaryToMetricReport(name: []const u8, scope: []const u8, s: common.stats.DistributionSummary) types.MetricReport {
    const has_stats = s.min_ns != null and !s.counter_overflow;
    return .{
        .metric_name = makeStr(64, name),
        .scope_label = makeStr(64, scope),
        .valid_count = s.valid_count,
        .missing_count = s.missing_count,
        .invalid_count = s.invalid_count,
        .overflow_count = s.overflow_count,
        .counter_overflow = s.counter_overflow,
        .has_stats = has_stats,
        .min_ns = s.min_ns orelse 0,
        .max_ns = s.max_ns orelse 0,
        .mean_ns = s.mean_ns orelse 0.0,
        .population_variance_ns2 = s.population_variance_ns2 orelse 0.0,
        .p50_lower_ns = if (s.p50) |q| q.lower_ns else 0,
        .p50_upper_ns = if (s.p50) |q| q.upper_ns else 0,
        .p50_mid_ns = if (s.p50) |q| q.midpoint_ns else 0,
        .p90_lower_ns = if (s.p90) |q| q.lower_ns else 0,
        .p90_upper_ns = if (s.p90) |q| q.upper_ns else 0,
        .p90_mid_ns = if (s.p90) |q| q.midpoint_ns else 0,
        .p95_lower_ns = if (s.p95) |q| q.lower_ns else 0,
        .p95_upper_ns = if (s.p95) |q| q.upper_ns else 0,
        .p95_mid_ns = if (s.p95) |q| q.midpoint_ns else 0,
        .p99_lower_ns = if (s.p99) |q| q.lower_ns else 0,
        .p99_upper_ns = if (s.p99) |q| q.upper_ns else 0,
        .p99_mid_ns = if (s.p99) |q| q.midpoint_ns else 0,
        .has_p999 = s.p999 != null,
        .p999_suppressed = s.p999_suppressed,
        .p999_lower_ns = if (s.p999) |q| q.lower_ns else 0,
        .p999_upper_ns = if (s.p999) |q| q.upper_ns else 0,
        .p999_mid_ns = if (s.p999) |q| q.midpoint_ns else 0,
    };
}

/// Encodes `RunReport` as canonical CDR1 little-endian bytes (`report.cdr1`).
pub fn encodeCdr1(alloc: std.mem.Allocator, report: *const types.RunReport) ![]u8 {
    const buf = try alloc.alloc(u8, MAX_REPORT_CDR_BYTES);
    defer alloc.free(buf);
    var w = Cdr1Writer.initFixed(buf, .xcdr1, .little);
    try w.writeEncapHeader();
    try types.RunReport.serialize(&w, report.*);
    return alloc.dupe(u8, w.bytes());
}

/// Encodes a legacy v1 `RunReportV1` as CDR1-LE bytes (used by backward-compatibility tests).
pub fn encodeCdr1V1(alloc: std.mem.Allocator, report: *const types.RunReportV1) ![]u8 {
    const buf = try alloc.alloc(u8, MAX_REPORT_CDR_BYTES);
    defer alloc.free(buf);
    var w = Cdr1Writer.initFixed(buf, .xcdr1, .little);
    try w.writeEncapHeader();
    try types.RunReportV1.serialize(&w, report.*);
    return alloc.dupe(u8, w.bytes());
}

/// Encodes a legacy v2 `RunReportV2` as CDR1-LE bytes (used by backward-compatibility tests).
pub fn encodeCdr1V2(alloc: std.mem.Allocator, report: *const types.RunReportV2) ![]u8 {
    const buf = try alloc.alloc(u8, MAX_REPORT_CDR_BYTES);
    defer alloc.free(buf);
    var w = Cdr1Writer.initFixed(buf, .xcdr1, .little);
    try w.writeEncapHeader();
    try types.RunReportV2.serialize(&w, report.*);
    return alloc.dupe(u8, w.bytes());
}

/// Encodes a legacy v3 `RunReportV3` as CDR1-LE bytes (used by backward-compatibility tests).
pub fn encodeCdr1V3(alloc: std.mem.Allocator, report: *const types.RunReportV3) ![]u8 {
    const buf = try alloc.alloc(u8, MAX_REPORT_CDR_BYTES);
    defer alloc.free(buf);
    var w = Cdr1Writer.initFixed(buf, .xcdr1, .little);
    try w.writeEncapHeader();
    try types.RunReportV3.serialize(&w, report.*);
    return alloc.dupe(u8, w.bytes());
}

/// Decodes and validates a canonical `RunReport` from CDR1-LE bytes.
/// Supports v4 (`SCHEMA_VERSION`), v3 (`SCHEMA_VERSION_V3`), v2 (`SCHEMA_VERSION_V2`), and v1 (`SCHEMA_VERSION_V1`).
pub fn decodeCdr1(alloc: std.mem.Allocator, bytes: []const u8) !*types.RunReport {
    if (bytes.len < 8 or bytes.len > MAX_REPORT_CDR_BYTES) return error.InvalidReportSize;
    const out = try alloc.create(types.RunReport);
    errdefer alloc.destroy(out);
    out.* = .{};

    const raw_ver = std.mem.readInt(u32, bytes[4..8], .little);
    var r = try Cdr1Reader.init(bytes);
    var empty: [0]u8 = .{};
    var fba = std.heap.FixedBufferAllocator.init(&empty);

    if (raw_ver == SCHEMA_VERSION) {
        try types.RunReport.deserializeValidated(out, &r, fba.allocator());
        if (r.pos != bytes.len) return error.TrailingBytes;
        if (out.schema_version != SCHEMA_VERSION) return error.UnsupportedReportSchema;
        return out;
    }
    if (raw_ver == SCHEMA_VERSION_V3) {
        const v3 = try alloc.create(types.RunReportV3);
        defer alloc.destroy(v3);
        v3.* = .{};
        try types.RunReportV3.deserializeValidated(v3, &r, fba.allocator());
        if (r.pos != bytes.len) return error.TrailingBytes;
        if (v3.schema_version != SCHEMA_VERSION_V3) return error.UnsupportedReportSchema;
        upgradeV3ToCurrent(out, v3);
        return out;
    }
    if (raw_ver == SCHEMA_VERSION_V2) {
        const v2 = try alloc.create(types.RunReportV2);
        defer alloc.destroy(v2);
        v2.* = .{};
        try types.RunReportV2.deserializeValidated(v2, &r, fba.allocator());
        if (r.pos != bytes.len) return error.TrailingBytes;
        if (v2.schema_version != SCHEMA_VERSION_V2) return error.UnsupportedReportSchema;
        upgradeV2ToCurrent(out, v2);
        return out;
    }
    if (raw_ver == SCHEMA_VERSION_V1) {
        const v1 = try alloc.create(types.RunReportV1);
        defer alloc.destroy(v1);
        v1.* = .{};
        try types.RunReportV1.deserializeValidated(v1, &r, fba.allocator());
        if (r.pos != bytes.len) return error.TrailingBytes;
        if (v1.schema_version != SCHEMA_VERSION_V1) return error.UnsupportedReportSchema;
        upgradeV1ToCurrent(out, v1);
        return out;
    }
    return error.UnsupportedReportSchema;
}

fn upgradeNodeV2(n: types.NodeReportV2) types.NodeReport {
    return .{
        .plan_node_label = n.plan_node_label,
        .node_label = n.node_label,
        .os_arch = n.os_arch,
        .worker_version = n.worker_version,
        .worker_build_mode = n.worker_build_mode,
        .worker_binary_sha256 = n.worker_binary_sha256,
        .worker_count = n.worker_count,
        .has_agent_cpu = n.has_agent_cpu,
        .agent_cpu_ns = n.agent_cpu_ns,
        .has_agent_wall = n.has_agent_wall,
        .agent_wall_ns = n.agent_wall_ns,
        .has_agent_rss = n.has_agent_rss,
        .agent_rss_bytes = n.agent_rss_bytes,
        .has_agent_peak_rss = n.has_agent_peak_rss,
        .agent_peak_rss_bytes = n.agent_peak_rss_bytes,
        .peak_rss_semantics = n.peak_rss_semantics,
        .has_workers_cpu = n.has_workers_cpu,
        .workers_cpu_ns = n.workers_cpu_ns,
        .has_workers_wall = n.has_workers_wall,
        .workers_wall_ns = n.workers_wall_ns,
        .has_workers_peak_rss = n.has_workers_peak_rss,
        .workers_peak_rss_bytes = n.workers_peak_rss_bytes,
        .service_count = n.service_count,
        .has_services_cpu = n.has_services_cpu,
        .services_cpu_ns = n.services_cpu_ns,
        .has_services_wall = n.has_services_wall,
        .services_wall_ns = n.services_wall_ns,
        .has_services_peak_rss = n.has_services_peak_rss,
        .services_peak_rss_bytes = n.services_peak_rss_bytes,
    };
}

fn upgradeV3ToCurrent(out: *types.RunReport, v3: *const types.RunReportV3) void {
    out.* = .{
        .schema_version = SCHEMA_VERSION,
        .histogram_scheme = v3.histogram_scheme,
        .histogram_scheme_version = v3.histogram_scheme_version,
        .histogram_subdivisions = v3.histogram_subdivisions,
        .run_id = v3.run_id,
        .plan_hash = v3.plan_hash,
        .scenario_name = v3.scenario_name,
        .control_zzdds_pin = v3.control_zzdds_pin,
        .control_zidl_pin = v3.control_zidl_pin,
        .build_mode = v3.build_mode,
        .discovery_mode = v3.discovery_mode,
        .event_buffer_bytes_per_worker = v3.event_buffer_bytes_per_worker,
        .probe_enabled = v3.probe_enabled,
        .dry_run = v3.dry_run,
        .repetitions = v3.repetitions,
        .candidate_domain_id = v3.candidate_domain_id,
        .execution_ok = v3.execution_ok,
        .topology_ok = v3.topology_ok,
        .measurement_valid = v3.measurement_valid,
        .threshold_configured = v3.threshold_configured,
        .threshold_ok = v3.threshold_ok,
        .overall_pass = v3.overall_pass,
        .failure_class = v3.failure_class,
        .workers_expected = v3.workers_expected,
        .workers_reported = v3.workers_reported,
        .dropped_events = v3.dropped_events,
        .underflow_anomalies = v3.underflow_anomalies,
        .probe_sent = v3.probe_sent,
        .probe_received = v3.probe_received,
        .probe_failed_workers = v3.probe_failed_workers,
        .incumbent_guid_violations = v3.incumbent_guid_violations,
        .states = v3.states,
        .metrics = v3.metrics,
        .workloads = v3.workloads,
    };
    for (v3.nodes.slice()) |n| {
        out.nodes.append(upgradeNodeV2(n)) catch {};
    }
}

fn upgradeV2ToCurrent(out: *types.RunReport, v2: *const types.RunReportV2) void {
    out.* = .{
        .schema_version = SCHEMA_VERSION,
        .histogram_scheme = v2.histogram_scheme,
        .histogram_scheme_version = v2.histogram_scheme_version,
        .histogram_subdivisions = v2.histogram_subdivisions,
        .run_id = v2.run_id,
        .plan_hash = v2.plan_hash,
        .scenario_name = v2.scenario_name,
        .control_zzdds_pin = v2.control_zzdds_pin,
        .control_zidl_pin = v2.control_zidl_pin,
        .build_mode = v2.build_mode,
        .discovery_mode = v2.discovery_mode,
        .event_buffer_bytes_per_worker = v2.event_buffer_bytes_per_worker,
        .probe_enabled = v2.probe_enabled,
        .dry_run = v2.dry_run,
        .repetitions = v2.repetitions,
        .candidate_domain_id = v2.candidate_domain_id,
        .execution_ok = v2.execution_ok,
        .topology_ok = v2.topology_ok,
        .measurement_valid = v2.measurement_valid,
        .threshold_configured = v2.threshold_configured,
        .threshold_ok = v2.threshold_ok,
        .overall_pass = v2.overall_pass,
        .failure_class = v2.failure_class,
        .workers_expected = v2.workers_expected,
        .workers_reported = v2.workers_reported,
        .dropped_events = v2.dropped_events,
        .underflow_anomalies = v2.underflow_anomalies,
        .probe_sent = v2.probe_sent,
        .probe_received = v2.probe_received,
        .probe_failed_workers = v2.probe_failed_workers,
        .incumbent_guid_violations = v2.incumbent_guid_violations,
        .states = v2.states,
        .metrics = v2.metrics,
    };
    for (v2.nodes.slice()) |n| {
        out.nodes.append(upgradeNodeV2(n)) catch {};
    }
}

fn upgradeV1ToCurrent(out: *types.RunReport, v1: *const types.RunReportV1) void {
    out.* = .{
        .schema_version = SCHEMA_VERSION,
        .histogram_scheme = v1.histogram_scheme,
        .histogram_scheme_version = v1.histogram_scheme_version,
        .histogram_subdivisions = v1.histogram_subdivisions,
        .run_id = v1.run_id,
        .plan_hash = v1.plan_hash,
        .scenario_name = v1.scenario_name,
        .control_zzdds_pin = v1.control_zzdds_pin,
        .control_zidl_pin = v1.control_zidl_pin,
        .build_mode = v1.build_mode,
        .discovery_mode = makeStr(32, "spdp"),
        .event_buffer_bytes_per_worker = v1.event_buffer_bytes_per_worker,
        .probe_enabled = v1.probe_enabled,
        .dry_run = v1.dry_run,
        .repetitions = v1.repetitions,
        .candidate_domain_id = v1.candidate_domain_id,
        .execution_ok = v1.execution_ok,
        .topology_ok = v1.topology_ok,
        .measurement_valid = v1.measurement_valid,
        .threshold_configured = v1.threshold_configured,
        .threshold_ok = v1.threshold_ok,
        .overall_pass = v1.overall_pass,
        .failure_class = v1.failure_class,
        .workers_expected = v1.workers_expected,
        .workers_reported = v1.workers_reported,
        .dropped_events = v1.dropped_events,
        .underflow_anomalies = v1.underflow_anomalies,
        .probe_sent = v1.probe_sent,
        .probe_received = v1.probe_received,
        .probe_failed_workers = v1.probe_failed_workers,
        .incumbent_guid_violations = v1.incumbent_guid_violations,
        .states = v1.states,
        .metrics = v1.metrics,
    };
    for (v1.nodes.slice()) |n| {
        out.nodes.append(.{
            .plan_node_label = n.plan_node_label,
            .node_label = n.node_label,
            .os_arch = n.os_arch,
            .worker_version = n.worker_version,
            .worker_build_mode = n.worker_build_mode,
            .worker_binary_sha256 = n.worker_binary_sha256,
            .worker_count = n.worker_count,
            .has_agent_cpu = n.has_agent_cpu,
            .agent_cpu_ns = n.agent_cpu_ns,
            .has_agent_wall = n.has_agent_wall,
            .agent_wall_ns = n.agent_wall_ns,
            .has_agent_rss = n.has_agent_rss,
            .agent_rss_bytes = n.agent_rss_bytes,
            .has_agent_peak_rss = n.has_agent_peak_rss,
            .agent_peak_rss_bytes = n.agent_peak_rss_bytes,
            .peak_rss_semantics = n.peak_rss_semantics,
            .has_workers_cpu = n.has_workers_cpu,
            .workers_cpu_ns = n.workers_cpu_ns,
            .has_workers_wall = n.has_workers_wall,
            .workers_wall_ns = n.workers_wall_ns,
            .has_workers_peak_rss = n.has_workers_peak_rss,
            .workers_peak_rss_bytes = n.workers_peak_rss_bytes,
            .service_count = 0,
        }) catch {};
    }
}

/// Loads `report.cdr1` and completeness state (`COMPLETE` marker) from a run bundle.
pub fn loadBundleReport(io: std.Io, alloc: std.mem.Allocator, bundle_dir: []const u8) !LoadedBundle {
    const complete_path = try std.fmt.allocPrint(alloc, "{s}/COMPLETE", .{bundle_dir});
    defer alloc.free(complete_path);
    const is_complete = blk: {
        std.Io.Dir.cwd().access(io, complete_path, .{}) catch break :blk false;
        break :blk true;
    };

    const cdr_path = try std.fmt.allocPrint(alloc, "{s}/report.cdr1", .{bundle_dir});
    defer alloc.free(cdr_path);
    const cdr_bytes = try std.Io.Dir.cwd().readFileAlloc(io, cdr_path, alloc, .limited(MAX_REPORT_CDR_BYTES));
    defer alloc.free(cdr_bytes);

    const rep = try decodeCdr1(alloc, cdr_bytes);
    errdefer alloc.destroy(rep);
    const owned_dir = try alloc.dupe(u8, bundle_dir);
    return .{
        .alloc = alloc,
        .bundle_dir = owned_dir,
        .is_complete = is_complete,
        .report = rep,
    };
}

/// Formats `RunReport` as canonical JSON with all 64-bit integer counts,
/// timestamps, durations, and byte sizes serialized as decimal strings (spec §10).
/// Pass `is_complete = null` when saving inside a bundle prior to publishing
/// the final `COMPLETE` marker so partial bundles never falsely claim completion.
pub fn formatJson(alloc: std.mem.Allocator, report: *const types.RunReport, is_complete: ?bool) ![]u8 {
    var out: std.Io.Writer.Allocating = .init(alloc);
    errdefer out.deinit();
    const w = &out.writer;

    const run_hex = common.guid.formatHex(report.run_id.value);
    const plan_hex = std.fmt.bytesToHex(report.plan_hash.value, .lower);

    try w.writeAll("{\n");
    try w.print("  \"schema_version\": {d},\n", .{report.schema_version});
    if (is_complete) |done| {
        try w.print("  \"bundle_complete\": {},\n", .{done});
    } else {
        try w.writeAll("  \"bundle_complete\": null,\n");
    }
    try w.print("  \"run_id\": \"{s}\",\n", .{run_hex});
    try w.print("  \"plan_hash\": \"{s}\",\n", .{plan_hex});
    try w.writeAll("  \"scenario_name\": ");
    try writeJsonStr(w, report.scenario_name.slice());
    try w.writeAll(",\n");
    try w.writeAll("  \"histogram_definition\": {\n");
    try w.writeAll("    \"scheme\": ");
    try writeJsonStr(w, report.histogram_scheme.slice());
    try w.writeAll(",\n");
    try w.print("    \"version\": {d},\n", .{report.histogram_scheme_version});
    try w.print("    \"subdivisions\": {d}\n", .{report.histogram_subdivisions});
    try w.writeAll("  },\n");
    try w.writeAll("  \"provenance\": {\n");
    try w.writeAll("    \"control_zzdds_pin\": ");
    try writeJsonStr(w, report.control_zzdds_pin.slice());
    try w.writeAll(",\n");
    try w.writeAll("    \"control_zidl_pin\": ");
    try writeJsonStr(w, report.control_zidl_pin.slice());
    try w.writeAll(",\n");
    try w.writeAll("    \"build_mode\": ");
    try writeJsonStr(w, report.build_mode.slice());
    try w.writeAll(",\n");
    try w.writeAll("    \"discovery_mode\": ");
    try writeJsonStr(w, report.discovery_mode.slice());
    try w.writeAll(",\n");
    try w.print("    \"event_buffer_bytes_per_worker\": \"{d}\",\n", .{report.event_buffer_bytes_per_worker});
    try w.print("    \"probe_enabled\": {},\n", .{report.probe_enabled});
    try w.print("    \"dry_run\": {},\n", .{report.dry_run});
    try w.print("    \"repetitions\": {d},\n", .{report.repetitions});
    try w.print("    \"candidate_domain_id\": {d}\n", .{report.candidate_domain_id});
    try w.writeAll("  },\n");
    try w.writeAll("  \"dimensions\": {\n");
    try w.print("    \"execution_ok\": {},\n", .{report.execution_ok});
    try w.print("    \"topology_ok\": {},\n", .{report.topology_ok});
    try w.print("    \"measurement_valid\": {},\n", .{report.measurement_valid});
    if (report.threshold_configured) {
        try w.print("    \"threshold_result\": \"{s}\",\n", .{if (report.threshold_ok) "PASS" else "FAIL"});
    } else {
        try w.writeAll("    \"threshold_result\": \"NOT_CONFIGURED\",\n");
    }
    try w.print("    \"overall_pass\": {},\n", .{report.overall_pass});
    try w.writeAll("    \"failure_class\": ");
    try writeJsonStr(w, report.failure_class.slice());
    try w.writeAll("\n  },\n");
    try w.writeAll("  \"accounting\": {\n");
    try w.print("    \"workers_expected\": {d},\n", .{report.workers_expected});
    try w.print("    \"workers_reported\": {d},\n", .{report.workers_reported});
    try w.print("    \"dropped_events\": \"{d}\",\n", .{report.dropped_events});
    try w.print("    \"underflow_anomalies\": \"{d}\",\n", .{report.underflow_anomalies});
    try w.print("    \"probe_sent\": \"{d}\",\n", .{report.probe_sent});
    try w.print("    \"probe_received\": \"{d}\",\n", .{report.probe_received});
    try w.print("    \"probe_failed_workers\": \"{d}\",\n", .{report.probe_failed_workers});
    try w.print("    \"incumbent_guid_violations\": \"{d}\"\n", .{report.incumbent_guid_violations});
    try w.writeAll("  },\n");

    try w.writeAll("  \"states\": [\n");
    for (report.states.slice(), 0..) |st, i| {
        if (i > 0) try w.writeAll(",\n");
        try w.writeAll("    {\n");
        try w.print("      \"state_id\": {d},\n", .{st.state_id});
        try w.writeAll("      \"state_name\": ");
        try writeJsonStr(w, st.state_name.slice());
        try w.writeAll(",\n");
        try w.print("      \"expected_pairs\": \"{d}\",\n", .{st.expected_pairs});
        try w.print("      \"validated_pairs\": \"{d}\",\n", .{st.validated_pairs});
        try w.print("      \"missing_pairs\": \"{d}\",\n", .{st.missing_pairs});
        try w.print("      \"missing_ready_pairs\": \"{d}\",\n", .{st.missing_ready_pairs});
        try w.print("      \"unexpected_peers\": \"{d}\",\n", .{st.unexpected_peers});
        try w.print("      \"regressions\": \"{d}\",\n", .{st.regressions});
        try w.print("      \"departures_incomplete\": \"{d}\",\n", .{st.departures_incomplete});
        try w.print("      \"ok\": {}\n", .{st.ok});
        try w.writeAll("    }");
    }
    try w.writeAll("\n  ],\n");

    try w.writeAll("  \"metrics\": [\n");
    for (report.metrics.slice(), 0..) |m, i| {
        if (i > 0) try w.writeAll(",\n");
        try w.writeAll("    {\n");
        try w.writeAll("      \"metric_name\": ");
        try writeJsonStr(w, m.metric_name.slice());
        try w.writeAll(",\n");
        try w.writeAll("      \"scope\": ");
        try writeJsonStr(w, m.scope_label.slice());
        try w.writeAll(",\n");
        try w.print("      \"valid_count\": \"{d}\",\n", .{m.valid_count});
        try w.print("      \"missing_count\": \"{d}\",\n", .{m.missing_count});
        try w.print("      \"invalid_count\": \"{d}\",\n", .{m.invalid_count});
        try w.print("      \"overflow_count\": \"{d}\",\n", .{m.overflow_count});
        try w.print("      \"counter_overflow\": {},\n", .{m.counter_overflow});
        if (m.has_stats) {
            try w.print("      \"min_ns\": \"{d}\",\n", .{m.min_ns});
            try w.print("      \"max_ns\": \"{d}\",\n", .{m.max_ns});
            try w.print("      \"mean_ns\": {d:.3},\n", .{m.mean_ns});
            try w.print("      \"population_variance_ns2\": {d:.3},\n", .{m.population_variance_ns2});
            try w.print("      \"p50\": {{ \"lower_ns\": \"{d}\", \"upper_ns\": \"{d}\", \"midpoint_ns\": \"{d}\" }},\n", .{ m.p50_lower_ns, m.p50_upper_ns, m.p50_mid_ns });
            try w.print("      \"p90\": {{ \"lower_ns\": \"{d}\", \"upper_ns\": \"{d}\", \"midpoint_ns\": \"{d}\" }},\n", .{ m.p90_lower_ns, m.p90_upper_ns, m.p90_mid_ns });
            try w.print("      \"p95\": {{ \"lower_ns\": \"{d}\", \"upper_ns\": \"{d}\", \"midpoint_ns\": \"{d}\" }},\n", .{ m.p95_lower_ns, m.p95_upper_ns, m.p95_mid_ns });
            try w.print("      \"p99\": {{ \"lower_ns\": \"{d}\", \"upper_ns\": \"{d}\", \"midpoint_ns\": \"{d}\" }},\n", .{ m.p99_lower_ns, m.p99_upper_ns, m.p99_mid_ns });
        } else {
            try w.writeAll("      \"min_ns\": null,\n");
            try w.writeAll("      \"max_ns\": null,\n");
            try w.writeAll("      \"mean_ns\": null,\n");
            try w.writeAll("      \"population_variance_ns2\": null,\n");
            try w.writeAll("      \"p50\": null,\n");
            try w.writeAll("      \"p90\": null,\n");
            try w.writeAll("      \"p95\": null,\n");
            try w.writeAll("      \"p99\": null,\n");
        }
        if (m.has_p999) {
            try w.print("      \"p999\": {{ \"lower_ns\": \"{d}\", \"upper_ns\": \"{d}\", \"midpoint_ns\": \"{d}\" }},\n", .{ m.p999_lower_ns, m.p999_upper_ns, m.p999_mid_ns });
            try w.writeAll("      \"p999_suppressed\": false\n");
        } else {
            try w.writeAll("      \"p999\": null,\n");
            try w.print("      \"p999_suppressed\": {}", .{m.p999_suppressed});
            if (m.p999_suppressed) {
                try w.writeAll(",\n      \"p999_note\": ");
                try writeJsonStr(w, common.stats.P999_SUPPRESSED_NOTE);
                try w.writeAll("\n");
            } else {
                try w.writeAll("\n");
            }
        }
        try w.writeAll("    }");
    }
    try w.writeAll("\n  ],\n");

    try w.writeAll("  \"nodes\": [\n");
    for (report.nodes.slice(), 0..) |n, i| {
        if (i > 0) try w.writeAll(",\n");
        const wsha = std.fmt.bytesToHex(n.worker_binary_sha256.value, .lower);
        try w.writeAll("    {\n");
        try w.writeAll("      \"plan_node_label\": ");
        try writeJsonStr(w, n.plan_node_label.slice());
        try w.writeAll(",\n");
        try w.writeAll("      \"node_label\": ");
        try writeJsonStr(w, n.node_label.slice());
        try w.writeAll(",\n");
        try w.writeAll("      \"os_arch\": ");
        try writeJsonStr(w, n.os_arch.slice());
        try w.writeAll(",\n");
        try w.writeAll("      \"worker_version\": ");
        try writeJsonStr(w, n.worker_version.slice());
        try w.writeAll(",\n");
        try w.writeAll("      \"worker_build_mode\": ");
        try writeJsonStr(w, n.worker_build_mode.slice());
        try w.writeAll(",\n");
        try w.print("      \"worker_binary_sha256\": \"{s}\",\n", .{wsha});
        try w.print("      \"worker_count\": {d},\n", .{n.worker_count});
        try w.print("      \"service_count\": {d},\n", .{n.service_count});
        try w.writeAll("      \"peak_rss_semantics\": ");
        try writeJsonStr(w, n.peak_rss_semantics.slice());
        try w.writeAll(",\n");
        try writeOptU64StrField(w, "      ", "agent_cpu_ns", n.has_agent_cpu, n.agent_cpu_ns, true);
        try writeOptU64StrField(w, "      ", "agent_wall_ns", n.has_agent_wall, n.agent_wall_ns, true);
        try writeOptU64StrField(w, "      ", "agent_rss_bytes", n.has_agent_rss, n.agent_rss_bytes, true);
        try writeOptU64StrField(w, "      ", "agent_peak_rss_bytes", n.has_agent_peak_rss, n.agent_peak_rss_bytes, true);
        try writeOptU64StrField(w, "      ", "workers_cpu_ns", n.has_workers_cpu, n.workers_cpu_ns, true);
        try writeOptU64StrField(w, "      ", "workers_wall_ns", n.has_workers_wall, n.workers_wall_ns, true);
        try writeOptU64StrField(w, "      ", "workers_peak_rss_bytes", n.has_workers_peak_rss, n.workers_peak_rss_bytes, true);
        try writeOptU64StrField(w, "      ", "services_cpu_ns", n.has_services_cpu, n.services_cpu_ns, true);
        try writeOptU64StrField(w, "      ", "services_wall_ns", n.has_services_wall, n.services_wall_ns, true);
        try writeOptU64StrField(w, "      ", "services_peak_rss_bytes", n.has_services_peak_rss, n.services_peak_rss_bytes, true);
        try writeOptU64StrField(w, "      ", "net_udp_in_datagrams", n.has_net_udp_in_datagrams, n.net_udp_in_datagrams, true);
        try writeOptU64StrField(w, "      ", "net_udp_out_datagrams", n.has_net_udp_out_datagrams, n.net_udp_out_datagrams, true);
        try writeOptU64StrField(w, "      ", "net_udp_rcvbuf_errors", n.has_net_udp_rcvbuf_errors, n.net_udp_rcvbuf_errors, true);
        try writeOptU64StrField(w, "      ", "net_rx_bytes", n.has_net_rx_bytes, n.net_rx_bytes, true);
        try writeOptU64StrField(w, "      ", "net_tx_bytes", n.has_net_tx_bytes, n.net_tx_bytes, false);
        try w.writeAll("    }");
    }
    try w.writeAll("\n  ],\n");

    try w.writeAll("  \"workloads\": [\n");
    for (report.workloads.slice(), 0..) |wl, i| {
        if (i > 0) try w.writeAll(",\n");
        try w.writeAll("    {\n");
        try w.print("      \"state_id\": {d},\n", .{wl.state_id});
        try w.writeAll("      \"state_name\": ");
        try writeJsonStr(w, wl.state_name.slice());
        try w.writeAll(",\n");
        try w.writeAll("      \"workload_kind\": ");
        try writeJsonStr(w, wl.workload_kind.slice());
        try w.writeAll(",\n");
        try w.print("      \"payload_bytes\": {d},\n", .{wl.payload_bytes});
        try w.print("      \"duration_ns\": \"{d}\",\n", .{wl.duration_ns});
        try w.print("      \"samples_sent\": \"{d}\",\n", .{wl.samples_sent});
        try w.print("      \"samples_received\": \"{d}\",\n", .{wl.samples_received});
        try w.print("      \"bytes_sent\": \"{d}\",\n", .{wl.bytes_sent});
        try w.print("      \"bytes_received\": \"{d}\",\n", .{wl.bytes_received});
        try w.print("      \"samples_lost\": \"{d}\",\n", .{wl.samples_lost});
        try w.print("      \"samples_out_of_order\": \"{d}\",\n", .{wl.samples_out_of_order});
        try w.print("      \"samples_duplicate\": \"{d}\",\n", .{wl.samples_duplicate});
        try w.print("      \"payload_corrupt\": \"{d}\",\n", .{wl.payload_corrupt});
        try w.print("      \"samples_per_sec\": {d:.3},\n", .{wl.samples_per_sec});
        try w.print("      \"mebibytes_per_sec\": {d:.3}\n", .{wl.mebibytes_per_sec});
        try w.writeAll("    }");
    }
    try w.writeAll("\n  ]\n}\n");

    return out.toOwnedSlice();
}

/// Formats `RunReport` as a human-readable text report (`report.txt`).
pub fn formatText(alloc: std.mem.Allocator, report: *const types.RunReport, is_complete: ?bool) ![]u8 {
    var out: std.Io.Writer.Allocating = .init(alloc);
    errdefer out.deinit();
    const w = &out.writer;

    const run_hex = common.guid.formatHex(report.run_id.value);
    const plan_hex = std.fmt.bytesToHex(report.plan_hash.value, .lower);

    try w.print("zzest Run Report ({s})\n", .{report.scenario_name.slice()});
    try w.writeAll("========================================================================\n");
    const status_str: []const u8 = if (is_complete) |done|
        (if (done) "COMPLETE" else "PARTIAL (missing COMPLETE marker)")
    else
        "PENDING (check COMPLETE marker)";
    try w.print("bundle_status:          {s}\n", .{status_str});
    try w.print("schema_version:         {d} (histogram={s} v{d}, subdivisions={d})\n", .{
        report.schema_version,
        report.histogram_scheme.slice(),
        report.histogram_scheme_version,
        report.histogram_subdivisions,
    });
    try w.print("run_id:                 {s}\n", .{run_hex});
    try w.print("plan_hash:              {s}\n", .{plan_hex});
    try w.print("control_pins:           zzdds={s} zidl={s} build={s}\n", .{
        report.control_zzdds_pin.slice(),
        report.control_zidl_pin.slice(),
        report.build_mode.slice(),
    });
    try w.print("run_config:             domain={d} mode={s} reps={d} probe={} dry_run={} ev_buf={d}B\n", .{
        report.candidate_domain_id,
        report.discovery_mode.slice(),
        report.repetitions,
        report.probe_enabled,
        report.dry_run,
        report.event_buffer_bytes_per_worker,
    });

    try w.writeAll("\nDimensions (spec §10):\n");
    try w.print("  execution_outcome:    {s}\n", .{if (report.execution_ok) "PASS" else "FAIL"});
    try w.print("  topology_correctness: {s}\n", .{if (report.topology_ok) "PASS" else "FAIL"});
    try w.print("  measurement_validity: {s}\n", .{if (report.measurement_valid) "PASS" else "FAIL"});
    try w.print("  threshold_result:     {s}\n", .{if (!report.threshold_configured) "NOT_CONFIGURED" else if (report.threshold_ok) "PASS" else "FAIL"});
    try w.print("  overall:              {s} (failure_class={s})\n", .{
        if (report.overall_pass) "PASS" else "FAIL",
        report.failure_class.slice(),
    });

    try w.writeAll("\nAccounting:\n");
    try w.print("  workers:              {d}/{d}\n", .{ report.workers_reported, report.workers_expected });
    try w.print("  dropped_events:       {d} (underflow_anomalies={d})\n", .{ report.dropped_events, report.underflow_anomalies });
    try w.print("  probe:                sent={d} received={d} failed_workers={d}\n", .{ report.probe_sent, report.probe_received, report.probe_failed_workers });
    try w.print("  incumbent_violations: {d}\n", .{report.incumbent_guid_violations});

    try w.writeAll("\nStates:\n");
    for (report.states.slice()) |st| {
        try w.print("  [{d}] {s}: {s} validated={d}/{d} missing={d} missing_ready={d} unexpected={d} regressions={d} dep_incomplete={d}\n", .{
            st.state_id,
            st.state_name.slice(),
            if (st.ok) "PASS" else "FAIL",
            st.validated_pairs,
            st.expected_pairs,
            st.missing_pairs,
            st.missing_ready_pairs,
            st.unexpected_peers,
            st.regressions,
            st.departures_incomplete,
        });
    }

    try w.writeAll("\nDiscovery Distributions (local monotonic ns, same-process deltas only):\n");
    for (report.metrics.slice()) |m| {
        if (!m.has_stats) {
            try w.print("  {s} ({s}): n={d} missing={d} invalid={d} overflow={d} [absent]\n", .{
                m.metric_name.slice(),
                m.scope_label.slice(),
                m.valid_count,
                m.missing_count,
                m.invalid_count,
                m.overflow_count,
            });
            continue;
        }
        try w.print(
            "  {s} ({s}): n={d} missing={d} min={d}ns max={d}ns mean={d:.1}ns var={d:.1}ns^2 p50=[{d},{d})~{d}ns p95=[{d},{d})~{d}ns p99=[{d},{d})~{d}ns",
            .{
                m.metric_name.slice(),
                m.scope_label.slice(),
                m.valid_count,
                m.missing_count,
                m.min_ns,
                m.max_ns,
                m.mean_ns,
                m.population_variance_ns2,
                m.p50_lower_ns,
                m.p50_upper_ns,
                m.p50_mid_ns,
                m.p95_lower_ns,
                m.p95_upper_ns,
                m.p95_mid_ns,
                m.p99_lower_ns,
                m.p99_upper_ns,
                m.p99_mid_ns,
            },
        );
        if (m.has_p999) {
            try w.print(" p99.9=[{d},{d})~{d}ns\n", .{ m.p999_lower_ns, m.p999_upper_ns, m.p999_mid_ns });
        } else if (m.p999_suppressed) {
            try w.writeAll(" p99.9=suppressed(<10000)\n");
        } else {
            try w.writeAll("\n");
        }
    }

    try w.writeAll("\nNodes & Resource Overhead (node-agent vs candidate workers separated):\n");
    for (report.nodes.slice()) |n| {
        const wsha = std.fmt.bytesToHex(n.worker_binary_sha256.value, .lower);
        try w.print("  {s} -> {s} ({s}): workers={d} candidate={s} ({s}) sha256={s}\n", .{
            n.plan_node_label.slice(),
            n.node_label.slice(),
            n.os_arch.slice(),
            n.worker_count,
            n.worker_version.slice(),
            n.worker_build_mode.slice(),
            wsha[0..16],
        });
        try w.writeAll("    node-agent: ");
        if (n.has_agent_cpu and n.has_agent_wall and n.agent_wall_ns > 0) {
            const pct = (@as(f64, @floatFromInt(n.agent_cpu_ns)) / @as(f64, @floatFromInt(n.agent_wall_ns))) * 100.0;
            try w.print("cpu={d}ns ({d:.2}% of 1 CPU)", .{ n.agent_cpu_ns, pct });
        } else if (n.has_agent_cpu) {
            try w.print("cpu={d}ns", .{n.agent_cpu_ns});
        } else {
            try w.writeAll("cpu=unavailable");
        }
        if (n.has_agent_peak_rss) {
            try w.print(" peak_rss={d}B ({s})\n", .{ n.agent_peak_rss_bytes, n.peak_rss_semantics.slice() });
        } else {
            try w.writeAll(" peak_rss=unavailable\n");
        }

        try w.writeAll("    workers:    ");
        if (n.has_workers_cpu and n.has_workers_wall and n.workers_wall_ns > 0) {
            const pct = (@as(f64, @floatFromInt(n.workers_cpu_ns)) / @as(f64, @floatFromInt(n.workers_wall_ns))) * 100.0;
            try w.print("cpu={d}ns ({d:.2}% of 1 CPU)", .{ n.workers_cpu_ns, pct });
        } else if (n.has_workers_cpu) {
            try w.print("cpu={d}ns", .{n.workers_cpu_ns});
        } else {
            try w.writeAll("cpu=unavailable");
        }
        if (n.has_workers_peak_rss) {
            try w.print(" peak_rss={d}B ({s})\n", .{ n.workers_peak_rss_bytes, n.peak_rss_semantics.slice() });
        } else {
            try w.writeAll(" peak_rss=unavailable\n");
        }
        if (n.service_count > 0) {
            try w.print("    services({d}): ", .{n.service_count});
            if (n.has_services_cpu and n.has_services_wall and n.services_wall_ns > 0) {
                const pct = (@as(f64, @floatFromInt(n.services_cpu_ns)) / @as(f64, @floatFromInt(n.services_wall_ns))) * 100.0;
                try w.print("cpu={d}ns ({d:.2}% of 1 CPU)", .{ n.services_cpu_ns, pct });
            } else if (n.has_services_cpu) {
                try w.print("cpu={d}ns", .{n.services_cpu_ns});
            } else {
                try w.writeAll("cpu=unavailable");
            }
            if (n.has_services_peak_rss) {
                try w.print(" peak_rss={d}B ({s})\n", .{ n.services_peak_rss_bytes, n.peak_rss_semantics.slice() });
            } else {
                try w.writeAll(" peak_rss=unavailable\n");
            }
        }
        if (n.has_net_udp_in_datagrams or n.has_net_udp_out_datagrams or n.has_net_udp_rcvbuf_errors or n.has_net_rx_bytes or n.has_net_tx_bytes) {
            try w.writeAll("    wire_net:   ");
            if (n.has_net_udp_out_datagrams) try w.print("udp_out={d} ", .{n.net_udp_out_datagrams});
            if (n.has_net_udp_in_datagrams) try w.print("udp_in={d} ", .{n.net_udp_in_datagrams});
            if (n.has_net_udp_rcvbuf_errors) try w.print("udp_rcvbuf_err={d} ", .{n.net_udp_rcvbuf_errors});
            if (n.has_net_tx_bytes) try w.print("tx_bytes={d} ", .{n.net_tx_bytes});
            if (n.has_net_rx_bytes) try w.print("rx_bytes={d}", .{n.net_rx_bytes});
            try w.writeAll("\n");
        }
    }

    if (report.workloads.len > 0) {
        try w.writeAll("\nData-Plane Workloads:\n");
        for (report.workloads.slice()) |wl| {
            try w.print(
                "  [{d}] {s} ({s}, payload={d}B): sent={d} recv={d} lost={d} ooo={d} dup={d} corrupt={d} rate={d:.1} samples/s ({d:.3} MiB/s)\n",
                .{
                    wl.state_id,
                    wl.state_name.slice(),
                    wl.workload_kind.slice(),
                    wl.payload_bytes,
                    wl.samples_sent,
                    wl.samples_received,
                    wl.samples_lost,
                    wl.samples_out_of_order,
                    wl.samples_duplicate,
                    wl.payload_corrupt,
                    wl.samples_per_sec,
                    wl.mebibytes_per_sec,
                },
            );
        }
    }

    return out.toOwnedSlice();
}

fn entityGenKey(entity_id: u32, generation: u32) u64 {
    return (@as(u64, entity_id) << 32) | @as(u64, generation);
}

fn pairHashKey(entity_id: u32, peer_guid: [16]u8) u64 {
    var h = std.hash.Wyhash.init(entity_id);
    h.update(&peer_guid);
    return h.final();
}

fn writeOptU64StrField(
    w: anytype,
    indent: []const u8,
    key: []const u8,
    present: bool,
    val: u64,
    comma: bool,
) !void {
    try w.print("{s}\"{s}\": ", .{ indent, key });
    if (present) {
        try w.print("\"{d}\"", .{val});
    } else {
        try w.writeAll("null");
    }
    if (comma) try w.writeAll(",\n") else try w.writeAll("\n");
}

pub fn writeJsonStr(w: anytype, s: []const u8) !void {
    try w.writeByte('"');
    for (s) |c| {
        switch (c) {
            '"' => try w.writeAll("\\\""),
            '\\' => try w.writeAll("\\\\"),
            '\n' => try w.writeAll("\\n"),
            '\r' => try w.writeAll("\\r"),
            '\t' => try w.writeAll("\\t"),
            else => {
                if (c < 0x20) {
                    try w.print("\\u{x:0>4}", .{c});
                } else {
                    try w.writeByte(c);
                }
            },
        }
    }
    try w.writeByte('"');
}
