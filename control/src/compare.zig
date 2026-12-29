//! Offline run comparison with explicit compatibility diagnostics (spec §10).
//!
//! Compares two run bundles' canonical `report.cdr1` records. Flags incompatible
//! schema/metric definitions, instrumentation settings, build mode, control pins,
//! scenario/plan hash, placement/OS-arch, and partial/invalid runs. Does not
//! claim statistical significance or auto-gate regressions in v1.

const std = @import("std");
const common = @import("zzest_common");
const report_mod = @import("run_report.zig");
const types = report_mod.types;

pub const MetricDelta = struct {
    metric_name: []const u8,
    scope: []const u8,
    base_count: u64,
    cand_count: u64,
    has_base: bool,
    has_cand: bool,
    base_p50_mid_ns: u64,
    cand_p50_mid_ns: u64,
    base_p99_mid_ns: u64,
    cand_p99_mid_ns: u64,
    base_mean_ns: f64,
    cand_mean_ns: f64,
};

pub const WorkloadDelta = struct {
    state_name: []const u8,
    workload_kind: []const u8,
    payload_bytes: u32,
    base_samples_per_sec: f64,
    cand_samples_per_sec: f64,
    base_mib_per_sec: f64,
    cand_mib_per_sec: f64,
    base_lost: u64,
    cand_lost: u64,
    base_corrupt: u64,
    cand_corrupt: u64,
};

pub const NodeNetDelta = struct {
    node_label: []const u8,
    base_udp_out: ?u64 = null,
    cand_udp_out: ?u64 = null,
    base_udp_in: ?u64 = null,
    cand_udp_in: ?u64 = null,
    base_udp_rcvbuf_errors: ?u64 = null,
    cand_udp_rcvbuf_errors: ?u64 = null,
    base_tx_bytes: ?u64 = null,
    cand_tx_bytes: ?u64 = null,
    base_rx_bytes: ?u64 = null,
    cand_rx_bytes: ?u64 = null,
};

pub const CompareResult = struct {
    arena: std.heap.ArenaAllocator,
    compatible: bool,
    incompatibilities: []const []const u8,
    warnings: []const []const u8,
    deltas: []const MetricDelta,
    workload_deltas: []const WorkloadDelta = &.{},
    net_deltas: []const NodeNetDelta = &.{},
    base_overall_pass: bool,
    cand_overall_pass: bool,
    base_scenario: []const u8,
    cand_scenario: []const u8,
    base_run_id: [16]u8,
    cand_run_id: [16]u8,

    pub fn deinit(self: *CompareResult) void {
        self.arena.deinit();
    }

    pub fn formatText(self: *const CompareResult, alloc: std.mem.Allocator) ![]u8 {
        var out: std.Io.Writer.Allocating = .init(alloc);
        errdefer out.deinit();
        const w = &out.writer;

        const base_hex = common.guid.formatHex(self.base_run_id);
        const cand_hex = common.guid.formatHex(self.cand_run_id);

        try w.writeAll("zzest Run Comparison\n");
        try w.writeAll("========================================================================\n");
        try w.print("baseline:     {s} (scenario={s}, overall={s})\n", .{
            base_hex,
            self.base_scenario,
            if (self.base_overall_pass) "PASS" else "FAIL",
        });
        try w.print("candidate:    {s} (scenario={s}, overall={s})\n", .{
            cand_hex,
            self.cand_scenario,
            if (self.cand_overall_pass) "PASS" else "FAIL",
        });
        try w.print("compatible:   {}\n", .{self.compatible});

        if (self.incompatibilities.len > 0) {
            try w.writeAll("\nIncompatibilities (spec §10):\n");
            for (self.incompatibilities) |inc| {
                try w.print("  [INCOMPATIBLE] {s}\n", .{inc});
            }
        }
        if (self.warnings.len > 0) {
            try w.writeAll("\nWarnings:\n");
            for (self.warnings) |warn| {
                try w.print("  [WARN] {s}\n", .{warn});
            }
        }

        try w.writeAll("\nMetric Deltas (midpoint ns; informational only, no significance claim):\n");
        for (self.deltas) |d| {
            if (!d.has_base or !d.has_cand) {
                try w.print("  {s} ({s}): base_n={d} cand_n={d} [incomplete]\n", .{
                    d.metric_name,
                    d.scope,
                    d.base_count,
                    d.cand_count,
                });
                continue;
            }
            const p50_diff: i128 = @as(i128, d.cand_p50_mid_ns) - @as(i128, d.base_p50_mid_ns);
            const p99_diff: i128 = @as(i128, d.cand_p99_mid_ns) - @as(i128, d.base_p99_mid_ns);
            const mean_diff: f64 = d.cand_mean_ns - d.base_mean_ns;
            try w.print("  {s} ({s}): n={d}->{d} p50={d}->{d}ns ({d}ns) p99={d}->{d}ns ({d}ns) mean={d:.1}->{d:.1}ns ({d:.1}ns)\n", .{
                d.metric_name,
                d.scope,
                d.base_count,
                d.cand_count,
                d.base_p50_mid_ns,
                d.cand_p50_mid_ns,
                p50_diff,
                d.base_p99_mid_ns,
                d.cand_p99_mid_ns,
                p99_diff,
                d.base_mean_ns,
                d.cand_mean_ns,
                mean_diff,
            });
        }

        if (self.workload_deltas.len > 0) {
            try w.writeAll("\nWorkload Deltas:\n");
            for (self.workload_deltas) |wd| {
                const sps_diff = wd.cand_samples_per_sec - wd.base_samples_per_sec;
                const mib_diff = wd.cand_mib_per_sec - wd.base_mib_per_sec;
                try w.print(
                    "  {s} ({s}, {d}B): {d:.1}->{d:.1} samples/s ({d:.1}) {d:.3}->{d:.3} MiB/s ({d:.3}) lost={d}->{d} corrupt={d}->{d}\n",
                    .{
                        wd.state_name,
                        wd.workload_kind,
                        wd.payload_bytes,
                        wd.base_samples_per_sec,
                        wd.cand_samples_per_sec,
                        sps_diff,
                        wd.base_mib_per_sec,
                        wd.cand_mib_per_sec,
                        mib_diff,
                        wd.base_lost,
                        wd.cand_lost,
                        wd.base_corrupt,
                        wd.cand_corrupt,
                    },
                );
            }
        }

        if (self.net_deltas.len > 0) {
            try w.writeAll("\nWire Traffic Deltas (host OS counters):\n");
            for (self.net_deltas) |nd| {
                try w.print("  {s}:", .{nd.node_label});
                if (nd.base_udp_out != null and nd.cand_udp_out != null) {
                    const diff: i128 = @as(i128, nd.cand_udp_out.?) - @as(i128, nd.base_udp_out.?);
                    try w.print(" udp_out={d}->{d} ({d})", .{ nd.base_udp_out.?, nd.cand_udp_out.?, diff });
                }
                if (nd.base_udp_in != null and nd.cand_udp_in != null) {
                    const diff: i128 = @as(i128, nd.cand_udp_in.?) - @as(i128, nd.base_udp_in.?);
                    try w.print(" udp_in={d}->{d} ({d})", .{ nd.base_udp_in.?, nd.cand_udp_in.?, diff });
                }
                if (nd.base_udp_rcvbuf_errors != null and nd.cand_udp_rcvbuf_errors != null) {
                    const diff: i128 = @as(i128, nd.cand_udp_rcvbuf_errors.?) - @as(i128, nd.base_udp_rcvbuf_errors.?);
                    try w.print(" udp_rcvbuf_err={d}->{d} ({d})", .{ nd.base_udp_rcvbuf_errors.?, nd.cand_udp_rcvbuf_errors.?, diff });
                }
                if (nd.base_tx_bytes != null and nd.cand_tx_bytes != null) {
                    const diff: i128 = @as(i128, nd.cand_tx_bytes.?) - @as(i128, nd.base_tx_bytes.?);
                    try w.print(" tx_bytes={d}->{d} ({d})", .{ nd.base_tx_bytes.?, nd.cand_tx_bytes.?, diff });
                }
                if (nd.base_rx_bytes != null and nd.cand_rx_bytes != null) {
                    const diff: i128 = @as(i128, nd.cand_rx_bytes.?) - @as(i128, nd.base_rx_bytes.?);
                    try w.print(" rx_bytes={d}->{d} ({d})", .{ nd.base_rx_bytes.?, nd.cand_rx_bytes.?, diff });
                }
                try w.writeAll("\n");
            }
        }

        return out.toOwnedSlice();
    }

    pub fn formatJson(self: *const CompareResult, alloc: std.mem.Allocator) ![]u8 {
        var out: std.Io.Writer.Allocating = .init(alloc);
        errdefer out.deinit();
        const w = &out.writer;

        const base_hex = common.guid.formatHex(self.base_run_id);
        const cand_hex = common.guid.formatHex(self.cand_run_id);

        try w.writeAll("{\n");
        try w.print("  \"compatible\": {},\n", .{self.compatible});
        try w.print("  \"baseline_run_id\": \"{s}\",\n", .{base_hex});
        try w.print("  \"candidate_run_id\": \"{s}\",\n", .{cand_hex});
        try w.print("  \"baseline_overall_pass\": {},\n", .{self.base_overall_pass});
        try w.print("  \"candidate_overall_pass\": {},\n", .{self.cand_overall_pass});

        try w.writeAll("  \"incompatibilities\": [");
        for (self.incompatibilities, 0..) |inc, i| {
            if (i > 0) try w.writeAll(", ");
            try report_mod.writeJsonStr(w, inc);
        }
        try w.writeAll("],\n");

        try w.writeAll("  \"warnings\": [");
        for (self.warnings, 0..) |warn, i| {
            if (i > 0) try w.writeAll(", ");
            try report_mod.writeJsonStr(w, warn);
        }
        try w.writeAll("],\n");

        try w.writeAll("  \"metrics\": [\n");
        for (self.deltas, 0..) |d, i| {
            if (i > 0) try w.writeAll(",\n");
            try w.writeAll("    {\n");
            try w.writeAll("      \"metric_name\": ");
            try report_mod.writeJsonStr(w, d.metric_name);
            try w.writeAll(",\n");
            try w.writeAll("      \"scope\": ");
            try report_mod.writeJsonStr(w, d.scope);
            try w.writeAll(",\n");
            try w.print("      \"baseline_count\": \"{d}\",\n", .{d.base_count});
            try w.print("      \"candidate_count\": \"{d}\",\n", .{d.cand_count});
            if (d.has_base and d.has_cand) {
                const p50_diff: i128 = @as(i128, d.cand_p50_mid_ns) - @as(i128, d.base_p50_mid_ns);
                const p99_diff: i128 = @as(i128, d.cand_p99_mid_ns) - @as(i128, d.base_p99_mid_ns);
                try w.print("      \"baseline_p50_mid_ns\": \"{d}\",\n", .{d.base_p50_mid_ns});
                try w.print("      \"candidate_p50_mid_ns\": \"{d}\",\n", .{d.cand_p50_mid_ns});
                try w.print("      \"delta_p50_mid_ns\": \"{d}\",\n", .{p50_diff});
                try w.print("      \"baseline_p99_mid_ns\": \"{d}\",\n", .{d.base_p99_mid_ns});
                try w.print("      \"candidate_p99_mid_ns\": \"{d}\",\n", .{d.cand_p99_mid_ns});
                try w.print("      \"delta_p99_mid_ns\": \"{d}\",\n", .{p99_diff});
                try w.print("      \"baseline_mean_ns\": {d:.3},\n", .{d.base_mean_ns});
                try w.print("      \"candidate_mean_ns\": {d:.3}\n", .{d.cand_mean_ns});
            } else {
                try w.writeAll("      \"baseline_p50_mid_ns\": null,\n");
                try w.writeAll("      \"candidate_p50_mid_ns\": null,\n");
                try w.writeAll("      \"delta_p50_mid_ns\": null,\n");
                try w.writeAll("      \"baseline_p99_mid_ns\": null,\n");
                try w.writeAll("      \"candidate_p99_mid_ns\": null,\n");
                try w.writeAll("      \"delta_p99_mid_ns\": null,\n");
                try w.writeAll("      \"baseline_mean_ns\": null,\n");
                try w.writeAll("      \"candidate_mean_ns\": null\n");
            }
            try w.writeAll("    }");
        }
        try w.writeAll("\n  ],\n");

        try w.writeAll("  \"workloads\": [\n");
        for (self.workload_deltas, 0..) |wd, i| {
            if (i > 0) try w.writeAll(",\n");
            try w.writeAll("    {\n");
            try w.writeAll("      \"state_name\": ");
            try report_mod.writeJsonStr(w, wd.state_name);
            try w.writeAll(",\n");
            try w.writeAll("      \"workload_kind\": ");
            try report_mod.writeJsonStr(w, wd.workload_kind);
            try w.writeAll(",\n");
            try w.print("      \"payload_bytes\": {d},\n", .{wd.payload_bytes});
            try w.print("      \"baseline_samples_per_sec\": {d:.3},\n", .{wd.base_samples_per_sec});
            try w.print("      \"candidate_samples_per_sec\": {d:.3},\n", .{wd.cand_samples_per_sec});
            try w.print("      \"baseline_mebibytes_per_sec\": {d:.3},\n", .{wd.base_mib_per_sec});
            try w.print("      \"candidate_mebibytes_per_sec\": {d:.3},\n", .{wd.cand_mib_per_sec});
            try w.print("      \"baseline_lost\": \"{d}\",\n", .{wd.base_lost});
            try w.print("      \"candidate_lost\": \"{d}\",\n", .{wd.cand_lost});
            try w.print("      \"baseline_corrupt\": \"{d}\",\n", .{wd.base_corrupt});
            try w.print("      \"candidate_corrupt\": \"{d}\"\n", .{wd.cand_corrupt});
            try w.writeAll("    }");
        }
        try w.writeAll("\n  ],\n");

        try w.writeAll("  \"wire_traffic\": [\n");
        for (self.net_deltas, 0..) |nd, i| {
            if (i > 0) try w.writeAll(",\n");
            try w.writeAll("    {\n");
            try w.writeAll("      \"node_label\": ");
            try report_mod.writeJsonStr(w, nd.node_label);
            try w.writeAll(",\n");
            try writeOptU64Json(w, "baseline_udp_out_datagrams", nd.base_udp_out, true);
            try writeOptU64Json(w, "candidate_udp_out_datagrams", nd.cand_udp_out, true);
            try writeOptU64Json(w, "baseline_udp_in_datagrams", nd.base_udp_in, true);
            try writeOptU64Json(w, "candidate_udp_in_datagrams", nd.cand_udp_in, true);
            try writeOptU64Json(w, "baseline_udp_rcvbuf_errors", nd.base_udp_rcvbuf_errors, true);
            try writeOptU64Json(w, "candidate_udp_rcvbuf_errors", nd.cand_udp_rcvbuf_errors, true);
            try writeOptU64Json(w, "baseline_tx_bytes", nd.base_tx_bytes, true);
            try writeOptU64Json(w, "candidate_tx_bytes", nd.cand_tx_bytes, true);
            try writeOptU64Json(w, "baseline_rx_bytes", nd.base_rx_bytes, true);
            try writeOptU64Json(w, "candidate_rx_bytes", nd.cand_rx_bytes, false);
            try w.writeAll("    }");
        }
        try w.writeAll("\n  ]\n}\n");

        return out.toOwnedSlice();
    }
};

fn writeOptU64Json(w: anytype, key: []const u8, val: ?u64, comma: bool) !void {
    if (val) |v| {
        try w.print("      \"{s}\": \"{d}\"{s}\n", .{ key, v, if (comma) "," else "" });
    } else {
        try w.print("      \"{s}\": null{s}\n", .{ key, if (comma) "," else "" });
    }
}

pub fn compareReports(
    backing_alloc: std.mem.Allocator,
    base: *const types.RunReport,
    base_complete: bool,
    cand: *const types.RunReport,
    cand_complete: bool,
) !CompareResult {
    var arena = std.heap.ArenaAllocator.init(backing_alloc);
    errdefer arena.deinit();
    const a = arena.allocator();

    var incomp: std.ArrayList([]const u8) = .empty;
    var warns: std.ArrayList([]const u8) = .empty;

    // Schema & histogram definition compatibility (spec §10).
    if (base.schema_version != cand.schema_version) {
        try incomp.append(a, try std.fmt.allocPrint(a, "report schema_version mismatch: {d} vs {d}", .{ base.schema_version, cand.schema_version }));
    }
    if (!std.mem.eql(u8, base.histogram_scheme.slice(), cand.histogram_scheme.slice()) or
        base.histogram_scheme_version != cand.histogram_scheme_version or
        base.histogram_subdivisions != cand.histogram_subdivisions)
    {
        try incomp.append(a, try std.fmt.allocPrint(a, "histogram definition mismatch: {s} v{d}/{d} vs {s} v{d}/{d}", .{
            base.histogram_scheme.slice(),
            base.histogram_scheme_version,
            base.histogram_subdivisions,
            cand.histogram_scheme.slice(),
            cand.histogram_scheme_version,
            cand.histogram_subdivisions,
        }));
    }

    // Scenario & plan compatibility.
    if (!std.mem.eql(u8, base.scenario_name.slice(), cand.scenario_name.slice())) {
        try incomp.append(a, try std.fmt.allocPrint(a, "scenario_name mismatch: '{s}' vs '{s}'", .{ base.scenario_name.slice(), cand.scenario_name.slice() }));
    }
    if (!std.mem.eql(u8, &base.plan_hash.value, &cand.plan_hash.value)) {
        try incomp.append(a, "plan_hash mismatch (expanded plan differs)");
    }

    // Instrumentation & build mode compatibility.
    if (base.event_buffer_bytes_per_worker != cand.event_buffer_bytes_per_worker) {
        try incomp.append(a, try std.fmt.allocPrint(a, "event_buffer_bytes_per_worker mismatch: {d} vs {d}", .{ base.event_buffer_bytes_per_worker, cand.event_buffer_bytes_per_worker }));
    }
    if (base.probe_enabled != cand.probe_enabled) {
        try incomp.append(a, try std.fmt.allocPrint(a, "probe_enabled mismatch: {} vs {}", .{ base.probe_enabled, cand.probe_enabled }));
    }
    if (base.dry_run != cand.dry_run) {
        try incomp.append(a, try std.fmt.allocPrint(a, "dry_run mismatch: {} vs {}", .{ base.dry_run, cand.dry_run }));
    }
    if (!std.mem.eql(u8, base.build_mode.slice(), cand.build_mode.slice())) {
        try incomp.append(a, try std.fmt.allocPrint(a, "build_mode mismatch: '{s}' vs '{s}'", .{ base.build_mode.slice(), cand.build_mode.slice() }));
    }
    if (!std.mem.eql(u8, base.discovery_mode.slice(), cand.discovery_mode.slice())) {
        try incomp.append(a, try std.fmt.allocPrint(a, "discovery_mode mismatch: '{s}' vs '{s}'", .{ base.discovery_mode.slice(), cand.discovery_mode.slice() }));
    }
    if (!std.mem.eql(u8, base.control_zzdds_pin.slice(), cand.control_zzdds_pin.slice()) or
        !std.mem.eql(u8, base.control_zidl_pin.slice(), cand.control_zidl_pin.slice()))
    {
        try incomp.append(a, try std.fmt.allocPrint(a, "control pin mismatch: ({s}/{s}) vs ({s}/{s})", .{
            base.control_zzdds_pin.slice(),
            base.control_zidl_pin.slice(),
            cand.control_zzdds_pin.slice(),
            cand.control_zidl_pin.slice(),
        }));
    }

    // Placement (logical-to-physical assignment), OS-arch, worker count, and worker build mode compatibility.
    if (base.nodes.len != cand.nodes.len) {
        try incomp.append(a, try std.fmt.allocPrint(a, "node count mismatch: {d} vs {d}", .{ base.nodes.len, cand.nodes.len }));
    } else {
        for (base.nodes.slice()) |bn| {
            const b_logical = if (bn.plan_node_label.len > 0) bn.plan_node_label.slice() else bn.node_label.slice();
            var matched_node = false;
            for (cand.nodes.slice()) |cn| {
                const c_logical = if (cn.plan_node_label.len > 0) cn.plan_node_label.slice() else cn.node_label.slice();
                if (!std.mem.eql(u8, b_logical, c_logical)) continue;
                matched_node = true;
                if (!std.mem.eql(u8, bn.node_label.slice(), cn.node_label.slice())) {
                    try incomp.append(a, try std.fmt.allocPrint(a, "logical node '{s}' physical target mismatch: '{s}' vs '{s}'", .{
                        b_logical,
                        bn.node_label.slice(),
                        cn.node_label.slice(),
                    }));
                }
                if (!std.mem.eql(u8, bn.os_arch.slice(), cn.os_arch.slice())) {
                    try incomp.append(a, try std.fmt.allocPrint(a, "node '{s}' os_arch mismatch: '{s}' vs '{s}'", .{
                        b_logical,
                        bn.os_arch.slice(),
                        cn.os_arch.slice(),
                    }));
                }
                if (bn.worker_count != cn.worker_count) {
                    try incomp.append(a, try std.fmt.allocPrint(a, "node '{s}' worker_count mismatch: {d} vs {d}", .{
                        b_logical,
                        bn.worker_count,
                        cn.worker_count,
                    }));
                }
                if (!std.mem.eql(u8, bn.worker_build_mode.slice(), cn.worker_build_mode.slice())) {
                    try incomp.append(a, try std.fmt.allocPrint(a, "node '{s}' worker_build_mode mismatch: '{s}' vs '{s}'", .{
                        b_logical,
                        bn.worker_build_mode.slice(),
                        cn.worker_build_mode.slice(),
                    }));
                }
                break;
            }
            if (!matched_node) {
                try incomp.append(a, try std.fmt.allocPrint(a, "logical node placement '{s}' missing in candidate", .{b_logical}));
            }
        }
    }

    // Bundle completeness and measurement validity warnings.
    if (!base_complete) try warns.append(a, "baseline bundle is PARTIAL (missing COMPLETE marker)");
    if (!cand_complete) try warns.append(a, "candidate bundle is PARTIAL (missing COMPLETE marker)");
    if (!base.measurement_valid) try warns.append(a, "baseline measurement_valid=false");
    if (!cand.measurement_valid) try warns.append(a, "candidate measurement_valid=false");

    // Compute per-metric deltas.
    var deltas: std.ArrayList(MetricDelta) = .empty;
    for (base.metrics.slice()) |bm| {
        var found: ?types.MetricReport = null;
        for (cand.metrics.slice()) |cm| {
            if (std.mem.eql(u8, bm.metric_name.slice(), cm.metric_name.slice()) and
                std.mem.eql(u8, bm.scope_label.slice(), cm.scope_label.slice()))
            {
                found = cm;
                break;
            }
        }
        const cm = found orelse types.MetricReport{};
        try deltas.append(a, .{
            .metric_name = try a.dupe(u8, bm.metric_name.slice()),
            .scope = try a.dupe(u8, bm.scope_label.slice()),
            .base_count = bm.valid_count,
            .cand_count = if (found != null) cm.valid_count else 0,
            .has_base = bm.has_stats,
            .has_cand = found != null and cm.has_stats,
            .base_p50_mid_ns = bm.p50_mid_ns,
            .cand_p50_mid_ns = if (found != null) cm.p50_mid_ns else 0,
            .base_p99_mid_ns = bm.p99_mid_ns,
            .cand_p99_mid_ns = if (found != null) cm.p99_mid_ns else 0,
            .base_mean_ns = bm.mean_ns,
            .cand_mean_ns = if (found != null) cm.mean_ns else 0.0,
        });
    }

    // Compute per-workload throughput deltas.
    var wl_deltas: std.ArrayList(WorkloadDelta) = .empty;
    for (base.workloads.slice()) |bw| {
        var found: ?types.WorkloadReport = null;
        for (cand.workloads.slice()) |cw| {
            if (std.mem.eql(u8, bw.state_name.slice(), cw.state_name.slice()) and
                std.mem.eql(u8, bw.workload_kind.slice(), cw.workload_kind.slice()))
            {
                found = cw;
                break;
            }
        }
        const cw = found orelse types.WorkloadReport{};
        try wl_deltas.append(a, .{
            .state_name = try a.dupe(u8, bw.state_name.slice()),
            .workload_kind = try a.dupe(u8, bw.workload_kind.slice()),
            .payload_bytes = bw.payload_bytes,
            .base_samples_per_sec = bw.samples_per_sec,
            .cand_samples_per_sec = if (found != null) cw.samples_per_sec else 0.0,
            .base_mib_per_sec = bw.mebibytes_per_sec,
            .cand_mib_per_sec = if (found != null) cw.mebibytes_per_sec else 0.0,
            .base_lost = bw.samples_lost,
            .cand_lost = if (found != null) cw.samples_lost else 0,
            .base_corrupt = bw.payload_corrupt,
            .cand_corrupt = if (found != null) cw.payload_corrupt else 0,
        });
    }

    // Compute per-node wire traffic deltas (M12).
    var net_deltas: std.ArrayList(NodeNetDelta) = .empty;
    for (base.nodes.slice()) |bn| {
        const b_logical = if (bn.plan_node_label.len > 0) bn.plan_node_label.slice() else bn.node_label.slice();
        var matched_cn: ?types.NodeReport = null;
        for (cand.nodes.slice()) |cn| {
            const c_logical = if (cn.plan_node_label.len > 0) cn.plan_node_label.slice() else cn.node_label.slice();
            if (std.mem.eql(u8, b_logical, c_logical)) {
                matched_cn = cn;
                break;
            }
        }
        const cn = matched_cn orelse types.NodeReport{};
        const has_any = bn.has_net_udp_out_datagrams or bn.has_net_udp_in_datagrams or bn.has_net_udp_rcvbuf_errors or bn.has_net_tx_bytes or bn.has_net_rx_bytes or
            (matched_cn != null and (cn.has_net_udp_out_datagrams or cn.has_net_udp_in_datagrams or cn.has_net_udp_rcvbuf_errors or cn.has_net_tx_bytes or cn.has_net_rx_bytes));
        if (!has_any) continue;
        try net_deltas.append(a, .{
            .node_label = try a.dupe(u8, b_logical),
            .base_udp_out = if (bn.has_net_udp_out_datagrams) bn.net_udp_out_datagrams else null,
            .cand_udp_out = if (matched_cn != null and cn.has_net_udp_out_datagrams) cn.net_udp_out_datagrams else null,
            .base_udp_in = if (bn.has_net_udp_in_datagrams) bn.net_udp_in_datagrams else null,
            .cand_udp_in = if (matched_cn != null and cn.has_net_udp_in_datagrams) cn.net_udp_in_datagrams else null,
            .base_udp_rcvbuf_errors = if (bn.has_net_udp_rcvbuf_errors) bn.net_udp_rcvbuf_errors else null,
            .cand_udp_rcvbuf_errors = if (matched_cn != null and cn.has_net_udp_rcvbuf_errors) cn.net_udp_rcvbuf_errors else null,
            .base_tx_bytes = if (bn.has_net_tx_bytes) bn.net_tx_bytes else null,
            .cand_tx_bytes = if (matched_cn != null and cn.has_net_tx_bytes) cn.net_tx_bytes else null,
            .base_rx_bytes = if (bn.has_net_rx_bytes) bn.net_rx_bytes else null,
            .cand_rx_bytes = if (matched_cn != null and cn.has_net_rx_bytes) cn.net_rx_bytes else null,
        });
    }

    return .{
        .arena = arena,
        .compatible = incomp.items.len == 0,
        .incompatibilities = try incomp.toOwnedSlice(a),
        .warnings = try warns.toOwnedSlice(a),
        .deltas = try deltas.toOwnedSlice(a),
        .workload_deltas = try wl_deltas.toOwnedSlice(a),
        .net_deltas = try net_deltas.toOwnedSlice(a),
        .base_overall_pass = base.overall_pass,
        .cand_overall_pass = cand.overall_pass,
        .base_scenario = try a.dupe(u8, base.scenario_name.slice()),
        .cand_scenario = try a.dupe(u8, cand.scenario_name.slice()),
        .base_run_id = base.run_id.value,
        .cand_run_id = cand.run_id.value,
    };
}
