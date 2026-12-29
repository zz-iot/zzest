//! Controller-side live DDS run orchestrator for `zzest run` (spec §5–§7, §10).
//!
//! Uses the same `zzest.control.v1` DDS management protocol for both local and
//! multi-host runs:
//!   1. Discovers available `zzest-node` instances on `zzest.control.v1.NodeStatus`.
//!   2. Verifies management-vs-candidate domain separation and DDS readiness.
//!   3. Drives `RESERVE -> INSTALL_PLAN -> LAUNCH -> [states: PREPARE -> ARM ->
//!      APPLY -> END_STATE] -> FINALIZE` via `PhaseBarrier` with fixed absolute
//!      deadlines and idempotent retries (A08).
//!   4. Transfers node artifacts after measurement via bounded `ArtifactChunk`
//!      windows + SHA-256 verification (spec §7.4, A13) into `BundleWriter`.
//!   5. Always issues `CMD_RELEASE` on cleanup and marks the bundle `COMPLETE`
//!      or `PARTIAL` explicitly (A09).

const std = @import("std");
const common = @import("zzest_common");
const codec = @import("control_codec.zig");
const proto = @import("protocol.zig");
const xfer = @import("artifact_transfer.zig");
const mgmt = @import("mgmt_dds.zig");
const node_daemon = @import("node_daemon.zig");
const node_plan = @import("node_plan.zig");
const reconcile = @import("reconcile.zig");
const run_report = @import("run_report.zig");
const planner = @import("planner.zig");
const bundle = @import("bundle.zig");
const ctrl = codec.types;

pub const NodeBinding = struct {
    /// Plan node label (from `[roles.<r>].node`).
    plan_label: []const u8,
    /// Target `zzest-node` advertised `--label`.
    target_label: []const u8,
};

pub const RunOptions = struct {
    mgmt_domain_id: u32 = mgmt.DEFAULT_MGMT_DOMAIN_ID,
    candidate_domain_id: u32 = 77,
    node_bindings: []const NodeBinding = &.{},
    discovery_timeout_ms: u64 = 10_000,
    command_timeout_ms: u64 = 5_000,
    artifact_dir: ?[]const u8 = null,
    /// When true, runs management-plane dry-run without spawning candidate workers.
    dry_run: bool = false,
    /// When true (live runs), runs post-measurement Probe exchange (A14).
    enable_probe: bool = false,
};

pub const AdmittedNode = struct {
    plan_label: []const u8,
    node_label: []const u8,
    node_incarnation: [16]u8,
    os_arch: []const u8,
    worker_version: []const u8,
    worker_binary_sha256: [32]u8,
    artifact_id: ?[]u8 = null,
    artifact_bytes: u64 = 0,
    artifact_sha256: [32]u8 = @splat(0),
};

pub const RunResult = struct {
    run_id: [16]u8,
    plan_hash: [32]u8,
    ok: bool,
    execution_ok: bool = true,
    topology_ok: bool = true,
    measurement_valid: bool = true,
    failure_class: reconcile.FailureClass = .none,
    repetitions_completed: u32 = 1,
    states_completed: usize,
    artifacts_collected: usize,
    total_dropped_events: u64 = 0,
    total_probe_sent: u64 = 0,
    total_probe_received: u64 = 0,
    stats: mgmt.Stats,
};

pub const DiscoveredNode = struct {
    node_label: []u8,
    node_incarnation: [16]u8,
    os_arch: []u8,
    worker_version: []u8,
    availability: ctrl.NodeAvailability,
    capabilities_mask: u64,
    protocol_major: u32,
    protocol_minor: u32,

    pub fn deinit(self: *DiscoveredNode, alloc: std.mem.Allocator) void {
        alloc.free(self.node_label);
        alloc.free(self.os_arch);
        alloc.free(self.worker_version);
    }
};

pub fn freeDiscoveredNodes(alloc: std.mem.Allocator, nodes: []DiscoveredNode) void {
    for (nodes) |*n| n.deinit(alloc);
    alloc.free(nodes);
}

/// Discovers `zzest-node` instances publishing `NodeStatus` on `mgmt_domain_id`
/// for `wait_ms` milliseconds, returning the latest status per unique incarnation.
pub fn discoverNodes(
    io: std.Io,
    alloc: std.mem.Allocator,
    mgmt_domain_id: u32,
    wait_ms: u64,
) ![]DiscoveredNode {
    var ep = try mgmt.ControllerEndpoint.init(alloc, mgmt_domain_id);
    defer ep.deinit();

    var nodes: std.ArrayList(DiscoveredNode) = .empty;
    errdefer {
        for (nodes.items) |*n| n.deinit(alloc);
        nodes.deinit(alloc);
    }

    const deadline = deadlineAfterMs(io, wait_ms);
    var status_sample: ctrl.NodeStatus = .{};
    while (true) {
        while (try ep.takeNodeStatus(&status_sample)) {
            if (status_sample.protocol_major != common.frame.PROTOCOL_MAJOR) continue;
            var updated = false;
            for (nodes.items) |*existing| {
                if (std.mem.eql(u8, &existing.node_incarnation, &status_sample.node_incarnation.value)) {
                    existing.availability = status_sample.availability;
                    existing.capabilities_mask = status_sample.capabilities_mask;
                    existing.protocol_minor = status_sample.protocol_minor;
                    updated = true;
                    break;
                }
            }
            if (!updated) {
                const lbl = try alloc.dupe(u8, status_sample.node_label.slice());
                errdefer alloc.free(lbl);
                const arch = try alloc.dupe(u8, status_sample.os_arch.slice());
                errdefer alloc.free(arch);
                const wver = try alloc.dupe(u8, status_sample.worker_version.slice());
                errdefer alloc.free(wver);
                try nodes.append(alloc, .{
                    .node_label = lbl,
                    .node_incarnation = status_sample.node_incarnation.value,
                    .os_arch = arch,
                    .worker_version = wver,
                    .availability = status_sample.availability,
                    .capabilities_mask = status_sample.capabilities_mask,
                    .protocol_major = status_sample.protocol_major,
                    .protocol_minor = status_sample.protocol_minor,
                });
            }
        }
        if (common.clock.monotonicNs(io) >= deadline) break;
        sleepMs(io, 20);
    }

    return nodes.toOwnedSlice(alloc);
}

pub fn executeOverDds(
    io: std.Io,
    alloc: std.mem.Allocator,
    plan: *const planner.ExecutionPlan,
    opts: RunOptions,
) !RunResult {
    // Spec §5: management and candidate domains must be distinct.
    if (opts.mgmt_domain_id == opts.candidate_domain_id) {
        return error.ManagementCandidateDomainCollision;
    }
    if (plan.repetitions == 0) return error.InvalidRepetitions;
    if (plan.states.len > run_report.MAX_REPORT_STATES) return error.ReportStateLimitExceeded;

    var last_res: RunResult = undefined;
    var reps_done: u32 = 0;
    for (0..plan.repetitions) |rep_idx| {
        var rep_dir_buf: [512]u8 = undefined;
        var rep_opts = opts;
        if (opts.artifact_dir) |base_dir| {
            if (plan.repetitions > 1) {
                rep_opts.artifact_dir = try std.fmt.bufPrint(&rep_dir_buf, "{s}/rep_{d}", .{ base_dir, rep_idx + 1 });
            }
        }
        last_res = try executeSingleRepetition(io, alloc, plan, rep_opts);
        reps_done += 1;
        if (!last_res.ok) break;
    }
    last_res.repetitions_completed = reps_done;
    return last_res;
}

fn executeSingleRepetition(
    io: std.Io,
    alloc: std.mem.Allocator,
    plan: *const planner.ExecutionPlan,
    opts: RunOptions,
) !RunResult {
    var controller_inc: [16]u8 = undefined;
    var run_id: [16]u8 = undefined;
    io.random(&controller_inc);
    io.random(&run_id);

    var ep = try mgmt.ControllerEndpoint.init(alloc, opts.mgmt_domain_id);
    defer ep.deinit();

    // Optional run bundle writer; if configured, starts clean and publishes
    // PARTIAL automatically on any error path before COMPLETE.
    var bw: ?bundle.BundleWriter = if (opts.artifact_dir) |dir|
        try bundle.BundleWriter.init(io, alloc, dir, plan.limits.max_bundle_bytes)
    else
        null;
    var published_complete = false;
    defer {
        if (bw) |*w| {
            if (!published_complete) {
                w.publishPartial(io, "run_incomplete") catch {};
            }
            w.deinit();
        }
    }

    if (bw) |*w| {
        const summary = try plan.formatSummary(alloc);
        defer alloc.free(summary);
        _ = try w.writeArtifact(io, "plan_summary.txt", summary);
    }

    // 1. Discover available nodes matching every distinct plan node label.
    const required_count = plan.budgets.nodes.len;
    const admitted = try alloc.alloc(AdmittedNode, required_count);
    var admitted_count: usize = 0;
    defer {
        for (admitted[0..admitted_count]) |*n| {
            alloc.free(n.node_label);
            alloc.free(n.os_arch);
            alloc.free(n.worker_version);
            if (n.artifact_id) |aid| alloc.free(aid);
        }
        alloc.free(admitted);
    }

    const disc_deadline = deadlineAfterMs(io, opts.discovery_timeout_ms);
    var status_sample: ctrl.NodeStatus = .{};
    while (admitted_count < required_count) {
        if (common.clock.monotonicNs(io) >= disc_deadline) return error.NodeDiscoveryTimeout;
        while (try ep.takeNodeStatus(&status_sample)) {
            if (status_sample.protocol_major != common.frame.PROTOCOL_MAJOR) continue;
            if (status_sample.availability != .NODE_AVAILABLE) continue;
            const req_cap: u64 = if (opts.dry_run) node_daemon.CAP_MGMT_DRY_RUN else node_daemon.CAP_WORKER_EXEC;
            if ((status_sample.capabilities_mask & req_cap) == 0) continue;
            const adv_label = status_sample.node_label.slice();

            // Match against any unfulfilled required plan node label.
            for (plan.budgets.nodes) |nb| {
                const want_label = resolveTargetLabel(nb.node, opts.node_bindings);
                if (!std.mem.eql(u8, adv_label, want_label)) continue;
                if (alreadyAdmittedPlanLabel(admitted[0..admitted_count], nb.node)) continue;
                if (alreadyAdmittedIncarnation(admitted[0..admitted_count], status_sample.node_incarnation.value)) continue;
                if (!opts.dry_run and nodeNeedsBroker(plan, nb.node) and (status_sample.capabilities_mask & node_daemon.CAP_BROKER_EXEC) == 0) continue;

                admitted[admitted_count] = .{
                    .plan_label = nb.node,
                    .node_label = try alloc.dupe(u8, adv_label),
                    .node_incarnation = status_sample.node_incarnation.value,
                    .os_arch = try alloc.dupe(u8, status_sample.os_arch.slice()),
                    .worker_version = try alloc.dupe(u8, status_sample.worker_version.slice()),
                    .worker_binary_sha256 = status_sample.worker_binary_sha256.value,
                };
                admitted_count += 1;
                break;
            }
        }
        if (admitted_count < required_count) sleepMs(io, 10);
    }

    // Wait for DDS management endpoints (Command/Event/ArtifactChunk) to match all admitted nodes.
    while (!ep.managementReady(@intCast(admitted_count))) {
        if (common.clock.monotonicNs(io) >= disc_deadline) return error.ManagementNotReady;
        sleepMs(io, 10);
    }

    var next_cmd_id: u64 = 1;
    // Enable release cleanup BEFORE sending CMD_RESERVE so partial admission
    // failures always release any node that accepted reservation (CMD_RELEASE is idempotent).
    var release_needed = true;
    defer if (release_needed) {
        releaseAllNodes(io, alloc, &ep, controller_inc, run_id, admitted[0..admitted_count], &next_cmd_id);
    };

    const run_deadline_ns = std.math.add(u64, common.clock.monotonicNs(io), plan.run_timeout_ns) catch std.math.maxInt(u64);
    const cmd_timeout_ns = opts.command_timeout_ms * std.time.ns_per_ms;

    // 2. RESERVE -> (push NodePlans in live mode) -> INSTALL_PLAN -> LAUNCH
    try runBarrierPhase(io, alloc, &ep, controller_inc, run_id, plan.plan_hash, admitted[0..admitted_count], .{
        .kind = .CMD_RESERVE,
        .state_id = 0,
        .epoch = 0,
        .deadline_ms = @max(plan.run_timeout_ns / std.time.ns_per_ms, 5_000),
        .domain_id = opts.candidate_domain_id,
        .timeout_ns = cmd_timeout_ns,
    }, &next_cmd_id);

    if (!opts.dry_run) {
        for (admitted[0..admitted_count]) |node| {
            var np = try node_plan.NodePlan.fromExecutionPlan(alloc, plan, node.plan_label, opts.candidate_domain_id, opts.enable_probe);
            defer np.deinit();
            const np_bytes = try np.encode(alloc);
            defer alloc.free(np_bytes);

            const xfer_id = next_cmd_id;
            next_cmd_id += 1;
            var sender = try xfer.ArtifactSender.init(
                xfer_id,
                "node_plan.zznp",
                node_plan.ARTIFACT_KIND_NODE_PLAN,
                1,
                np_bytes,
                plan.limits.max_plan_bytes_per_node,
            );
            const push_deadline = deadlineAfterMs(io, @max(opts.command_timeout_ms, 15_000));
            const hdr = ctrl.ControlHeader{
                .protocol_major = common.frame.PROTOCOL_MAJOR,
                .protocol_minor = common.frame.PROTOCOL_MINOR,
                .controller_incarnation = .{ .value = controller_inc },
                .run_id = .{ .value = run_id },
                .node_incarnation = .{ .value = node.node_incarnation },
                .process_id = 0,
                .state_id = 0,
                .occurrence_epoch = 0,
                .command_id = xfer_id,
            };

            var confirmed = false;
            var next_retransmit_ns = deadlineAfterMs(io, 500);
            var ev: ctrl.ControlEvent = .{};
            while (!confirmed) {
                while (sender.nextChunk(run_id, hdr)) |chk| {
                    try ep.writeChunk(io, chk, push_deadline);
                }

                var got_ev = false;
                while (try ep.takeEvent(&ev)) {
                    if (!std.mem.eql(u8, &ev.run_id.value, &run_id)) continue;
                    if (!std.mem.eql(u8, &ev.node_incarnation.value, &node.node_incarnation)) continue;
                    if (ev.ref_command_id != xfer_id) continue;
                    got_ev = true;
                    if (ev.kind == .EVT_ACK_APPLIED) {
                        confirmed = true;
                        break;
                    } else if (ev.kind == .EVT_ACK_RECEIVED) {
                        sender.onAck(ev.artifact_bytes) catch {};
                        next_retransmit_ns = deadlineAfterMs(io, 500);
                    } else if (ev.kind == .EVT_ACK_FAILED or ev.kind == .EVT_ACK_REJECTED) {
                        return error.PlanTransferFailed;
                    }
                }
                if (confirmed) break;

                const now_ns = common.clock.monotonicNs(io);
                if (now_ns >= push_deadline) return error.PlanTransferTimeout;
                if (!got_ev) {
                    if (now_ns >= next_retransmit_ns) {
                        sender.rewindUnacked();
                        next_retransmit_ns = deadlineAfterMs(io, 500);
                    } else {
                        sleepMs(io, 10);
                    }
                }
            }
        }
    }

    try runBarrierPhase(io, alloc, &ep, controller_inc, run_id, plan.plan_hash, admitted[0..admitted_count], .{
        .kind = .CMD_INSTALL_PLAN,
        .state_id = 0,
        .epoch = 0,
        .deadline_ms = opts.command_timeout_ms,
        .domain_id = opts.candidate_domain_id,
        .timeout_ns = cmd_timeout_ns,
    }, &next_cmd_id);

    try runBarrierPhase(io, alloc, &ep, controller_inc, run_id, plan.plan_hash, admitted[0..admitted_count], .{
        .kind = .CMD_LAUNCH,
        .state_id = 0,
        .epoch = 0,
        .deadline_ms = opts.command_timeout_ms,
        .domain_id = opts.candidate_domain_id,
        .timeout_ns = cmd_timeout_ns,
    }, &next_cmd_id);

    // 3. Execute planned states: PREPARE -> ARM -> APPLY -> (duration) -> END_STATE
    var states_completed: usize = 0;
    for (plan.states, 0..) |st, si| {
        const epoch: u64 = @intCast(si + 1);
        const state_timeout_ms: u64 = @max(st.timeout_ns / std.time.ns_per_ms, 1_000);

        try runBarrierPhase(io, alloc, &ep, controller_inc, run_id, plan.plan_hash, admitted[0..admitted_count], .{
            .kind = .CMD_PREPARE,
            .state_id = st.state_id,
            .epoch = epoch,
            .state_name = st.name,
            .deadline_ms = state_timeout_ms,
            .domain_id = opts.candidate_domain_id,
            .timeout_ns = cmd_timeout_ns,
        }, &next_cmd_id);

        try runBarrierPhase(io, alloc, &ep, controller_inc, run_id, plan.plan_hash, admitted[0..admitted_count], .{
            .kind = .CMD_ARM,
            .state_id = st.state_id,
            .epoch = epoch,
            .state_name = st.name,
            .deadline_ms = state_timeout_ms,
            .domain_id = opts.candidate_domain_id,
            .timeout_ns = cmd_timeout_ns,
        }, &next_cmd_id);

        try runBarrierPhase(io, alloc, &ep, controller_inc, run_id, plan.plan_hash, admitted[0..admitted_count], .{
            .kind = .CMD_APPLY,
            .state_id = st.state_id,
            .epoch = epoch,
            .state_name = st.name,
            .deadline_ms = state_timeout_ms,
            .domain_id = opts.candidate_domain_id,
            .mutate = st.entry_ops.len > 0,
            .timeout_ns = st.timeout_ns,
        }, &next_cmd_id);

        if (st.duration_ns) |dur_ns| {
            // Only sleep on the controller for pure dwell states (or dry-run);
            // workload states execute their duration inside CMD_APPLY on workers.
            if (st.workload.kind == .none or opts.dry_run) {
                // Honor the full declared state duration while still enforcing run_deadline_ns.
                const target_ns = std.math.add(u64, common.clock.monotonicNs(io), dur_ns) catch std.math.maxInt(u64);
                while (true) {
                    const cur_ns = common.clock.monotonicNs(io);
                    if (cur_ns >= run_deadline_ns) return error.RunTimeout;
                    if (cur_ns >= target_ns) break;
                    const rem = @min(target_ns - cur_ns, run_deadline_ns - cur_ns);
                    const step = @min(rem, 50 * std.time.ns_per_ms);
                    const d = std.Io.Clock.Duration{ .raw = .{ .nanoseconds = @intCast(step) }, .clock = .awake };
                    d.sleep(io) catch {};
                }
            }
        }

        try runBarrierPhase(io, alloc, &ep, controller_inc, run_id, plan.plan_hash, admitted[0..admitted_count], .{
            .kind = .CMD_END_STATE,
            .state_id = st.state_id,
            .epoch = epoch,
            .state_name = st.name,
            .deadline_ms = state_timeout_ms,
            .domain_id = opts.candidate_domain_id,
            .timeout_ns = cmd_timeout_ns,
        }, &next_cmd_id);

        states_completed += 1;
    }

    // 4. FINALIZE (captures EVT_REPORT_AVAILABLE metadata from each node)
    try runBarrierPhase(io, alloc, &ep, controller_inc, run_id, plan.plan_hash, admitted[0..admitted_count], .{
        .kind = .CMD_FINALIZE,
        .state_id = 0,
        .epoch = 0,
        .deadline_ms = opts.command_timeout_ms,
        .domain_id = opts.candidate_domain_id,
        .timeout_ns = cmd_timeout_ns,
    }, &next_cmd_id);

    // 5. Post-measurement chunked artifact transfer (spec §7.4, A13)
    var artifacts_collected: usize = 0;
    var decoded_artifacts: std.ArrayList(node_plan.NodeArtifact) = .empty;
    defer {
        for (decoded_artifacts.items) |*da| da.deinit();
        decoded_artifacts.deinit(alloc);
    }

    for (admitted[0..admitted_count]) |*node| {
        const art_id = node.artifact_id orelse continue;
        // Scale per-node artifact budget by local worker count.
        var node_workers: u64 = 1;
        for (plan.budgets.nodes) |nb| {
            if (std.mem.eql(u8, nb.node, node.plan_label)) {
                node_workers = @max(nb.process_count, 1);
                break;
            }
        }
        const node_max_art = std.math.mul(u64, plan.limits.max_artifact_bytes_per_worker, node_workers) catch std.math.maxInt(u64);

        const data = try pullArtifactOverDds(
            io,
            alloc,
            &ep,
            controller_inc,
            run_id,
            node.node_incarnation,
            art_id,
            node.artifact_bytes,
            node.artifact_sha256,
            node_max_art,
            &next_cmd_id,
            opts.command_timeout_ms,
        );
        defer alloc.free(data);

        if (bw) |*w| {
            _ = try w.writeArtifact(io, art_id, data);
        }
        if (!opts.dry_run) {
            const da = try node_plan.NodeArtifact.decode(alloc, data);
            try decoded_artifacts.append(alloc, da);
            if (bw) |*w| {
                try writeCapturedLogsToBundle(io, alloc, w, node.node_incarnation, da.logs);
            }
        }
        artifacts_collected += 1;
    }

    // 6. RELEASE explicitly before final reconciliation/publication.
    releaseAllNodes(io, alloc, &ep, controller_inc, run_id, admitted[0..admitted_count], &next_cmd_id);
    release_needed = false;

    var execution_ok = true;
    var topology_ok = true;
    var measurement_valid = true;
    var overall_ok = true;
    var failure_class: reconcile.FailureClass = .none;
    var total_dropped: u64 = 0;
    var total_probe_sent: u64 = 0;
    var total_probe_received: u64 = 0;

    if (!opts.dry_run) {
        var recon = try reconcile.reconcileRun(alloc, plan, decoded_artifacts.items, opts.enable_probe);
        defer recon.deinit();

        execution_ok = recon.execution_ok;
        topology_ok = recon.topology_ok;
        measurement_valid = recon.measurement_valid;
        overall_ok = recon.overall_pass;
        failure_class = recon.failure_class;
        total_dropped = recon.total_dropped_events;
        total_probe_sent = recon.total_probe_sent;
        total_probe_received = recon.total_probe_received;

        if (bw) |*w| {
            const r_txt = try recon.formatSummary(alloc);
            defer alloc.free(r_txt);
            _ = try w.writeArtifact(io, "reconciliation.txt", r_txt);

            const rep = try run_report.buildRunReport(alloc, plan, decoded_artifacts.items, &recon, .{
                .run_id = run_id,
                .candidate_domain_id = opts.candidate_domain_id,
                .repetitions = plan.repetitions,
                .probe_enabled = opts.enable_probe,
                .dry_run = opts.dry_run,
            });
            defer alloc.destroy(rep);

            const cdr_bytes = try run_report.encodeCdr1(alloc, rep);
            defer alloc.free(cdr_bytes);
            _ = try w.writeArtifact(io, "report.cdr1", cdr_bytes);

            // Do not assert bundle completion before publishComplete succeeds;
            // offline `zzest report` derives completion from the COMPLETE marker.
            const json_bytes = try run_report.formatJson(alloc, rep, null);
            defer alloc.free(json_bytes);
            _ = try w.writeArtifact(io, "report.json", json_bytes);

            const txt_bytes = try run_report.formatText(alloc, rep, null);
            defer alloc.free(txt_bytes);
            _ = try w.writeArtifact(io, "report.txt", txt_bytes);
        }
    }

    if (bw) |*w| {
        try w.publishComplete(io);
        published_complete = true;
    }

    return .{
        .run_id = run_id,
        .plan_hash = plan.plan_hash,
        .ok = overall_ok,
        .execution_ok = execution_ok,
        .topology_ok = topology_ok,
        .measurement_valid = measurement_valid,
        .failure_class = failure_class,
        .states_completed = states_completed,
        .artifacts_collected = artifacts_collected,
        .total_dropped_events = total_dropped,
        .total_probe_sent = total_probe_sent,
        .total_probe_received = total_probe_received,
        .stats = ep.stats,
    };
}

/// Writes captured per-process logs from a decoded `NodeArtifact` into the run
/// bundle as flat, manifest-hashed `.log` files.
pub fn writeCapturedLogsToBundle(
    io: std.Io,
    alloc: std.mem.Allocator,
    bw: *bundle.BundleWriter,
    node_incarnation: [16]u8,
    logs: []const node_plan.ProcessLog,
) !void {
    if (logs.len == 0) return;
    const node_hex = common.guid.formatHex(node_incarnation);
    var safe_buf: [64]u8 = undefined;
    for (logs, 0..) |lg, idx| {
        const safe_len = @min(lg.name.len, safe_buf.len);
        for (lg.name[0..safe_len], 0..) |ch, i| {
            const ok = (ch >= 'a' and ch <= 'z') or (ch >= 'A' and ch <= 'Z') or (ch >= '0' and ch <= '9') or ch == '_' or ch == '-';
            safe_buf[i] = if (ok) ch else '_';
        }
        const fname = if (safe_len > 0)
            try std.fmt.allocPrint(alloc, "log_{s}_{s}.log", .{ node_hex[0..8], safe_buf[0..safe_len] })
        else
            try std.fmt.allocPrint(alloc, "log_{s}_proc_{d}.log", .{ node_hex[0..8], idx });
        defer alloc.free(fname);

        if (lg.truncated) {
            const body = try std.fmt.allocPrint(
                alloc,
                "[zzest: log truncated to last {d} bytes]\n{s}",
                .{ node_plan.MAX_PROCESS_LOG_BYTES, lg.data },
            );
            defer alloc.free(body);
            _ = try bw.writeArtifact(io, fname, body);
        } else {
            _ = try bw.writeArtifact(io, fname, lg.data);
        }
    }
}

const PhaseParams = struct {
    kind: ctrl.ControlCommandKind,
    state_id: u32,
    epoch: u64,
    state_name: []const u8 = "",
    deadline_ms: u64,
    domain_id: u32,
    mutate: bool = false,
    timeout_ns: u64,
};

fn runBarrierPhase(
    io: std.Io,
    alloc: std.mem.Allocator,
    ep: *mgmt.ControllerEndpoint,
    controller_inc: [16]u8,
    run_id: [16]u8,
    plan_hash: [32]u8,
    nodes: []AdmittedNode,
    params: PhaseParams,
    next_cmd_id: *u64,
) !void {
    const pids = try alloc.alloc(u32, nodes.len);
    defer alloc.free(pids);
    for (0..nodes.len) |i| pids[i] = @intCast(i + 1);

    const start_ns = common.clock.monotonicNs(io);
    var barrier = try proto.PhaseBarrier.init(
        alloc,
        params.kind,
        params.state_id,
        params.epoch,
        start_ns,
        params.timeout_ns,
        pids,
        next_cmd_id,
    );
    defer barrier.deinit(alloc);

    const cmds = try alloc.alloc(ctrl.ControlCommand, nodes.len);
    defer alloc.free(cmds);
    for (nodes, barrier.slots, cmds) |node, slot, *out_cmd| {
        out_cmd.* = proto.makeCommand(.{
            .run_id = .{ .value = run_id },
            .node_incarnation = .{ .value = node.node_incarnation },
            .process_id = 0,
            .header = .{
                .protocol_major = common.frame.PROTOCOL_MAJOR,
                .protocol_minor = common.frame.PROTOCOL_MINOR,
                .controller_incarnation = .{ .value = controller_inc },
                .run_id = .{ .value = run_id },
                .node_incarnation = .{ .value = node.node_incarnation },
                .process_id = 0,
                .state_id = params.state_id,
                .occurrence_epoch = params.epoch,
                .command_id = slot.command_id,
            },
            .kind = params.kind,
            .plan_hash = .{ .value = plan_hash },
            .state_name = codec.makeBoundedStr(128, params.state_name) catch .{},
            .deadline_ms = params.deadline_ms,
            .domain_id = params.domain_id,
            .mutate = params.mutate,
        });
        try ep.writeCommand(io, out_cmd.*, barrier.deadline_ns);
    }

    var last_retry_ns = start_ns;
    var ev: ctrl.ControlEvent = .{};
    while (barrier.status == .pending) {
        const now_ns = common.clock.monotonicNs(io);
        while (try ep.takeEvent(&ev)) {
            if (!std.mem.eql(u8, &ev.header.run_id.value, &run_id)) continue;
            for (nodes, 0..) |*node, i| {
                if (!std.mem.eql(u8, &ev.header.node_incarnation.value, &node.node_incarnation)) continue;
                if (ev.kind == .EVT_REPORT_AVAILABLE and ev.artifact_id.len > 0) {
                    if (node.artifact_id) |old| alloc.free(old);
                    node.artifact_id = try alloc.dupe(u8, ev.artifact_id.slice());
                    node.artifact_bytes = ev.artifact_bytes;
                    node.artifact_sha256 = ev.artifact_sha256.value;
                } else {
                    _ = barrier.onEvent(@intCast(i + 1), ev.ref_command_id, ev.kind, common.clock.monotonicNs(io));
                }
                break;
            }
        }
        if (barrier.status != .pending) break;
        if (barrier.checkDeadline(now_ns) != .pending) break;

        // Idempotent retry reusing identical command_id and payload_hash within fixed deadline.
        if (now_ns -| last_retry_ns >= 500 * std.time.ns_per_ms) {
            for (nodes, cmds, 0..) |_, c, i| {
                if (barrier.canRetry(@intCast(i + 1), now_ns)) {
                    try ep.writeCommand(io, c, barrier.deadline_ns);
                }
            }
            last_retry_ns = now_ns;
        }
        sleepMs(io, 10);
    }

    if (barrier.status != .satisfied) {
        return switch (barrier.status) {
            .failed_partial_apply => error.PartialStateApply,
            .failed_timeout => error.CommandTimeout,
            else => error.CommandRejected,
        };
    }

    // Reclaim cached command outcomes on nodes via CMD_ACK_EVENT so long scenarios
    // with > 16 states never exhaust TargetProtocol's 64-slot outcome cache (spec §7.2).
    if (params.kind != .CMD_RESERVE and params.kind != .CMD_INSTALL_PLAN and params.kind != .CMD_RELEASE) {
        for (nodes, barrier.slots) |node, slot| {
            const ack_cid = next_cmd_id.*;
            next_cmd_id.* += 1;
            const ack_cmd = proto.makeCommand(.{
                .run_id = .{ .value = run_id },
                .node_incarnation = .{ .value = node.node_incarnation },
                .process_id = 0,
                .header = .{
                    .protocol_major = common.frame.PROTOCOL_MAJOR,
                    .protocol_minor = common.frame.PROTOCOL_MINOR,
                    .controller_incarnation = .{ .value = controller_inc },
                    .run_id = .{ .value = run_id },
                    .node_incarnation = .{ .value = node.node_incarnation },
                    .process_id = 0,
                    .command_id = ack_cid,
                },
                .kind = .CMD_ACK_EVENT,
                .chunk_offset = slot.command_id,
            });
            ep.writeCommand(io, ack_cmd, barrier.deadline_ns) catch {};
        }
    }
}

fn pullArtifactOverDds(
    io: std.Io,
    alloc: std.mem.Allocator,
    ep: *mgmt.ControllerEndpoint,
    controller_inc: [16]u8,
    run_id: [16]u8,
    node_inc: [16]u8,
    artifact_id: []const u8,
    expected_bytes: u64,
    expected_sha256: [32]u8,
    max_artifact_bytes: u64,
    next_cmd_id: *u64,
    timeout_ms: u64,
) ![]u8 {
    if (expected_bytes > max_artifact_bytes) return error.BudgetExceeded;

    const deadline_ns = deadlineAfterMs(io, timeout_ms);
    var receiver: ?xfer.ArtifactReceiver = null;
    defer if (receiver) |*r| r.deinit();

    var acked_offset: u64 = 0;
    var active_transfer_id: u64 = 0;
    var last_req_ns: u64 = 0;

    var chunk: ctrl.ArtifactChunk = .{};
    while (true) {
        const now_ns = common.clock.monotonicNs(io);
        if (now_ns >= deadline_ns) return error.ArtifactTransferTimeout;

        // Request next window of chunks (up to MAX_WINDOW_CHUNKS = 8).
        if (last_req_ns == 0 or now_ns -| last_req_ns >= 500 * std.time.ns_per_ms) {
            const cid = next_cmd_id.*;
            next_cmd_id.* += 1;
            active_transfer_id = cid;
            const req = proto.makeCommand(.{
                .run_id = .{ .value = run_id },
                .node_incarnation = .{ .value = node_inc },
                .process_id = 0,
                .header = .{
                    .protocol_major = common.frame.PROTOCOL_MAJOR,
                    .protocol_minor = common.frame.PROTOCOL_MINOR,
                    .controller_incarnation = .{ .value = controller_inc },
                    .run_id = .{ .value = run_id },
                    .node_incarnation = .{ .value = node_inc },
                    .process_id = 0,
                    .command_id = cid,
                },
                .kind = .CMD_ARTIFACT_REQUEST,
                .artifact_id = try codec.makeBoundedStr(64, artifact_id),
                .chunk_offset = acked_offset,
                .chunk_count = xfer.MAX_WINDOW_CHUNKS,
            });
            try ep.writeCommand(io, req, deadline_ns);
            last_req_ns = now_ns;
        }

        var got_chunk = false;
        while (try ep.takeChunk(&chunk)) {
            if (!std.mem.eql(u8, &chunk.run_id.value, &run_id)) continue;
            if (!std.mem.eql(u8, &chunk.header.node_incarnation.value, &node_inc)) continue;
            if (!std.mem.eql(u8, chunk.artifact_id.slice(), artifact_id)) continue;
            if (chunk.total_bytes != expected_bytes or !std.mem.eql(u8, &chunk.artifact_sha256.value, &expected_sha256)) {
                return error.MetadataMismatch;
            }
            got_chunk = true;
            if (receiver == null) {
                receiver = try xfer.ArtifactReceiver.init(alloc, &chunk, max_artifact_bytes);
            } else {
                // Allow re-requests with a new transfer_id to feed the same artifact receiver.
                receiver.?.transfer_id = chunk.transfer_id;
            }
            acked_offset = try receiver.?.onChunk(&chunk);
            if (receiver.?.isComplete()) {
                const verified = try receiver.?.verifyComplete();
                return try alloc.dupe(u8, verified);
            }
        }

        // Advance immediately when a full window arrives.
        if (got_chunk and active_transfer_id != 0) {
            last_req_ns = 0;
        } else {
            sleepMs(io, 10);
        }
    }
}

fn releaseAllNodes(
    io: std.Io,
    alloc: std.mem.Allocator,
    ep: *mgmt.ControllerEndpoint,
    controller_inc: [16]u8,
    run_id: [16]u8,
    nodes: []AdmittedNode,
    next_cmd_id: *u64,
) void {
    runBarrierPhase(io, alloc, ep, controller_inc, run_id, @splat(0), nodes, .{
        .kind = .CMD_RELEASE,
        .state_id = 0,
        .epoch = 0,
        .deadline_ms = 2_000,
        .domain_id = 0,
        .timeout_ns = 2 * std.time.ns_per_s,
    }, next_cmd_id) catch {};
}

pub fn nodeNeedsBroker(plan: *const planner.ExecutionPlan, plan_label: []const u8) bool {
    for (plan.services) |svc| {
        if (std.mem.eql(u8, svc.node, plan_label)) return true;
    }
    return false;
}

fn resolveTargetLabel(plan_label: []const u8, bindings: []const NodeBinding) []const u8 {
    for (bindings) |b| {
        if (std.mem.eql(u8, b.plan_label, plan_label)) return b.target_label;
    }
    return plan_label;
}

fn alreadyAdmittedPlanLabel(admitted: []const AdmittedNode, plan_label: []const u8) bool {
    for (admitted) |n| {
        if (std.mem.eql(u8, n.plan_label, plan_label)) return true;
    }
    return false;
}

fn alreadyAdmittedIncarnation(admitted: []const AdmittedNode, inc: [16]u8) bool {
    for (admitted) |n| {
        if (std.mem.eql(u8, &n.node_incarnation, &inc)) return true;
    }
    return false;
}

fn deadlineAfterMs(io: std.Io, ms: u64) u64 {
    const now = common.clock.monotonicNs(io);
    const add = std.math.mul(u64, ms, std.time.ns_per_ms) catch return std.math.maxInt(u64);
    return std.math.add(u64, now, add) catch std.math.maxInt(u64);
}

fn sleepMs(io: std.Io, ms: u64) void {
    const d = std.Io.Clock.Duration{
        .raw = .{ .nanoseconds = @intCast(ms * std.time.ns_per_ms) },
        .clock = .awake,
    };
    d.sleep(io) catch {};
}
