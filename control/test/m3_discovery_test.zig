//! M3 discovery experiment unit and live acceptance tests (A05, A06, A10, A12, A13, A14).

const std = @import("std");
const builtin = @import("builtin");
const common = @import("zzest_common");
const ctrl_lib = @import("zzest_control_lib");
const planner = ctrl_lib.planner;
const node_plan = ctrl_lib.node_plan;
const reconcile = ctrl_lib.reconcile;
const node_daemon = ctrl_lib.node_daemon;
const controller_run = ctrl_lib.controller_run;

fn makeGuid(seed: u8) [16]u8 {
    var g: [16]u8 = @splat(seed);
    g[0] = 0x01;
    g[1] = 0x1b;
    return g;
}

test "NodePlan and NodeArtifact binary codec roundtrip and corruption rejection" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var diag: planner.Diagnostic = .{};
    var plan = try planner.planFromFile(
        io,
        alloc,
        "../scenarios/discovery-join.toml",
        .{
            .repetitions = 1,
            .role_counts = &.{.{ .role_name = "writers", .count = 2 }},
        },
        &diag,
    );
    defer plan.deinit();

    var np = try node_plan.NodePlan.fromExecutionPlan(alloc, &plan, "population", 77, true);
    defer np.deinit();
    try std.testing.expectEqual(@as(usize, 2), np.processes.len);
    try std.testing.expectEqual(@as(usize, 6), np.states.len);
    try std.testing.expect(np.enable_probe);

    const encoded = try np.encode(alloc);
    defer alloc.free(encoded);

    var decoded = try node_plan.NodePlan.decode(alloc, encoded);
    defer decoded.deinit();
    try std.testing.expectEqualSlices(u8, &np.plan_hash, &decoded.plan_hash);
    try std.testing.expectEqual(np.processes.len, decoded.processes.len);
    try std.testing.expectEqual(np.states.len, decoded.states.len);
    try std.testing.expectEqualStrings(np.states[0].name, decoded.states[0].name);

    // Reject truncated and bad-magic inputs.
    try std.testing.expectError(error.Truncated, node_plan.NodePlan.decode(alloc, encoded[0 .. encoded.len - 1]));
    var bad = try alloc.dupe(u8, encoded);
    defer alloc.free(bad);
    bad[0] = 'X';
    try std.testing.expectError(error.InvalidPlanMagic, node_plan.NodePlan.decode(alloc, bad));

    // NodeArtifact roundtrip.
    const ent = [_]node_plan.EntityRecord{.{
        .entity_id = 1,
        .generation = 1,
        .role = .writer,
        .participant_guid = makeGuid(0x10),
        .endpoint_guid = makeGuid(0x11),
        .topic_name = "zzest/discovery/probe",
    }};
    const evs = [_]node_plan.EventEntry{.{
        .event_id = 1,
        .state_id = 1,
        .occurrence_epoch = 1,
        .entity_id = 1,
        .generation = 1,
        .kind = .EVT_ENTITY_CREATED,
        .local_monotonic_ns = 1_000,
        .peer_guid = common.guid.NIL,
        .peer_guid_known = false,
    }};
    const workers = [_]node_plan.WorkerArtifact{.{
        .process_id = 1,
        .role_index = 0,
        .candidate_version = "zzdds-test",
        .clock_source = "monotonic",
        .clock_resolution_ns = 1,
        .wall_start_unix_ns = 123456,
        .dropped_events = 0,
        .underflow_anomalies = 0,
        .probe_sent = 1,
        .probe_received = 0,
        .worker_cpu_ns = 5_000_000,
        .worker_rss_bytes = 4 * 1024 * 1024,
        .worker_peak_rss_bytes = 8 * 1024 * 1024,
        .entities = &ent,
        .events = &evs,
    }};
    const na = node_plan.NodeArtifact{
        .arena = std.heap.ArenaAllocator.init(alloc),
        .node_label = "population",
        .node_incarnation = makeGuid(0x20),
        .os_arch = "linux-x86_64",
        .worker_version = "zzdds-test",
        .worker_binary_sha256 = @splat(0xaa),
        .run_id = makeGuid(0x30),
        .plan_hash = np.plan_hash,
        .candidate_domain_id = 77,
        .states_executed = 6,
        .node_agent_cpu_ns = 1_000_000,
        .node_agent_rss_bytes = 2 * 1024 * 1024,
        .node_agent_peak_rss_bytes = 3 * 1024 * 1024,
        .peak_rss_semantics = "linux_vmhwm_bytes",
        .workers = &workers,
    };
    const na_bytes = try na.encode(alloc);
    defer alloc.free(na_bytes);

    var na_dec = try node_plan.NodeArtifact.decode(alloc, na_bytes);
    defer na_dec.deinit();
    try std.testing.expectEqualStrings("population", na_dec.node_label);
    try std.testing.expectEqual(@as(usize, 1), na_dec.workers.len);
    try std.testing.expectEqual(@as(u32, 1), na_dec.workers[0].probe_sent);
    try std.testing.expectEqual(@as(?u64, 5_000_000), na_dec.workers[0].worker_cpu_ns);
}

test "A10/A12/A14 offline GUID reconciliation catches unexpected peers, readiness regressions, dropped events, and missing probe" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var diag: planner.Diagnostic = .{};
    var plan = try planner.planFromFile(
        io,
        alloc,
        "../scenarios/discovery-join.toml",
        .{
            .repetitions = 1,
            .role_counts = &.{.{ .role_name = "writers", .count = 1 }},
        },
        &diag,
    );
    defer plan.deinit();

    // Look up processes by role_name (planner orders roles canonically).
    var w_proc: planner.ProcessPlan = undefined;
    var o_proc: planner.ProcessPlan = undefined;
    var j_proc: planner.ProcessPlan = undefined;
    for (plan.processes) |pp| {
        if (std.mem.eql(u8, pp.role_name, "writers")) w_proc = pp;
        if (std.mem.eql(u8, pp.role_name, "observer")) o_proc = pp;
        if (std.mem.eql(u8, pp.role_name, "joiners")) j_proc = pp;
    }
    const w_eid = w_proc.entities[0].entity_id;
    const o_eid = o_proc.entities[0].entity_id;
    const j_eid = j_proc.entities[0].entity_id;
    const topic = w_proc.entities[0].topic_name;

    const wg = makeGuid(0x41);
    const og = makeGuid(0x42);
    const jg = makeGuid(0x43);
    const foreign_g = makeGuid(0x99);

    const w_ent = [_]node_plan.EntityRecord{.{ .entity_id = w_eid, .generation = 1, .role = .writer, .participant_guid = makeGuid(0x51), .endpoint_guid = wg, .topic_name = topic }};
    const o_ent = [_]node_plan.EntityRecord{.{ .entity_id = o_eid, .generation = 1, .role = .reader, .participant_guid = makeGuid(0x52), .endpoint_guid = og, .topic_name = topic }};
    const j_ent = [_]node_plan.EntityRecord{.{ .entity_id = j_eid, .generation = 1, .role = .reader, .participant_guid = makeGuid(0x53), .endpoint_guid = jg, .topic_name = topic }};

    // Valid full 6-state trace: establish (1->1), baseline (1), join (1->2), expanded (2), leave (2->1), recovery (1).
    const w_evs_good = [_]node_plan.EventEntry{
        .{ .event_id = 1, .state_id = 1, .occurrence_epoch = 1, .entity_id = w_eid, .generation = 1, .kind = .EVT_ENTITY_CREATED, .local_monotonic_ns = 100, .peer_guid = common.guid.NIL, .peer_guid_known = false },
        .{ .event_id = 2, .state_id = 1, .occurrence_epoch = 1, .entity_id = w_eid, .generation = 1, .kind = .EVT_MATCHED, .local_monotonic_ns = 200, .peer_guid = og, .peer_guid_known = true },
        .{ .event_id = 3, .state_id = 1, .occurrence_epoch = 1, .entity_id = w_eid, .generation = 1, .kind = .EVT_RELIABLE_READY, .local_monotonic_ns = 300, .peer_guid = og, .peer_guid_known = true },
        .{ .event_id = 4, .state_id = 3, .occurrence_epoch = 3, .entity_id = w_eid, .generation = 1, .kind = .EVT_MATCHED, .local_monotonic_ns = 400, .peer_guid = jg, .peer_guid_known = true },
        .{ .event_id = 5, .state_id = 3, .occurrence_epoch = 3, .entity_id = w_eid, .generation = 1, .kind = .EVT_RELIABLE_READY, .local_monotonic_ns = 500, .peer_guid = jg, .peer_guid_known = true },
        .{ .event_id = 6, .state_id = 5, .occurrence_epoch = 5, .entity_id = w_eid, .generation = 1, .kind = .EVT_RELIABLE_NOT_READY, .local_monotonic_ns = 600, .peer_guid = jg, .peer_guid_known = true },
        .{ .event_id = 7, .state_id = 5, .occurrence_epoch = 5, .entity_id = w_eid, .generation = 1, .kind = .EVT_UNMATCHED, .local_monotonic_ns = 700, .peer_guid = jg, .peer_guid_known = true },
    };
    const o_evs_good = [_]node_plan.EventEntry{
        .{ .event_id = 1, .state_id = 1, .occurrence_epoch = 1, .entity_id = o_eid, .generation = 1, .kind = .EVT_ENTITY_CREATED, .local_monotonic_ns = 100, .peer_guid = common.guid.NIL, .peer_guid_known = false },
        .{ .event_id = 2, .state_id = 1, .occurrence_epoch = 1, .entity_id = o_eid, .generation = 1, .kind = .EVT_MATCHED, .local_monotonic_ns = 200, .peer_guid = wg, .peer_guid_known = true },
    };
    const j_evs_good = [_]node_plan.EventEntry{
        .{ .event_id = 1, .state_id = 3, .occurrence_epoch = 3, .entity_id = j_eid, .generation = 1, .kind = .EVT_ENTITY_CREATED, .local_monotonic_ns = 350, .peer_guid = common.guid.NIL, .peer_guid_known = false },
        .{ .event_id = 2, .state_id = 3, .occurrence_epoch = 3, .entity_id = j_eid, .generation = 1, .kind = .EVT_MATCHED, .local_monotonic_ns = 400, .peer_guid = wg, .peer_guid_known = true },
        .{ .event_id = 3, .state_id = 5, .occurrence_epoch = 5, .entity_id = j_eid, .generation = 1, .kind = .EVT_ENTITY_DELETED, .local_monotonic_ns = 550, .peer_guid = common.guid.NIL, .peer_guid_known = false },
    };

    const makeArtifact = struct {
        fn build(
            a: std.mem.Allocator,
            ph: [32]u8,
            w_evs: []const node_plan.EventEntry,
            dropped: u64,
            probe_rx: u32,
            wp: planner.ProcessPlan,
            op: planner.ProcessPlan,
            jp: planner.ProcessPlan,
            we: []const node_plan.EntityRecord,
            oe: []const node_plan.EntityRecord,
            je: []const node_plan.EntityRecord,
            oev: []const node_plan.EventEntry,
            jev: []const node_plan.EventEntry,
        ) [1]node_plan.NodeArtifact {
            const ws = [_]node_plan.WorkerArtifact{
                .{ .process_id = wp.process_id, .role_index = wp.role_index, .candidate_version = "v", .clock_source = "m", .clock_resolution_ns = 1, .wall_start_unix_ns = 1, .dropped_events = dropped, .underflow_anomalies = 0, .probe_sent = 1, .probe_received = 0, .entities = we, .events = w_evs },
                .{ .process_id = op.process_id, .role_index = op.role_index, .candidate_version = "v", .clock_source = "m", .clock_resolution_ns = 1, .wall_start_unix_ns = 1, .dropped_events = 0, .underflow_anomalies = 0, .probe_sent = 0, .probe_received = probe_rx, .entities = oe, .events = oev },
                .{ .process_id = jp.process_id, .role_index = jp.role_index, .candidate_version = "v", .clock_source = "m", .clock_resolution_ns = 1, .wall_start_unix_ns = 1, .dropped_events = 0, .underflow_anomalies = 0, .probe_sent = 0, .probe_received = 0, .entities = je, .events = jev },
            };
            // Copy workers into static-like slice via arena below? No — caller uses stack slice directly.
            _ = a;
            _ = ph;
            _ = ws;
            unreachable;
        }
    };
    _ = makeArtifact;

    // 1) Valid trace passes all 4 dimensions + Probe (A05 + A14).
    const ws_good = [_]node_plan.WorkerArtifact{
        .{ .process_id = w_proc.process_id, .role_index = w_proc.role_index, .candidate_version = "v", .clock_source = "m", .clock_resolution_ns = 1, .wall_start_unix_ns = 1, .dropped_events = 0, .underflow_anomalies = 0, .probe_sent = 1, .probe_received = 0, .entities = &w_ent, .events = &w_evs_good },
        .{ .process_id = o_proc.process_id, .role_index = o_proc.role_index, .candidate_version = "v", .clock_source = "m", .clock_resolution_ns = 1, .wall_start_unix_ns = 1, .dropped_events = 0, .underflow_anomalies = 0, .probe_sent = 0, .probe_received = 1, .entities = &o_ent, .events = &o_evs_good },
        .{ .process_id = j_proc.process_id, .role_index = j_proc.role_index, .candidate_version = "v", .clock_source = "m", .clock_resolution_ns = 1, .wall_start_unix_ns = 1, .dropped_events = 0, .underflow_anomalies = 0, .probe_sent = 0, .probe_received = 0, .entities = &j_ent, .events = &j_evs_good },
    };
    const na_good = [_]node_plan.NodeArtifact{.{
        .arena = std.heap.ArenaAllocator.init(alloc),
        .node_label = "n",
        .node_incarnation = makeGuid(0x60),
        .os_arch = "linux-x86_64",
        .worker_version = "v",
        .worker_binary_sha256 = @splat(0),
        .run_id = makeGuid(0x61),
        .plan_hash = plan.plan_hash,
        .candidate_domain_id = 77,
        .states_executed = 6,
        .workers = &ws_good,
    }};
    var res_good = try reconcile.reconcileRun(alloc, &plan, &na_good, true);
    defer res_good.deinit();
    try std.testing.expect(res_good.overall_pass);
    try std.testing.expectEqual(reconcile.FailureClass.none, res_good.failure_class);
    try std.testing.expectEqual(@as(u64, 1), res_good.states[0].validated_pairs);
    try std.testing.expectEqual(@as(u64, 2), res_good.states[2].validated_pairs);
    try std.testing.expectEqual(@as(u64, 1), res_good.states[4].validated_pairs);

    // 2) A10: Foreign/misidentified GUID with identical match count MUST FAIL.
    var w_evs_foreign = w_evs_good;
    w_evs_foreign[1].peer_guid = foreign_g;
    w_evs_foreign[2].peer_guid = foreign_g;
    var ws_foreign = ws_good;
    ws_foreign[0].events = &w_evs_foreign;
    var na_foreign = na_good;
    na_foreign[0].workers = &ws_foreign;
    var res_foreign = try reconcile.reconcileRun(alloc, &plan, &na_foreign, false);
    defer res_foreign.deinit();
    try std.testing.expect(!res_foreign.overall_pass);
    try std.testing.expect(!res_foreign.topology_ok);
    try std.testing.expectEqual(reconcile.FailureClass.unexpected_peer, res_foreign.failure_class);

    // 3) A10: Readiness regression before END_STATE MUST FAIL.
    const w_evs_reg = [_]node_plan.EventEntry{
        w_evs_good[0],
        w_evs_good[1],
        w_evs_good[2],
        .{ .event_id = 4, .state_id = 2, .occurrence_epoch = 2, .entity_id = w_eid, .generation = 1, .kind = .EVT_RELIABLE_NOT_READY, .local_monotonic_ns = 350, .peer_guid = og, .peer_guid_known = true },
        .{ .event_id = 5, .state_id = 3, .occurrence_epoch = 3, .entity_id = w_eid, .generation = 1, .kind = .EVT_MATCHED, .local_monotonic_ns = 400, .peer_guid = jg, .peer_guid_known = true },
        .{ .event_id = 6, .state_id = 3, .occurrence_epoch = 3, .entity_id = w_eid, .generation = 1, .kind = .EVT_RELIABLE_READY, .local_monotonic_ns = 500, .peer_guid = jg, .peer_guid_known = true },
        .{ .event_id = 7, .state_id = 5, .occurrence_epoch = 5, .entity_id = w_eid, .generation = 1, .kind = .EVT_RELIABLE_NOT_READY, .local_monotonic_ns = 600, .peer_guid = jg, .peer_guid_known = true },
        .{ .event_id = 8, .state_id = 5, .occurrence_epoch = 5, .entity_id = w_eid, .generation = 1, .kind = .EVT_UNMATCHED, .local_monotonic_ns = 700, .peer_guid = jg, .peer_guid_known = true },
    };
    var ws_reg = ws_good;
    ws_reg[0].events = &w_evs_reg;
    var na_reg = na_good;
    na_reg[0].workers = &ws_reg;
    var res_reg = try reconcile.reconcileRun(alloc, &plan, &na_reg, false);
    defer res_reg.deinit();
    try std.testing.expect(!res_reg.overall_pass);
    try std.testing.expect(!res_reg.topology_ok);
    try std.testing.expectEqual(reconcile.FailureClass.readiness_regression, res_reg.failure_class);

    // 4) A12: Dropped events invalidate measurement even if topology matched.
    var ws_drop = ws_good;
    ws_drop[0].dropped_events = 3;
    var na_drop = na_good;
    na_drop[0].workers = &ws_drop;
    var res_drop = try reconcile.reconcileRun(alloc, &plan, &na_drop, false);
    defer res_drop.deinit();
    try std.testing.expect(!res_drop.overall_pass);
    try std.testing.expect(!res_drop.measurement_valid);
    try std.testing.expectEqual(reconcile.FailureClass.instrumentation_overflow, res_drop.failure_class);

    // 5) A14: Required probe with 0 received fails probe check.
    var ws_noprobe = ws_good;
    ws_noprobe[1].probe_received = 0;
    var na_noprobe = na_good;
    na_noprobe[0].workers = &ws_noprobe;
    var res_noprobe = try reconcile.reconcileRun(alloc, &plan, &na_noprobe, true);
    defer res_noprobe.deinit();
    try std.testing.expect(!res_noprobe.overall_pass);
    try std.testing.expectEqual(reconcile.FailureClass.probe_failed, res_noprobe.failure_class);

    // 6) Between-state peer loss after a silent duration state (state 2 has no
    //    events, then state_id=0, occurrence_epoch=2 marks a peer lost after
    //    state 2): states 1 and 2 must pass, and state 3 must fail.
    const w_evs_between = [_]node_plan.EventEntry{
        w_evs_good[0],
        w_evs_good[1],
        w_evs_good[2],
        .{ .event_id = 4, .state_id = 0, .occurrence_epoch = 2, .entity_id = w_eid, .generation = 1, .kind = .EVT_UNMATCHED, .local_monotonic_ns = 320, .peer_guid = og, .peer_guid_known = true },
        w_evs_good[3],
        w_evs_good[4],
        w_evs_good[5],
        w_evs_good[6],
    };
    var ws_between = ws_good;
    ws_between[0].events = &w_evs_between;
    var na_between = na_good;
    na_between[0].workers = &ws_between;
    var res_between = try reconcile.reconcileRun(alloc, &plan, &na_between, false);
    defer res_between.deinit();
    try std.testing.expect(!res_between.overall_pass);
    try std.testing.expect(!res_between.topology_ok);
    try std.testing.expect(res_between.states[0].ok);
    try std.testing.expect(res_between.states[1].ok);
    try std.testing.expect(!res_between.states[2].ok);

    // 7) Transient foreign peer that matches and unmatches within the same state
    //    must still be rejected as unexpected_peer.
    const foreign_guid: [16]u8 = @splat(0xEE);
    const w_evs_transient = [_]node_plan.EventEntry{
        w_evs_good[0],
        w_evs_good[1],
        w_evs_good[2],
        .{ .event_id = 4, .state_id = 2, .occurrence_epoch = 2, .entity_id = w_eid, .generation = 1, .kind = .EVT_MATCHED, .local_monotonic_ns = 340, .peer_guid = foreign_guid, .peer_guid_known = true },
        .{ .event_id = 5, .state_id = 2, .occurrence_epoch = 2, .entity_id = w_eid, .generation = 1, .kind = .EVT_UNMATCHED, .local_monotonic_ns = 350, .peer_guid = foreign_guid, .peer_guid_known = true },
        .{ .event_id = 6, .state_id = 3, .occurrence_epoch = 3, .entity_id = w_eid, .generation = 1, .kind = .EVT_MATCHED, .local_monotonic_ns = 400, .peer_guid = jg, .peer_guid_known = true },
        .{ .event_id = 7, .state_id = 3, .occurrence_epoch = 3, .entity_id = w_eid, .generation = 1, .kind = .EVT_RELIABLE_READY, .local_monotonic_ns = 500, .peer_guid = jg, .peer_guid_known = true },
        .{ .event_id = 8, .state_id = 5, .occurrence_epoch = 5, .entity_id = w_eid, .generation = 1, .kind = .EVT_RELIABLE_NOT_READY, .local_monotonic_ns = 600, .peer_guid = jg, .peer_guid_known = true },
        .{ .event_id = 9, .state_id = 5, .occurrence_epoch = 5, .entity_id = w_eid, .generation = 1, .kind = .EVT_UNMATCHED, .local_monotonic_ns = 700, .peer_guid = jg, .peer_guid_known = true },
    };
    var ws_transient = ws_good;
    ws_transient[0].events = &w_evs_transient;
    var na_transient = na_good;
    na_transient[0].workers = &ws_transient;
    var res_transient = try reconcile.reconcileRun(alloc, &plan, &na_transient, false);
    defer res_transient.deinit();
    try std.testing.expect(!res_transient.overall_pass);
    try std.testing.expectEqual(reconcile.FailureClass.unexpected_peer, res_transient.failure_class);

    // 8) A14: Per-worker probe_failed flag must fail even when aggregate totals > 0.
    var ws_pfail = ws_good;
    ws_pfail[0].probe_failed = true;
    var na_pfail = na_good;
    na_pfail[0].workers = &ws_pfail;
    var res_pfail = try reconcile.reconcileRun(alloc, &plan, &na_pfail, true);
    defer res_pfail.deinit();
    try std.testing.expect(!res_pfail.overall_pass);
    try std.testing.expectEqual(reconcile.FailureClass.probe_failed, res_pfail.failure_class);
    try std.testing.expectEqual(@as(u64, 1), res_pfail.probe_failed_workers);
}

test "A05/A13/A14 live multi-state discovery join/departure with real candidate workers and Probe" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    const worker_bin = if (builtin.os.tag == .windows)
        "../worker/zig-out/bin/zzest-worker.exe"
    else
        "../worker/zig-out/bin/zzest-worker";

    // Skip only if worker binary has not been built yet (CI and full verification always build worker first).
    std.Io.Dir.cwd().access(io, worker_bin, .{}) catch return error.SkipZigTest;

    var diag: planner.Diagnostic = .{};
    var plan = try planner.planFromFile(
        io,
        alloc,
        "../scenarios/discovery-join.toml",
        .{
            .repetitions = 1,
            .role_counts = &.{.{ .role_name = "writers", .count = 2 }},
        },
        &diag,
    );
    defer plan.deinit();

    const NodeThreadArgs = struct {
        io: std.Io,
        alloc: std.mem.Allocator,
        label: []const u8,
        worker_path: []const u8,
        mgmt_domain: u32,
        err: ?anyerror = null,
    };
    const Runner = struct {
        fn run(a: *NodeThreadArgs) void {
            node_daemon.serve(a.io, a.alloc, .{
                .node_label = a.label,
                .worker_bin = a.worker_path,
                .mgmt_domain_id = a.mgmt_domain,
                .dry_run = false,
                .once = true,
                .max_lifetime_ms = 90_000,
            }) catch |e| {
                a.err = e;
            };
        }
    };

    var na_args = NodeThreadArgs{
        .io = io,
        .alloc = alloc,
        .label = "population",
        .worker_path = worker_bin,
        .mgmt_domain = 186,
    };
    var nb_args = NodeThreadArgs{
        .io = io,
        .alloc = alloc,
        .label = "arrival",
        .worker_path = worker_bin,
        .mgmt_domain = 186,
    };

    const ta = try std.Thread.spawn(.{}, Runner.run, .{&na_args});
    const tb = try std.Thread.spawn(.{}, Runner.run, .{&nb_args});
    defer ta.join();
    defer tb.join();

    const bundle_dir = if (builtin.os.tag == .windows)
        "zzest-m3-live-bundle"
    else
        "/tmp/zzest-m3-live-bundle";
    std.Io.Dir.cwd().deleteTree(io, bundle_dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, bundle_dir) catch {};

    const res = try controller_run.executeOverDds(io, alloc, &plan, .{
        .mgmt_domain_id = 186,
        .candidate_domain_id = 187,
        .discovery_timeout_ms = 15_000,
        .command_timeout_ms = 15_000,
        .artifact_dir = bundle_dir,
        .dry_run = false,
        .enable_probe = true,
    });

    try std.testing.expect(na_args.err == null);
    try std.testing.expect(nb_args.err == null);
    try std.testing.expect(res.ok);
    try std.testing.expect(res.execution_ok);
    try std.testing.expect(res.topology_ok);
    try std.testing.expect(res.measurement_valid);
    try std.testing.expectEqual(reconcile.FailureClass.none, res.failure_class);
    try std.testing.expectEqual(@as(usize, 6), res.states_completed);
    try std.testing.expectEqual(@as(usize, 2), res.artifacts_collected);
    try std.testing.expectEqual(@as(u64, 0), res.total_dropped_events);
    try std.testing.expect(res.total_probe_sent >= 2);
    try std.testing.expect(res.total_probe_received >= 1);

    // Verify COMPLETE marker and reconciliation.txt were written atomically.
    const complete_path = try std.fmt.allocPrint(alloc, "{s}/COMPLETE", .{bundle_dir});
    defer alloc.free(complete_path);
    const recon_path = try std.fmt.allocPrint(alloc, "{s}/reconciliation.txt", .{bundle_dir});
    defer alloc.free(recon_path);
    try std.Io.Dir.cwd().access(io, complete_path, .{});
    try std.Io.Dir.cwd().access(io, recon_path, .{});
}

test "A12 live tiny event buffer budget yields explicit instrumentation_overflow invalidation" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    const worker_bin = if (builtin.os.tag == .windows)
        "../worker/zig-out/bin/zzest-worker.exe"
    else
        "../worker/zig-out/bin/zzest-worker";

    std.Io.Dir.cwd().access(io, worker_bin, .{}) catch return error.SkipZigTest;

    var diag: planner.Diagnostic = .{};
    var plan = try planner.planFromFile(
        io,
        alloc,
        "../scenarios/discovery-join.toml",
        .{
            .repetitions = 1,
            .role_counts = &.{.{ .role_name = "writers", .count = 1 }},
        },
        &diag,
    );
    defer plan.deinit();

    // Force an intentionally tiny per-worker event buffer (only fits ~1 event) to trigger A12 overflow.
    plan.event_buffer_bytes_per_worker = 128;

    const NodeThreadArgs = struct {
        io: std.Io,
        alloc: std.mem.Allocator,
        label: []const u8,
        worker_path: []const u8,
        mgmt_domain: u32,
        err: ?anyerror = null,
    };
    const Runner = struct {
        fn run(a: *NodeThreadArgs) void {
            node_daemon.serve(a.io, a.alloc, .{
                .node_label = a.label,
                .worker_bin = a.worker_path,
                .mgmt_domain_id = a.mgmt_domain,
                .dry_run = false,
                .once = true,
                .max_lifetime_ms = 90_000,
            }) catch |e| {
                a.err = e;
            };
        }
    };

    var na_args = NodeThreadArgs{
        .io = io,
        .alloc = alloc,
        .label = "population",
        .worker_path = worker_bin,
        .mgmt_domain = 188,
    };
    var nb_args = NodeThreadArgs{
        .io = io,
        .alloc = alloc,
        .label = "arrival",
        .worker_path = worker_bin,
        .mgmt_domain = 188,
    };

    const ta = try std.Thread.spawn(.{}, Runner.run, .{&na_args});
    const tb = try std.Thread.spawn(.{}, Runner.run, .{&nb_args});
    defer ta.join();
    defer tb.join();

    const res = try controller_run.executeOverDds(io, alloc, &plan, .{
        .mgmt_domain_id = 188,
        .candidate_domain_id = 189,
        .discovery_timeout_ms = 15_000,
        .command_timeout_ms = 15_000,
        .dry_run = false,
        .enable_probe = false,
    });

    try std.testing.expect(na_args.err == null);
    try std.testing.expect(nb_args.err == null);
    // Tiny event buffer MUST NOT fabricate a passing result (spec §9, §10, A12).
    try std.testing.expect(!res.ok);
    try std.testing.expect(!res.measurement_valid);
    try std.testing.expect(res.total_dropped_events > 0);
    try std.testing.expectEqual(reconcile.FailureClass.instrumentation_overflow, res.failure_class);
}
