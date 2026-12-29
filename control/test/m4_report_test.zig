//! M4 tests: canonical CDR1-LE / JSON / text run reports, discovery timing
//! distribution extraction, run comparison compatibility diagnostics, and A11
//! Python-cross-checked histogram/moment fixtures (spec §9, §10, A11).

const std = @import("std");
const common = @import("zzest_common");
const ctrl_lib = @import("zzest_control_lib");
const planner = ctrl_lib.planner;
const node_plan = ctrl_lib.node_plan;
const reconcile = ctrl_lib.reconcile;
const run_report = ctrl_lib.run_report;
const compare = ctrl_lib.compare;

fn makeSyntheticReport(
    alloc: std.mem.Allocator,
    io: std.Io,
) !*run_report.types.RunReport {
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

    var w_pid: u32 = 0;
    var w_eid: u32 = 0;
    var w_role: u32 = 0;
    var o_pid: u32 = 0;
    var o_eid: u32 = 0;
    var o_role: u32 = 0;
    var j_pid: u32 = 0;
    var j_eid: u32 = 0;
    var j_role: u32 = 0;

    for (plan.processes) |pp| {
        const rname = plan.roles[pp.role_index].name;
        if (std.mem.eql(u8, rname, "writers")) {
            w_pid = pp.process_id;
            w_eid = pp.entities[0].entity_id;
            w_role = pp.role_index;
        } else if (std.mem.eql(u8, rname, "observer")) {
            o_pid = pp.process_id;
            o_eid = pp.entities[0].entity_id;
            o_role = pp.role_index;
        } else if (std.mem.eql(u8, rname, "joiners")) {
            j_pid = pp.process_id;
            j_eid = pp.entities[0].entity_id;
            j_role = pp.role_index;
        }
    }

    const wg: [16]u8 = @splat(0x11);
    const og: [16]u8 = @splat(0x22);
    const jg: [16]u8 = @splat(0x33);

    const w_ents = [_]node_plan.EntityRecord{.{
        .entity_id = w_eid,
        .generation = 1,
        .role = .writer,
        .participant_guid = @splat(0x01),
        .endpoint_guid = wg,
        .topic_name = "Announcement",
    }};
    const o_ents = [_]node_plan.EntityRecord{.{
        .entity_id = o_eid,
        .generation = 1,
        .role = .reader,
        .participant_guid = @splat(0x02),
        .endpoint_guid = og,
        .topic_name = "Announcement",
    }};
    const j_ents = [_]node_plan.EntityRecord{.{
        .entity_id = j_eid,
        .generation = 1,
        .role = .reader,
        .participant_guid = @splat(0x03),
        .endpoint_guid = jg,
        .topic_name = "Announcement",
    }};

    const w_evs = [_]node_plan.EventEntry{
        .{ .event_id = 1, .state_id = 1, .occurrence_epoch = 1, .entity_id = w_eid, .generation = 1, .kind = .EVT_ENTITY_CREATED, .local_monotonic_ns = 1_000_000, .peer_guid = @splat(0), .peer_guid_known = false },
        .{ .event_id = 2, .state_id = 1, .occurrence_epoch = 1, .entity_id = w_eid, .generation = 1, .kind = .EVT_MATCHED, .local_monotonic_ns = 1_500_000, .peer_guid = og, .peer_guid_known = true },
        .{ .event_id = 3, .state_id = 1, .occurrence_epoch = 1, .entity_id = w_eid, .generation = 1, .kind = .EVT_RELIABLE_READY, .local_monotonic_ns = 1_650_000, .peer_guid = og, .peer_guid_known = true },
        .{ .event_id = 4, .state_id = 3, .occurrence_epoch = 3, .entity_id = w_eid, .generation = 1, .kind = .EVT_MATCHED, .local_monotonic_ns = 5_000_000, .peer_guid = jg, .peer_guid_known = true },
        .{ .event_id = 5, .state_id = 3, .occurrence_epoch = 3, .entity_id = w_eid, .generation = 1, .kind = .EVT_RELIABLE_READY, .local_monotonic_ns = 5_100_000, .peer_guid = jg, .peer_guid_known = true },
        .{ .event_id = 6, .state_id = 5, .occurrence_epoch = 5, .entity_id = w_eid, .generation = 1, .kind = .EVT_RELIABLE_NOT_READY, .local_monotonic_ns = 9_000_000, .peer_guid = jg, .peer_guid_known = true },
        .{ .event_id = 7, .state_id = 5, .occurrence_epoch = 5, .entity_id = w_eid, .generation = 1, .kind = .EVT_UNMATCHED, .local_monotonic_ns = 9_004_000, .peer_guid = jg, .peer_guid_known = true },
    };
    const o_evs = [_]node_plan.EventEntry{
        .{ .event_id = 1, .state_id = 1, .occurrence_epoch = 1, .entity_id = o_eid, .generation = 1, .kind = .EVT_ENTITY_CREATED, .local_monotonic_ns = 2_000_000, .peer_guid = @splat(0), .peer_guid_known = false },
        .{ .event_id = 2, .state_id = 1, .occurrence_epoch = 1, .entity_id = o_eid, .generation = 1, .kind = .EVT_MATCHED, .local_monotonic_ns = 2_400_000, .peer_guid = wg, .peer_guid_known = true },
    };
    const j_evs = [_]node_plan.EventEntry{
        .{ .event_id = 1, .state_id = 3, .occurrence_epoch = 3, .entity_id = j_eid, .generation = 1, .kind = .EVT_ENTITY_CREATED, .local_monotonic_ns = 6_000_000, .peer_guid = @splat(0), .peer_guid_known = false },
        .{ .event_id = 2, .state_id = 3, .occurrence_epoch = 3, .entity_id = j_eid, .generation = 1, .kind = .EVT_MATCHED, .local_monotonic_ns = 6_700_000, .peer_guid = wg, .peer_guid_known = true },
        .{ .event_id = 3, .state_id = 5, .occurrence_epoch = 5, .entity_id = j_eid, .generation = 1, .kind = .EVT_ENTITY_DELETED, .local_monotonic_ns = 9_000_000, .peer_guid = @splat(0), .peer_guid_known = false },
    };

    const pop_workers = [_]node_plan.WorkerArtifact{.{
        .process_id = w_pid,
        .role_index = w_role,
        .candidate_version = "zzdds-v0.4.2-zig.0.17.1",
        .clock_source = "std.Io.Clock.awake",
        .clock_resolution_ns = 1,
        .wall_start_unix_ns = 1700000000_000000000,
        .dropped_events = 0,
        .underflow_anomalies = 0,
        .probe_sent = 1,
        .probe_received = 0,
        .worker_cpu_ns = 12_000_000,
        .worker_wall_ns = 100_000_000,
        .worker_rss_bytes = 8_388_608,
        .worker_peak_rss_bytes = 9_437_184,
        .entities = &w_ents,
        .events = &w_evs,
    }};
    const arr_workers = [_]node_plan.WorkerArtifact{
        .{
            .process_id = o_pid,
            .role_index = o_role,
            .candidate_version = "zzdds-v0.4.2-zig.0.17.1",
            .clock_source = "std.Io.Clock.awake",
            .clock_resolution_ns = 1,
            .wall_start_unix_ns = 1700000000_000000000,
            .dropped_events = 0,
            .underflow_anomalies = 0,
            .probe_sent = 0,
            .probe_received = 1,
            .worker_cpu_ns = null,
            .worker_wall_ns = null,
            .worker_rss_bytes = null,
            .worker_peak_rss_bytes = null,
            .entities = &o_ents,
            .events = &o_evs,
        },
        .{
            .process_id = j_pid,
            .role_index = j_role,
            .candidate_version = "zzdds-v0.4.2-zig.0.17.1",
            .clock_source = "std.Io.Clock.awake",
            .clock_resolution_ns = 1,
            .wall_start_unix_ns = 1700000000_000000000,
            .dropped_events = 0,
            .underflow_anomalies = 0,
            .probe_sent = 0,
            .probe_received = 0,
            .entities = &j_ents,
            .events = &j_evs,
        },
    };

    const artifacts = [_]node_plan.NodeArtifact{
        .{
            .arena = std.heap.ArenaAllocator.init(alloc),
            .node_label = "population",
            .node_incarnation = @splat(0xA1),
            .os_arch = "linux-x86_64",
            .worker_version = "zzdds-v0.4.2-zig.0.17.1",
            .worker_binary_sha256 = @splat(0xB1),
            .run_id = @splat(0xC1),
            .plan_hash = plan.plan_hash,
            .candidate_domain_id = 77,
            .states_executed = 6,
            .node_agent_cpu_ns = 5_000_000,
            .node_agent_wall_ns = 100_000_000,
            .node_agent_rss_bytes = 4_194_304,
            .node_agent_peak_rss_bytes = 4_718_592,
            .peak_rss_semantics = "linux_vmhwm_bytes",
            .workers = &pop_workers,
        },
        .{
            .arena = std.heap.ArenaAllocator.init(alloc),
            .node_label = "arrival",
            .node_incarnation = @splat(0xA2),
            .os_arch = "windows-x86_64",
            .worker_version = "zzdds-v0.4.2-zig.0.17.1",
            .worker_binary_sha256 = @splat(0xB2),
            .run_id = @splat(0xC1),
            .plan_hash = plan.plan_hash,
            .candidate_domain_id = 77,
            .states_executed = 6,
            .node_agent_cpu_ns = null,
            .node_agent_wall_ns = null,
            .node_agent_rss_bytes = null,
            .node_agent_peak_rss_bytes = null,
            .peak_rss_semantics = "unavailable",
            .workers = &arr_workers,
        },
    };

    var recon = try reconcile.reconcileRun(alloc, &plan, &artifacts, true);
    defer recon.deinit();
    try std.testing.expect(recon.overall_pass);

    return run_report.buildRunReport(alloc, &plan, &artifacts, &recon, .{
        .run_id = @splat(0xC1),
        .candidate_domain_id = 77,
        .repetitions = 1,
        .probe_enabled = true,
        .dry_run = false,
    });
}

test "M4 canonical RunReport CDR1-LE round-trip, JSON 64-bit decimal strings, and text export" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    const rep = try makeSyntheticReport(alloc, io);
    defer alloc.destroy(rep);

    // Verify extracted discovery timing distributions:
    // match_observation: 500_000 (writer), 400_000 (observer), 700_000 (joiner) -> n=3
    // (incumbent writer's epoch-3 match on joiner is NOT counted against epoch-1 create_ts)
    // First 4 entries are "run" rollups; additional entries are non-empty per-state scopes.
    try std.testing.expect(rep.metrics.len >= 4);
    const m_match = rep.metrics.slice()[0];
    try std.testing.expectEqualStrings("match_observation", m_match.metric_name.slice());
    try std.testing.expectEqualStrings("run", m_match.scope_label.slice());
    try std.testing.expectEqual(@as(u64, 3), m_match.valid_count);
    try std.testing.expect(m_match.has_stats);
    try std.testing.expectEqual(@as(u64, 400_000), m_match.min_ns);
    try std.testing.expectEqual(@as(u64, 700_000), m_match.max_ns);
    try std.testing.expect(m_match.p999_suppressed);
    try std.testing.expect(!m_match.has_p999);

    const m_unmatch = rep.metrics.slice()[3];
    try std.testing.expectEqualStrings("unmatch_observation", m_unmatch.metric_name.slice());
    try std.testing.expectEqual(@as(u64, 1), m_unmatch.valid_count);
    try std.testing.expectEqual(@as(u64, 4_000), m_unmatch.min_ns);

    // CDR1-LE round-trip
    const cdr = try run_report.encodeCdr1(alloc, rep);
    defer alloc.free(cdr);
    const dec = try run_report.decodeCdr1(alloc, cdr);
    defer alloc.destroy(dec);

    try std.testing.expectEqual(rep.schema_version, dec.schema_version);
    try std.testing.expectEqualStrings(rep.scenario_name.slice(), dec.scenario_name.slice());
    try std.testing.expectEqual(rep.overall_pass, dec.overall_pass);
    try std.testing.expectEqual(rep.states.len, dec.states.len);
    try std.testing.expectEqual(rep.metrics.len, dec.metrics.len);
    try std.testing.expectEqual(rep.nodes.len, dec.nodes.len);
    try std.testing.expectEqual(rep.metrics.slice()[0].min_ns, dec.metrics.slice()[0].min_ns);

    // Truncated CDR1 must fail cleanly.
    try std.testing.expectError(error.InvalidReportSize, run_report.decodeCdr1(alloc, &.{}));
    try std.testing.expect(std.meta.isError(run_report.decodeCdr1(alloc, cdr[0 .. cdr.len - 4])));

    // JSON export: verify valid JSON and 64-bit integers serialized as decimal strings (spec §10).
    const json_bytes = try run_report.formatJson(alloc, dec, true);
    defer alloc.free(json_bytes);
    try std.testing.expect(std.mem.indexOf(u8, json_bytes, "\"event_buffer_bytes_per_worker\": \"1048576\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, json_bytes, "\"valid_count\": \"3\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, json_bytes, "\"min_ns\": \"400000\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, json_bytes, "\"p999\": null") != null);
    try std.testing.expect(std.mem.indexOf(u8, json_bytes, "\"p999_suppressed\": true") != null);
    try std.testing.expect(std.mem.indexOf(u8, json_bytes, "\"agent_cpu_ns\": \"5000000\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, json_bytes, "\"agent_cpu_ns\": null") != null);

    // Parse JSON with std.json to guarantee strict RFC 8259 validity.
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, json_bytes, .{});
    defer parsed.deinit();
    try std.testing.expectEqual(std.json.Value.object, std.meta.activeTag(parsed.value));

    // Pre-publish report (is_complete == null) must NOT claim COMPLETE.
    const pending_json = try run_report.formatJson(alloc, dec, null);
    defer alloc.free(pending_json);
    try std.testing.expect(std.mem.indexOf(u8, pending_json, "\"bundle_complete\": null") != null);
    const pending_txt = try run_report.formatText(alloc, dec, null);
    defer alloc.free(pending_txt);
    try std.testing.expect(std.mem.indexOf(u8, pending_txt, "PENDING (check COMPLETE marker)") != null);

    // Text export sanity check.
    const txt = try run_report.formatText(alloc, dec, true);
    defer alloc.free(txt);
    try std.testing.expect(std.mem.indexOf(u8, txt, "bundle_status:          COMPLETE") != null);
    try std.testing.expect(std.mem.indexOf(u8, txt, "p99.9=suppressed(<10000)") != null);
    try std.testing.expect(std.mem.indexOf(u8, txt, "cpu=unavailable") != null);
}

test "M4 compareReports flags incompatible schema, plan, instrumentation, build mode, and placement" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    const base = try makeSyntheticReport(alloc, io);
    defer alloc.destroy(base);
    const cand = try makeSyntheticReport(alloc, io);
    defer alloc.destroy(cand);

    // Identical metadata -> compatible.
    var c_ok = try compare.compareReports(alloc, base, true, cand, true);
    defer c_ok.deinit();
    try std.testing.expect(c_ok.compatible);
    try std.testing.expectEqual(@as(usize, 0), c_ok.incompatibilities.len);
    try std.testing.expectEqual(@as(usize, 0), c_ok.warnings.len);

    // Introduce multiple incompatibilities and a PARTIAL bundle warning.
    cand.schema_version = 99;
    cand.histogram_subdivisions = 128;
    cand.event_buffer_bytes_per_worker = 4096;
    cand.probe_enabled = false;
    cand.plan_hash.value[0] ^= 0xFF;
    cand.nodes.sliceMut()[1].os_arch = try ctrl_lib.control_codec.makeBoundedStr(64, "macos-aarch64");

    var c_bad = try compare.compareReports(alloc, base, true, cand, false);
    defer c_bad.deinit();
    try std.testing.expect(!c_bad.compatible);
    try std.testing.expect(c_bad.incompatibilities.len >= 6);
    try std.testing.expectEqual(@as(usize, 1), c_bad.warnings.len);

    const txt = try c_bad.formatText(alloc);
    defer alloc.free(txt);
    try std.testing.expect(std.mem.indexOf(u8, txt, "[INCOMPATIBLE]") != null);
    try std.testing.expect(std.mem.indexOf(u8, txt, "PARTIAL") != null);

    const js = try c_bad.formatJson(alloc);
    defer alloc.free(js);
    var parsed = try std.json.parseFromSlice(std.json.Value, alloc, js, .{});
    defer parsed.deinit();
    // Swapping logical-to-physical node assignment and changing worker_build_mode
    // must both be flagged as incompatible.
    const base_swap = try makeSyntheticReport(alloc, io);
    defer alloc.destroy(base_swap);
    const cand_swap = try makeSyntheticReport(alloc, io);
    defer alloc.destroy(cand_swap);
    cand_swap.nodes.sliceMut()[0].node_label = try ctrl_lib.control_codec.makeBoundedStr(64, "arrival");
    cand_swap.nodes.sliceMut()[1].node_label = try ctrl_lib.control_codec.makeBoundedStr(64, "population");
    cand_swap.nodes.sliceMut()[0].worker_build_mode = try ctrl_lib.control_codec.makeBoundedStr(32, "ReleaseSafe");
    var c_swap = try compare.compareReports(alloc, base_swap, true, cand_swap, true);
    defer c_swap.deinit();
    try std.testing.expect(!c_swap.compatible);
    try std.testing.expect(c_swap.incompatibilities.len >= 3);
}

test "M4 loadBundleReport detects COMPLETE vs PARTIAL bundles" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    const rep = try makeSyntheticReport(alloc, io);
    defer alloc.destroy(rep);
    const cdr = try run_report.encodeCdr1(alloc, rep);
    defer alloc.free(cdr);

    const dir = "zzest-m4-bundle-test";
    std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    defer std.Io.Dir.cwd().deleteTree(io, dir) catch {};
    try std.Io.Dir.cwd().createDirPath(io, dir);

    const cdr_path = try std.fmt.allocPrint(alloc, "{s}/report.cdr1", .{dir});
    defer alloc.free(cdr_path);
    {
        const f = try std.Io.Dir.cwd().createFile(io, cdr_path, .{ .truncate = true });
        defer f.close(io);
        try f.writeStreamingAll(io, cdr);
    }

    // Without COMPLETE marker -> is_complete == false.
    {
        var loaded = try run_report.loadBundleReport(io, alloc, dir);
        defer loaded.deinit();
        try std.testing.expect(!loaded.is_complete);
        try std.testing.expectEqualStrings("discovery-join", loaded.report.scenario_name.slice());
    }

    // With COMPLETE marker -> is_complete == true.
    const done_path = try std.fmt.allocPrint(alloc, "{s}/COMPLETE", .{dir});
    defer alloc.free(done_path);
    {
        const f = try std.Io.Dir.cwd().createFile(io, done_path, .{ .truncate = true });
        defer f.close(io);
        try f.writeStreamingAll(io, "complete\n");
    }
    {
        var loaded = try run_report.loadBundleReport(io, alloc, dir);
        defer loaded.deinit();
        try std.testing.expect(loaded.is_complete);
    }
}

test "A11 golden fixture values matching scripts/verify_stats_a11.py" {
    const alloc = std.testing.allocator;
    var h1 = try common.stats.Histogram.init(alloc);
    defer h1.deinit();
    var h2 = try common.stats.Histogram.init(alloc);
    defer h2.deinit();

    // Exact shared fixture dataset with scripts/verify_stats_a11.py
    const part1 = [_]u64{ 0, 1, 511, 512, 513, 1023, 1024, 1025, 10_000, 250_000 };
    const part2 = [_]u64{ 500_000, 1_000_000, 2_500_000, 10_000_000, 100_000_000, 1_000_000_000 };
    for (part1) |v| h1.recordUnsigned(v);
    for (part2) |v| h2.recordUnsigned(v);
    h1.recordSigned(-1);
    h2.recordUnsigned(common.stats.MAX_VALID_NS + 1);

    try h1.merge(&h2);
    const s = h1.summarize();
    try std.testing.expectEqual(@as(u64, 16), s.valid_count);
    try std.testing.expectEqual(@as(u64, 1), s.invalid_count);
    try std.testing.expectEqual(@as(u64, 1), s.overflow_count);
    try std.testing.expectEqual(@as(u64, 0), s.min_ns.?);
    try std.testing.expectEqual(@as(u64, 1_000_000_000), s.max_ns.?);
    try std.testing.expectApproxEqRel(@as(f64, 69641538.0625), s.mean_ns.?, 1e-12);
    try std.testing.expectApproxEqRel(@as(f64, 5.828177883903513e+16), s.population_variance_ns2.?, 1e-9);
    // p50: rank 8 -> value 1025 -> bin 768 [1024, 1028)
    try std.testing.expectEqual(@as(u32, 768), s.p50.?.bin_index);
    try std.testing.expectEqual(@as(u64, 1024), s.p50.?.lower_ns);
    try std.testing.expectEqual(@as(u64, 1028), s.p50.?.upper_ns);
    // p95: rank 16 -> value 1_000_000_000
    try std.testing.expect(s.p95.?.lower_ns <= 1_000_000_000 and 1_000_000_000 < s.p95.?.upper_ns);
}
