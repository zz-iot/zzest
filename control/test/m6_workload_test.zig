const std = @import("std");
const testing = std.testing;
const common = @import("zzest_common");
const lib = @import("zzest_control_lib");
const planner = lib.planner;
const node_plan = lib.node_plan;
const reconcile = lib.reconcile;
const run_report = lib.run_report;
const compare = lib.compare;

const WL_RESOURCES =
    \\schema_version = 1
    \\
    \\[domain_library.D.domain.B]
    \\domain_id = 0
    \\[domain_library.D.domain.B.register_type.WorkloadSample]
    \\type_ref = "zzest_types::WorkloadSample"
    \\[domain_library.D.domain.B.topic.Stream]
    \\register_type_ref = "WorkloadSample"
    \\
    \\[application_library.D.application.W.domain_participant.p]
    \\domain_ref = "D::B"
    \\[application_library.D.application.W.domain_participant.p.publisher.pub.data_writer.dw]
    \\topic_ref = "Stream"
    \\
    \\[application_library.D.application.R.domain_participant.p]
    \\domain_ref = "D::B"
    \\[application_library.D.application.R.domain_participant.p.subscriber.sub.data_reader.dr]
    \\topic_ref = "Stream"
;

const WL_SCENARIO =
    \\schema_version = 1
    \\name = "m6-unit-workloads"
    \\resource_files = ["res.toml"]
    \\state_order = ["establish", "stream_frag", "rtt_frag", "prepop", "catchup"]
    \\
    \\[run]
    \\timeout = "60s"
    \\repetitions = 1
    \\seed = 1
    \\
    \\[domain_bindings."D::B"]
    \\allocation = "reserved_per_run"
    \\
    \\[roles.writers]
    \\application_ref = "D::W"
    \\count = 1
    \\node = "node_a"
    \\processes = "one_per_instance"
    \\initial_entities = "absent"
    \\
    \\[roles.readers]
    \\application_ref = "D::R"
    \\count = 1
    \\node = "node_b"
    \\processes = "one_per_instance"
    \\initial_entities = "absent"
    \\
    \\[measurement]
    \\clock = "local_monotonic"
    \\distributions = ["match_observation"]
    \\retain_event_timestamps = true
    \\event_buffer_bytes_per_worker = 65536
    \\
    \\[states.establish]
    \\members = ["writers", "readers"]
    \\entry = [{ operation = "create_and_enable", roles = ["writers", "readers"] }]
    \\completion = "expected_graph_ready"
    \\timeout = "10s"
    \\
    \\[states.stream_frag]
    \\members = ["writers", "readers"]
    \\entry = []
    \\completion = "duration"
    \\duration = "1s"
    \\timeout = "10s"
    \\[states.stream_frag.workload]
    \\kind = "throughput"
    \\payload_bytes = 65536
    \\rate_hz = 100
    \\sequence_tracking = "window64"
    \\
    \\[states.rtt_frag]
    \\members = ["writers", "readers"]
    \\entry = []
    \\completion = "duration"
    \\duration = "1s"
    \\timeout = "10s"
    \\[states.rtt_frag.workload]
    \\kind = "rtt_echo"
    \\payload_bytes = 16384
    \\rate_hz = 25
    \\reply_topic = "Pong"
    \\
    \\[states.prepop]
    \\members = ["writers", "readers"]
    \\entry = []
    \\completion = "expected_graph_ready"
    \\timeout = "10s"
    \\[states.prepop.workload]
    \\kind = "transient_local_prepopulate"
    \\payload_bytes = 8192
    \\sample_count = 10
    \\
    \\[states.catchup]
    \\members = ["writers", "readers"]
    \\entry = []
    \\completion = "expected_graph_ready"
    \\timeout = "10s"
    \\[states.catchup.workload]
    \\kind = "transient_local_catchup"
    \\payload_bytes = 8192
    \\sample_count = 10
;

test "M6: planner, NodePlan v3, NodeArtifact v4, RunReport v3, and compare workload roundtrip" {
    const alloc = testing.allocator;
    var diag: planner.Diagnostic = .{};
    var plan = try planner.planFromMemory(
        alloc,
        .{ .source_name = "wl.toml", .bytes = WL_SCENARIO },
        &.{.{ .source_name = "res.toml", .bytes = WL_RESOURCES }},
        .{},
        &diag,
    );
    defer plan.deinit();

    try testing.expectEqual(@as(usize, 5), plan.states.len);
    try testing.expectEqual(@as(@TypeOf(plan.states[1].workload.kind), .throughput), plan.states[1].workload.kind);
    try testing.expectEqual(@as(u32, 65536), plan.states[1].workload.payload_bytes);
    try testing.expectEqual(@as(@TypeOf(plan.states[2].workload.kind), .rtt_echo), plan.states[2].workload.kind);
    try testing.expectEqualStrings("Pong", plan.states[2].workload.reply_topic);
    try testing.expectEqual(@as(@TypeOf(plan.states[3].workload.kind), .transient_local_prepopulate), plan.states[3].workload.kind);
    try testing.expectEqual(@as(@TypeOf(plan.states[4].workload.kind), .transient_local_catchup), plan.states[4].workload.kind);

    // NodePlan v3 encode/decode roundtrip.
    var np = try node_plan.NodePlan.fromExecutionPlan(alloc, &plan, "node_a", 77, false);
    defer np.deinit();
    try testing.expect(np.processes[0].use_workload_type);
    const np_bytes = try np.encode(alloc);
    defer alloc.free(np_bytes);
    var np_dec = try node_plan.NodePlan.decode(alloc, np_bytes);
    defer np_dec.deinit();
    try testing.expect(np_dec.processes[0].use_workload_type);
    try testing.expectEqual(node_plan.WorkloadKind.throughput, np_dec.states[1].workload.kind);
    try testing.expectEqual(node_plan.SequenceTrackingMode.window64, np_dec.states[1].workload.sequence_tracking);
    try testing.expectEqual(node_plan.SequenceTrackingMode.exact, np_dec.states[2].workload.sequence_tracking);
    try testing.expectEqual(@as(u32, 65536), np_dec.states[1].workload.payload_bytes);
    try testing.expectEqualStrings("Pong", np_dec.states[2].workload.reply_topic);
    try testing.expectError(error.InvalidWorkloadKind, node_plan.WorkloadKind.fromByte(99));
    try testing.expectError(error.InvalidSequenceTrackingMode, node_plan.SequenceTrackingMode.fromByte(99));

    // Build a synthetic NodeArtifact v4 containing throughput, RTT histogram, and catchup workloads.
    var h = try common.stats.Histogram.init(alloc);
    defer h.deinit();
    for ([_]u64{ 100_000, 120_000, 150_000, 200_000 }) |v| h.recordUnsigned(v);
    var bins_list: std.ArrayList(common.stats.Histogram.SparseBin) = .empty;
    defer bins_list.deinit(alloc);
    for (h.bins, 0..) |c, i| {
        if (c > 0) try bins_list.append(alloc, .{ .bin = @intCast(i), .count = c });
    }

    const wls = [_]node_plan.WorkloadArtifact{
        .{
            .state_id = 2,
            .occurrence_epoch = 2,
            .workload_kind = .throughput,
            .payload_bytes = 65536,
            .duration_ns = 1_000_000_000,
            .samples_sent = 100,
            .samples_received = 100,
            .bytes_sent = 6_553_600,
            .bytes_received = 6_553_600,
            .samples_lost = 0,
            .samples_out_of_order = 0,
            .samples_duplicate = 0,
            .payload_corrupt = 0,
        },
        .{
            .state_id = 3,
            .occurrence_epoch = 3,
            .workload_kind = .rtt_echo,
            .payload_bytes = 16384,
            .duration_ns = 1_000_000_000,
            .samples_sent = 4,
            .samples_received = 4,
            .bytes_sent = 65536,
            .bytes_received = 65536,
            .samples_lost = 0,
            .samples_out_of_order = 0,
            .samples_duplicate = 0,
            .payload_corrupt = 0,
            .rtt_valid_count = h.valid_count,
            .rtt_min_ns = h.moments.min_ns,
            .rtt_max_ns = h.moments.max_ns,
            .rtt_mean_ns = h.moments.mean,
            .rtt_m2 = h.moments.m2,
            .rtt_bins = bins_list.items,
        },
        .{
            .state_id = 5,
            .occurrence_epoch = 5,
            .workload_kind = .transient_local_catchup,
            .payload_bytes = 8192,
            .duration_ns = 50_000_000,
            .samples_sent = 0,
            .samples_received = 10,
            .bytes_sent = 0,
            .bytes_received = 81920,
            .samples_lost = 0,
            .samples_out_of_order = 0,
            .samples_duplicate = 0,
            .payload_corrupt = 0,
            .catchup_first_ns = 5_000_000,
            .catchup_complete_ns = 25_000_000,
        },
    };

    const na = node_plan.NodeArtifact{
        .arena = std.heap.ArenaAllocator.init(alloc),
        .node_label = "node_a",
        .node_incarnation = @splat(0xaa),
        .os_arch = "linux-x86_64",
        .worker_version = "zzdds-v0.4.3",
        .worker_binary_sha256 = @splat(0xbb),
        .run_id = @splat(0x11),
        .plan_hash = plan.plan_hash,
        .candidate_domain_id = 77,
        .states_executed = 5,
        .workers = &.{.{
            .process_id = 1,
            .role_index = 0,
            .candidate_version = "zzdds-v0.4.3",
            .clock_source = "CLOCK_MONOTONIC",
            .clock_resolution_ns = 1,
            .wall_start_unix_ns = 0,
            .dropped_events = 0,
            .underflow_anomalies = 0,
            .probe_sent = 0,
            .probe_received = 0,
            .entities = &.{},
            .events = &.{},
            .workloads = &wls,
        }},
    };
    const na_bytes = try na.encode(alloc);
    defer alloc.free(na_bytes);
    var na_dec = try node_plan.NodeArtifact.decode(alloc, na_bytes);
    defer na_dec.deinit();
    try testing.expectEqual(@as(usize, 3), na_dec.workers[0].workloads.len);
    try testing.expectEqual(@as(?u64, 5_000_000), na_dec.workers[0].workloads[2].catchup_first_ns);
    try testing.expectEqual(@as(?u64, 25_000_000), na_dec.workers[0].workloads[2].catchup_complete_ns);

    // Build RunReport v3, roundtrip CDR1, render text/JSON, and compare.
    var recon = try reconcile.reconcileRun(alloc, &plan, &.{na_dec}, false);
    defer recon.deinit();
    const rep = try run_report.buildRunReport(alloc, &plan, &.{na_dec}, &recon, .{
        .run_id = @splat(0x11),
        .candidate_domain_id = 77,
        .repetitions = 1,
        .probe_enabled = false,
        .dry_run = false,
    });
    defer alloc.destroy(rep);

    try testing.expectEqual(@as(usize, 4), rep.workloads.len);
    const cdr = try run_report.encodeCdr1(alloc, rep);
    defer alloc.free(cdr);
    const rep_dec = try run_report.decodeCdr1(alloc, cdr);
    defer alloc.destroy(rep_dec);
    try testing.expectEqual(@as(usize, 4), rep_dec.workloads.len);

    const txt = try run_report.formatText(alloc, rep_dec, true);
    defer alloc.free(txt);
    try testing.expect(std.mem.indexOf(u8, txt, "Data-Plane Workloads:") != null);
    try testing.expect(std.mem.indexOf(u8, txt, "rtt_ns (rtt_frag)") != null);
    try testing.expect(std.mem.indexOf(u8, txt, "catchup_first_ns (catchup)") != null);
    try testing.expect(std.mem.indexOf(u8, txt, "catchup_complete_ns (catchup)") != null);

    const js = try run_report.formatJson(alloc, rep_dec, true);
    defer alloc.free(js);
    try testing.expect(std.mem.indexOf(u8, js, "\"workloads\": [") != null);
    try testing.expect(std.mem.indexOf(u8, js, "\"mebibytes_per_sec\":") != null);

    var cmp = try compare.compareReports(alloc, rep, true, rep_dec, true);
    defer cmp.deinit();
    try testing.expect(cmp.compatible);
    try testing.expectEqual(@as(usize, 4), cmp.workload_deltas.len);
    const cmp_txt = try cmp.formatText(alloc);
    defer alloc.free(cmp_txt);
    try testing.expect(std.mem.indexOf(u8, cmp_txt, "Workload Deltas:") != null);
    const cmp_js = try cmp.formatJson(alloc);
    defer alloc.free(cmp_js);
    try testing.expect(std.mem.indexOf(u8, cmp_js, "\"workloads\": [") != null);
}

test "M6: planner rejects invalid workloads and RunReportV2 upgrades cleanly to v3" {
    const alloc = testing.allocator;
    const head =
        \\schema_version = 1
        \\name = "bad-wl"
        \\resource_files = ["res.toml"]
        \\state_order = ["s1"]
        \\[run]
        \\timeout = "30s"
        \\repetitions = 1
        \\seed = 1
        \\[domain_bindings."D::B"]
        \\allocation = "reserved_per_run"
        \\[roles.writers]
        \\application_ref = "D::W"
        \\count = 1
        \\node = "node_a"
        \\processes = "one_per_instance"
        \\initial_entities = "absent"
        \\[measurement]
        \\clock = "local_monotonic"
        \\distributions = ["match_observation"]
        \\retain_event_timestamps = true
        \\event_buffer_bytes_per_worker = 65536
        \\[states.s1]
        \\members = ["writers"]
        \\entry = [{ operation = "create_and_enable", roles = ["writers"] }]
        \\completion = "expected_graph_ready"
        \\timeout = "10s"
    ;
    const long_topic: [129]u8 = @splat('t');
    const bad_cases = [_][]const u8{
        "\n[states.s1.workload]\nkind = \"throughput\"\npayload_bytes = 5000000\nsample_count = 10\n",
        "\n[states.s1.workload]\nkind = \"throughput\"\n",
        "\n[states.s1.workload]\nkind = \"rtt_echo\"\nreply_topic = \"" ++ long_topic ++ "\"\nsample_count = 5\n",
        "\n[states.s1.workload]\nkind = \"transient_local_prepopulate\"\n",
    };
    for (bad_cases) |extra| {
        const doc = try std.mem.concat(alloc, u8, &.{ head, extra });
        defer alloc.free(doc);
        var diag: planner.Diagnostic = .{};
        try testing.expectError(
            error.InvalidWorkload,
            planner.planFromMemory(
                alloc,
                .{ .source_name = "bad.toml", .bytes = doc },
                &.{.{ .source_name = "res.toml", .bytes = WL_RESOURCES }},
                .{},
                &diag,
            ),
        );
    }

    // Legacy v2 RunReportV2 upgrades cleanly to v3.
    var v2 = run_report.types.RunReportV2{
        .schema_version = run_report.SCHEMA_VERSION_V2,
        .histogram_scheme_version = 1,
        .histogram_subdivisions = 256,
        .candidate_domain_id = 77,
        .repetitions = 1,
        .execution_ok = true,
        .topology_ok = true,
        .measurement_valid = true,
        .overall_pass = true,
    };
    @memcpy(v2.discovery_mode.buf[0..10], "broker-tcp");
    v2.discovery_mode.len = 10;
    const v2_bytes = try run_report.encodeCdr1V2(alloc, &v2);
    defer alloc.free(v2_bytes);
    const up = try run_report.decodeCdr1(alloc, v2_bytes);
    defer alloc.destroy(up);
    try testing.expectEqual(run_report.SCHEMA_VERSION, up.schema_version);
    try testing.expectEqualStrings("broker-tcp", up.discovery_mode.slice());
    try testing.expectEqual(@as(usize, 0), up.workloads.len);
}

test "M6: sub-millisecond workload duration rejected, trailing loss & zero-delivery rate & rtt truncation handled" {
    const alloc = testing.allocator;

    // Sub-millisecond duration on a workload state must be rejected.
    const sub_ms_scen =
        \\schema_version = 1
        \\name = "sub-ms-wl"
        \\resource_files = ["res.toml"]
        \\state_order = ["s1"]
        \\[run]
        \\timeout = "30s"
        \\repetitions = 1
        \\seed = 1
        \\[domain_bindings."D::B"]
        \\allocation = "reserved_per_run"
        \\[roles.writers]
        \\application_ref = "D::W"
        \\count = 1
        \\node = "node_a"
        \\processes = "one_per_instance"
        \\initial_entities = "absent"
        \\[measurement]
        \\clock = "local_monotonic"
        \\distributions = ["match_observation"]
        \\retain_event_timestamps = true
        \\event_buffer_bytes_per_worker = 65536
        \\[states.s1]
        \\members = ["writers"]
        \\entry = [{ operation = "create_and_enable", roles = ["writers"] }]
        \\completion = "duration"
        \\duration = "500us"
        \\timeout = "10s"
        \\[states.s1.workload]
        \\kind = "throughput"
        \\payload_bytes = 64
    ;
    var diag: planner.Diagnostic = .{};
    try testing.expectError(
        error.InvalidWorkload,
        planner.planFromMemory(
            alloc,
            .{ .source_name = "sub_ms.toml", .bytes = sub_ms_scen },
            &.{.{ .source_name = "res.toml", .bytes = WL_RESOURCES }},
            .{},
            &diag,
        ),
    );

    // Trailing drops (sent=100, recv=90, in-stream lost=0) -> samples_lost=10;
    // zero delivery (sent=50, recv=0) -> rate=0.0;
    // rtt_bins_truncated=true -> measurement_valid=false, overall_pass=false.
    var plan = try planner.planFromMemory(
        alloc,
        .{ .source_name = "wl.toml", .bytes = WL_SCENARIO },
        &.{.{ .source_name = "res.toml", .bytes = WL_RESOURCES }},
        .{},
        &diag,
    );
    defer plan.deinit();

    const w_wls = [_]node_plan.WorkloadArtifact{
        .{
            .state_id = 2,
            .occurrence_epoch = 2,
            .workload_kind = .throughput,
            .payload_bytes = 65536,
            .duration_ns = 1_000_000_000,
            .samples_sent = 100,
            .samples_received = 0,
            .bytes_sent = 6_553_600,
            .bytes_received = 0,
            .samples_lost = 0,
            .samples_out_of_order = 0,
            .samples_duplicate = 0,
            .payload_corrupt = 0,
        },
        .{
            .state_id = 3,
            .occurrence_epoch = 3,
            .workload_kind = .rtt_echo,
            .payload_bytes = 16384,
            .duration_ns = 1_000_000_000,
            .samples_sent = 50,
            .samples_received = 0,
            .bytes_sent = 819200,
            .bytes_received = 0,
            .samples_lost = 50,
            .samples_out_of_order = 0,
            .samples_duplicate = 0,
            .payload_corrupt = 0,
            .rtt_valid_count = 600,
            .rtt_bins_truncated = true,
        },
    };
    const r_wls = [_]node_plan.WorkloadArtifact{
        .{
            .state_id = 2,
            .occurrence_epoch = 2,
            .workload_kind = .throughput,
            .payload_bytes = 65536,
            .duration_ns = 1_000_000_000,
            .samples_sent = 0,
            .samples_received = 90,
            .bytes_sent = 0,
            .bytes_received = 5_898_240,
            .samples_lost = 0,
            .samples_out_of_order = 0,
            .samples_duplicate = 0,
            .payload_corrupt = 0,
        },
    };
    const na = node_plan.NodeArtifact{
        .arena = std.heap.ArenaAllocator.init(alloc),
        .node_label = "node_a",
        .node_incarnation = @splat(0xaa),
        .os_arch = "linux-x86_64",
        .worker_version = "zzdds-v0.4.3",
        .worker_binary_sha256 = @splat(0xbb),
        .run_id = @splat(0x11),
        .plan_hash = plan.plan_hash,
        .candidate_domain_id = 77,
        .states_executed = 5,
        .workers = &.{
            .{
                .process_id = 1,
                .role_index = 1, // writers (sorted after readers)
                .candidate_version = "zzdds-v0.4.3",
                .clock_source = "CLOCK_MONOTONIC",
                .clock_resolution_ns = 1,
                .wall_start_unix_ns = 0,
                .dropped_events = 0,
                .underflow_anomalies = 0,
                .probe_sent = 0,
                .probe_received = 0,
                .entities = &.{},
                .events = &.{},
                .workloads = &w_wls,
            },
            .{
                .process_id = 2,
                .role_index = 0, // readers
                .candidate_version = "zzdds-v0.4.3",
                .clock_source = "CLOCK_MONOTONIC",
                .clock_resolution_ns = 1,
                .wall_start_unix_ns = 0,
                .dropped_events = 0,
                .underflow_anomalies = 0,
                .probe_sent = 0,
                .probe_received = 0,
                .entities = &.{},
                .events = &.{},
                .workloads = &r_wls,
            },
        },
    };
    var recon = try reconcile.reconcileRun(alloc, &plan, &.{na}, false);
    defer recon.deinit();
    const rep = try run_report.buildRunReport(alloc, &plan, &.{na}, &recon, .{
        .run_id = @splat(0x11),
        .candidate_domain_id = 77,
        .repetitions = 1,
        .probe_enabled = false,
        .dry_run = false,
    });
    defer alloc.destroy(rep);

    // State 2 (throughput): trailing 10 dropped samples must be counted.
    try testing.expectEqual(@as(u64, 10), rep.workloads.slice()[0].samples_lost);
    // State 3 (rtt_echo): zero received must produce 0.0 rate (not send rate) and invalid measurement due to truncation.
    try testing.expectEqual(@as(f64, 0.0), rep.workloads.slice()[1].samples_per_sec);
    try testing.expect(!rep.measurement_valid);
    try testing.expect(!rep.overall_pass);
}
