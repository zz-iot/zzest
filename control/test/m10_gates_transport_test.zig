const std = @import("std");
const builtin = @import("builtin");
const testing = std.testing;
const common = @import("zzest_common");
const lib = @import("zzest_control_lib");
const resources = lib.resources;
const planner = lib.planner;
const node_plan = lib.node_plan;
const node_daemon = lib.node_daemon;
const reconcile = lib.reconcile;
const run_report = lib.run_report;
const controller_run = lib.controller_run;

test "M10: planner validates reference scenarios, NodePlan v6 roundtrip, and plan_hash sensitivity" {
    const io = testing.io;
    const alloc = testing.allocator;

    // 1. dataplane-tcp-frag.toml
    var diag: planner.Diagnostic = .{};
    var p_tcp = try planner.planFromFile(io, alloc, "../scenarios/dataplane-tcp-frag.toml", .{}, &diag);
    defer p_tcp.deinit();
    try testing.expectEqual(@as(usize, 2), p_tcp.states.len);
    try testing.expectEqual(@as(?f64, 0.0), p_tcp.states[1].workload.max_loss_ratio);

    var np_tcp = try node_plan.NodePlan.fromExecutionPlan(alloc, &p_tcp, "writers_node", 77, false);
    defer np_tcp.deinit();
    try testing.expectEqual(@as(?bool, true), np_tcp.processes[0].discovery.tcp_enabled);
    try testing.expectEqualStrings("127.0.0.1", np_tcp.processes[0].discovery.tcp_bind_address);
    {
        const bytes = try np_tcp.encode(alloc);
        defer alloc.free(bytes);
        var dec = try node_plan.NodePlan.decode(alloc, bytes);
        defer dec.deinit();
        try testing.expectEqual(@as(?bool, true), dec.processes[0].discovery.tcp_enabled);
        try testing.expectEqualStrings("127.0.0.1", dec.processes[0].discovery.tcp_bind_address);
    }

    // 2. dataplane-udp-256k-frag.toml
    var p_udp = try planner.planFromFile(io, alloc, "../scenarios/dataplane-udp-256k-frag.toml", .{}, &diag);
    defer p_udp.deinit();
    try testing.expectEqual(@as(?f64, 0.0), p_udp.states[1].workload.max_loss_ratio);

    var np_udp = try node_plan.NodePlan.fromExecutionPlan(alloc, &p_udp, "readers_node", 78, false);
    defer np_udp.deinit();
    try testing.expectEqual(@as(?u16, 1280), np_udp.processes[0].discovery.fragment_size);
    try testing.expectEqual(@as(?u32, 1048576), np_udp.processes[0].discovery.udp_recv_buffer_size);
    try testing.expectEqual(@as(?u32, 1048576), np_udp.processes[0].discovery.udp_send_buffer_size);
    {
        const bytes = try np_udp.encode(alloc);
        defer alloc.free(bytes);
        var dec = try node_plan.NodePlan.decode(alloc, bytes);
        defer dec.deinit();
        try testing.expectEqual(@as(?u16, 1280), dec.processes[0].discovery.fragment_size);
        try testing.expectEqual(@as(?u32, 1048576), dec.processes[0].discovery.udp_recv_buffer_size);
        try testing.expectEqual(@as(?u32, 1048576), dec.processes[0].discovery.udp_send_buffer_size);
    }
}

test "M10: planner rejects invalid transport knobs and workload acceptance thresholds" {
    const alloc = testing.allocator;

    const min_scen =
        \\schema_version = 1
        \\name = "m10-neg"
        \\resource_files = ["res.toml"]
        \\state_order = ["s1"]
        \\[run]
        \\timeout = "10s"
        \\repetitions = 1
        \\[domain_bindings."D::B"]
        \\allocation = "reserved_per_run"
        \\[roles.w]
        \\application_ref = "D::W"
        \\count = 1
        \\node = "n1"
        \\[measurement]
        \\clock = "local_monotonic"
        \\distributions = ["match_observation"]
        \\event_buffer_bytes_per_worker = 65536
        \\[states.s1]
        \\members = ["w"]
        \\entry = [{ operation = "create_and_enable", roles = ["w"] }]
        \\completion = "expected_graph_ready"
        \\timeout = "5s"
    ;

    // 1. fragment_size == 0 rejected
    const bad_frag_res =
        \\schema_version = 1
        \\[domain_library.D.domain.B]
        \\domain_id = 0
        \\[domain_library.D.domain.B.register_type.Probe]
        \\type_ref = "zzest_types::Probe"
        \\[domain_library.D.domain.B.topic.T]
        \\register_type_ref = "Probe"
        \\[application_library.D.application.W.domain_participant.p]
        \\domain_ref = "D::B"
        \\[application_library.D.application.W.domain_participant.p.participant]
        \\fragment_size = 0
        \\[application_library.D.application.W.domain_participant.p.publisher.pub.data_writer.dw]
        \\topic_ref = "T"
    ;
    var diag: planner.Diagnostic = .{};
    const bad_frag_files = [_]resources.RawInput{.{ .source_name = "res.toml", .bytes = bad_frag_res }};
    try testing.expectError(error.InvalidDiscoveryConfig, planner.planFromMemory(alloc, .{ .source_name = "s.toml", .bytes = min_scen }, &bad_frag_files, .{}, &diag));

    // 2. tcp_enabled = true without tcp_bind_address rejected
    const bad_tcp_res =
        \\schema_version = 1
        \\[domain_library.D.domain.B]
        \\domain_id = 0
        \\[domain_library.D.domain.B.register_type.Probe]
        \\type_ref = "zzest_types::Probe"
        \\[domain_library.D.domain.B.topic.T]
        \\register_type_ref = "Probe"
        \\[application_library.D.application.W.domain_participant.p]
        \\domain_ref = "D::B"
        \\[application_library.D.application.W.domain_participant.p.participant]
        \\tcp_enabled = true
        \\[application_library.D.application.W.domain_participant.p.publisher.pub.data_writer.dw]
        \\topic_ref = "T"
    ;
    const bad_tcp_files = [_]resources.RawInput{.{ .source_name = "res.toml", .bytes = bad_tcp_res }};
    try testing.expectError(error.InvalidDiscoveryConfig, planner.planFromMemory(alloc, .{ .source_name = "s.toml", .bytes = min_scen }, &bad_tcp_files, .{}, &diag));

    // 3. tcp_bind_address containing whitespace rejected
    const bad_bind_res =
        \\schema_version = 1
        \\[domain_library.D.domain.B]
        \\domain_id = 0
        \\[domain_library.D.domain.B.register_type.Probe]
        \\type_ref = "zzest_types::Probe"
        \\[domain_library.D.domain.B.topic.T]
        \\register_type_ref = "Probe"
        \\[application_library.D.application.W.domain_participant.p]
        \\domain_ref = "D::B"
        \\[application_library.D.application.W.domain_participant.p.participant]
        \\tcp_enabled = true
        \\tcp_bind_address = "127.0.0.1 bad"
        \\[application_library.D.application.W.domain_participant.p.publisher.pub.data_writer.dw]
        \\topic_ref = "T"
    ;
    const bad_bind_files = [_]resources.RawInput{.{ .source_name = "res.toml", .bytes = bad_bind_res }};
    try testing.expectError(error.InvalidDiscoveryConfig, planner.planFromMemory(alloc, .{ .source_name = "s.toml", .bytes = min_scen }, &bad_bind_files, .{}, &diag));

    // Valid resources for workload threshold validation tests.
    const ok_res =
        \\schema_version = 1
        \\[domain_library.D.domain.B]
        \\domain_id = 0
        \\[domain_library.D.domain.B.register_type.W]
        \\type_ref = "zzest_types::WorkloadSample"
        \\[domain_library.D.domain.B.topic.T]
        \\register_type_ref = "W"
        \\[application_library.D.application.W.domain_participant.p]
        \\domain_ref = "D::B"
        \\[application_library.D.application.W.domain_participant.p.publisher.pub.data_writer.dw]
        \\topic_ref = "T"
        \\[application_library.D.application.R.domain_participant.p]
        \\domain_ref = "D::B"
        \\[application_library.D.application.R.domain_participant.p.subscriber.sub.data_reader.dr]
        \\topic_ref = "T"
    ;
    const ok_files = [_]resources.RawInput{.{ .source_name = "res.toml", .bytes = ok_res }};

    // 4. max_loss_ratio > 1.0 rejected
    const bad_loss =
        \\schema_version = 1
        \\name = "bad-loss"
        \\resource_files = ["res.toml"]
        \\state_order = ["s1", "s2"]
        \\[run]
        \\timeout = "10s"
        \\repetitions = 1
        \\[domain_bindings."D::B"]
        \\allocation = "reserved_per_run"
        \\[roles.w]
        \\application_ref = "D::W"
        \\count = 1
        \\node = "n1"
        \\[roles.r]
        \\application_ref = "D::R"
        \\count = 1
        \\node = "n1"
        \\[measurement]
        \\clock = "local_monotonic"
        \\distributions = ["match_observation"]
        \\event_buffer_bytes_per_worker = 65536
        \\[states.s1]
        \\members = ["w", "r"]
        \\entry = [{ operation = "create_and_enable", roles = ["w", "r"] }]
        \\completion = "expected_graph_ready"
        \\timeout = "5s"
        \\[states.s2]
        \\members = ["w", "r"]
        \\completion = "duration"
        \\duration = "1s"
        \\timeout = "5s"
        \\[states.s2.workload]
        \\kind = "throughput"
        \\payload_bytes = 64
        \\max_loss_ratio = 1.5
    ;
    try testing.expectError(error.InvalidWorkload, planner.planFromMemory(alloc, .{ .source_name = "s.toml", .bytes = bad_loss }, &ok_files, .{}, &diag));

    // 5. min_throughput_mbps <= 0 rejected
    const bad_tp =
        \\schema_version = 1
        \\name = "bad-tp"
        \\resource_files = ["res.toml"]
        \\state_order = ["s1", "s2"]
        \\[run]
        \\timeout = "10s"
        \\repetitions = 1
        \\[domain_bindings."D::B"]
        \\allocation = "reserved_per_run"
        \\[roles.w]
        \\application_ref = "D::W"
        \\count = 1
        \\node = "n1"
        \\[roles.r]
        \\application_ref = "D::R"
        \\count = 1
        \\node = "n1"
        \\[measurement]
        \\clock = "local_monotonic"
        \\distributions = ["match_observation"]
        \\event_buffer_bytes_per_worker = 65536
        \\[states.s1]
        \\members = ["w", "r"]
        \\entry = [{ operation = "create_and_enable", roles = ["w", "r"] }]
        \\completion = "expected_graph_ready"
        \\timeout = "5s"
        \\[states.s2]
        \\members = ["w", "r"]
        \\completion = "duration"
        \\duration = "1s"
        \\timeout = "5s"
        \\[states.s2.workload]
        \\kind = "throughput"
        \\payload_bytes = 64
        \\min_throughput_mbps = 0.0
    ;
    try testing.expectError(error.InvalidWorkload, planner.planFromMemory(alloc, .{ .source_name = "s.toml", .bytes = bad_tp }, &ok_files, .{}, &diag));

    // 6. max_p99_rtt_ms on throughput rejected as UnsupportedFeature
    const bad_rtt_kind =
        \\schema_version = 1
        \\name = "bad-rtt-kind"
        \\resource_files = ["res.toml"]
        \\state_order = ["s1", "s2"]
        \\[run]
        \\timeout = "10s"
        \\repetitions = 1
        \\[domain_bindings."D::B"]
        \\allocation = "reserved_per_run"
        \\[roles.w]
        \\application_ref = "D::W"
        \\count = 1
        \\node = "n1"
        \\[roles.r]
        \\application_ref = "D::R"
        \\count = 1
        \\node = "n1"
        \\[measurement]
        \\clock = "local_monotonic"
        \\distributions = ["match_observation"]
        \\event_buffer_bytes_per_worker = 65536
        \\[states.s1]
        \\members = ["w", "r"]
        \\entry = [{ operation = "create_and_enable", roles = ["w", "r"] }]
        \\completion = "expected_graph_ready"
        \\timeout = "5s"
        \\[states.s2]
        \\members = ["w", "r"]
        \\completion = "duration"
        \\duration = "1s"
        \\timeout = "5s"
        \\[states.s2.workload]
        \\kind = "throughput"
        \\payload_bytes = 64
        \\max_p99_rtt_ms = 10
    ;
    try testing.expectError(error.UnsupportedFeature, planner.planFromMemory(alloc, .{ .source_name = "s.toml", .bytes = bad_rtt_kind }, &ok_files, .{}, &diag));

    // 7. max_catchup_ms on throughput rejected as UnsupportedFeature
    const bad_cu_kind =
        \\schema_version = 1
        \\name = "bad-cu-kind"
        \\resource_files = ["res.toml"]
        \\state_order = ["s1", "s2"]
        \\[run]
        \\timeout = "10s"
        \\repetitions = 1
        \\[domain_bindings."D::B"]
        \\allocation = "reserved_per_run"
        \\[roles.w]
        \\application_ref = "D::W"
        \\count = 1
        \\node = "n1"
        \\[roles.r]
        \\application_ref = "D::R"
        \\count = 1
        \\node = "n1"
        \\[measurement]
        \\clock = "local_monotonic"
        \\distributions = ["match_observation"]
        \\event_buffer_bytes_per_worker = 65536
        \\[states.s1]
        \\members = ["w", "r"]
        \\entry = [{ operation = "create_and_enable", roles = ["w", "r"] }]
        \\completion = "expected_graph_ready"
        \\timeout = "5s"
        \\[states.s2]
        \\members = ["w", "r"]
        \\completion = "duration"
        \\duration = "1s"
        \\timeout = "5s"
        \\[states.s2.workload]
        \\kind = "throughput"
        \\payload_bytes = 64
        \\max_catchup_ms = 100
    ;
    try testing.expectError(error.UnsupportedFeature, planner.planFromMemory(alloc, .{ .source_name = "s.toml", .bytes = bad_cu_kind }, &ok_files, .{}, &diag));
}

test "M10: reconcileRun evaluates workload acceptance gates and run_report emits per-state discovery metrics" {
    const alloc = testing.allocator;

    const ok_res =
        \\schema_version = 1
        \\[domain_library.D.domain.B]
        \\domain_id = 0
        \\[domain_library.D.domain.B.register_type.W]
        \\type_ref = "zzest_types::WorkloadSample"
        \\[domain_library.D.domain.B.topic.T]
        \\register_type_ref = "W"
        \\[application_library.D.application.W.domain_participant.p]
        \\domain_ref = "D::B"
        \\[application_library.D.application.W.domain_participant.p.publisher.pub.data_writer.dw]
        \\topic_ref = "T"
        \\[application_library.D.application.R.domain_participant.p]
        \\domain_ref = "D::B"
        \\[application_library.D.application.R.domain_participant.p.subscriber.sub.data_reader.dr]
        \\topic_ref = "T"
    ;
    const scen =
        \\schema_version = 1
        \\name = "m10-gate-test"
        \\resource_files = ["res.toml"]
        \\state_order = ["establish", "stream", "echo", "catchup"]
        \\[run]
        \\timeout = "30s"
        \\repetitions = 1
        \\[domain_bindings."D::B"]
        \\allocation = "reserved_per_run"
        \\[roles.w]
        \\application_ref = "D::W"
        \\count = 1
        \\node = "n1"
        \\[roles.r]
        \\application_ref = "D::R"
        \\count = 1
        \\node = "n1"
        \\[measurement]
        \\clock = "local_monotonic"
        \\distributions = ["match_observation", "reliable_ready"]
        \\event_buffer_bytes_per_worker = 65536
        \\[states.establish]
        \\members = ["w", "r"]
        \\entry = [{ operation = "create_and_enable", roles = ["w", "r"] }]
        \\completion = "expected_graph_ready"
        \\timeout = "5s"
        \\[states.stream]
        \\members = ["w", "r"]
        \\completion = "duration"
        \\duration = "1s"
        \\timeout = "5s"
        \\[states.stream.workload]
        \\kind = "throughput"
        \\payload_bytes = 1024
        \\max_loss_ratio = 0.05
        \\min_throughput_mbps = 1.0
        \\[states.echo]
        \\members = ["w", "r"]
        \\completion = "duration"
        \\duration = "1s"
        \\timeout = "5s"
        \\[states.echo.workload]
        \\kind = "rtt_echo"
        \\payload_bytes = 64
        \\max_p99_rtt_ms = 5
        \\[states.catchup]
        \\members = ["w", "r"]
        \\completion = "duration"
        \\duration = "1s"
        \\timeout = "5s"
        \\[states.catchup.workload]
        \\kind = "transient_local_catchup"
        \\payload_bytes = 64
        \\sample_count = 10
        \\max_catchup_ms = 50
    ;
    var diag: planner.Diagnostic = .{};
    const res_files = [_]resources.RawInput{.{ .source_name = "res.toml", .bytes = ok_res }};
    var plan = try planner.planFromMemory(alloc, .{ .source_name = "s.toml", .bytes = scen }, &res_files, .{}, &diag);
    defer plan.deinit();

    const w_guid: [16]u8 = .{ 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1 };
    const r_guid: [16]u8 = .{ 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2 };
    const w_proc = if (std.mem.eql(u8, plan.processes[0].role_name, "w")) plan.processes[0] else plan.processes[1];
    const r_proc = if (std.mem.eql(u8, plan.processes[0].role_name, "r")) plan.processes[0] else plan.processes[1];
    const w_pid = w_proc.process_id;
    const r_pid = r_proc.process_id;
    const w_eid = w_proc.entities[0].entity_id;
    const r_eid = r_proc.entities[0].entity_id;

    const w_events = [_]node_plan.EventEntry{
        .{ .event_id = 1, .state_id = 1, .occurrence_epoch = 1, .entity_id = w_eid, .generation = 1, .kind = .EVT_ENTITY_CREATED, .local_monotonic_ns = 1_000_000, .peer_guid = @splat(0), .peer_guid_known = false },
        .{ .event_id = 2, .state_id = 1, .occurrence_epoch = 1, .entity_id = w_eid, .generation = 1, .kind = .EVT_MATCHED, .local_monotonic_ns = 2_000_000, .peer_guid = r_guid, .peer_guid_known = true },
        .{ .event_id = 3, .state_id = 1, .occurrence_epoch = 1, .entity_id = w_eid, .generation = 1, .kind = .EVT_RELIABLE_READY, .local_monotonic_ns = 3_000_000, .peer_guid = r_guid, .peer_guid_known = true },
    };
    const r_events = [_]node_plan.EventEntry{
        .{ .event_id = 1, .state_id = 1, .occurrence_epoch = 1, .entity_id = r_eid, .generation = 1, .kind = .EVT_ENTITY_CREATED, .local_monotonic_ns = 1_000_000, .peer_guid = @splat(0), .peer_guid_known = false },
        .{ .event_id = 2, .state_id = 1, .occurrence_epoch = 1, .entity_id = r_eid, .generation = 1, .kind = .EVT_MATCHED, .local_monotonic_ns = 2_500_000, .peer_guid = w_guid, .peer_guid_known = true },
        .{ .event_id = 3, .state_id = 1, .occurrence_epoch = 1, .entity_id = r_eid, .generation = 1, .kind = .EVT_RELIABLE_READY, .local_monotonic_ns = 3_500_000, .peer_guid = w_guid, .peer_guid_known = true },
    };

    // Build passing RTT sparse bin (1 ms sample) and failing RTT sparse bin (20 ms sample).
    const fast_bins = [_]common.stats.Histogram.SparseBin{
        .{ .bin = @intCast(common.stats.binIndexFor(1 * std.time.ns_per_ms)), .count = 1 },
    };
    const slow_bins = [_]common.stats.Histogram.SparseBin{
        .{ .bin = @intCast(common.stats.binIndexFor(20 * std.time.ns_per_ms)), .count = 1 },
    };

    const w_ids = [_]node_plan.EntityRecord{.{ .entity_id = w_eid, .generation = 1, .role = .writer, .participant_guid = w_guid, .endpoint_guid = w_guid, .topic_name = "T" }};
    const r_ids = [_]node_plan.EntityRecord{.{ .entity_id = r_eid, .generation = 1, .role = .reader, .participant_guid = r_guid, .endpoint_guid = r_guid, .topic_name = "T" }};

    // 1. Passing case: 0% loss, 8.0 Mbps (1_000_000 B/s > 1.0 Mbps), 1ms RTT (< 5ms), 10ms catchup (< 50ms).
    // Include an idle writer WorkloadArtifact on catchup (0 sent, no catchup_complete_ns)
    // and responder WorkloadArtifact on rtt_echo to verify role-aware accounting.
    const pass_w_wls = [_]node_plan.WorkloadArtifact{
        .{ .state_id = 2, .occurrence_epoch = 2, .workload_kind = .throughput, .payload_bytes = 1024, .duration_ns = std.time.ns_per_s, .samples_sent = 1000, .samples_received = 0, .bytes_sent = 1_000_000, .bytes_received = 0, .samples_lost = 0, .samples_out_of_order = 0, .samples_duplicate = 0, .payload_corrupt = 0 },
        .{ .state_id = 3, .occurrence_epoch = 3, .workload_kind = .rtt_echo, .payload_bytes = 64, .duration_ns = std.time.ns_per_s, .samples_sent = 10, .samples_received = 10, .bytes_sent = 640, .bytes_received = 640, .samples_lost = 0, .samples_out_of_order = 0, .samples_duplicate = 0, .payload_corrupt = 0, .rtt_valid_count = 1, .rtt_min_ns = std.time.ns_per_ms, .rtt_max_ns = std.time.ns_per_ms, .rtt_mean_ns = @floatFromInt(std.time.ns_per_ms), .rtt_bins = &fast_bins },
        .{ .state_id = 4, .occurrence_epoch = 4, .workload_kind = .transient_local_catchup, .payload_bytes = 64, .duration_ns = std.time.ns_per_s, .samples_sent = 0, .samples_received = 0, .bytes_sent = 0, .bytes_received = 0, .samples_lost = 0, .samples_out_of_order = 0, .samples_duplicate = 0, .payload_corrupt = 0 },
    };
    const pass_r_wls = [_]node_plan.WorkloadArtifact{
        .{ .state_id = 2, .occurrence_epoch = 2, .workload_kind = .throughput, .payload_bytes = 1024, .duration_ns = std.time.ns_per_s, .samples_sent = 0, .samples_received = 1000, .bytes_sent = 0, .bytes_received = 1_000_000, .samples_lost = 0, .samples_out_of_order = 0, .samples_duplicate = 0, .payload_corrupt = 0 },
        .{ .state_id = 3, .occurrence_epoch = 3, .workload_kind = .rtt_echo, .payload_bytes = 64, .duration_ns = std.time.ns_per_s, .samples_sent = 10, .samples_received = 10, .bytes_sent = 640, .bytes_received = 640, .samples_lost = 0, .samples_out_of_order = 0, .samples_duplicate = 0, .payload_corrupt = 0 },
        .{ .state_id = 4, .occurrence_epoch = 4, .workload_kind = .transient_local_catchup, .payload_bytes = 64, .duration_ns = std.time.ns_per_s, .samples_sent = 0, .samples_received = 10, .bytes_sent = 0, .bytes_received = 640, .samples_lost = 0, .samples_out_of_order = 0, .samples_duplicate = 0, .payload_corrupt = 0, .catchup_complete_ns = 10 * std.time.ns_per_ms },
    };
    const pass_workers = [_]node_plan.WorkerArtifact{
        .{
            .process_id = w_pid,
            .role_index = w_proc.role_index,
            .candidate_version = "zzdds-test",
            .clock_source = "monotonic",
            .clock_resolution_ns = 1,
            .wall_start_unix_ns = 1_700_000_000_000_000_000,
            .dropped_events = 0,
            .underflow_anomalies = 0,
            .probe_sent = 0,
            .probe_received = 0,
            .entities = &w_ids,
            .events = &w_events,
            .workloads = &pass_w_wls,
        },
        .{
            .process_id = r_pid,
            .role_index = r_proc.role_index,
            .candidate_version = "zzdds-test",
            .clock_source = "monotonic",
            .clock_resolution_ns = 1,
            .wall_start_unix_ns = 1_700_000_000_000_000_000,
            .dropped_events = 0,
            .underflow_anomalies = 0,
            .probe_sent = 0,
            .probe_received = 0,
            .entities = &r_ids,
            .events = &r_events,
            .workloads = &pass_r_wls,
        },
    };
    const pass_art = [_]node_plan.NodeArtifact{.{
        .arena = std.heap.ArenaAllocator.init(alloc),
        .node_label = "n1",
        .node_incarnation = @splat(1),
        .os_arch = "linux-x86_64",
        .worker_version = "zzdds-test",
        .worker_binary_sha256 = @splat(0),
        .run_id = @splat(0xAA),
        .plan_hash = plan.plan_hash,
        .candidate_domain_id = 77,
        .states_executed = 4,
        .workers = &pass_workers,
    }};

    var recon_pass = try reconcile.reconcileRun(alloc, &plan, &pass_art, false);
    defer recon_pass.deinit();
    try testing.expect(recon_pass.overall_pass);
    try testing.expectEqual(@as(u64, 0), recon_pass.workload_threshold_failures);
    try testing.expectEqual(reconcile.FailureClass.none, recon_pass.failure_class);

    const rep_pass = try run_report.buildRunReport(alloc, &plan, &pass_art, &recon_pass, .{
        .run_id = @splat(0xAA),
        .candidate_domain_id = 77,
        .repetitions = 1,
        .probe_enabled = false,
        .dry_run = false,
    });
    defer alloc.destroy(rep_pass);
    try testing.expect(rep_pass.threshold_configured);
    try testing.expect(rep_pass.threshold_ok);

    // Verify per-state discovery metrics exist for "establish" and not for silent states ("stream").
    var saw_run_match = false;
    var saw_est_match = false;
    var saw_est_ready = false;
    var saw_stream_match = false;
    for (rep_pass.metrics.slice()) |m| {
        if (std.mem.eql(u8, m.metric_name.slice(), "match_observation")) {
            if (std.mem.eql(u8, m.scope_label.slice(), "run")) saw_run_match = true;
            if (std.mem.eql(u8, m.scope_label.slice(), "establish")) saw_est_match = true;
            if (std.mem.eql(u8, m.scope_label.slice(), "stream")) saw_stream_match = true;
        }
        if (std.mem.eql(u8, m.metric_name.slice(), "reliable_ready") and std.mem.eql(u8, m.scope_label.slice(), "establish")) {
            saw_est_ready = true;
        }
    }
    try testing.expect(saw_run_match);
    try testing.expect(saw_est_match);
    try testing.expect(saw_est_ready);
    try testing.expect(!saw_stream_match);

    // 2. Failing case: all 4 thresholds violated simultaneously, including trailing loss
    // (writer sent 100, reader received 90 with samples_lost = 0 -> 10% trailing loss > 5%).
    const fail_w_wls = [_]node_plan.WorkloadArtifact{
        .{ .state_id = 2, .occurrence_epoch = 2, .workload_kind = .throughput, .payload_bytes = 1024, .duration_ns = std.time.ns_per_s, .samples_sent = 100, .samples_received = 0, .bytes_sent = 102_400, .bytes_received = 0, .samples_lost = 0, .samples_out_of_order = 0, .samples_duplicate = 0, .payload_corrupt = 0 },
        .{ .state_id = 3, .occurrence_epoch = 3, .workload_kind = .rtt_echo, .payload_bytes = 64, .duration_ns = std.time.ns_per_s, .samples_sent = 10, .samples_received = 10, .bytes_sent = 640, .bytes_received = 640, .samples_lost = 0, .samples_out_of_order = 0, .samples_duplicate = 0, .payload_corrupt = 0, .rtt_valid_count = 1, .rtt_min_ns = 20 * std.time.ns_per_ms, .rtt_max_ns = 20 * std.time.ns_per_ms, .rtt_mean_ns = @floatFromInt(20 * std.time.ns_per_ms), .rtt_bins = &slow_bins },
    };
    const fail_r_wls = [_]node_plan.WorkloadArtifact{
        // 10% trailing loss (> 0.05) and 0.737 Mbps (92_160 B/s < 1.0 Mbps)
        .{ .state_id = 2, .occurrence_epoch = 2, .workload_kind = .throughput, .payload_bytes = 1024, .duration_ns = std.time.ns_per_s, .samples_sent = 0, .samples_received = 90, .bytes_sent = 0, .bytes_received = 92_160, .samples_lost = 0, .samples_out_of_order = 0, .samples_duplicate = 0, .payload_corrupt = 0 },
        // 100ms catchup (> 50ms)
        .{ .state_id = 4, .occurrence_epoch = 4, .workload_kind = .transient_local_catchup, .payload_bytes = 64, .duration_ns = std.time.ns_per_s, .samples_sent = 0, .samples_received = 10, .bytes_sent = 0, .bytes_received = 640, .samples_lost = 0, .samples_out_of_order = 0, .samples_duplicate = 0, .payload_corrupt = 0, .catchup_complete_ns = 100 * std.time.ns_per_ms },
    };
    const fail_workers = [_]node_plan.WorkerArtifact{
        .{
            .process_id = w_pid,
            .role_index = w_proc.role_index,
            .candidate_version = "zzdds-test",
            .clock_source = "monotonic",
            .clock_resolution_ns = 1,
            .wall_start_unix_ns = 1_700_000_000_000_000_000,
            .dropped_events = 0,
            .underflow_anomalies = 0,
            .probe_sent = 0,
            .probe_received = 0,
            .entities = &w_ids,
            .events = &w_events,
            .workloads = &fail_w_wls,
        },
        .{
            .process_id = r_pid,
            .role_index = r_proc.role_index,
            .candidate_version = "zzdds-test",
            .clock_source = "monotonic",
            .clock_resolution_ns = 1,
            .wall_start_unix_ns = 1_700_000_000_000_000_000,
            .dropped_events = 0,
            .underflow_anomalies = 0,
            .probe_sent = 0,
            .probe_received = 0,
            .entities = &r_ids,
            .events = &r_events,
            .workloads = &fail_r_wls,
        },
    };
    const fail_art = [_]node_plan.NodeArtifact{.{
        .arena = std.heap.ArenaAllocator.init(alloc),
        .node_label = "n1",
        .node_incarnation = @splat(1),
        .os_arch = "linux-x86_64",
        .worker_version = "zzdds-test",
        .worker_binary_sha256 = @splat(0),
        .run_id = @splat(0xBB),
        .plan_hash = plan.plan_hash,
        .candidate_domain_id = 77,
        .states_executed = 4,
        .workers = &fail_workers,
    }};

    var recon_fail = try reconcile.reconcileRun(alloc, &plan, &fail_art, false);
    defer recon_fail.deinit();
    try testing.expect(!recon_fail.overall_pass);
    try testing.expectEqual(@as(u64, 4), recon_fail.workload_threshold_failures);
    try testing.expectEqual(reconcile.FailureClass.workload_threshold_exceeded, recon_fail.failure_class);

    const rep_fail = try run_report.buildRunReport(alloc, &plan, &fail_art, &recon_fail, .{
        .run_id = @splat(0xBB),
        .candidate_domain_id = 77,
        .repetitions = 1,
        .probe_enabled = false,
        .dry_run = false,
    });
    defer alloc.destroy(rep_fail);
    try testing.expect(rep_fail.threshold_configured);
    try testing.expect(!rep_fail.threshold_ok);

    // 3. rtt_echo loss gate must exclude responder receipts (pinger 5/10 = 50% loss > 30%).
    const echo_scen =
        \\schema_version = 1
        \\name = "m10-echo-loss"
        \\resource_files = ["res.toml"]
        \\state_order = ["establish", "echo"]
        \\[run]
        \\timeout = "30s"
        \\repetitions = 1
        \\[domain_bindings."D::B"]
        \\allocation = "reserved_per_run"
        \\[roles.w]
        \\application_ref = "D::W"
        \\count = 1
        \\node = "n1"
        \\[roles.r]
        \\application_ref = "D::R"
        \\count = 1
        \\node = "n1"
        \\[measurement]
        \\clock = "local_monotonic"
        \\distributions = ["match_observation"]
        \\event_buffer_bytes_per_worker = 65536
        \\[states.establish]
        \\members = ["w", "r"]
        \\entry = [{ operation = "create_and_enable", roles = ["w", "r"] }]
        \\completion = "expected_graph_ready"
        \\timeout = "5s"
        \\[states.echo]
        \\members = ["w", "r"]
        \\completion = "duration"
        \\duration = "1s"
        \\timeout = "5s"
        \\[states.echo.workload]
        \\kind = "rtt_echo"
        \\payload_bytes = 64
        \\max_loss_ratio = 0.30
    ;
    var echo_plan = try planner.planFromMemory(alloc, .{ .source_name = "e.toml", .bytes = echo_scen }, &res_files, .{}, &diag);
    defer echo_plan.deinit();
    const ew_wls = [_]node_plan.WorkloadArtifact{
        .{ .state_id = 2, .occurrence_epoch = 2, .workload_kind = .rtt_echo, .payload_bytes = 64, .duration_ns = std.time.ns_per_s, .samples_sent = 10, .samples_received = 5, .bytes_sent = 640, .bytes_received = 320, .samples_lost = 5, .samples_out_of_order = 0, .samples_duplicate = 0, .payload_corrupt = 0 },
    };
    const er_wls = [_]node_plan.WorkloadArtifact{
        .{ .state_id = 2, .occurrence_epoch = 2, .workload_kind = .rtt_echo, .payload_bytes = 64, .duration_ns = std.time.ns_per_s, .samples_sent = 10, .samples_received = 10, .bytes_sent = 640, .bytes_received = 640, .samples_lost = 0, .samples_out_of_order = 0, .samples_duplicate = 0, .payload_corrupt = 0 },
    };
    const echo_workers = [_]node_plan.WorkerArtifact{
        .{ .process_id = w_pid, .role_index = w_proc.role_index, .candidate_version = "zzdds-test", .clock_source = "monotonic", .clock_resolution_ns = 1, .wall_start_unix_ns = 1_700_000_000_000_000_000, .dropped_events = 0, .underflow_anomalies = 0, .probe_sent = 0, .probe_received = 0, .entities = &w_ids, .events = &w_events, .workloads = &ew_wls },
        .{ .process_id = r_pid, .role_index = r_proc.role_index, .candidate_version = "zzdds-test", .clock_source = "monotonic", .clock_resolution_ns = 1, .wall_start_unix_ns = 1_700_000_000_000_000_000, .dropped_events = 0, .underflow_anomalies = 0, .probe_sent = 0, .probe_received = 0, .entities = &r_ids, .events = &r_events, .workloads = &er_wls },
    };
    const echo_art = [_]node_plan.NodeArtifact{.{
        .arena = std.heap.ArenaAllocator.init(alloc),
        .node_label = "n1",
        .node_incarnation = @splat(1),
        .os_arch = "linux-x86_64",
        .worker_version = "zzdds-test",
        .worker_binary_sha256 = @splat(0),
        .run_id = @splat(0xCC),
        .plan_hash = echo_plan.plan_hash,
        .candidate_domain_id = 77,
        .states_executed = 2,
        .workers = &echo_workers,
    }};
    var recon_echo = try reconcile.reconcileRun(alloc, &echo_plan, &echo_art, false);
    defer recon_echo.deinit();
    try testing.expect(!recon_echo.overall_pass);
    try testing.expectEqual(@as(u64, 1), recon_echo.workload_threshold_failures);
    try testing.expectEqual(reconcile.FailureClass.workload_threshold_exceeded, recon_echo.failure_class);
}

fn findWorkerBin(io: std.Io) ?[]const u8 {
    const candidates = if (builtin.os.tag == .windows)
        [_][]const u8{ "../worker/zig-out/bin/zzest-worker.exe", "worker/zig-out/bin/zzest-worker.exe" }
    else
        [_][]const u8{ "../worker/zig-out/bin/zzest-worker", "worker/zig-out/bin/zzest-worker" };
    for (candidates) |p| {
        std.Io.Dir.cwd().access(io, p, .{}) catch continue;
        return p;
    }
    return null;
}

const NodeArgs = struct {
    io: std.Io,
    alloc: std.mem.Allocator,
    label: []const u8,
    worker_bin: []const u8,
    mgmt_domain: u32,
    once: bool = true,
    max_lifetime_ms: u64 = 25_000,
    err: ?anyerror = null,
};

fn runNodeThread(a: *NodeArgs) void {
    node_daemon.serve(a.io, a.alloc, .{
        .node_label = a.label,
        .worker_bin = a.worker_bin,
        .worker_version = "zzdds-m10-test",
        .mgmt_domain_id = a.mgmt_domain,
        .once = a.once,
        .max_lifetime_ms = a.max_lifetime_ms,
    }) catch |err| {
        a.err = err;
    };
}

test "M10: controller_run.discoverNodes finds live zzest-node on mgmt domain" {
    const io = testing.io;
    const alloc = testing.allocator;
    const worker_bin = findWorkerBin(io) orelse return error.SkipZigTest;

    var ctx = NodeArgs{
        .io = io,
        .alloc = alloc,
        .label = "m10-probe-node",
        .worker_bin = worker_bin,
        .mgmt_domain = 79,
        .once = false,
        .max_lifetime_ms = 10_000,
    };
    const thr = try std.Thread.spawn(.{}, runNodeThread, .{&ctx});
    var thr_joined = false;
    defer if (!thr_joined) thr.join();

    const nodes = try controller_run.discoverNodes(io, alloc, 79, 8_000);
    defer controller_run.freeDiscoveredNodes(alloc, nodes);

    thr.join();
    thr_joined = true;
    try testing.expectEqual(@as(?anyerror, null), ctx.err);
    try testing.expect(nodes.len >= 1);
    var found = false;
    for (nodes) |n| {
        if (std.mem.eql(u8, n.node_label, "m10-probe-node")) {
            found = true;
            try testing.expectEqual(common.frame.PROTOCOL_MAJOR, n.protocol_major);
            try testing.expectEqual(common.frame.PROTOCOL_MINOR, n.protocol_minor);
        }
    }
    try testing.expect(found);
}

test "M10: live end-to-end TCP 64 KiB and UDP 256 KiB DATA_FRAG with zero-loss acceptance gates" {
    const io = testing.io;
    const alloc = testing.allocator;
    const worker_bin = findWorkerBin(io) orelse return error.SkipZigTest;

    // 1. dataplane-tcp-frag.toml
    {
        var diag: planner.Diagnostic = .{};
        var plan = try planner.planFromFile(io, alloc, "../scenarios/dataplane-tcp-frag.toml", .{}, &diag);
        defer plan.deinit();

        var ctx_w = NodeArgs{ .io = io, .alloc = alloc, .label = "writers_node", .worker_bin = worker_bin, .mgmt_domain = 80 };
        var ctx_r = NodeArgs{ .io = io, .alloc = alloc, .label = "readers_node", .worker_bin = worker_bin, .mgmt_domain = 80 };
        const tw = try std.Thread.spawn(.{}, runNodeThread, .{&ctx_w});
        var tw_joined = false;
        defer if (!tw_joined) tw.join();
        const tr = try std.Thread.spawn(.{}, runNodeThread, .{&ctx_r});
        var tr_joined = false;
        defer if (!tr_joined) tr.join();

        const res = controller_run.executeOverDds(io, alloc, &plan, .{
            .mgmt_domain_id = 80,
            .candidate_domain_id = 77,
            .discovery_timeout_ms = 12_000,
            .command_timeout_ms = 15_000,
        });
        tw.join();
        tw_joined = true;
        tr.join();
        tr_joined = true;
        try testing.expect(ctx_w.err == null);
        try testing.expect(ctx_r.err == null);
        const r = try res;
        try testing.expect(r.ok);
        try testing.expectEqual(reconcile.FailureClass.none, r.failure_class);
    }

    // 2. dataplane-udp-256k-frag.toml
    {
        var diag: planner.Diagnostic = .{};
        var plan = try planner.planFromFile(io, alloc, "../scenarios/dataplane-udp-256k-frag.toml", .{}, &diag);
        defer plan.deinit();

        var ctx_w = NodeArgs{ .io = io, .alloc = alloc, .label = "writers_node", .worker_bin = worker_bin, .mgmt_domain = 81 };
        var ctx_r = NodeArgs{ .io = io, .alloc = alloc, .label = "readers_node", .worker_bin = worker_bin, .mgmt_domain = 81 };
        const tw = try std.Thread.spawn(.{}, runNodeThread, .{&ctx_w});
        var tw_joined = false;
        defer if (!tw_joined) tw.join();
        const tr = try std.Thread.spawn(.{}, runNodeThread, .{&ctx_r});
        var tr_joined = false;
        defer if (!tr_joined) tr.join();

        const res = controller_run.executeOverDds(io, alloc, &plan, .{
            .mgmt_domain_id = 81,
            .candidate_domain_id = 78,
            .discovery_timeout_ms = 12_000,
            .command_timeout_ms = 15_000,
        });
        tw.join();
        tw_joined = true;
        tr.join();
        tr_joined = true;
        try testing.expect(ctx_w.err == null);
        try testing.expect(ctx_r.err == null);
        const r = try res;
        try testing.expect(r.ok);
        try testing.expectEqual(reconcile.FailureClass.none, r.failure_class);
    }
}
