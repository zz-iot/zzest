const std = @import("std");
const testing = std.testing;
const lib = @import("zzest_control_lib");
const resources = lib.resources;
const planner = lib.planner;
const node_plan = lib.node_plan;
const reconcile = lib.reconcile;
const run_report = lib.run_report;
const compare = lib.compare;

test "M12: NodeArtifact v6 wire-traffic counters roundtrip (populated and null)" {
    const alloc = testing.allocator;

    const na_pop = node_plan.NodeArtifact{
        .arena = std.heap.ArenaAllocator.init(alloc),
        .node_label = "host_a",
        .node_incarnation = @splat(0x11),
        .os_arch = "linux-x86_64",
        .worker_version = "zzdds-m12",
        .worker_binary_sha256 = @splat(0x22),
        .run_id = @splat(0x33),
        .plan_hash = @splat(0x44),
        .candidate_domain_id = 77,
        .states_executed = 2,
        .net_udp_in_datagrams = 1500,
        .net_udp_out_datagrams = 1600,
        .net_udp_rcvbuf_errors = 3,
        .net_rx_bytes = 2_500_000,
        .net_tx_bytes = 3_000_000,
        .workers = &.{},
    };
    const bytes_pop = try na_pop.encode(alloc);
    defer alloc.free(bytes_pop);
    var dec_pop = try node_plan.NodeArtifact.decode(alloc, bytes_pop);
    defer dec_pop.deinit();
    try testing.expectEqual(@as(?u64, 1500), dec_pop.net_udp_in_datagrams);
    try testing.expectEqual(@as(?u64, 1600), dec_pop.net_udp_out_datagrams);
    try testing.expectEqual(@as(?u64, 3), dec_pop.net_udp_rcvbuf_errors);
    try testing.expectEqual(@as(?u64, 2_500_000), dec_pop.net_rx_bytes);
    try testing.expectEqual(@as(?u64, 3_000_000), dec_pop.net_tx_bytes);

    const na_null = node_plan.NodeArtifact{
        .arena = std.heap.ArenaAllocator.init(alloc),
        .node_label = "host_b",
        .node_incarnation = @splat(0x11),
        .os_arch = "macos-aarch64",
        .worker_version = "zzdds-m12",
        .worker_binary_sha256 = @splat(0x22),
        .run_id = @splat(0x33),
        .plan_hash = @splat(0x44),
        .candidate_domain_id = 77,
        .states_executed = 1,
        .workers = &.{},
    };
    const bytes_null = try na_null.encode(alloc);
    defer alloc.free(bytes_null);
    var dec_null = try node_plan.NodeArtifact.decode(alloc, bytes_null);
    defer dec_null.deinit();
    try testing.expect(dec_null.net_udp_in_datagrams == null);
    try testing.expect(dec_null.net_udp_out_datagrams == null);
    try testing.expect(dec_null.net_udp_rcvbuf_errors == null);
    try testing.expect(dec_null.net_rx_bytes == null);
    try testing.expect(dec_null.net_tx_bytes == null);
}

test "M12: RunReport v4 CDR1/JSON/text, v3 upgrade, and compare wire traffic deltas" {
    const alloc = testing.allocator;

    const ok_res =
        \\schema_version = 1
        \\[domain_library.D.domain.B]
        \\domain_id = 0
        \\[domain_library.D.domain.B.register_type.Probe]
        \\type_ref = "zzest_types::Probe"
        \\[domain_library.D.domain.B.topic.T]
        \\register_type_ref = "Probe"
        \\[application_library.D.application.W.domain_participant.p]
        \\domain_ref = "D::B"
        \\[application_library.D.application.W.domain_participant.p.publisher.pub.data_writer.dw]
        \\topic_ref = "T"
    ;
    const scen =
        \\schema_version = 1
        \\name = "m12-net-report"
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
    var diag: planner.Diagnostic = .{};
    const res_files = [_]resources.RawInput{.{ .source_name = "res.toml", .bytes = ok_res }};
    var plan = try planner.planFromMemory(alloc, .{ .source_name = "s.toml", .bytes = scen }, &res_files, .{}, &diag);
    defer plan.deinit();

    const w_guid: [16]u8 = .{ 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1 };
    const w_eid = plan.processes[0].entities[0].entity_id;
    const w_ids = [_]node_plan.EntityRecord{.{ .entity_id = w_eid, .generation = 1, .role = .writer, .participant_guid = w_guid, .endpoint_guid = w_guid, .topic_name = "T" }};
    const w_events = [_]node_plan.EventEntry{
        .{ .event_id = 1, .state_id = 1, .occurrence_epoch = 1, .entity_id = w_eid, .generation = 1, .kind = .EVT_ENTITY_CREATED, .local_monotonic_ns = 1_000_000, .peer_guid = @splat(0), .peer_guid_known = false },
    };
    const workers = [_]node_plan.WorkerArtifact{.{
        .process_id = plan.processes[0].process_id,
        .role_index = plan.processes[0].role_index,
        .candidate_version = "zzdds-m12",
        .clock_source = "monotonic",
        .clock_resolution_ns = 1,
        .wall_start_unix_ns = 1_700_000_000_000_000_000,
        .dropped_events = 0,
        .underflow_anomalies = 0,
        .probe_sent = 0,
        .probe_received = 0,
        .entities = &w_ids,
        .events = &w_events,
    }};

    const base_art = [_]node_plan.NodeArtifact{.{
        .arena = std.heap.ArenaAllocator.init(alloc),
        .node_label = "n1",
        .node_incarnation = @splat(1),
        .os_arch = "linux-x86_64",
        .worker_version = "zzdds-base",
        .worker_binary_sha256 = @splat(0xAA),
        .run_id = @splat(0x01),
        .plan_hash = plan.plan_hash,
        .candidate_domain_id = 77,
        .states_executed = 1,
        .net_udp_in_datagrams = 1000,
        .net_udp_out_datagrams = 1200,
        .net_udp_rcvbuf_errors = 5,
        .net_rx_bytes = 500_000,
        .net_tx_bytes = 600_000,
        .workers = &workers,
    }};
    const cand_art = [_]node_plan.NodeArtifact{.{
        .arena = std.heap.ArenaAllocator.init(alloc),
        .node_label = "n1",
        .node_incarnation = @splat(1),
        .os_arch = "linux-x86_64",
        .worker_version = "zzdds-cand",
        .worker_binary_sha256 = @splat(0xBB),
        .run_id = @splat(0x02),
        .plan_hash = plan.plan_hash,
        .candidate_domain_id = 77,
        .states_executed = 1,
        .net_udp_in_datagrams = 800,
        .net_udp_out_datagrams = 900,
        .net_udp_rcvbuf_errors = 0,
        .net_rx_bytes = 400_000,
        .net_tx_bytes = 450_000,
        .workers = &workers,
    }};

    var recon_b = try reconcile.reconcileRun(alloc, &plan, &base_art, false);
    defer recon_b.deinit();
    var recon_c = try reconcile.reconcileRun(alloc, &plan, &cand_art, false);
    defer recon_c.deinit();

    const rep_b = try run_report.buildRunReport(alloc, &plan, &base_art, &recon_b, .{
        .run_id = @splat(0x01),
        .candidate_domain_id = 77,
        .repetitions = 1,
        .probe_enabled = false,
        .dry_run = false,
    });
    defer alloc.destroy(rep_b);
    const rep_c = try run_report.buildRunReport(alloc, &plan, &cand_art, &recon_c, .{
        .run_id = @splat(0x02),
        .candidate_domain_id = 77,
        .repetitions = 1,
        .probe_enabled = false,
        .dry_run = false,
    });
    defer alloc.destroy(rep_c);

    // 1. RunReport v4 CDR1-LE roundtrip
    try testing.expectEqual(run_report.SCHEMA_VERSION, rep_b.schema_version);
    const cdr = try run_report.encodeCdr1(alloc, rep_b);
    defer alloc.free(cdr);
    const dec = try run_report.decodeCdr1(alloc, cdr);
    defer alloc.destroy(dec);
    try testing.expectEqual(@as(usize, 1), dec.nodes.len);
    const dn = dec.nodes.slice()[0];
    try testing.expect(dn.has_net_udp_out_datagrams);
    try testing.expectEqual(@as(u64, 1200), dn.net_udp_out_datagrams);
    try testing.expectEqual(@as(u64, 5), dn.net_udp_rcvbuf_errors);
    try testing.expectEqual(@as(u64, 600_000), dn.net_tx_bytes);

    // 2. RunReport text & JSON contain wire traffic fields
    const txt = try run_report.formatText(alloc, rep_b, true);
    defer alloc.free(txt);
    try testing.expect(std.mem.indexOf(u8, txt, "wire_net:") != null);
    try testing.expect(std.mem.indexOf(u8, txt, "udp_rcvbuf_err=5") != null);

    const js = try run_report.formatJson(alloc, rep_b, true);
    defer alloc.free(js);
    try testing.expect(std.mem.indexOf(u8, js, "\"net_udp_out_datagrams\": \"1200\"") != null);
    try testing.expect(std.mem.indexOf(u8, js, "\"net_udp_rcvbuf_errors\": \"5\"") != null);

    // 3. RunReportV3 backward-compatibility decode upgrades cleanly to v4
    const v3 = try alloc.create(run_report.types.RunReportV3);
    defer alloc.destroy(v3);
    v3.* = .{
        .schema_version = run_report.SCHEMA_VERSION_V3,
        .run_id = rep_b.run_id,
        .plan_hash = rep_b.plan_hash,
        .scenario_name = rep_b.scenario_name,
    };
    try v3.nodes.append(.{
        .node_label = dn.node_label,
        .os_arch = dn.os_arch,
        .worker_count = 1,
    });
    const v3_bytes = try run_report.encodeCdr1V3(alloc, v3);
    defer alloc.free(v3_bytes);
    const v3_up = try run_report.decodeCdr1(alloc, v3_bytes);
    defer alloc.destroy(v3_up);
    try testing.expectEqual(run_report.SCHEMA_VERSION, v3_up.schema_version);
    try testing.expectEqual(@as(usize, 1), v3_up.nodes.len);
    try testing.expect(!v3_up.nodes.slice()[0].has_net_udp_out_datagrams);

    // 4. compareReports computes wire traffic deltas and renders text & JSON
    var cmp = try compare.compareReports(alloc, rep_b, true, rep_c, true);
    defer cmp.deinit();
    try testing.expect(cmp.compatible);
    try testing.expectEqual(@as(usize, 1), cmp.net_deltas.len);
    try testing.expectEqual(@as(?u64, 1200), cmp.net_deltas[0].base_udp_out);
    try testing.expectEqual(@as(?u64, 900), cmp.net_deltas[0].cand_udp_out);
    try testing.expectEqual(@as(?u64, 5), cmp.net_deltas[0].base_udp_rcvbuf_errors);
    try testing.expectEqual(@as(?u64, 0), cmp.net_deltas[0].cand_udp_rcvbuf_errors);

    const cmp_txt = try cmp.formatText(alloc);
    defer alloc.free(cmp_txt);
    try testing.expect(std.mem.indexOf(u8, cmp_txt, "Wire Traffic Deltas") != null);
    try testing.expect(std.mem.indexOf(u8, cmp_txt, "udp_rcvbuf_err=5->0 (-5)") != null);

    const cmp_js = try cmp.formatJson(alloc);
    defer alloc.free(cmp_js);
    try testing.expect(std.mem.indexOf(u8, cmp_js, "\"wire_traffic\":") != null);
    try testing.expect(std.mem.indexOf(u8, cmp_js, "\"baseline_udp_out_datagrams\": \"1200\"") != null);
    try testing.expect(std.mem.indexOf(u8, cmp_js, "\"candidate_udp_rcvbuf_errors\": \"0\"") != null);

    // 5. One-sided wire traffic counters (e.g. upgraded v3 baseline vs v4 candidate) render cleanly in text.
    var cmp_one = try compare.compareReports(alloc, v3_up, true, rep_c, true);
    defer cmp_one.deinit();
    const cmp_one_txt = try cmp_one.formatText(alloc);
    defer alloc.free(cmp_one_txt);
    try testing.expect(std.mem.indexOf(u8, cmp_one_txt, "udp_out=unavailable->900") != null);
    try testing.expect(std.mem.indexOf(u8, cmp_one_txt, "udp_rcvbuf_err=unavailable->0") != null);

    var cmp_rev = try compare.compareReports(alloc, rep_b, true, v3_up, true);
    defer cmp_rev.deinit();
    const cmp_rev_txt = try cmp_rev.formatText(alloc);
    defer alloc.free(cmp_rev_txt);
    try testing.expect(std.mem.indexOf(u8, cmp_rev_txt, "udp_out=1200->unavailable") != null);
}
