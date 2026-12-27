const std = @import("std");
const testing = std.testing;
const lib = @import("zzest_control_lib");
const planner = lib.planner;
const resources = lib.resources;
const node_plan = lib.node_plan;
const run_report = lib.run_report;
const compare = lib.compare;
const reconcile = lib.reconcile;

const BROKER_RESOURCES =
    \\schema_version = 1
    \\
    \\[domain_library.D.domain.T]
    \\domain_id = 10
    \\[domain_library.D.domain.T.register_type.Probe]
    \\type_ref = "zzest_types::Probe"
    \\[domain_library.D.domain.T.topic.A]
    \\register_type_ref = "Probe"
    \\
    \\[application_library.App.application.W.domain_participant.p]
    \\domain_ref = "D::T"
    \\[application_library.App.application.W.domain_participant.p.discovery]
    \\kind = "DISCOVERY_BROKER"
    \\[application_library.App.application.W.domain_participant.p.discovery.broker]
    \\addresses = ["service://broker-main"]
    \\view = "BROKER_VIEW_TOPIC_CANDIDATES"
    \\startup = "BROKER_REQUIRE_READY"
    \\[application_library.App.application.W.domain_participant.p.participant]
    \\lease_duration_ms = 8000
    \\announcement_period_ms = 2000
    \\initial_burst_extra_count = 0
    \\initial_burst_period_ms = 50
    \\domain_tag = "lab-tag"
    \\[application_library.App.application.W.domain_participant.p.publisher.pub.data_writer.dw]
    \\topic_ref = "A"
    \\
    \\[application_library.App.application.R.domain_participant.p]
    \\domain_ref = "D::T"
    \\[application_library.App.application.R.domain_participant.p.discovery]
    \\kind = "DISCOVERY_BROKER"
    \\[application_library.App.application.R.domain_participant.p.discovery.broker]
    \\addresses = ["service://broker-main"]
    \\view = "BROKER_VIEW_TOPIC_CANDIDATES"
    \\startup = "BROKER_REQUIRE_READY"
    \\[application_library.App.application.R.domain_participant.p.subscriber.sub.data_reader.dr]
    \\topic_ref = "A"
;

const BROKER_SCENARIO =
    \\schema_version = 1
    \\name = "broker-unit"
    \\resource_files = ["res.toml"]
    \\state_order = ["establish"]
    \\
    \\[run]
    \\timeout = "30s"
    \\repetitions = 1
    \\seed = 1
    \\
    \\[domain_bindings."D::T"]
    \\allocation = "reserved_per_run"
    \\
    \\[services.broker-main]
    \\kind = "zzdds_broker"
    \\node = "broker_host"
    \\listen = "tcp://127.0.0.1:7510"
    \\domain_binding = "D::T"
    \\domain_tag = "lab-tag"
    \\max_clients = 32
    \\
    \\[roles.writers]
    \\application_ref = "App::W"
    \\count = 2
    \\node = "node_a"
    \\processes = "one_per_instance"
    \\initial_entities = "absent"
    \\
    \\[roles.readers]
    \\application_ref = "App::R"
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
;

test "M5: broker discovery config, service:// resolution, dedicated broker node, and NodePlan v2 roundtrip" {
    const alloc = testing.allocator;
    var diag: planner.Diagnostic = .{};
    var plan = try planner.planFromMemory(
        alloc,
        .{ .source_name = "scenario.toml", .bytes = BROKER_SCENARIO },
        &.{.{ .source_name = "res.toml", .bytes = BROKER_RESOURCES }},
        .{},
        &diag,
    );
    defer plan.deinit();

    try testing.expectEqualStrings("broker-tcp", plan.discovery_mode);
    try testing.expectEqual(@as(usize, 1), plan.services.len);
    try testing.expectEqualStrings("broker-main", plan.services[0].name);
    try testing.expectEqualStrings("broker_host", plan.services[0].node);
    try testing.expectEqualStrings("tcp://127.0.0.1:7510", plan.services[0].listen);
    try testing.expectEqual(@as(u32, 32), plan.services[0].max_clients);

    // Dedicated broker_host must appear in budgets.nodes even with 0 workers.
    try testing.expectEqual(@as(usize, 3), plan.budgets.nodes.len);
    var saw_broker_node = false;
    for (plan.budgets.nodes) |nb| {
        if (std.mem.eql(u8, nb.node, "broker_host")) {
            saw_broker_node = true;
            try testing.expectEqual(@as(u32, 0), nb.process_count);
        }
    }
    try testing.expect(saw_broker_node);

    // Verify service://broker-main was resolved to tcp://127.0.0.1:7510 and tag inherited.
    for (plan.processes) |pp| {
        try testing.expectEqual(resources.schema.DiscoveryKind.DISCOVERY_BROKER, pp.discovery.kind);
        try testing.expectEqualStrings("tcp://127.0.0.1:7510", pp.discovery.broker_address);
        try testing.expectEqual(resources.schema.BrokerViewPolicy.BROKER_VIEW_TOPIC_CANDIDATES, pp.discovery.broker_view);
        try testing.expectEqual(resources.schema.BrokerStartupPolicy.BROKER_REQUIRE_READY, pp.discovery.broker_startup);
        try testing.expectEqualStrings("lab-tag", pp.discovery.domain_tag);
    }

    // NodePlan v2 encode/decode roundtrip for both the broker host and worker node.
    var np_broker = try node_plan.NodePlan.fromExecutionPlan(alloc, &plan, "broker_host", 77, false);
    defer np_broker.deinit();
    try testing.expectEqual(@as(usize, 1), np_broker.services.len);
    try testing.expectEqual(@as(usize, 0), np_broker.processes.len);

    const enc_b = try np_broker.encode(alloc);
    defer alloc.free(enc_b);
    var dec_b = try node_plan.NodePlan.decode(alloc, enc_b);
    defer dec_b.deinit();
    try testing.expectEqual(@as(usize, 1), dec_b.services.len);
    try testing.expectEqualStrings("tcp://127.0.0.1:7510", dec_b.services[0].listen);
    try testing.expectEqual(@as(u32, 32), dec_b.services[0].max_clients);

    var np_a = try node_plan.NodePlan.fromExecutionPlan(alloc, &plan, "node_a", 77, true);
    defer np_a.deinit();
    const enc_a = try np_a.encode(alloc);
    defer alloc.free(enc_a);
    var dec_a = try node_plan.NodePlan.decode(alloc, enc_a);
    defer dec_a.deinit();
    try testing.expectEqual(@as(usize, 2), dec_a.processes.len);
    try testing.expectEqualStrings("tcp://127.0.0.1:7510", dec_a.processes[0].discovery.broker_address);
    try testing.expectEqual(@as(?u32, 0), dec_a.processes[0].discovery.initial_burst_extra_count);
    try testing.expectEqual(@as(u32, 8000), dec_a.processes[0].discovery.lease_duration_ms);
    try testing.expectEqual(@as(u32, 2000), dec_a.processes[0].discovery.announcement_period_ms);
    try testing.expectEqual(@as(u32, 50), dec_a.processes[0].discovery.initial_burst_period_ms);
}

test "M5: invalid broker discovery and service configs are rejected" {
    const alloc = testing.allocator;
    var diag: planner.Diagnostic = .{};

    // DISCOVERY_BROKER without broker.addresses
    const bad_res =
        \\schema_version = 1
        \\[domain_library.D.domain.T]
        \\domain_id = 10
        \\[domain_library.D.domain.T.register_type.Probe]
        \\type_ref = "zzest_types::Probe"
        \\[domain_library.D.domain.T.topic.A]
        \\register_type_ref = "Probe"
        \\[application_library.App.application.W.domain_participant.p]
        \\domain_ref = "D::T"
        \\[application_library.App.application.W.domain_participant.p.discovery]
        \\kind = "DISCOVERY_BROKER"
        \\[application_library.App.application.W.domain_participant.p.publisher.pub.data_writer.dw]
        \\topic_ref = "A"
    ;
    var rdiag: resources.Diagnostic = .{};
    try testing.expectError(
        error.InvalidDiscoveryConfig,
        resources.resolveInputs(alloc, &.{.{ .source_name = "bad.toml", .bytes = bad_res }}, .{}, &rdiag),
    );

    // Unknown service:// reference
    const bad_svc_scenario =
        \\schema_version = 1
        \\name = "bad-svc"
        \\resource_files = ["res.toml"]
        \\state_order = ["establish"]
        \\[run]
        \\timeout = "30s"
        \\repetitions = 1
        \\seed = 1
        \\[domain_bindings."D::T"]
        \\allocation = "reserved_per_run"
        \\[roles.writers]
        \\application_ref = "App::W"
        \\count = 1
        \\node = "node_a"
        \\processes = "one_per_instance"
        \\initial_entities = "absent"
        \\[measurement]
        \\clock = "local_monotonic"
        \\distributions = ["match_observation"]
        \\retain_event_timestamps = true
        \\event_buffer_bytes_per_worker = 65536
        \\[states.establish]
        \\members = ["writers"]
        \\entry = [{ operation = "create_and_enable", roles = ["writers"] }]
        \\completion = "expected_graph_ready"
        \\timeout = "10s"
    ;
    try testing.expectError(
        error.UnknownReference,
        planner.planFromMemory(
            alloc,
            .{ .source_name = "bad_svc.toml", .bytes = bad_svc_scenario },
            &.{.{ .source_name = "res.toml", .bytes = BROKER_RESOURCES }},
            .{},
            &diag,
        ),
    );
}

test "M5: NodeArtifact v3 service resource roundtrip, report formatting, and compare discovery_mode check" {
    const alloc = testing.allocator;

    const na = node_plan.NodeArtifact{
        .arena = std.heap.ArenaAllocator.init(alloc),
        .node_label = "broker_host",
        .node_incarnation = @splat(0xaa),
        .os_arch = "linux-x86_64",
        .worker_version = "zzdds-v0.4.3",
        .worker_binary_sha256 = @splat(0xbb),
        .run_id = @splat(0x11),
        .plan_hash = @splat(0x22),
        .candidate_domain_id = 77,
        .states_executed = 1,
        .node_agent_cpu_ns = 10_000_000,
        .node_agent_wall_ns = 1_000_000_000,
        .node_agent_peak_rss_bytes = 8 * 1024 * 1024,
        .peak_rss_semantics = "linux_vmhwm_bytes",
        .service_count = 1,
        .services_cpu_ns = 25_000_000,
        .services_wall_ns = 1_000_000_000,
        .services_peak_rss_bytes = 12 * 1024 * 1024,
        .workers = &.{},
    };
    const encoded = try na.encode(alloc);
    defer alloc.free(encoded);

    var decoded = try node_plan.NodeArtifact.decode(alloc, encoded);
    defer decoded.deinit();
    try testing.expectEqual(@as(u32, 1), decoded.service_count);
    try testing.expectEqual(@as(?u64, 25_000_000), decoded.services_cpu_ns);
    try testing.expectEqual(@as(?u64, 1_000_000_000), decoded.services_wall_ns);
    try testing.expectEqual(@as(?u64, 12 * 1024 * 1024), decoded.services_peak_rss_bytes);

    // Report rendering & compare discovery_mode incompatibility check.
    var diag: planner.Diagnostic = .{};
    var plan = try planner.planFromMemory(
        alloc,
        .{ .source_name = "scenario.toml", .bytes = BROKER_SCENARIO },
        &.{.{ .source_name = "res.toml", .bytes = BROKER_RESOURCES }},
        .{},
        &diag,
    );
    defer plan.deinit();

    var recon = try reconcile.reconcileRun(alloc, &plan, &.{decoded}, false);
    defer recon.deinit();

    const rep = try run_report.buildRunReport(alloc, &plan, &.{decoded}, &recon, .{
        .run_id = @splat(0x11),
        .candidate_domain_id = 77,
        .repetitions = 1,
        .probe_enabled = false,
        .dry_run = false,
    });
    defer alloc.destroy(rep);

    try testing.expectEqualStrings("broker-tcp", rep.discovery_mode.slice());
    const txt = try run_report.formatText(alloc, rep, true);
    defer alloc.free(txt);
    try testing.expect(std.mem.indexOf(u8, txt, "mode=broker-tcp") != null);
    try testing.expect(std.mem.indexOf(u8, txt, "services(1):") != null);

    const js = try run_report.formatJson(alloc, rep, true);
    defer alloc.free(js);
    try testing.expect(std.mem.indexOf(u8, js, "\"discovery_mode\": \"broker-tcp\"") != null);
    try testing.expect(std.mem.indexOf(u8, js, "\"service_count\": 1") != null);

    var rep_spdp = rep.*;
    rep_spdp.discovery_mode = .{};
    @memcpy(rep_spdp.discovery_mode.buf[0..4], "spdp");
    rep_spdp.discovery_mode.len = 4;

    var cmp = try compare.compareReports(alloc, rep, true, &rep_spdp, true);
    defer cmp.deinit();
    try testing.expect(!cmp.compatible);
}

test "M5: backward-compatible RunReportV1 CDR1 decode and TOML escaping" {
    const alloc = testing.allocator;

    // Encode a v1 RunReportV1 CDR1-LE blob and confirm decodeCdr1 upgrades it cleanly to v2.
    var v1 = run_report.types.RunReportV1{
        .schema_version = run_report.SCHEMA_VERSION_V1,
        .histogram_scheme_version = 1,
        .histogram_subdivisions = 256,
        .candidate_domain_id = 77,
        .repetitions = 1,
        .execution_ok = true,
        .topology_ok = true,
        .measurement_valid = true,
        .overall_pass = true,
    };
    @memcpy(v1.scenario_name.buf[0..10], "legacy-run");
    v1.scenario_name.len = 10;
    try v1.nodes.append(.{
        .worker_count = 4,
        .has_agent_cpu = true,
        .agent_cpu_ns = 1234,
    });

    const v1_bytes = try run_report.encodeCdr1V1(alloc, &v1);
    defer alloc.free(v1_bytes);

    const upgraded = try run_report.decodeCdr1(alloc, v1_bytes);
    defer alloc.destroy(upgraded);
    try testing.expectEqual(run_report.SCHEMA_VERSION, upgraded.schema_version);
    try testing.expectEqualStrings("legacy-run", upgraded.scenario_name.slice());
    try testing.expectEqualStrings("spdp", upgraded.discovery_mode.slice());
    try testing.expectEqual(@as(usize, 1), upgraded.nodes.len);
    try testing.expectEqual(@as(u32, 0), upgraded.nodes.slice()[0].service_count);
    try testing.expectEqual(@as(u64, 1234), upgraded.nodes.slice()[0].agent_cpu_ns);

    // TOML escaping of special characters in domain_tag.
    const toml_out = try lib.node_daemon.formatBrokerConfigToml(
        alloc,
        "tcp://127.0.0.1:7500",
        42,
        "tag\"with\\slash\nline\t",
        64,
    );
    defer alloc.free(toml_out);
    try testing.expect(std.mem.indexOf(u8, toml_out, "domain_tag = \"tag\\\"with\\\\slash\\nline\\t\"") != null);
}
