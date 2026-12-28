const std = @import("std");
const builtin = @import("builtin");
const testing = std.testing;
const common = @import("zzest_common");
const lib = @import("zzest_control_lib");
const resources = lib.resources;
const planner = lib.planner;
const node_plan = lib.node_plan;
const node_daemon = lib.node_daemon;
const controller_run = lib.controller_run;

test "M9: DDS partition wildcardMatch and partitionsMatch semantics" {
    // Wildcard matching: * and ?
    try testing.expect(planner.wildcardMatch("alpha", "alpha"));
    try testing.expect(!planner.wildcardMatch("alpha", "beta"));
    try testing.expect(planner.wildcardMatch("a*", "alpha"));
    try testing.expect(planner.wildcardMatch("*a", "alpha"));
    try testing.expect(planner.wildcardMatch("a*p*a", "alpha"));
    try testing.expect(planner.wildcardMatch("*", ""));
    try testing.expect(planner.wildcardMatch("a?pha", "alpha"));
    try testing.expect(!planner.wildcardMatch("a?ha", "alpha"));
    try testing.expect(planner.wildcardMatch("??*", "ab"));
    try testing.expect(!planner.wildcardMatch("??*", "a"));

    // DDS spec §2.2.3.13: empty partition sequence is equivalent to [""].
    try testing.expect(planner.partitionsMatch(&.{}, &.{}));
    try testing.expect(planner.partitionsMatch(&.{}, &.{""}));
    try testing.expect(planner.partitionsMatch(&.{""}, &.{}));
    try testing.expect(planner.partitionsMatch(&.{}, &.{"*"}));
    try testing.expect(!planner.partitionsMatch(&.{}, &.{"alpha"}));

    // Wildcards may appear on either publisher or subscriber side.
    try testing.expect(planner.partitionsMatch(&.{"alpha"}, &.{"a*"}));
    try testing.expect(planner.partitionsMatch(&.{"a*"}, &.{"alpha"}));
    try testing.expect(planner.partitionsMatch(&.{ "x", "beta" }, &.{ "y", "b?ta" }));
    try testing.expect(!planner.partitionsMatch(&.{"alpha"}, &.{"beta"}));
    try testing.expect(!planner.partitionsMatch(&.{"a*"}, &.{"b*"}));
}

test "M9: planner validates reference scenarios, partition graph edges, and NodePlan v5 roundtrip" {
    const io = testing.io;
    const alloc = testing.allocator;

    // 1. discovery-broker-partitions.toml: alpha_writers matches alpha_readers (a*), not beta_readers.
    var diag: planner.Diagnostic = .{};
    var p_part = try planner.planFromFile(io, alloc, "../scenarios/discovery-broker-partitions.toml", .{}, &diag);
    defer p_part.deinit();
    try testing.expectEqual(@as(usize, 2), p_part.states.len);
    // Only 1 expected edge: alpha_writers[0] -> alpha_readers[0].
    try testing.expectEqual(@as(usize, 1), p_part.states[0].edges.len);
    try testing.expectEqual(@as(usize, 1), p_part.states[1].edges.len);

    // Build NodePlans for both nodes and verify v5 binary roundtrip preserves partitions.
    for ([_][]const u8{ "broker_node", "client_node" }) |node_lbl| {
        var np = try node_plan.NodePlan.fromExecutionPlan(alloc, &p_part, node_lbl, 42, false);
        defer np.deinit();
        const bytes = try np.encode(alloc);
        defer alloc.free(bytes);
        var decoded = try node_plan.NodePlan.decode(alloc, bytes);
        defer decoded.deinit();
        try testing.expectEqual(np.processes.len, decoded.processes.len);
        for (np.processes, decoded.processes) |orig, dec| {
            try testing.expectEqual(orig.partitions.len, dec.partitions.len);
            for (orig.partitions, dec.partitions) |op, dp| {
                try testing.expectEqualStrings(op, dp);
            }
        }
    }

    // 2. dataplane-shmem-frag.toml: shmem_enabled = true on participants, preserved in NodePlan v5.
    var p_shmem = try planner.planFromFile(io, alloc, "../scenarios/dataplane-shmem-frag.toml", .{}, &diag);
    defer p_shmem.deinit();
    var shmem_np = try node_plan.NodePlan.fromExecutionPlan(alloc, &p_shmem, "host_node", 43, false);
    defer shmem_np.deinit();
    for (shmem_np.processes) |proc| {
        try testing.expectEqual(@as(?bool, true), proc.discovery.shmem_enabled);
    }
    {
        const bytes = try shmem_np.encode(alloc);
        defer alloc.free(bytes);
        var dec = try node_plan.NodePlan.decode(alloc, bytes);
        defer dec.deinit();
        try testing.expectEqual(@as(?bool, true), dec.processes[0].discovery.shmem_enabled);
    }

    // 3. dataplane-keyed-instances.toml: use_keyed_workload_type = true and instance_count = 8.
    var p_keyed = try planner.planFromFile(io, alloc, "../scenarios/dataplane-keyed-instances.toml", .{}, &diag);
    defer p_keyed.deinit();
    try testing.expectEqual(@as(u32, 8), p_keyed.states[1].workload.instance_count);
    for ([_][]const u8{ "writers_node", "readers_node" }) |node_lbl| {
        var np = try node_plan.NodePlan.fromExecutionPlan(alloc, &p_keyed, node_lbl, 44, false);
        defer np.deinit();
        try testing.expect(np.processes[0].use_keyed_workload_type);
        const bytes = try np.encode(alloc);
        defer alloc.free(bytes);
        var dec = try node_plan.NodePlan.decode(alloc, bytes);
        defer dec.deinit();
        try testing.expect(dec.processes[0].use_keyed_workload_type);
        try testing.expectEqual(@as(u32, 8), dec.processes[0].max_instance_count);
        try testing.expectEqual(@as(u32, 8), dec.states[1].workload.instance_count);
    }
}

test "M9: planner rejects invalid partition QoS and invalid keyed workload configs" {
    const alloc = testing.allocator;

    // 1. Newline in partition name must be rejected.
    const bad_part_res =
        \\schema_version = 1
        \\[domain_library.D.domain.B]
        \\domain_id = 0
        \\[domain_library.D.domain.B.register_type.Probe]
        \\type_ref = "zzest_types::Probe"
        \\[domain_library.D.domain.B.topic.T]
        \\register_type_ref = "Probe"
        \\[application_library.D.application.W.domain_participant.p]
        \\domain_ref = "D::B"
        \\[application_library.D.application.W.domain_participant.p.publisher.pub.publisher_qos.partition]
        \\name = ["bad\nname"]
        \\[application_library.D.application.W.domain_participant.p.publisher.pub.data_writer.dw]
        \\topic_ref = "T"
    ;
    const min_scen =
        \\schema_version = 1
        \\name = "bad-part"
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
    const res_files = [_]resources.RawInput{.{ .source_name = "res.toml", .bytes = bad_part_res }};
    try testing.expectError(error.InvalidQos, planner.planFromMemory(alloc, .{ .source_name = "scen.toml", .bytes = min_scen }, &res_files, .{}, &diag));

    // 2. instance_count > 1 on rtt_echo must be rejected as UnsupportedFeature.
    const keyed_res =
        \\schema_version = 1
        \\[domain_library.D.domain.B]
        \\domain_id = 0
        \\[domain_library.D.domain.B.register_type.K]
        \\type_ref = "zzest_types::KeyedWorkloadSample"
        \\[domain_library.D.domain.B.topic.T]
        \\register_type_ref = "K"
        \\[application_library.D.application.W.domain_participant.p]
        \\domain_ref = "D::B"
        \\[application_library.D.application.W.domain_participant.p.publisher.pub.data_writer.dw]
        \\topic_ref = "T"
        \\[application_library.D.application.R.domain_participant.p]
        \\domain_ref = "D::B"
        \\[application_library.D.application.R.domain_participant.p.subscriber.sub.data_reader.dr]
        \\topic_ref = "T"
    ;
    const bad_rtt_scen =
        \\schema_version = 1
        \\name = "bad-rtt-keyed"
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
        \\kind = "rtt_echo"
        \\payload_bytes = 64
        \\instance_count = 4
    ;
    const keyed_files = [_]resources.RawInput{.{ .source_name = "res.toml", .bytes = keyed_res }};
    try testing.expectError(error.UnsupportedFeature, planner.planFromMemory(alloc, .{ .source_name = "scen.toml", .bytes = bad_rtt_scen }, &keyed_files, .{}, &diag));

    // 2b. Explicit KeyedWorkloadSample with rtt_echo (even without instance_count) must be rejected.
    const bad_keyed_type_rtt =
        \\schema_version = 1
        \\name = "bad-keyed-type-rtt"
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
        \\kind = "rtt_echo"
        \\payload_bytes = 64
    ;
    try testing.expectError(error.UnsupportedFeature, planner.planFromMemory(alloc, .{ .source_name = "scen.toml", .bytes = bad_keyed_type_rtt }, &keyed_files, .{}, &diag));

    // 2c. Keyed throughput followed by rtt_echo on the same role (with WorkloadSample) must be rejected.
    const unkeyed_res =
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
    const mixed_keyed_rtt =
        \\schema_version = 1
        \\name = "mixed-keyed-rtt"
        \\resource_files = ["res.toml"]
        \\state_order = ["s1", "s2", "s3"]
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
        \\instance_count = 4
        \\[states.s3]
        \\members = ["w", "r"]
        \\completion = "duration"
        \\duration = "1s"
        \\timeout = "5s"
        \\[states.s3.workload]
        \\kind = "rtt_echo"
        \\payload_bytes = 64
    ;
    const unkeyed_files = [_]resources.RawInput{.{ .source_name = "res.toml", .bytes = unkeyed_res }};
    try testing.expectError(error.UnsupportedFeature, planner.planFromMemory(alloc, .{ .source_name = "scen.toml", .bytes = mixed_keyed_rtt }, &unkeyed_files, .{}, &diag));

    // 3. instance_count > 4096 must be rejected as InvalidScenario.
    const bad_inst_scen =
        \\schema_version = 1
        \\name = "bad-inst-count"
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
        \\instance_count = 5000
    ;
    try testing.expectError(error.InvalidWorkload, planner.planFromMemory(alloc, .{ .source_name = "scen.toml", .bytes = bad_inst_scen }, &keyed_files, .{}, &diag));
}

fn runSingleNodeScenario(
    io: std.Io,
    alloc: std.mem.Allocator,
    plan: *const planner.ExecutionPlan,
    worker_bin: []const u8,
    mgmt_domain: u32,
    cand_domain: u32,
    plan_nodes: []const []const u8,
) !controller_run.RunResult {
    const NodeArgs = struct {
        io: std.Io,
        alloc: std.mem.Allocator,
        label: []const u8,
        worker_bin: []const u8,
        mgmt_domain: u32,
        err: ?anyerror = null,
    };
    const runNode = struct {
        fn entry(a: *NodeArgs) void {
            node_daemon.serve(a.io, a.alloc, .{
                .node_label = a.label,
                .worker_bin = a.worker_bin,
                .worker_version = "zzdds-m9-test",
                .mgmt_domain_id = a.mgmt_domain,
                .once = true,
                .max_lifetime_ms = 25_000,
            }) catch |err| {
                a.err = err;
            };
        }
    }.entry;

    var args_buf: [2]NodeArgs = undefined;
    var threads: [2]std.Thread = undefined;
    var bindings: [2]controller_run.NodeBinding = undefined;
    var label_bufs: [2][24]u8 = undefined;

    for (plan_nodes, 0..) |pn, i| {
        const lbl = try std.fmt.bufPrint(&label_bufs[i], "m9_n{d}_{d}", .{ cand_domain, i });
        args_buf[i] = .{
            .io = io,
            .alloc = alloc,
            .label = lbl,
            .worker_bin = worker_bin,
            .mgmt_domain = mgmt_domain,
        };
        bindings[i] = .{ .plan_label = pn, .target_label = lbl };
        threads[i] = try std.Thread.spawn(.{}, runNode, .{&args_buf[i]});
    }

    const res = controller_run.executeOverDds(io, alloc, plan, .{
        .mgmt_domain_id = mgmt_domain,
        .candidate_domain_id = cand_domain,
        .node_bindings = bindings[0..plan_nodes.len],
        .discovery_timeout_ms = 12_000,
        .command_timeout_ms = 15_000,
    });

    for (0..plan_nodes.len) |i| threads[i].join();
    for (0..plan_nodes.len) |i| try testing.expect(args_buf[i].err == null);
    return try res;
}

test "M9: live SPDP partition isolation and wildcard matching" {
    const io = testing.io;
    const alloc = testing.allocator;

    const worker_bin = if (builtin.os.tag == .windows)
        "../worker/zig-out/bin/zzest-worker.exe"
    else
        "../worker/zig-out/bin/zzest-worker";
    std.Io.Dir.cwd().access(io, worker_bin, .{}) catch return error.SkipZigTest;

    const part_res =
        \\schema_version = 1
        \\[domain_library.M9P.domain.B]
        \\domain_id = 0
        \\[domain_library.M9P.domain.B.register_type.Probe]
        \\type_ref = "zzest_types::Probe"
        \\[domain_library.M9P.domain.B.topic.T]
        \\register_type_ref = "Probe"
        \\
        \\[application_library.M9P.application.AlphaW.domain_participant.p]
        \\domain_ref = "M9P::B"
        \\[application_library.M9P.application.AlphaW.domain_participant.p.publisher.pub.publisher_qos.partition]
        \\name = ["alpha"]
        \\[application_library.M9P.application.AlphaW.domain_participant.p.publisher.pub.data_writer.dw]
        \\topic_ref = "T"
        \\
        \\[application_library.M9P.application.WildR.domain_participant.p]
        \\domain_ref = "M9P::B"
        \\[application_library.M9P.application.WildR.domain_participant.p.subscriber.sub.subscriber_qos.partition]
        \\name = ["a*"]
        \\[application_library.M9P.application.WildR.domain_participant.p.subscriber.sub.data_reader.dr]
        \\topic_ref = "T"
        \\
        \\[application_library.M9P.application.BetaR.domain_participant.p]
        \\domain_ref = "M9P::B"
        \\[application_library.M9P.application.BetaR.domain_participant.p.subscriber.sub.subscriber_qos.partition]
        \\name = ["beta"]
        \\[application_library.M9P.application.BetaR.domain_participant.p.subscriber.sub.data_reader.dr]
        \\topic_ref = "T"
    ;
    const part_scen =
        \\schema_version = 1
        \\name = "m9-live-spdp-partitions"
        \\resource_files = ["res.toml"]
        \\state_order = ["establish", "steady"]
        \\[run]
        \\timeout = "30s"
        \\repetitions = 1
        \\[domain_bindings."M9P::B"]
        \\allocation = "reserved_per_run"
        \\[roles.alpha_w]
        \\application_ref = "M9P::AlphaW"
        \\count = 1
        \\node = "n1"
        \\[roles.wild_r]
        \\application_ref = "M9P::WildR"
        \\count = 1
        \\node = "n1"
        \\[roles.beta_r]
        \\application_ref = "M9P::BetaR"
        \\count = 1
        \\node = "n1"
        \\[measurement]
        \\clock = "local_monotonic"
        \\distributions = ["match_observation", "reliable_ready"]
        \\retain_event_timestamps = true
        \\event_buffer_bytes_per_worker = 65536
        \\[states.establish]
        \\members = ["alpha_w", "wild_r", "beta_r"]
        \\entry = [{ operation = "create_and_enable", roles = ["alpha_w", "wild_r", "beta_r"] }]
        \\completion = "expected_graph_ready"
        \\timeout = "12s"
        \\measure_entry = true
        \\[states.steady]
        \\members = ["alpha_w", "wild_r", "beta_r"]
        \\completion = "duration"
        \\duration = "400ms"
        \\timeout = "5s"
    ;

    var diag: planner.Diagnostic = .{};
    const res_files = [_]resources.RawInput{.{ .source_name = "res.toml", .bytes = part_res }};
    var plan = try planner.planFromMemory(alloc, .{ .source_name = "scen.toml", .bytes = part_scen }, &res_files, .{}, &diag);
    defer plan.deinit();

    const outcome = try runSingleNodeScenario(io, alloc, &plan, worker_bin, 65, 66, &.{"n1"});
    try testing.expect(outcome.ok);
    try testing.expect(outcome.execution_ok);
    try testing.expect(outcome.topology_ok);
    try testing.expect(outcome.measurement_valid);
}

test "M9: live shmem_enabled fragmented throughput and keyed multi-instance throughput" {
    const io = testing.io;
    const alloc = testing.allocator;

    const worker_bin = if (builtin.os.tag == .windows)
        "../worker/zig-out/bin/zzest-worker.exe"
    else
        "../worker/zig-out/bin/zzest-worker";
    std.Io.Dir.cwd().access(io, worker_bin, .{}) catch return error.SkipZigTest;

    // 1. Shared-memory 64 KiB fragmented throughput
    {
        var diag: planner.Diagnostic = .{};
        var plan = try planner.planFromFile(io, alloc, "../scenarios/dataplane-shmem-frag.toml", .{}, &diag);
        defer plan.deinit();
        const outcome = try runSingleNodeScenario(io, alloc, &plan, worker_bin, 67, 68, &.{"host_node"});
        try testing.expect(outcome.ok);
        try testing.expect(outcome.execution_ok);
        try testing.expect(outcome.topology_ok);
        try testing.expect(outcome.measurement_valid);
    }

    // 2. Keyed multi-instance throughput (8 instances)
    {
        var diag: planner.Diagnostic = .{};
        var plan = try planner.planFromFile(io, alloc, "../scenarios/dataplane-keyed-instances.toml", .{}, &diag);
        defer plan.deinit();
        const outcome = try runSingleNodeScenario(io, alloc, &plan, worker_bin, 69, 70, &.{ "writers_node", "readers_node" });
        try testing.expect(outcome.ok);
        try testing.expect(outcome.execution_ok);
        try testing.expect(outcome.topology_ok);
        try testing.expect(outcome.measurement_valid);
    }
}
