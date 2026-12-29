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
const controller_run = lib.controller_run;

test "M11: planner validates dynamic endpoint and live partition scenarios plus NodePlan v7 roundtrip" {
    const io = testing.io;
    const alloc = testing.allocator;

    // 1. discovery-dynamic-endpoints.toml
    var diag: planner.Diagnostic = .{};
    var p_ep = try planner.planFromFile(io, alloc, "../scenarios/discovery-dynamic-endpoints.toml", .{}, &diag);
    defer p_ep.deinit();
    try testing.expectEqual(@as(usize, 4), p_ep.states.len);
    // establish_spdp: 2 participants, 0 writers, 0 readers, 0 expected_pairs
    try testing.expectEqual(@as(u64, 2), p_ep.states[0].active_participants);
    try testing.expectEqual(@as(u64, 0), p_ep.states[0].active_writers);
    try testing.expectEqual(@as(u64, 0), p_ep.states[0].expected_pairs);
    // add_endpoints: 1 expected pair
    try testing.expectEqual(@as(u64, 1), p_ep.states[1].expected_pairs);
    try testing.expectEqual(@as(u64, 1), p_ep.states[1].new_pairs);
    // remove_endpoints: 0 expected pairs, 1 removed pair
    try testing.expectEqual(@as(u64, 0), p_ep.states[2].expected_pairs);
    try testing.expectEqual(@as(u64, 1), p_ep.states[2].removed_pairs);
    // readd_endpoints: 1 expected pair, 1 new pair
    try testing.expectEqual(@as(u64, 1), p_ep.states[3].expected_pairs);
    try testing.expectEqual(@as(u64, 1), p_ep.states[3].new_pairs);

    var np_ep = try node_plan.NodePlan.fromExecutionPlan(alloc, &p_ep, "readers_node", 83, false);
    defer np_ep.deinit();
    try testing.expectEqual(common.fixture.MUTATION_CREATE_PARTICIPANTS, np_ep.states[0].actions[0].mutation_kind);
    try testing.expectEqual(common.fixture.MUTATION_ADD_ENDPOINTS, np_ep.states[1].actions[0].mutation_kind);
    try testing.expectEqual(common.fixture.MUTATION_REMOVE_ENDPOINTS, np_ep.states[2].actions[0].mutation_kind);
    try testing.expectEqual(common.fixture.MUTATION_ADD_ENDPOINTS, np_ep.states[3].actions[0].mutation_kind);
    {
        const bytes = try np_ep.encode(alloc);
        defer alloc.free(bytes);
        var dec = try node_plan.NodePlan.decode(alloc, bytes);
        defer dec.deinit();
        try testing.expectEqual(common.fixture.MUTATION_CREATE_PARTICIPANTS, dec.states[0].actions[0].mutation_kind);
        try testing.expectEqual(common.fixture.MUTATION_REMOVE_ENDPOINTS, dec.states[2].actions[0].mutation_kind);
    }

    // 2. discovery-dynamic-partitions.toml
    var p_pt = try planner.planFromFile(io, alloc, "../scenarios/discovery-dynamic-partitions.toml", .{}, &diag);
    defer p_pt.deinit();
    try testing.expectEqual(@as(usize, 3), p_pt.states.len);
    // initial_mismatch: 0 pairs; match_wildcard: 1 pair (new=1); unmatch_gamma: 0 pairs (removed=1)
    try testing.expectEqual(@as(u64, 0), p_pt.states[0].expected_pairs);
    try testing.expectEqual(@as(u64, 1), p_pt.states[1].expected_pairs);
    try testing.expectEqual(@as(u64, 1), p_pt.states[1].new_pairs);
    try testing.expectEqual(@as(u64, 0), p_pt.states[2].expected_pairs);
    try testing.expectEqual(@as(u64, 1), p_pt.states[2].removed_pairs);

    var np_pt = try node_plan.NodePlan.fromExecutionPlan(alloc, &p_pt, "readers_node", 84, false);
    defer np_pt.deinit();
    try testing.expectEqual(common.fixture.MUTATION_UPDATE_PARTITIONS, np_pt.states[1].actions[0].mutation_kind);
    try testing.expectEqual(@as(usize, 1), np_pt.states[1].actions[0].partitions.len);
    try testing.expectEqualStrings("a*", np_pt.states[1].actions[0].partitions[0]);
    try testing.expect(np_pt.states[2].actions[0].wait_for_departure);
    {
        const bytes = try np_pt.encode(alloc);
        defer alloc.free(bytes);
        var dec = try node_plan.NodePlan.decode(alloc, bytes);
        defer dec.deinit();
        try testing.expectEqual(common.fixture.MUTATION_UPDATE_PARTITIONS, dec.states[1].actions[0].mutation_kind);
        try testing.expectEqualStrings("a*", dec.states[1].actions[0].partitions[0]);
        try testing.expectEqualStrings("gamma", dec.states[2].actions[0].partitions[0]);
    }

    // 3. Replaced matches across multi-topic/multi-partition update:
    // writer has TopicA in ["alpha"] and TopicB in ["beta"]; reader subscribes to both in ["alpha"].
    // Updating reader to ["beta"] replaces TopicA with TopicB: new=1, removed=1, persistent=0.
    const replace_res =
        \\schema_version = 1
        \\[domain_library.D.domain.B]
        \\domain_id = 0
        \\[domain_library.D.domain.B.register_type.Probe]
        \\type_ref = "zzest_types::Probe"
        \\[domain_library.D.domain.B.topic.TopicA]
        \\register_type_ref = "Probe"
        \\[domain_library.D.domain.B.topic.TopicB]
        \\register_type_ref = "Probe"
        \\[application_library.D.application.W.domain_participant.p]
        \\domain_ref = "D::B"
        \\[application_library.D.application.W.domain_participant.p.publisher.pub_a.publisher_qos.partition]
        \\name = ["alpha"]
        \\[application_library.D.application.W.domain_participant.p.publisher.pub_a.data_writer.dw_a]
        \\topic_ref = "TopicA"
        \\[application_library.D.application.W.domain_participant.p.publisher.pub_b.publisher_qos.partition]
        \\name = ["beta"]
        \\[application_library.D.application.W.domain_participant.p.publisher.pub_b.data_writer.dw_b]
        \\topic_ref = "TopicB"
        \\[application_library.D.application.R.domain_participant.p]
        \\domain_ref = "D::B"
        \\[application_library.D.application.R.domain_participant.p.subscriber.sub.subscriber_qos.partition]
        \\name = ["alpha"]
        \\[application_library.D.application.R.domain_participant.p.subscriber.sub.data_reader.dr_a]
        \\topic_ref = "TopicA"
        \\[application_library.D.application.R.domain_participant.p.subscriber.sub.data_reader.dr_b]
        \\topic_ref = "TopicB"
    ;
    const replace_scen =
        \\schema_version = 1
        \\name = "m11-replace-match"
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
        \\entry = [{ operation = "update_partitions", roles = ["r"], partitions = ["beta"] }]
        \\completion = "expected_graph_remaining"
        \\timeout = "5s"
    ;
    const rep_files = [_]resources.RawInput{.{ .source_name = "res.toml", .bytes = replace_res }};
    var p_rep = try planner.planFromMemory(alloc, .{ .source_name = "s.toml", .bytes = replace_scen }, &rep_files, .{}, &diag);
    defer p_rep.deinit();
    try testing.expectEqual(@as(u64, 1), p_rep.states[1].expected_pairs);
    try testing.expectEqual(@as(u64, 1), p_rep.states[1].new_pairs);
    try testing.expectEqual(@as(u64, 1), p_rep.states[1].removed_pairs);
    try testing.expectEqual(@as(u64, 0), p_rep.states[1].persistent_pairs);
}

test "M11: planner rejects invalid dynamic entity and partition mutation lifecycles" {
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
        \\[application_library.D.application.R.domain_participant.p]
        \\domain_ref = "D::B"
        \\[application_library.D.application.R.domain_participant.p.subscriber.sub.data_reader.dr]
        \\topic_ref = "T"
    ;
    const res_files = [_]resources.RawInput{.{ .source_name = "res.toml", .bytes = ok_res }};
    var diag: planner.Diagnostic = .{};

    // 1. add_endpoints before create_participants -> EntityNotActive
    const add_without_part =
        \\schema_version = 1
        \\name = "bad-add"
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
        \\entry = [{ operation = "add_endpoints", roles = ["w"] }]
        \\completion = "expected_graph_ready"
        \\timeout = "5s"
    ;
    try testing.expectError(error.EntityNotActive, planner.planFromMemory(alloc, .{ .source_name = "s.toml", .bytes = add_without_part }, &res_files, .{}, &diag));

    // 2. remove_endpoints when only participants exist -> EntityNotActive
    const remove_without_ep =
        \\schema_version = 1
        \\name = "bad-remove"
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
        \\[measurement]
        \\clock = "local_monotonic"
        \\distributions = ["match_observation"]
        \\event_buffer_bytes_per_worker = 65536
        \\[states.s1]
        \\members = ["w"]
        \\entry = [{ operation = "create_participants", roles = ["w"] }]
        \\completion = "duration"
        \\duration = "100ms"
        \\timeout = "5s"
        \\[states.s2]
        \\members = ["w"]
        \\entry = [{ operation = "remove_endpoints", roles = ["w"] }]
        \\completion = "expected_graph_remaining"
        \\timeout = "5s"
    ;
    try testing.expectError(error.EntityNotActive, planner.planFromMemory(alloc, .{ .source_name = "s.toml", .bytes = remove_without_ep }, &res_files, .{}, &diag));

    // 3. update_partitions without partitions field -> InvalidQos
    const update_no_parts =
        \\schema_version = 1
        \\name = "bad-part-missing"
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
        \\[measurement]
        \\clock = "local_monotonic"
        \\distributions = ["match_observation"]
        \\event_buffer_bytes_per_worker = 65536
        \\[states.s1]
        \\members = ["w"]
        \\entry = [{ operation = "create_and_enable", roles = ["w"] }]
        \\completion = "expected_graph_ready"
        \\timeout = "5s"
        \\[states.s2]
        \\members = ["w"]
        \\entry = [{ operation = "update_partitions", roles = ["w"] }]
        \\completion = "expected_graph_ready"
        \\timeout = "5s"
    ;
    try testing.expectError(error.InvalidQos, planner.planFromMemory(alloc, .{ .source_name = "s.toml", .bytes = update_no_parts }, &res_files, .{}, &diag));

    // 4. partitions field on non-update_partitions op -> InvalidQos
    const parts_on_create =
        \\schema_version = 1
        \\name = "bad-part-op"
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
        \\entry = [{ operation = "create_and_enable", roles = ["w"], partitions = ["alpha"] }]
        \\completion = "expected_graph_ready"
        \\timeout = "5s"
    ;
    try testing.expectError(error.InvalidQos, planner.planFromMemory(alloc, .{ .source_name = "s.toml", .bytes = parts_on_create }, &res_files, .{}, &diag));

    // 5. update_partitions before endpoints exist -> EntityNotActive
    const update_before_ep =
        \\schema_version = 1
        \\name = "bad-part-no-ep"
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
        \\[measurement]
        \\clock = "local_monotonic"
        \\distributions = ["match_observation"]
        \\event_buffer_bytes_per_worker = 65536
        \\[states.s1]
        \\members = ["w"]
        \\entry = [{ operation = "create_participants", roles = ["w"] }]
        \\completion = "duration"
        \\duration = "100ms"
        \\timeout = "5s"
        \\[states.s2]
        \\members = ["w"]
        \\entry = [{ operation = "update_partitions", roles = ["w"], partitions = ["alpha"] }]
        \\completion = "expected_graph_ready"
        \\timeout = "5s"
    ;
    try testing.expectError(error.EntityNotActive, planner.planFromMemory(alloc, .{ .source_name = "s.toml", .bytes = update_before_ep }, &res_files, .{}, &diag));

    // 6. duplicate create_participants -> EntityAlreadyExists
    const dup_create_part =
        \\schema_version = 1
        \\name = "bad-dup-part"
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
        \\[measurement]
        \\clock = "local_monotonic"
        \\distributions = ["match_observation"]
        \\event_buffer_bytes_per_worker = 65536
        \\[states.s1]
        \\members = ["w"]
        \\entry = [{ operation = "create_participants", roles = ["w"] }]
        \\completion = "duration"
        \\duration = "100ms"
        \\timeout = "5s"
        \\[states.s2]
        \\members = ["w"]
        \\entry = [{ operation = "create_participants", roles = ["w"] }]
        \\completion = "duration"
        \\duration = "100ms"
        \\timeout = "5s"
    ;
    try testing.expectError(error.EntityAlreadyExists, planner.planFromMemory(alloc, .{ .source_name = "s.toml", .bytes = dup_create_part }, &res_files, .{}, &diag));

    // 7. add_endpoints when endpoints already exist -> EntityAlreadyExists
    const dup_add_ep =
        \\schema_version = 1
        \\name = "bad-dup-add"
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
        \\[measurement]
        \\clock = "local_monotonic"
        \\distributions = ["match_observation"]
        \\event_buffer_bytes_per_worker = 65536
        \\[states.s1]
        \\members = ["w"]
        \\entry = [{ operation = "create_and_enable", roles = ["w"] }]
        \\completion = "expected_graph_ready"
        \\timeout = "5s"
        \\[states.s2]
        \\members = ["w"]
        \\entry = [{ operation = "add_endpoints", roles = ["w"] }]
        \\completion = "expected_graph_ready"
        \\timeout = "5s"
    ;
    try testing.expectError(error.EntityAlreadyExists, planner.planFromMemory(alloc, .{ .source_name = "s.toml", .bytes = dup_add_ep }, &res_files, .{}, &diag));

    // 8. invalid partition name (newline) in update_partitions -> InvalidQos
    const bad_part_nl =
        \\schema_version = 1
        \\name = "bad-part-nl"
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
        \\[measurement]
        \\clock = "local_monotonic"
        \\distributions = ["match_observation"]
        \\event_buffer_bytes_per_worker = 65536
        \\[states.s1]
        \\members = ["w"]
        \\entry = [{ operation = "create_and_enable", roles = ["w"] }]
        \\completion = "expected_graph_ready"
        \\timeout = "5s"
        \\[states.s2]
        \\members = ["w"]
        \\entry = [{ operation = "update_partitions", roles = ["w"], partitions = ["bad\npart"] }]
        \\completion = "expected_graph_ready"
        \\timeout = "5s"
    ;
    try testing.expectError(error.InvalidQos, planner.planFromMemory(alloc, .{ .source_name = "s.toml", .bytes = bad_part_nl }, &res_files, .{}, &diag));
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
    max_lifetime_ms: u64 = 40_000,
    err: ?anyerror = null,
};

fn runNodeThread(a: *NodeArgs) void {
    node_daemon.serve(a.io, a.alloc, .{
        .node_label = a.label,
        .worker_bin = a.worker_bin,
        .worker_version = "zzdds-m11-test",
        .mgmt_domain_id = a.mgmt_domain,
        .once = a.once,
        .max_lifetime_ms = a.max_lifetime_ms,
    }) catch |err| {
        a.err = err;
    };
}

test "M11: live end-to-end dynamic endpoints and live partition mutation scenarios" {
    const io = testing.io;
    const alloc = testing.allocator;
    const worker_bin = findWorkerBin(io) orelse return error.SkipZigTest;

    // 1. discovery-dynamic-endpoints.toml (establish_spdp -> add -> remove -> readd gen 2)
    {
        var diag: planner.Diagnostic = .{};
        var plan = try planner.planFromFile(io, alloc, "../scenarios/discovery-dynamic-endpoints.toml", .{}, &diag);
        defer plan.deinit();

        var ctx_w = NodeArgs{ .io = io, .alloc = alloc, .label = "writers_node", .worker_bin = worker_bin, .mgmt_domain = 85 };
        var ctx_r = NodeArgs{ .io = io, .alloc = alloc, .label = "readers_node", .worker_bin = worker_bin, .mgmt_domain = 85 };
        const tw = try std.Thread.spawn(.{}, runNodeThread, .{&ctx_w});
        var tw_joined = false;
        defer if (!tw_joined) tw.join();
        const tr = try std.Thread.spawn(.{}, runNodeThread, .{&ctx_r});
        var tr_joined = false;
        defer if (!tr_joined) tr.join();

        const res = controller_run.executeOverDds(io, alloc, &plan, .{
            .mgmt_domain_id = 85,
            .candidate_domain_id = 83,
            .discovery_timeout_ms = 20_000,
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

    // 2. discovery-dynamic-partitions.toml (alpha/beta mismatch -> a* match -> gamma unmatch)
    {
        var diag: planner.Diagnostic = .{};
        var plan = try planner.planFromFile(io, alloc, "../scenarios/discovery-dynamic-partitions.toml", .{}, &diag);
        defer plan.deinit();

        var ctx_w = NodeArgs{ .io = io, .alloc = alloc, .label = "writers_node", .worker_bin = worker_bin, .mgmt_domain = 86 };
        var ctx_r = NodeArgs{ .io = io, .alloc = alloc, .label = "readers_node", .worker_bin = worker_bin, .mgmt_domain = 86 };
        const tw = try std.Thread.spawn(.{}, runNodeThread, .{&ctx_w});
        var tw_joined = false;
        defer if (!tw_joined) tw.join();
        const tr = try std.Thread.spawn(.{}, runNodeThread, .{&ctx_r});
        var tr_joined = false;
        defer if (!tr_joined) tr.join();

        const res = controller_run.executeOverDds(io, alloc, &plan, .{
            .mgmt_domain_id = 86,
            .candidate_domain_id = 84,
            .discovery_timeout_ms = 20_000,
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
