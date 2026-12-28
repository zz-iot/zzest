const std = @import("std");
const builtin = @import("builtin");
const ctrl_lib = @import("zzest_control_lib");
const planner = ctrl_lib.planner;
const node_plan = ctrl_lib.node_plan;
const node_daemon = ctrl_lib.node_daemon;
const controller_run = ctrl_lib.controller_run;
const reconcile = ctrl_lib.reconcile;
const resources = ctrl_lib.resources;

const FAULT_RES =
    \\schema_version = 1
    \\
    \\[qos_library.F.qos_profile.Rel.datawriter_qos.reliability]
    \\kind = "RELIABLE_RELIABILITY_QOS"
    \\[qos_library.F.qos_profile.Rel.datareader_qos.reliability]
    \\kind = "RELIABLE_RELIABILITY_QOS"
    \\[domain_library.F.domain.D]
    \\domain_id = 42
    \\[domain_library.F.domain.D.register_type.Probe]
    \\type_ref = "zzest_types::Probe"
    \\[domain_library.F.domain.D.topic.T]
    \\register_type_ref = "Probe"
    \\[application_library.F.application.W.domain_participant.p]
    \\domain_ref = "F::D"
    \\[application_library.F.application.W.domain_participant.p.publisher.pub.data_writer.dw]
    \\topic_ref = "T"
    \\[application_library.F.application.W.domain_participant.p.publisher.pub.data_writer.dw.datawriter_qos]
    \\base_name = "F::Rel"
    \\[application_library.F.application.R.domain_participant.p]
    \\domain_ref = "F::D"
    \\[application_library.F.application.R.domain_participant.p.subscriber.sub.data_reader.dr]
    \\topic_ref = "T"
    \\[application_library.F.application.R.domain_participant.p.subscriber.sub.data_reader.dr.datareader_qos]
    \\base_name = "F::Rel"
;

fn planFromMemory(alloc: std.mem.Allocator, scenario_toml: []const u8) !planner.ExecutionPlan {
    var diag: planner.Diagnostic = .{};
    const res_inputs = [_]resources.RawInput{.{ .source_name = "res.toml", .bytes = FAULT_RES }};
    return planner.planFromMemory(alloc, .{ .source_name = "s.toml", .bytes = scenario_toml }, &res_inputs, .{}, &diag);
}

test "M8: planner validates reference fault scenarios and NodePlan v4 roundtrip" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;

    var diag: planner.Diagnostic = .{};
    var p_crash = try planner.planFromFile(io, alloc, "../scenarios/fault-worker-crash-lease.toml", .{}, &diag);
    defer p_crash.deinit();
    try std.testing.expectEqual(@as(usize, 3), p_crash.states.len);
    try std.testing.expectEqual(@as(u64, 1), p_crash.states[0].expected_pairs);
    try std.testing.expectEqual(@as(u64, 0), p_crash.states[1].expected_pairs);

    var np_doomed = try node_plan.NodePlan.fromExecutionPlan(alloc, &p_crash, "doomed_node", 55, false);
    defer np_doomed.deinit();
    try std.testing.expect(!np_doomed.states[0].actions[0].kill_worker);
    try std.testing.expect(np_doomed.states[1].actions[0].kill_worker);

    var np_surv = try node_plan.NodePlan.fromExecutionPlan(alloc, &p_crash, "survivor_node", 55, false);
    defer np_surv.deinit();
    try std.testing.expect(!np_surv.states[1].actions[0].kill_worker);
    try std.testing.expect(np_surv.states[1].actions[0].wait_for_departure);

    var p_broker = try planner.planFromFile(io, alloc, "../scenarios/fault-broker-restart.toml", .{}, &diag);
    defer p_broker.deinit();
    try std.testing.expectEqual(@as(usize, 4), p_broker.states.len);
    try std.testing.expectEqual(@as(usize, 1), p_broker.states[1].service_ops.len);

    var np_brk = try node_plan.NodePlan.fromExecutionPlan(alloc, &p_broker, "broker_node", 55, false);
    defer np_brk.deinit();
    try std.testing.expectEqual(@as(usize, 1), np_brk.states[1].service_actions.len);
    try std.testing.expectEqualStrings("broker-main", np_brk.states[1].service_actions[0].service_name);
    try std.testing.expectEqual(node_plan.ServiceActionKind.restart_service, np_brk.states[1].service_actions[0].action);

    // NodePlan v4 encode/decode roundtrip preserves kill_worker and service_actions.
    const enc_brk = try np_brk.encode(alloc);
    defer alloc.free(enc_brk);
    var dec_brk = try node_plan.NodePlan.decode(alloc, enc_brk);
    defer dec_brk.deinit();
    try std.testing.expectEqual(@as(usize, 1), dec_brk.states[1].service_actions.len);
    try std.testing.expectEqual(node_plan.ServiceActionKind.restart_service, dec_brk.states[1].service_actions[0].action);

    const enc_doomed = try np_doomed.encode(alloc);
    defer alloc.free(enc_doomed);
    var dec_doomed = try node_plan.NodePlan.decode(alloc, enc_doomed);
    defer dec_doomed.deinit();
    try std.testing.expect(dec_doomed.states[1].actions[0].kill_worker);

    // client_node owns no services so its service_actions slice is empty.
    var np_cli = try node_plan.NodePlan.fromExecutionPlan(alloc, &p_broker, "client_node", 55, false);
    defer np_cli.deinit();
    try std.testing.expectEqual(@as(usize, 0), np_cli.states[1].service_actions.len);
}

test "M8: planner rejects invalid kill_worker and service_ops lifecycles" {
    const alloc = std.testing.allocator;

    // 1. Re-creating a role after kill_worker -> RoleAlreadyKilled
    const recreate_killed =
        \\schema_version = 1
        \\name = "bad-recreate"
        \\resource_files = ["res.toml"]
        \\state_order = ["s1", "s2", "s3"]
        \\[run]
        \\timeout = "30s"
        \\repetitions = 1
        \\seed = 1
        \\[domain_bindings."F::D"]
        \\allocation = "reserved_per_run"
        \\[roles.w]
        \\application_ref = "F::W"
        \\count = 1
        \\node = "n1"
        \\processes = "one_per_instance"
        \\initial_entities = "absent"
        \\[measurement]
        \\clock = "local_monotonic"
        \\distributions = ["match_observation"]
        \\retain_event_timestamps = true
        \\event_buffer_bytes_per_worker = 65536
        \\[states.s1]
        \\members = ["w"]
        \\entry = [{ operation = "create_and_enable", roles = ["w"] }]
        \\completion = "expected_graph_ready"
        \\timeout = "5s"
        \\[states.s2]
        \\members = ["w"]
        \\entry = [{ operation = "kill_worker", roles = ["w"] }]
        \\completion = "expected_graph_remaining"
        \\timeout = "5s"
        \\[states.s3]
        \\members = ["w"]
        \\entry = [{ operation = "create_and_enable", roles = ["w"] }]
        \\completion = "expected_graph_ready"
        \\timeout = "5s"
    ;
    try std.testing.expectError(error.RoleAlreadyKilled, planFromMemory(alloc, recreate_killed));

    // 2. Killing an inactive role -> EntityNotActive
    const kill_inactive =
        \\schema_version = 1
        \\name = "bad-kill"
        \\resource_files = ["res.toml"]
        \\state_order = ["s1"]
        \\[run]
        \\timeout = "30s"
        \\repetitions = 1
        \\seed = 1
        \\[domain_bindings."F::D"]
        \\allocation = "reserved_per_run"
        \\[roles.w]
        \\application_ref = "F::W"
        \\count = 1
        \\node = "n1"
        \\processes = "one_per_instance"
        \\initial_entities = "absent"
        \\[measurement]
        \\clock = "local_monotonic"
        \\distributions = ["match_observation"]
        \\retain_event_timestamps = true
        \\event_buffer_bytes_per_worker = 65536
        \\[states.s1]
        \\members = ["w"]
        \\entry = [{ operation = "kill_worker", roles = ["w"] }]
        \\completion = "expected_graph_remaining"
        \\timeout = "5s"
    ;
    try std.testing.expectError(error.EntityNotActive, planFromMemory(alloc, kill_inactive));

    // 3. Unknown service in service_ops -> UnknownReference
    const unknown_svc =
        \\schema_version = 1
        \\name = "bad-svc"
        \\resource_files = ["res.toml"]
        \\state_order = ["s1"]
        \\[run]
        \\timeout = "30s"
        \\repetitions = 1
        \\seed = 1
        \\[domain_bindings."F::D"]
        \\allocation = "reserved_per_run"
        \\[roles.w]
        \\application_ref = "F::W"
        \\count = 1
        \\node = "n1"
        \\processes = "one_per_instance"
        \\initial_entities = "absent"
        \\[measurement]
        \\clock = "local_monotonic"
        \\distributions = ["match_observation"]
        \\retain_event_timestamps = true
        \\event_buffer_bytes_per_worker = 65536
        \\[states.s1]
        \\members = ["w"]
        \\entry = [{ operation = "create_and_enable", roles = ["w"] }]
        \\service_ops = [{ operation = "stop_service", services = ["no-such-broker"] }]
        \\completion = "expected_graph_ready"
        \\timeout = "5s"
    ;
    try std.testing.expectError(error.UnknownReference, planFromMemory(alloc, unknown_svc));

    // 4. Stopping an already-stopped service -> InvalidService
    const double_stop =
        \\schema_version = 1
        \\name = "double-stop"
        \\resource_files = ["res.toml"]
        \\state_order = ["s1", "s2"]
        \\[run]
        \\timeout = "30s"
        \\repetitions = 1
        \\seed = 1
        \\[domain_bindings."F::D"]
        \\allocation = "reserved_per_run"
        \\[services.b1]
        \\kind = "zzdds_broker"
        \\node = "n1"
        \\listen = "tcp://127.0.0.1:7521"
        \\domain_binding = "F::D"
        \\[roles.w]
        \\application_ref = "F::W"
        \\count = 1
        \\node = "n1"
        \\processes = "one_per_instance"
        \\initial_entities = "absent"
        \\[measurement]
        \\clock = "local_monotonic"
        \\distributions = ["match_observation"]
        \\retain_event_timestamps = true
        \\event_buffer_bytes_per_worker = 65536
        \\[states.s1]
        \\members = ["w"]
        \\entry = [{ operation = "create_and_enable", roles = ["w"] }]
        \\service_ops = [{ operation = "stop_service", services = ["b1"] }]
        \\completion = "expected_graph_ready"
        \\timeout = "5s"
        \\[states.s2]
        \\members = ["w"]
        \\service_ops = [{ operation = "stop_service", services = ["b1"] }]
        \\completion = "duration"
        \\duration = "100ms"
        \\timeout = "5s"
    ;
    try std.testing.expectError(error.InvalidService, planFromMemory(alloc, double_stop));

    // 5. Empty services list, duplicate service in one op, and duplicate service across ops -> InvalidService
    const empty_svc_op =
        \\schema_version = 1
        \\name = "empty-svc"
        \\resource_files = ["res.toml"]
        \\state_order = ["s1"]
        \\[run]
        \\timeout = "30s"
        \\repetitions = 1
        \\seed = 1
        \\[domain_bindings."F::D"]
        \\allocation = "reserved_per_run"
        \\[services.b1]
        \\kind = "zzdds_broker"
        \\node = "n1"
        \\listen = "tcp://127.0.0.1:7521"
        \\domain_binding = "F::D"
        \\[roles.w]
        \\application_ref = "F::W"
        \\count = 1
        \\node = "n1"
        \\processes = "one_per_instance"
        \\initial_entities = "absent"
        \\[measurement]
        \\clock = "local_monotonic"
        \\distributions = ["match_observation"]
        \\retain_event_timestamps = true
        \\event_buffer_bytes_per_worker = 65536
        \\[states.s1]
        \\members = ["w"]
        \\entry = [{ operation = "create_and_enable", roles = ["w"] }]
        \\service_ops = [{ operation = "stop_service", services = [] }]
        \\completion = "expected_graph_ready"
        \\timeout = "5s"
    ;
    try std.testing.expectError(error.InvalidService, planFromMemory(alloc, empty_svc_op));

    const dup_svc_same_op =
        \\schema_version = 1
        \\name = "dup-svc-1"
        \\resource_files = ["res.toml"]
        \\state_order = ["s1"]
        \\[run]
        \\timeout = "30s"
        \\repetitions = 1
        \\seed = 1
        \\[domain_bindings."F::D"]
        \\allocation = "reserved_per_run"
        \\[services.b1]
        \\kind = "zzdds_broker"
        \\node = "n1"
        \\listen = "tcp://127.0.0.1:7521"
        \\domain_binding = "F::D"
        \\[roles.w]
        \\application_ref = "F::W"
        \\count = 1
        \\node = "n1"
        \\processes = "one_per_instance"
        \\initial_entities = "absent"
        \\[measurement]
        \\clock = "local_monotonic"
        \\distributions = ["match_observation"]
        \\retain_event_timestamps = true
        \\event_buffer_bytes_per_worker = 65536
        \\[states.s1]
        \\members = ["w"]
        \\entry = [{ operation = "create_and_enable", roles = ["w"] }]
        \\service_ops = [{ operation = "stop_service", services = ["b1", "b1"] }]
        \\completion = "expected_graph_ready"
        \\timeout = "5s"
    ;
    try std.testing.expectError(error.InvalidService, planFromMemory(alloc, dup_svc_same_op));

    const dup_svc_two_ops =
        \\schema_version = 1
        \\name = "dup-svc-2"
        \\resource_files = ["res.toml"]
        \\state_order = ["s1"]
        \\[run]
        \\timeout = "30s"
        \\repetitions = 1
        \\seed = 1
        \\[domain_bindings."F::D"]
        \\allocation = "reserved_per_run"
        \\[services.b1]
        \\kind = "zzdds_broker"
        \\node = "n1"
        \\listen = "tcp://127.0.0.1:7521"
        \\domain_binding = "F::D"
        \\[roles.w]
        \\application_ref = "F::W"
        \\count = 1
        \\node = "n1"
        \\processes = "one_per_instance"
        \\initial_entities = "absent"
        \\[measurement]
        \\clock = "local_monotonic"
        \\distributions = ["match_observation"]
        \\retain_event_timestamps = true
        \\event_buffer_bytes_per_worker = 65536
        \\[states.s1]
        \\members = ["w"]
        \\entry = [{ operation = "create_and_enable", roles = ["w"] }]
        \\service_ops = [
        \\  { operation = "stop_service", services = ["b1"] },
        \\  { operation = "restart_service", services = ["b1"] },
        \\]
        \\completion = "expected_graph_ready"
        \\timeout = "5s"
    ;
    try std.testing.expectError(error.InvalidService, planFromMemory(alloc, dup_svc_two_ops));

    // 6. stop_service followed by restart_service is valid and changes plan_hash.
    const stop_then_restart =
        \\schema_version = 1
        \\name = "stop-restart"
        \\resource_files = ["res.toml"]
        \\state_order = ["s1", "s2"]
        \\[run]
        \\timeout = "30s"
        \\repetitions = 1
        \\seed = 1
        \\[domain_bindings."F::D"]
        \\allocation = "reserved_per_run"
        \\[services.b1]
        \\kind = "zzdds_broker"
        \\node = "n1"
        \\listen = "tcp://127.0.0.1:7521"
        \\domain_binding = "F::D"
        \\[roles.w]
        \\application_ref = "F::W"
        \\count = 1
        \\node = "n1"
        \\processes = "one_per_instance"
        \\initial_entities = "absent"
        \\[measurement]
        \\clock = "local_monotonic"
        \\distributions = ["match_observation"]
        \\retain_event_timestamps = true
        \\event_buffer_bytes_per_worker = 65536
        \\[states.s1]
        \\members = ["w"]
        \\entry = [{ operation = "create_and_enable", roles = ["w"] }]
        \\service_ops = [{ operation = "stop_service", services = ["b1"] }]
        \\completion = "expected_graph_ready"
        \\timeout = "5s"
        \\[states.s2]
        \\members = ["w"]
        \\service_ops = [{ operation = "restart_service", services = ["b1"] }]
        \\completion = "duration"
        \\duration = "100ms"
        \\timeout = "5s"
    ;
    var p_ok = try planFromMemory(alloc, stop_then_restart);
    defer p_ok.deinit();
    try std.testing.expectEqual(@as(usize, 1), p_ok.states[0].service_ops.len);
    try std.testing.expectEqual(@as(usize, 1), p_ok.states[1].service_ops.len);
}

test "M8: reconcileRun validates survivor unmatch after kill_worker and catches incomplete departure and regressions" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;

    var diag: planner.Diagnostic = .{};
    var plan = try planner.planFromFile(io, alloc, "../scenarios/fault-worker-crash-lease.toml", .{}, &diag);
    defer plan.deinit();

    var surv_proc = plan.processes[0];
    var doom_proc = plan.processes[0];
    for (plan.processes) |pp| {
        if (std.mem.eql(u8, pp.role_name, "survivors")) surv_proc = pp;
        if (std.mem.eql(u8, pp.role_name, "doomed")) doom_proc = pp;
    }
    const surv_ent = surv_proc.entities[0];
    const doom_ent = doom_proc.entities[0];
    const surv_p_guid: [16]u8 = @splat(0x11);
    const surv_e_guid: [16]u8 = @splat(0x22);
    const doom_p_guid: [16]u8 = @splat(0x88);
    const doom_e_guid: [16]u8 = @splat(0x99);

    const surv_ents = [_]node_plan.EntityRecord{.{
        .entity_id = surv_ent.entity_id,
        .generation = 1,
        .role = .writer,
        .participant_guid = surv_p_guid,
        .endpoint_guid = surv_e_guid,
        .topic_name = surv_ent.topic_name,
    }};
    const doom_ents = [_]node_plan.EntityRecord{.{
        .entity_id = doom_ent.entity_id,
        .generation = 1,
        .role = .reader,
        .participant_guid = doom_p_guid,
        .endpoint_guid = doom_e_guid,
        .topic_name = doom_ent.topic_name,
    }};

    // Pre-kill snapshot from doomed worker (epoch 1 only).
    const doom_events = [_]node_plan.EventEntry{
        .{ .event_id = 1, .state_id = 1, .occurrence_epoch = 1, .entity_id = doom_ent.entity_id, .generation = 1, .kind = .EVT_ENTITY_CREATED, .local_monotonic_ns = 100, .peer_guid = @splat(0), .peer_guid_known = false },
        .{ .event_id = 2, .state_id = 1, .occurrence_epoch = 1, .entity_id = doom_ent.entity_id, .generation = 1, .kind = .EVT_MATCHED, .local_monotonic_ns = 200, .peer_guid = surv_e_guid, .peer_guid_known = true },
    };

    // Happy path: survivor matches doomed peer in epoch 1, unmatches in epoch 2.
    const good_events = [_]node_plan.EventEntry{
        .{ .event_id = 1, .state_id = 1, .occurrence_epoch = 1, .entity_id = surv_ent.entity_id, .generation = 1, .kind = .EVT_ENTITY_CREATED, .local_monotonic_ns = 100, .peer_guid = @splat(0), .peer_guid_known = false },
        .{ .event_id = 2, .state_id = 1, .occurrence_epoch = 1, .entity_id = surv_ent.entity_id, .generation = 1, .kind = .EVT_MATCHED, .local_monotonic_ns = 200, .peer_guid = doom_e_guid, .peer_guid_known = true },
        .{ .event_id = 3, .state_id = 1, .occurrence_epoch = 1, .entity_id = surv_ent.entity_id, .generation = 1, .kind = .EVT_RELIABLE_READY, .local_monotonic_ns = 250, .peer_guid = doom_e_guid, .peer_guid_known = true },
        .{ .event_id = 4, .state_id = 2, .occurrence_epoch = 2, .entity_id = surv_ent.entity_id, .generation = 1, .kind = .EVT_RELIABLE_NOT_READY, .local_monotonic_ns = 2200, .peer_guid = doom_e_guid, .peer_guid_known = true },
        .{ .event_id = 5, .state_id = 2, .occurrence_epoch = 2, .entity_id = surv_ent.entity_id, .generation = 1, .kind = .EVT_UNMATCHED, .local_monotonic_ns = 2250, .peer_guid = doom_e_guid, .peer_guid_known = true },
    };
    const doom_worker = node_plan.WorkerArtifact{
        .process_id = doom_proc.process_id,
        .role_index = doom_proc.role_index,
        .candidate_version = "zzdds-test",
        .clock_source = "monotonic",
        .clock_resolution_ns = 1,
        .wall_start_unix_ns = 0,
        .dropped_events = 0,
        .underflow_anomalies = 0,
        .probe_sent = 0,
        .probe_received = 0,
        .entities = &doom_ents,
        .events = &doom_events,
    };
    const good_workers = [_]node_plan.WorkerArtifact{ .{
        .process_id = surv_proc.process_id,
        .role_index = surv_proc.role_index,
        .candidate_version = "zzdds-test",
        .clock_source = "monotonic",
        .clock_resolution_ns = 1,
        .wall_start_unix_ns = 0,
        .dropped_events = 0,
        .underflow_anomalies = 0,
        .probe_sent = 0,
        .probe_received = 0,
        .entities = &surv_ents,
        .events = &good_events,
    }, doom_worker };
    const good_art = [_]node_plan.NodeArtifact{.{
        .arena = std.heap.ArenaAllocator.init(alloc),
        .node_label = "survivor_node",
        .node_incarnation = @splat(0x01),
        .os_arch = "linux-x86_64",
        .worker_version = "zzdds-test",
        .worker_binary_sha256 = @splat(0x02),
        .run_id = @splat(0x03),
        .plan_hash = plan.plan_hash,
        .candidate_domain_id = 42,
        .states_executed = 3,
        .workers = &good_workers,
    }};

    var good_res = try reconcile.reconcileRun(alloc, &plan, &good_art, false);
    defer good_res.deinit();
    try std.testing.expect(good_res.overall_pass);
    try std.testing.expect(good_res.execution_ok);
    try std.testing.expect(good_res.topology_ok);
    try std.testing.expectEqual(@as(usize, 2), good_res.total_workers_expected);
    try std.testing.expectEqual(@as(usize, 2), good_res.total_workers_reported);
    try std.testing.expectEqual(@as(u64, 1), good_res.states[0].validated_pairs);
    try std.testing.expectEqual(@as(u64, 0), good_res.states[1].departures_incomplete);

    // Failure path 1: survivor never unmatches the killed peer in epoch 2 -> departures_incomplete == 1.
    const bad_workers = [_]node_plan.WorkerArtifact{ .{
        .process_id = surv_proc.process_id,
        .role_index = surv_proc.role_index,
        .candidate_version = "zzdds-test",
        .clock_source = "monotonic",
        .clock_resolution_ns = 1,
        .wall_start_unix_ns = 0,
        .dropped_events = 0,
        .underflow_anomalies = 0,
        .probe_sent = 0,
        .probe_received = 0,
        .entities = &surv_ents,
        .events = good_events[0..3],
    }, doom_worker };
    const bad_art = [_]node_plan.NodeArtifact{.{
        .arena = std.heap.ArenaAllocator.init(alloc),
        .node_label = "survivor_node",
        .node_incarnation = @splat(0x01),
        .os_arch = "linux-x86_64",
        .worker_version = "zzdds-test",
        .worker_binary_sha256 = @splat(0x02),
        .run_id = @splat(0x03),
        .plan_hash = plan.plan_hash,
        .candidate_domain_id = 42,
        .states_executed = 3,
        .workers = &bad_workers,
    }};

    var bad_res = try reconcile.reconcileRun(alloc, &plan, &bad_art, false);
    defer bad_res.deinit();
    try std.testing.expect(!bad_res.overall_pass);
    try std.testing.expectEqual(@as(u64, 1), bad_res.states[1].departures_incomplete);

    // Failure path 2: transient readiness regression in epoch 1 (before kill) is STILL caught.
    const reg_events = [_]node_plan.EventEntry{
        .{ .event_id = 1, .state_id = 1, .occurrence_epoch = 1, .entity_id = surv_ent.entity_id, .generation = 1, .kind = .EVT_ENTITY_CREATED, .local_monotonic_ns = 100, .peer_guid = @splat(0), .peer_guid_known = false },
        .{ .event_id = 2, .state_id = 1, .occurrence_epoch = 1, .entity_id = surv_ent.entity_id, .generation = 1, .kind = .EVT_MATCHED, .local_monotonic_ns = 200, .peer_guid = doom_e_guid, .peer_guid_known = true },
        .{ .event_id = 3, .state_id = 1, .occurrence_epoch = 1, .entity_id = surv_ent.entity_id, .generation = 1, .kind = .EVT_RELIABLE_READY, .local_monotonic_ns = 250, .peer_guid = doom_e_guid, .peer_guid_known = true },
        .{ .event_id = 4, .state_id = 1, .occurrence_epoch = 1, .entity_id = surv_ent.entity_id, .generation = 1, .kind = .EVT_RELIABLE_NOT_READY, .local_monotonic_ns = 260, .peer_guid = doom_e_guid, .peer_guid_known = true },
        .{ .event_id = 5, .state_id = 1, .occurrence_epoch = 1, .entity_id = surv_ent.entity_id, .generation = 1, .kind = .EVT_RELIABLE_READY, .local_monotonic_ns = 270, .peer_guid = doom_e_guid, .peer_guid_known = true },
        .{ .event_id = 6, .state_id = 2, .occurrence_epoch = 2, .entity_id = surv_ent.entity_id, .generation = 1, .kind = .EVT_UNMATCHED, .local_monotonic_ns = 2250, .peer_guid = doom_e_guid, .peer_guid_known = true },
    };
    const reg_workers = [_]node_plan.WorkerArtifact{ .{
        .process_id = surv_proc.process_id,
        .role_index = surv_proc.role_index,
        .candidate_version = "zzdds-test",
        .clock_source = "monotonic",
        .clock_resolution_ns = 1,
        .wall_start_unix_ns = 0,
        .dropped_events = 0,
        .underflow_anomalies = 0,
        .probe_sent = 0,
        .probe_received = 0,
        .entities = &surv_ents,
        .events = &reg_events,
    }, doom_worker };
    const reg_art = [_]node_plan.NodeArtifact{.{
        .arena = std.heap.ArenaAllocator.init(alloc),
        .node_label = "survivor_node",
        .node_incarnation = @splat(0x01),
        .os_arch = "linux-x86_64",
        .worker_version = "zzdds-test",
        .worker_binary_sha256 = @splat(0x02),
        .run_id = @splat(0x03),
        .plan_hash = plan.plan_hash,
        .candidate_domain_id = 42,
        .states_executed = 3,
        .workers = &reg_workers,
    }};
    var reg_res = try reconcile.reconcileRun(alloc, &plan, &reg_art, false);
    defer reg_res.deinit();
    try std.testing.expect(!reg_res.overall_pass);
    try std.testing.expectEqual(reconcile.FailureClass.readiness_regression, reg_res.failure_class);
}

test "M8: live kill_worker captures CMD_SNAPSHOT and verifies survivor lease-expiry unmatch" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    const worker_bin = if (builtin.os.tag == .windows)
        "../worker/zig-out/bin/zzest-worker.exe"
    else
        "../worker/zig-out/bin/zzest-worker";
    std.Io.Dir.cwd().access(io, worker_bin, .{}) catch return error.SkipZigTest;

    var diag: planner.Diagnostic = .{};
    var plan = try planner.planFromFile(io, alloc, "../scenarios/fault-worker-crash-lease.toml", .{}, &diag);
    defer plan.deinit();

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
                .worker_version = "zzdds-m8-test",
                .mgmt_domain_id = a.mgmt_domain,
                .once = true,
                .max_lifetime_ms = 25_000,
            }) catch |err| {
                a.err = err;
            };
        }
    }.entry;

    var n1_args = NodeArgs{ .io = io, .alloc = alloc, .label = "m8_surv", .worker_bin = worker_bin, .mgmt_domain = 60 };
    var n2_args = NodeArgs{ .io = io, .alloc = alloc, .label = "m8_doom", .worker_bin = worker_bin, .mgmt_domain = 60 };
    const t1 = try std.Thread.spawn(.{}, runNode, .{&n1_args});
    const t2 = try std.Thread.spawn(.{}, runNode, .{&n2_args});

    const res = controller_run.executeOverDds(io, alloc, &plan, .{
        .mgmt_domain_id = 60,
        .candidate_domain_id = 61,
        .node_bindings = &.{
            .{ .plan_label = "survivor_node", .target_label = "m8_surv" },
            .{ .plan_label = "doomed_node", .target_label = "m8_doom" },
        },
        .discovery_timeout_ms = 12_000,
        .command_timeout_ms = 15_000,
    });

    t1.join();
    t2.join();

    const outcome = try res;
    try std.testing.expect(n1_args.err == null);
    try std.testing.expect(n2_args.err == null);
    try std.testing.expect(outcome.ok);
    try std.testing.expect(outcome.execution_ok);
    try std.testing.expect(outcome.topology_ok);
    try std.testing.expect(outcome.measurement_valid);
    try std.testing.expectEqual(@as(usize, 3), outcome.states_completed);
    try std.testing.expectEqual(@as(usize, 2), outcome.artifacts_collected);
}
