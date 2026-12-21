//! M1 configuration foundation tests: exact duration parsing, Layer 2 resource
//! resolution & QoS inheritance/provenance, Layer 3 scenario validation,
//! deterministic ExecutionPlan expansion, A05 pair counts, A06 scaling sweeps,
//! and A07 negative rejection cases.

const std = @import("std");
const zzdds = @import("zzdds");
const control = @import("zzest_control_lib");
const duration = control.duration;
const resources = control.resources;
const planner = control.planner;

const DISCOVERY_RESOURCES =
    \\schema_version = 1
    \\
    \\[qos_library.Discovery.qos_profile.ReliableVolatile.datawriter_qos.reliability]
    \\kind = "RELIABLE_RELIABILITY_QOS"
    \\
    \\[qos_library.Discovery.qos_profile.ReliableVolatile.datareader_qos.reliability]
    \\kind = "RELIABLE_RELIABILITY_QOS"
    \\
    \\[qos_library.Discovery.qos_profile.ReliableVolatile.datawriter_qos.durability]
    \\kind = "VOLATILE_DURABILITY_QOS"
    \\
    \\[qos_library.Discovery.qos_profile.ReliableVolatile.datareader_qos.durability]
    \\kind = "VOLATILE_DURABILITY_QOS"
    \\
    \\[domain_library.Discovery.domain.Test]
    \\domain_id = 42
    \\
    \\[domain_library.Discovery.domain.Test.register_type.Probe]
    \\type_ref = "zzest_types::Probe"
    \\
    \\[domain_library.Discovery.domain.Test.topic.Announcement]
    \\register_type_ref = "Probe"
    \\
    \\[application_library.Discovery.application.Writer.domain_participant.main]
    \\domain_ref = "Discovery::Test"
    \\
    \\[application_library.Discovery.application.Writer.domain_participant.main.publisher.pub.data_writer.endpoint]
    \\topic_ref = "Announcement"
    \\
    \\[application_library.Discovery.application.Writer.domain_participant.main.publisher.pub.data_writer.endpoint.datawriter_qos]
    \\base_name = "Discovery::ReliableVolatile"
    \\
    \\[application_library.Discovery.application.Reader.domain_participant.main]
    \\domain_ref = "Discovery::Test"
    \\
    \\[application_library.Discovery.application.Reader.domain_participant.main.subscriber.sub.data_reader.endpoint]
    \\topic_ref = "Announcement"
    \\
    \\[application_library.Discovery.application.Reader.domain_participant.main.subscriber.sub.data_reader.endpoint.datareader_qos]
    \\base_name = "Discovery::ReliableVolatile"
;

const DISCOVERY_JOIN =
    \\schema_version = 1
    \\name = "discovery-join"
    \\resource_files = ["discovery-resources.toml"]
    \\state_order = ["establish", "baseline", "join", "expanded", "leave", "recovery"]
    \\
    \\[run]
    \\timeout = "120s"
    \\repetitions = 5
    \\seed = 42
    \\
    \\[domain_bindings."Discovery::Test"]
    \\allocation = "reserved_per_run"
    \\
    \\[roles.writers]
    \\application_ref = "Discovery::Writer"
    \\count = 16
    \\node = "population"
    \\processes = "one_per_instance"
    \\initial_entities = "absent"
    \\
    \\[roles.observer]
    \\application_ref = "Discovery::Reader"
    \\count = 1
    \\node = "arrival"
    \\processes = "one_per_instance"
    \\initial_entities = "absent"
    \\
    \\[roles.joiners]
    \\application_ref = "Discovery::Reader"
    \\count = 1
    \\node = "arrival"
    \\processes = "one_per_instance"
    \\initial_entities = "absent"
    \\
    \\[measurement]
    \\clock = "local_monotonic"
    \\distributions = ["match_observation", "all_expected_matches", "reliable_ready"]
    \\retain_event_timestamps = true
    \\event_buffer_bytes_per_worker = 1048576
    \\resource_sample_period = "1s"
    \\
    \\[states.establish]
    \\members = ["writers", "observer"]
    \\entry = [{ operation = "create_and_enable", roles = ["writers", "observer"] }]
    \\completion = "expected_graph_ready"
    \\timeout = "30s"
    \\measure_entry = true
    \\
    \\[states.baseline]
    \\members = ["writers", "observer"]
    \\completion = "duration"
    \\duration = "2s"
    \\timeout = "5s"
    \\
    \\[states.join]
    \\members = ["writers", "observer", "joiners"]
    \\entry = [{ operation = "create_and_enable", roles = ["joiners"] }]
    \\completion = "expected_graph_ready"
    \\timeout = "30s"
    \\measure_entry = true
    \\
    \\[states.expanded]
    \\members = ["writers", "observer", "joiners"]
    \\completion = "duration"
    \\duration = "2s"
    \\timeout = "5s"
    \\
    \\[states.leave]
    \\members = ["writers", "observer", "joiners"]
    \\entry = [{ operation = "delete_application_entities", roles = ["joiners"] }]
    \\completion = "expected_graph_remaining"
    \\timeout = "30s"
    \\measure_entry = true
    \\
    \\[states.recovery]
    \\members = ["writers", "observer"]
    \\completion = "duration"
    \\duration = "2s"
    \\timeout = "5s"
;

test "duration: exact decimal units and edge cases" {
    try std.testing.expectEqual(@as(u64, 0), try duration.parseNs("0ns"));
    try std.testing.expectEqual(@as(u64, 1), try duration.parseNs("1ns"));
    try std.testing.expectEqual(@as(u64, 1_500), try duration.parseNs("1.5us"));
    try std.testing.expectEqual(@as(u64, 1_500_000), try duration.parseNs("1.500ms"));
    try std.testing.expectEqual(@as(u64, 2_000_000_000), try duration.parseNs("2s"));
    try std.testing.expectEqual(@as(u64, 90_000_000_000), try duration.parseNs("1.5min"));
    try std.testing.expectEqual(@as(u64, 6), try duration.parseNs("0.0000000001min"));

    try std.testing.expectError(error.NonPositiveDuration, duration.parsePositiveNs("0s"));
    try std.testing.expectError(error.NonPositiveDuration, duration.parsePositiveNs("0.000ms"));
    try std.testing.expectError(error.SubNanosecond, duration.parseNs("0.5ns"));
    try std.testing.expectError(error.SubNanosecond, duration.parseNs("0.0001us"));
    try std.testing.expectError(error.SubNanosecond, duration.parseNs("0.00000000001min"));
    try std.testing.expectError(error.InvalidDuration, duration.parseNs(""));
    try std.testing.expectError(error.InvalidDuration, duration.parseNs("10"));
    try std.testing.expectError(error.InvalidDuration, duration.parseNs("-1s"));
    try std.testing.expectError(error.InvalidDuration, duration.parseNs("+1s"));
    try std.testing.expectError(error.InvalidDuration, duration.parseNs("1e3ms"));
    try std.testing.expectError(error.InvalidDuration, duration.parseNs("inf"));
    try std.testing.expectError(error.InvalidDuration, duration.parseNs("1.s"));
    try std.testing.expectError(error.DurationOverflow, duration.parseNs("9223372036854775808ns"));
    try std.testing.expectError(error.DurationOverflow, duration.parseNs("9999999999999min"));
}

test "worked example: discovery-join expands 16 -> 32 -> 16 reliable pairs and 17 -> 18 -> 17 participants" {
    const alloc = std.testing.allocator;
    var diag: planner.Diagnostic = .{};
    var plan = try planner.planFromMemory(
        alloc,
        .{ .source_name = "discovery-join.toml", .bytes = DISCOVERY_JOIN },
        &.{.{ .source_name = "discovery-resources.toml", .bytes = DISCOVERY_RESOURCES }},
        .{},
        &diag,
    );
    defer plan.deinit();

    try std.testing.expectEqualStrings("discovery-join", plan.name);
    try std.testing.expectEqual(@as(u64, 120 * std.time.ns_per_s), plan.run_timeout_ns);
    try std.testing.expectEqual(@as(u32, 5), plan.repetitions);
    try std.testing.expectEqual(@as(u64, 42), plan.seed);
    try std.testing.expectEqual(@as(u32, 18), plan.budgets.total_processes);
    try std.testing.expectEqual(@as(u32, 18), plan.budgets.total_participants);
    try std.testing.expectEqual(@as(u32, 16), plan.budgets.total_writers);
    try std.testing.expectEqual(@as(u32, 2), plan.budgets.total_readers);
    try std.testing.expectEqual(@as(u64, 32), plan.budgets.peak_expected_pairs);

    // Roles sorted canonically: joiners, observer, writers
    try std.testing.expectEqual(@as(usize, 3), plan.roles.len);
    try std.testing.expectEqualStrings("joiners", plan.roles[0].name);
    try std.testing.expectEqualStrings("observer", plan.roles[1].name);
    try std.testing.expectEqualStrings("writers", plan.roles[2].name);

    // State expectations: establish(17,16) -> baseline(17,16) -> join(18,32) -> expanded(18,32) -> leave(17,16) -> recovery(17,16)
    const exp_parts = [_]u64{ 17, 17, 18, 18, 17, 17 };
    const exp_pairs = [_]u64{ 16, 16, 32, 32, 16, 16 };
    const exp_new = [_]u64{ 16, 0, 16, 0, 0, 0 };
    const exp_rem = [_]u64{ 0, 0, 0, 0, 16, 0 };
    const exp_per = [_]u64{ 0, 16, 16, 32, 16, 16 };
    try std.testing.expectEqual(@as(usize, 6), plan.states.len);
    for (plan.states, 0..) |st, i| {
        try std.testing.expectEqual(exp_parts[i], st.active_participants);
        try std.testing.expectEqual(exp_pairs[i], st.expected_pairs);
        try std.testing.expectEqual(exp_pairs[i], st.expected_reliable_pairs);
        try std.testing.expectEqual(exp_new[i], st.new_pairs);
        try std.testing.expectEqual(exp_rem[i], st.removed_pairs);
        try std.testing.expectEqual(exp_per[i], st.persistent_pairs);
    }

    // Verify QoS provenance attributes reliability & durability to Discovery::ReliableVolatile
    var saw_profile_reliability = false;
    var saw_default_history = false;
    for (plan.catalog.origins) |o| {
        if (std.mem.eql(u8, o.field, "reliability") and o.winner_kind == .profile) {
            try std.testing.expectEqualStrings("Discovery::ReliableVolatile", o.profile_name.?);
            try std.testing.expectEqualStrings("discovery-resources.toml", o.source_file.?);
            try std.testing.expect(o.location != null);
            saw_profile_reliability = true;
        }
        if (std.mem.eql(u8, o.field, "history_depth") and o.winner_kind == .default) {
            saw_default_history = true;
        }
    }
    try std.testing.expect(saw_profile_reliability);
    try std.testing.expect(saw_default_history);
}

test "canonical determinism: reordered TOML tables produce identical plan_hash" {
    const alloc = std.testing.allocator;
    const reordered_scenario =
        \\schema_version = 1
        \\name = "discovery-join"
        \\resource_files = ["discovery-resources.toml"]
        \\state_order = ["establish", "baseline", "join", "expanded", "leave", "recovery"]
        \\
        \\[states.recovery]
        \\members = ["observer", "writers"]
        \\completion = "duration"
        \\duration = "2s"
        \\timeout = "5s"
        \\
        \\[states.leave]
        \\members = ["joiners", "observer", "writers"]
        \\entry = [{ operation = "delete_application_entities", roles = ["joiners"] }]
        \\completion = "expected_graph_remaining"
        \\timeout = "30s"
        \\measure_entry = true
        \\
        \\[states.expanded]
        \\members = ["writers", "observer", "joiners"]
        \\completion = "duration"
        \\duration = "2s"
        \\timeout = "5s"
        \\
        \\[states.join]
        \\members = ["writers", "observer", "joiners"]
        \\entry = [{ operation = "create_and_enable", roles = ["joiners"] }]
        \\completion = "expected_graph_ready"
        \\timeout = "30s"
        \\measure_entry = true
        \\
        \\[states.baseline]
        \\members = ["writers", "observer"]
        \\completion = "duration"
        \\duration = "2s"
        \\timeout = "5s"
        \\
        \\[states.establish]
        \\members = ["writers", "observer"]
        \\entry = [{ operation = "create_and_enable", roles = ["writers", "observer"] }]
        \\completion = "expected_graph_ready"
        \\timeout = "30s"
        \\measure_entry = true
        \\
        \\[roles.joiners]
        \\application_ref = "Discovery::Reader"
        \\count = 1
        \\node = "arrival"
        \\processes = "one_per_instance"
        \\initial_entities = "absent"
        \\
        \\[roles.observer]
        \\application_ref = "Discovery::Reader"
        \\count = 1
        \\node = "arrival"
        \\processes = "one_per_instance"
        \\initial_entities = "absent"
        \\
        \\[roles.writers]
        \\application_ref = "Discovery::Writer"
        \\count = 16
        \\node = "population"
        \\processes = "one_per_instance"
        \\initial_entities = "absent"
        \\
        \\[domain_bindings."Discovery::Test"]
        \\allocation = "reserved_per_run"
        \\
        \\[measurement]
        \\clock = "local_monotonic"
        \\distributions = ["match_observation", "all_expected_matches", "reliable_ready"]
        \\retain_event_timestamps = true
        \\event_buffer_bytes_per_worker = 1048576
        \\resource_sample_period = "1s"
        \\
        \\[run]
        \\timeout = "120s"
        \\repetitions = 5
        \\seed = 42
    ;

    var d1: planner.Diagnostic = .{};
    var p1 = try planner.planFromMemory(
        alloc,
        .{ .source_name = "a.toml", .bytes = DISCOVERY_JOIN },
        &.{.{ .source_name = "r.toml", .bytes = DISCOVERY_RESOURCES }},
        .{},
        &d1,
    );
    defer p1.deinit();

    var d2: planner.Diagnostic = .{};
    var p2 = try planner.planFromMemory(
        alloc,
        .{ .source_name = "b.toml", .bytes = reordered_scenario },
        &.{.{ .source_name = "r.toml", .bytes = DISCOVERY_RESOURCES }},
        .{},
        &d2,
    );
    defer p2.deinit();

    try std.testing.expectEqualSlices(u8, &p1.plan_hash, &p2.plan_hash);
}

test "A06: independent participant-count and endpoint-count sweeps expand distinct graphs" {
    const alloc = std.testing.allocator;
    // Participant-count sweep: writers=32, joiners=2 -> establish=32, join=32*(1+2)=96, leave=32.
    var d1: planner.Diagnostic = .{};
    var p_part = try planner.planFromMemory(
        alloc,
        .{ .source_name = "discovery-join.toml", .bytes = DISCOVERY_JOIN },
        &.{.{ .source_name = "discovery-resources.toml", .bytes = DISCOVERY_RESOURCES }},
        .{
            .role_counts = &.{
                .{ .role_name = "writers", .count = 32 },
                .{ .role_name = "joiners", .count = 2 },
            },
        },
        &d1,
    );
    defer p_part.deinit();

    try std.testing.expectEqual(@as(u32, 35), p_part.budgets.total_processes);
    try std.testing.expectEqual(@as(u64, 32), p_part.states[0].expected_pairs);
    try std.testing.expectEqual(@as(u64, 96), p_part.states[2].expected_pairs);
    try std.testing.expectEqual(@as(u64, 32), p_part.states[4].expected_pairs);

    // Endpoint-count sweep: 2 writers per participant, 16 participants -> establish=32, join=64, leave=32.
    const two_endpoint_resources =
        \\schema_version = 1
        \\[qos_library.Discovery.qos_profile.ReliableVolatile.datawriter_qos.reliability]
        \\kind = "RELIABLE_RELIABILITY_QOS"
        \\[qos_library.Discovery.qos_profile.ReliableVolatile.datareader_qos.reliability]
        \\kind = "RELIABLE_RELIABILITY_QOS"
        \\[domain_library.Discovery.domain.Test.register_type.Probe]
        \\type_ref = "zzest_types::Probe"
        \\[domain_library.Discovery.domain.Test.topic.Announcement]
        \\register_type_ref = "Probe"
        \\[application_library.Discovery.application.Writer.domain_participant.main]
        \\domain_ref = "Discovery::Test"
        \\[application_library.Discovery.application.Writer.domain_participant.main.publisher.pub.data_writer.ep1]
        \\topic_ref = "Announcement"
        \\[application_library.Discovery.application.Writer.domain_participant.main.publisher.pub.data_writer.ep1.datawriter_qos]
        \\base_name = "Discovery::ReliableVolatile"
        \\[application_library.Discovery.application.Writer.domain_participant.main.publisher.pub.data_writer.ep2]
        \\topic_ref = "Announcement"
        \\[application_library.Discovery.application.Writer.domain_participant.main.publisher.pub.data_writer.ep2.datawriter_qos]
        \\base_name = "Discovery::ReliableVolatile"
        \\[application_library.Discovery.application.Reader.domain_participant.main]
        \\domain_ref = "Discovery::Test"
        \\[application_library.Discovery.application.Reader.domain_participant.main.subscriber.sub.data_reader.endpoint]
        \\topic_ref = "Announcement"
        \\[application_library.Discovery.application.Reader.domain_participant.main.subscriber.sub.data_reader.endpoint.datareader_qos]
        \\base_name = "Discovery::ReliableVolatile"
    ;
    var d2: planner.Diagnostic = .{};
    var p_ep = try planner.planFromMemory(
        alloc,
        .{ .source_name = "discovery-join.toml", .bytes = DISCOVERY_JOIN },
        &.{.{ .source_name = "two-ep.toml", .bytes = two_endpoint_resources }},
        .{},
        &d2,
    );
    defer p_ep.deinit();

    try std.testing.expectEqual(@as(u32, 18), p_ep.budgets.total_processes);
    try std.testing.expectEqual(@as(u32, 32), p_ep.budgets.total_writers);
    try std.testing.expectEqual(@as(u64, 32), p_ep.states[0].expected_pairs);
    try std.testing.expectEqual(@as(u64, 64), p_ep.states[2].expected_pairs);
    try std.testing.expectEqual(@as(u64, 32), p_ep.states[4].expected_pairs);
    // Compact RolePairEdge aggregates the 2 writers into 1 edge per role pair.
    try std.testing.expectEqual(@as(usize, 1), p_ep.states[0].edges.len);
    try std.testing.expectEqual(@as(u64, 2), p_ep.states[0].edges[0].pairs_per_instance_pair);
    try std.testing.expectEqual(@as(u64, 32), p_ep.states[0].edges[0].total_pairs);
    try std.testing.expect(!std.mem.eql(u8, &p_part.plan_hash, &p_ep.plan_hash));
}

test "QoS inheritance chain, presence vs explicit empty sequence, and CLI override" {
    const alloc = std.testing.allocator;
    const file_a =
        \\schema_version = 1
        \\[qos_library.Base.qos_profile.P0.datawriter_qos.reliability]
        \\kind = "RELIABLE_RELIABILITY_QOS"
        \\[qos_library.Base.qos_profile.P0.datawriter_qos.durability]
        \\kind = "TRANSIENT_LOCAL_DURABILITY_QOS"
        \\[qos_library.Base.qos_profile.P0.datawriter_qos.history]
        \\kind = "KEEP_LAST_HISTORY_QOS"
        \\depth = 8
        \\[qos_library.Base.qos_profile.P0.datawriter_qos.representation]
        \\value = ["XCDR2"]
    ;
    const file_b =
        \\schema_version = 1
        \\[qos_library.Derived.qos_profile.P1]
        \\base_name = "Base::P0"
        \\[qos_library.Derived.qos_profile.P1.datawriter_qos.durability]
        \\kind = "VOLATILE_DURABILITY_QOS"
        \\[domain_library.D.domain.T.register_type.P]
        \\type_ref = "zzest_types::Probe"
        \\[domain_library.D.domain.T.topic.A]
        \\register_type_ref = "P"
        \\[application_library.A.application.W.domain_participant.dp]
        \\domain_ref = "D::T"
        \\[application_library.A.application.W.domain_participant.dp.publisher.pub.data_writer.w]
        \\topic_ref = "A"
        \\[application_library.A.application.W.domain_participant.dp.publisher.pub.data_writer.w.datawriter_qos]
        \\base_name = "Derived::P1"
        \\[application_library.A.application.W.domain_participant.dp.publisher.pub.data_writer.w.datawriter_qos.history]
        \\depth = 4
    ;

    var diag: resources.Diagnostic = .{};
    var cat = try resources.resolveInputs(
        alloc,
        &.{
            .{ .source_name = "a.toml", .bytes = file_a },
            .{ .source_name = "b.toml", .bytes = file_b },
        },
        .{ .cli_writer_override = .{ .max_samples = 64 } },
        &diag,
    );
    defer cat.deinit();

    const w = cat.findApplication("A::W").?.participants[0].publishers[0].writers[0];
    try std.testing.expectEqual(zzdds.DDS.ReliabilityQosPolicyKind.RELIABLE_RELIABILITY_QOS, w.qos.reliability);
    try std.testing.expectEqual(zzdds.DDS.DurabilityQosPolicyKind.VOLATILE_DURABILITY_QOS, w.qos.durability);
    try std.testing.expectEqual(@as(i32, 4), w.qos.history_depth);
    try std.testing.expectEqual(@as(i32, 64), w.qos.max_samples);
    try std.testing.expectEqual(zzdds.qos_profiles.DataRepresentation.XCDR2, w.qos.data_representation);

    // Explicit empty representation sequence replaces inherited sequence and fails InvalidQos.
    const empty_rep =
        \\schema_version = 1
        \\[qos_library.Base.qos_profile.P0.datawriter_qos.representation]
        \\value = ["XCDR2"]
        \\[domain_library.D.domain.T.register_type.P]
        \\type_ref = "zzest_types::Probe"
        \\[domain_library.D.domain.T.topic.A]
        \\register_type_ref = "P"
        \\[application_library.A.application.W.domain_participant.dp]
        \\domain_ref = "D::T"
        \\[application_library.A.application.W.domain_participant.dp.publisher.pub.data_writer.w]
        \\topic_ref = "A"
        \\[application_library.A.application.W.domain_participant.dp.publisher.pub.data_writer.w.datawriter_qos]
        \\base_name = "Base::P0"
        \\[application_library.A.application.W.domain_participant.dp.publisher.pub.data_writer.w.datawriter_qos.representation]
        \\value = []
    ;
    try std.testing.expectError(error.InvalidQos, resources.resolveInputs(
        alloc,
        &.{.{ .source_name = "empty.toml", .bytes = empty_rep }},
        .{},
        &diag,
    ));
}

test "A07: unknown keys, duplicates across files, cycles, absent states, lifecycle errors, and impossible budgets fail" {
    const alloc = std.testing.allocator;
    var rdiag: resources.Diagnostic = .{};
    var pdiag: planner.Diagnostic = .{};

    // 1. Unknown key in resource file
    const bad_res_key =
        \\schema_version = 1
        \\bogus_field = 123
    ;
    try std.testing.expectError(error.UnknownField, resources.resolveInputs(
        alloc,
        &.{.{ .source_name = "bad.toml", .bytes = bad_res_key }},
        .{},
        &rdiag,
    ));

    // 2. Duplicate qualified profile across two resource files (source file order must not pick a winner)
    const dup_a =
        \\schema_version = 1
        \\[qos_library.L.qos_profile.P.datawriter_qos.reliability]
        \\kind = "RELIABLE_RELIABILITY_QOS"
    ;
    const dup_b =
        \\schema_version = 1
        \\[qos_library.L.qos_profile.P.datawriter_qos.reliability]
        \\kind = "BEST_EFFORT_RELIABILITY_QOS"
    ;
    try std.testing.expectError(error.DuplicateName, resources.resolveInputs(
        alloc,
        &.{
            .{ .source_name = "a.toml", .bytes = dup_a },
            .{ .source_name = "b.toml", .bytes = dup_b },
        },
        .{},
        &rdiag,
    ));

    // 3. Profile inheritance cycle
    const cycle_res =
        \\schema_version = 1
        \\[qos_library.L.qos_profile.A]
        \\base_name = "L::B"
        \\[qos_library.L.qos_profile.B]
        \\base_name = "L::A"
    ;
    try std.testing.expectError(error.ProfileCycle, resources.resolveInputs(
        alloc,
        &.{.{ .source_name = "cycle.toml", .bytes = cycle_res }},
        .{},
        &rdiag,
    ));

    // 4. Multiple-base syntax rejected (spec §4.3)
    const multi_base =
        \\schema_version = 1
        \\[qos_library.L.qos_profile.A]
        \\base_name = "L::B, L::C"
    ;
    try std.testing.expectError(error.UnsupportedFeature, resources.resolveInputs(
        alloc,
        &.{.{ .source_name = "multi.toml", .bytes = multi_base }},
        .{},
        &rdiag,
    ));

    // 5. Unsupported type_ref rejected
    const bad_type =
        \\schema_version = 1
        \\[domain_library.D.domain.T.register_type.Custom]
        \\type_ref = "other::UnknownType"
    ;
    try std.testing.expectError(error.UnsupportedType, resources.resolveInputs(
        alloc,
        &.{.{ .source_name = "badtype.toml", .bytes = bad_type }},
        .{},
        &rdiag,
    ));

    // 5b. Simple names with spaces/commas/semicolons rejected at definition time (consistent with qualified refs)
    const space_domain =
        \\schema_version = 1
        \\[domain_library.D.domain."Test Domain".register_type.P]
        \\type_ref = "zzest_types::Probe"
    ;
    try std.testing.expectError(error.InvalidName, resources.resolveInputs(
        alloc,
        &.{.{ .source_name = "spaced.toml", .bytes = space_domain }},
        .{},
        &rdiag,
    ));

    // 6. Absent state definition in state_order
    const absent_state =
        \\schema_version = 1
        \\name = "bad"
        \\resource_files = ["discovery-resources.toml"]
        \\state_order = ["establish", "missing_state"]
        \\[run]
        \\timeout = "60s"
        \\repetitions = 1
        \\seed = 1
        \\[domain_bindings."Discovery::Test"]
        \\allocation = "reserved_per_run"
        \\[roles.writers]
        \\application_ref = "Discovery::Writer"
        \\count = 1
        \\node = "n1"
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
    try std.testing.expectError(error.UnknownState, planner.planFromMemory(
        alloc,
        .{ .source_name = "s.toml", .bytes = absent_state },
        &.{.{ .source_name = "discovery-resources.toml", .bytes = DISCOVERY_RESOURCES }},
        .{},
        &pdiag,
    ));

    // 7. Creating an already-active role fails EntityAlreadyExists
    const double_create =
        \\schema_version = 1
        \\name = "bad"
        \\resource_files = ["discovery-resources.toml"]
        \\state_order = ["s1", "s2"]
        \\[run]
        \\timeout = "60s"
        \\repetitions = 1
        \\seed = 1
        \\[domain_bindings."Discovery::Test"]
        \\allocation = "reserved_per_run"
        \\[roles.writers]
        \\application_ref = "Discovery::Writer"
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
        \\members = ["writers"]
        \\entry = [{ operation = "create_and_enable", roles = ["writers"] }]
        \\completion = "expected_graph_ready"
        \\timeout = "10s"
        \\[states.s2]
        \\members = ["writers"]
        \\entry = [{ operation = "create_and_enable", roles = ["writers"] }]
        \\completion = "expected_graph_ready"
        \\timeout = "10s"
    ;
    try std.testing.expectError(error.EntityAlreadyExists, planner.planFromMemory(
        alloc,
        .{ .source_name = "s.toml", .bytes = double_create },
        &.{.{ .source_name = "discovery-resources.toml", .bytes = DISCOVERY_RESOURCES }},
        .{},
        &pdiag,
    ));

    // 8. Deleting an absent role fails EntityNotActive
    const del_absent =
        \\schema_version = 1
        \\name = "bad"
        \\resource_files = ["discovery-resources.toml"]
        \\state_order = ["s1"]
        \\[run]
        \\timeout = "60s"
        \\repetitions = 1
        \\seed = 1
        \\[domain_bindings."Discovery::Test"]
        \\allocation = "reserved_per_run"
        \\[roles.writers]
        \\application_ref = "Discovery::Writer"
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
        \\members = ["writers"]
        \\entry = [{ operation = "delete_application_entities", roles = ["writers"] }]
        \\completion = "expected_graph_remaining"
        \\timeout = "10s"
    ;
    try std.testing.expectError(error.EntityNotActive, planner.planFromMemory(
        alloc,
        .{ .source_name = "s.toml", .bytes = del_absent },
        &.{.{ .source_name = "discovery-resources.toml", .bytes = DISCOVERY_RESOURCES }},
        .{},
        &pdiag,
    ));

    // 9. Impossible budget fails BudgetExceeded before launch
    const over_budget =
        \\schema_version = 1
        \\name = "over-budget"
        \\resource_files = ["discovery-resources.toml"]
        \\state_order = ["s1"]
        \\[run]
        \\timeout = "60s"
        \\repetitions = 1
        \\seed = 1
        \\[domain_bindings."Discovery::Test"]
        \\allocation = "reserved_per_run"
        \\[roles.writers]
        \\application_ref = "Discovery::Writer"
        \\count = 16
        \\node = "n1"
        \\processes = "one_per_instance"
        \\initial_entities = "absent"
        \\[roles.observer]
        \\application_ref = "Discovery::Reader"
        \\count = 1
        \\node = "n1"
        \\processes = "one_per_instance"
        \\initial_entities = "absent"
        \\[measurement]
        \\clock = "local_monotonic"
        \\distributions = ["match_observation"]
        \\retain_event_timestamps = true
        \\event_buffer_bytes_per_worker = 2097152
        \\[limits]
        \\max_event_buffer_bytes_per_worker = 1048576
        \\[states.s1]
        \\members = ["writers", "observer"]
        \\entry = [{ operation = "create_and_enable", roles = ["writers", "observer"] }]
        \\completion = "expected_graph_ready"
        \\timeout = "10s"
    ;
    try std.testing.expectError(error.BudgetExceeded, planner.planFromMemory(
        alloc,
        .{ .source_name = "s.toml", .bytes = over_budget },
        &.{.{ .source_name = "discovery-resources.toml", .bytes = DISCOVERY_RESOURCES }},
        .{},
        &pdiag,
    ));

    // 10. Graph edge storage counts toward max_plan_bytes_per_node before full allocation
    const tight_plan_budget =
        \\schema_version = 1
        \\name = "tight-plan-budget"
        \\resource_files = ["discovery-resources.toml"]
        \\state_order = ["s1"]
        \\[run]
        \\timeout = "60s"
        \\repetitions = 1
        \\seed = 1
        \\[domain_bindings."Discovery::Test"]
        \\allocation = "reserved_per_run"
        \\[roles.writers]
        \\application_ref = "Discovery::Writer"
        \\count = 1
        \\node = "n1"
        \\processes = "one_per_instance"
        \\initial_entities = "absent"
        \\[roles.observer]
        \\application_ref = "Discovery::Reader"
        \\count = 1
        \\node = "n1"
        \\processes = "one_per_instance"
        \\initial_entities = "absent"
        \\[measurement]
        \\clock = "local_monotonic"
        \\distributions = ["match_observation"]
        \\retain_event_timestamps = true
        \\event_buffer_bytes_per_worker = 65536
        \\[limits]
        \\max_plan_bytes_per_node = 4400
        \\[states.s1]
        \\members = ["writers", "observer"]
        \\entry = [{ operation = "create_and_enable", roles = ["writers", "observer"] }]
        \\completion = "expected_graph_ready"
        \\timeout = "10s"
    ;
    try std.testing.expectError(error.BudgetExceeded, planner.planFromMemory(
        alloc,
        .{ .source_name = "tight.toml", .bytes = tight_plan_budget },
        &.{.{ .source_name = "discovery-resources.toml", .bytes = DISCOVERY_RESOURCES }},
        .{},
        &pdiag,
    ));
    try std.testing.expectEqual(@TypeOf(pdiag.phase).plan, pdiag.phase);
}

test "RxO matching: BEST_EFFORT writer does not match RELIABLE reader" {
    const alloc = std.testing.allocator;
    const rxo_res =
        \\schema_version = 1
        \\[qos_library.L.qos_profile.BE.datawriter_qos.reliability]
        \\kind = "BEST_EFFORT_RELIABILITY_QOS"
        \\[qos_library.L.qos_profile.REL.datareader_qos.reliability]
        \\kind = "RELIABLE_RELIABILITY_QOS"
        \\[domain_library.D.domain.T.register_type.P]
        \\type_ref = "zzest_types::Probe"
        \\[domain_library.D.domain.T.topic.A]
        \\register_type_ref = "P"
        \\[application_library.A.application.W.domain_participant.dp]
        \\domain_ref = "D::T"
        \\[application_library.A.application.W.domain_participant.dp.publisher.pub.data_writer.w]
        \\topic_ref = "A"
        \\[application_library.A.application.W.domain_participant.dp.publisher.pub.data_writer.w.datawriter_qos]
        \\base_name = "L::BE"
        \\[application_library.A.application.R.domain_participant.dp]
        \\domain_ref = "D::T"
        \\[application_library.A.application.R.domain_participant.dp.subscriber.sub.data_reader.r]
        \\topic_ref = "A"
        \\[application_library.A.application.R.domain_participant.dp.subscriber.sub.data_reader.r.datareader_qos]
        \\base_name = "L::REL"
    ;
    const rxo_scen =
        \\schema_version = 1
        \\name = "rxo-mismatch"
        \\resource_files = ["r.toml"]
        \\state_order = ["s1"]
        \\[run]
        \\timeout = "60s"
        \\repetitions = 1
        \\seed = 1
        \\[domain_bindings."D::T"]
        \\domain_id = 7
        \\[roles.w]
        \\application_ref = "A::W"
        \\count = 2
        \\node = "n1"
        \\processes = "one_per_instance"
        \\initial_entities = "absent"
        \\[roles.r]
        \\application_ref = "A::R"
        \\count = 2
        \\node = "n1"
        \\processes = "one_per_instance"
        \\initial_entities = "absent"
        \\[measurement]
        \\clock = "local_monotonic"
        \\distributions = ["match_observation"]
        \\retain_event_timestamps = true
        \\event_buffer_bytes_per_worker = 65536
        \\[states.s1]
        \\members = ["w", "r"]
        \\entry = [{ operation = "create_and_enable", roles = ["w", "r"] }]
        \\completion = "expected_graph_ready"
        \\timeout = "10s"
    ;
    var diag: planner.Diagnostic = .{};
    var plan = try planner.planFromMemory(
        alloc,
        .{ .source_name = "s.toml", .bytes = rxo_scen },
        &.{.{ .source_name = "r.toml", .bytes = rxo_res }},
        .{},
        &diag,
    );
    defer plan.deinit();
    try std.testing.expectEqual(@as(u64, 0), plan.states[0].expected_pairs);
}

test "planFromMemory cleans up cleanly on every allocation failure" {
    const Run = struct {
        fn run(a: std.mem.Allocator) !void {
            var diag: planner.Diagnostic = .{};
            var plan = try planner.planFromMemory(
                a,
                .{ .source_name = "discovery-join.toml", .bytes = DISCOVERY_JOIN },
                &.{.{ .source_name = "discovery-resources.toml", .bytes = DISCOVERY_RESOURCES }},
                .{},
                &diag,
            );
            defer plan.deinit();
            try std.testing.expectEqual(@as(u64, 32), plan.budgets.peak_expected_pairs);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Run.run, .{});
}

test "planFromFile resolves relative resource_files and matches in-memory plan_hash" {
    const alloc = std.testing.allocator;
    const io = std.Io.Threaded.global_single_threaded.io();

    var d_file: planner.Diagnostic = .{};
    var p_file = try planner.planFromFile(io, alloc, "../scenarios/discovery-join.toml", .{}, &d_file);
    defer p_file.deinit();

    var d_mem: planner.Diagnostic = .{};
    var p_mem = try planner.planFromMemory(
        alloc,
        .{ .source_name = "discovery-join.toml", .bytes = DISCOVERY_JOIN },
        &.{.{ .source_name = "discovery-resources.toml", .bytes = DISCOVERY_RESOURCES }},
        .{},
        &d_mem,
    );
    defer p_mem.deinit();

    try std.testing.expectEqualSlices(u8, &p_mem.plan_hash, &p_file.plan_hash);
    try std.testing.expectEqual(@as(u64, 32), p_file.budgets.peak_expected_pairs);

    // Negative planFromFile: resource-file resolution error preserves non-dangling sourceFile().
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    try tmp.dir.writeFile(io, .{ .sub_path = "bad-res.toml", .data = "schema_version = 1\nunknown_res_key = 1\n" });
    try tmp.dir.writeFile(io, .{ .sub_path = "bad-scen.toml", .data =
        \\schema_version = 1
        \\name = "bad-from-file"
        \\resource_files = ["bad-res.toml"]
        \\state_order = ["s1"]
        \\[run]
        \\timeout = "10s"
        \\repetitions = 1
        \\seed = 1
        \\[roles.w]
        \\application_ref = "A::W"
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
        \\completion = "duration"
        \\duration = "1s"
        \\timeout = "5s"
    });

    const bad_res_path = try std.fs.path.join(alloc, &.{ ".zig-cache", "tmp", &tmp.sub_path, "bad-res.toml" });
    defer alloc.free(bad_res_path);
    const bad_scen_path = try std.fs.path.join(alloc, &.{ ".zig-cache", "tmp", &tmp.sub_path, "bad-scen.toml" });
    defer alloc.free(bad_scen_path);
    const missing_path = try std.fs.path.join(alloc, &.{ ".zig-cache", "tmp", &tmp.sub_path, "does-not-exist.toml" });
    defer alloc.free(missing_path);

    var d_err: planner.Diagnostic = .{};
    try std.testing.expectError(error.UnknownField, planner.planFromFile(io, alloc, bad_scen_path, .{}, &d_err));
    try std.testing.expectEqualStrings(bad_res_path, d_err.sourceFile());

    // Missing scenario file reports phase = .io
    var d_io: planner.Diagnostic = .{};
    try std.testing.expectError(error.FileNotFound, planner.planFromFile(io, alloc, missing_path, .{}, &d_io));
    try std.testing.expectEqual(@TypeOf(d_io.phase).io, d_io.phase);
}

test "plan_hash changes on measurement or state mutation changes; duplicate [[states]] and double entry mutation fail" {
    const alloc = std.testing.allocator;
    var diag: planner.Diagnostic = .{};

    // 1. plan_hash sensitivity to retain_event_timestamps
    const alt_meas =
        \\schema_version = 1
        \\name = "discovery-join"
        \\resource_files = ["discovery-resources.toml"]
        \\state_order = ["establish"]
        \\[run]
        \\timeout = "60s"
        \\repetitions = 1
        \\seed = 1
        \\[domain_bindings."Discovery::Test"]
        \\allocation = "reserved_per_run"
        \\[roles.writers]
        \\application_ref = "Discovery::Writer"
        \\count = 1
        \\node = "n1"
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
    const alt_meas_false =
        \\schema_version = 1
        \\name = "discovery-join"
        \\resource_files = ["discovery-resources.toml"]
        \\state_order = ["establish"]
        \\[run]
        \\timeout = "60s"
        \\repetitions = 1
        \\seed = 1
        \\[domain_bindings."Discovery::Test"]
        \\allocation = "reserved_per_run"
        \\[roles.writers]
        \\application_ref = "Discovery::Writer"
        \\count = 1
        \\node = "n1"
        \\processes = "one_per_instance"
        \\initial_entities = "absent"
        \\[measurement]
        \\clock = "local_monotonic"
        \\distributions = ["match_observation"]
        \\retain_event_timestamps = false
        \\event_buffer_bytes_per_worker = 65536
        \\[states.establish]
        \\members = ["writers"]
        \\entry = [{ operation = "create_and_enable", roles = ["writers"] }]
        \\completion = "expected_graph_ready"
        \\timeout = "10s"
    ;
    var p_true = try planner.planFromMemory(alloc, .{ .source_name = "a.toml", .bytes = alt_meas }, &.{.{ .source_name = "r.toml", .bytes = DISCOVERY_RESOURCES }}, .{}, &diag);
    defer p_true.deinit();
    var p_false = try planner.planFromMemory(alloc, .{ .source_name = "b.toml", .bytes = alt_meas_false }, &.{.{ .source_name = "r.toml", .bytes = DISCOVERY_RESOURCES }}, .{}, &diag);
    defer p_false.deinit();
    try std.testing.expect(!std.mem.eql(u8, &p_true.plan_hash, &p_false.plan_hash));

    // 2. Duplicate state name in [[states]] array-of-tables rejected
    const dup_array_states =
        \\schema_version = 1
        \\name = "dup-states"
        \\resource_files = ["r.toml"]
        \\state_order = ["s1"]
        \\[run]
        \\timeout = "60s"
        \\repetitions = 1
        \\seed = 1
        \\[domain_bindings."Discovery::Test"]
        \\allocation = "reserved_per_run"
        \\[roles.writers]
        \\application_ref = "Discovery::Writer"
        \\count = 1
        \\node = "n1"
        \\processes = "one_per_instance"
        \\initial_entities = "absent"
        \\[measurement]
        \\clock = "local_monotonic"
        \\distributions = ["match_observation"]
        \\retain_event_timestamps = true
        \\event_buffer_bytes_per_worker = 65536
        \\[[states]]
        \\name = "s1"
        \\members = ["writers"]
        \\entry = [{ operation = "create_and_enable", roles = ["writers"] }]
        \\completion = "expected_graph_ready"
        \\timeout = "10s"
        \\[[states]]
        \\name = "s1"
        \\members = ["writers"]
        \\completion = "duration"
        \\duration = "1s"
        \\timeout = "10s"
    ;
    try std.testing.expectError(error.DuplicateState, planner.planFromMemory(
        alloc,
        .{ .source_name = "dup.toml", .bytes = dup_array_states },
        &.{.{ .source_name = "r.toml", .bytes = DISCOVERY_RESOURCES }},
        .{},
        &diag,
    ));

    // 3. Mutating the same role twice in one state's entry list rejected
    const double_mutate =
        \\schema_version = 1
        \\name = "double-mut"
        \\resource_files = ["r.toml"]
        \\state_order = ["s1"]
        \\[run]
        \\timeout = "60s"
        \\repetitions = 1
        \\seed = 1
        \\[domain_bindings."Discovery::Test"]
        \\allocation = "reserved_per_run"
        \\[roles.writers]
        \\application_ref = "Discovery::Writer"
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
        \\members = ["writers"]
        \\entry = [
        \\  { operation = "create_and_enable", roles = ["writers"] },
        \\  { operation = "delete_application_entities", roles = ["writers"] }
        \\]
        \\completion = "expected_graph_remaining"
        \\timeout = "10s"
    ;
    try std.testing.expectError(error.DuplicateEntryRole, planner.planFromMemory(
        alloc,
        .{ .source_name = "dm.toml", .bytes = double_mutate },
        &.{.{ .source_name = "r.toml", .bytes = DISCOVERY_RESOURCES }},
        .{},
        &diag,
    ));
}

test "RxO matching: durability and data_representation mismatches yield 0 pairs" {
    const w_ep = resources.Endpoint{
        .name = "w",
        .topic_ref = "T",
        .topic_name = "T",
        .type_ref = "zzest_types::Probe",
        .profile_ref = null,
        .qos = .{ .durability = .VOLATILE_DURABILITY_QOS, .data_representation = .XCDR1 },
    };
    const r_tl = resources.Endpoint{
        .name = "r",
        .topic_ref = "T",
        .topic_name = "T",
        .type_ref = "zzest_types::Probe",
        .profile_ref = null,
        .qos = .{ .durability = .TRANSIENT_LOCAL_DURABILITY_QOS, .data_representation = .XCDR1 },
    };
    const r_xcdr2 = resources.Endpoint{
        .name = "r",
        .topic_ref = "T",
        .topic_name = "T",
        .type_ref = "zzest_types::Probe",
        .profile_ref = null,
        .qos = .{ .durability = .VOLATILE_DURABILITY_QOS, .data_representation = .XCDR2 },
    };
    try std.testing.expect(!planner.endpointsMatch(w_ep, r_tl));
    try std.testing.expect(!planner.endpointsMatch(w_ep, r_xcdr2));
}
