//! M2b tests: bounded chunked artifact transfer (spec §7.4, A13) and live
//! `zzest.control.v1` DDS management plane orchestration (`zzest-node` + `zzest run`).

const std = @import("std");
const common = @import("zzest_common");
const control = @import("zzest_control_lib");
const xfer = control.artifact_transfer;
const codec = control.control_codec;
const planner = control.planner;
const node_daemon = control.node_daemon;
const controller_run = control.controller_run;
const bundle = control.bundle;
const ctrl = codec.types;

const RUN_ID: [16]u8 = .{ 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16 };

test "ArtifactSender/ArtifactReceiver: multi-window transfer, duplicates, out-of-order, and SHA-256 verification" {
    const alloc = std.testing.allocator;

    // 10 chunks (~300 KiB) exercises > MAX_WINDOW_CHUNKS (8) sliding window!
    const total_len: usize = xfer.MAX_CHUNK_BYTES * 9 + 1234;
    const payload = try alloc.alloc(u8, total_len);
    defer alloc.free(payload);
    for (payload, 0..) |*b, i| b.* = @truncate((i *% 31 +% 7) & 0xff);

    var sender = try xfer.ArtifactSender.init(42, "worker_events.cdr1", 1, 1, payload, 1024 * 1024);
    try std.testing.expectEqual(@as(u64, total_len), sender.totalBytes());

    const hdr = ctrl.ControlHeader{
        .protocol_major = common.frame.PROTOCOL_MAJOR,
        .protocol_minor = common.frame.PROTOCOL_MINOR,
        .run_id = .{ .value = RUN_ID },
        .command_id = 42,
    };

    // First window emits exactly MAX_WINDOW_CHUNKS (8) chunks and then blocks until ACK.
    var window1: [xfer.MAX_WINDOW_CHUNKS]ctrl.ArtifactChunk = undefined;
    for (&window1) |*slot| {
        slot.* = sender.nextChunk(RUN_ID, hdr) orelse return error.ExpectedChunk;
    }
    try std.testing.expectEqual(@as(?ctrl.ArtifactChunk, null), sender.nextChunk(RUN_ID, hdr));
    try std.testing.expectEqual(@as(usize, xfer.MAX_WINDOW_CHUNKS), sender.inFlightChunks());

    var receiver = try xfer.ArtifactReceiver.init(alloc, &window1[0], 1024 * 1024);
    defer receiver.deinit();

    // Deliver chunk 1 out-of-order before chunk 0: contiguous offset stays 0.
    try std.testing.expectEqual(@as(u64, 0), try receiver.onChunk(&window1[1]));
    // Deliver chunk 0 -> contiguous offset jumps across chunks 0 and 1!
    try std.testing.expectEqual(@as(u64, xfer.MAX_CHUNK_BYTES * 2), try receiver.onChunk(&window1[0]));
    // Duplicate delivery of chunk 1 is idempotent.
    try std.testing.expectEqual(@as(u64, xfer.MAX_CHUNK_BYTES * 2), try receiver.onChunk(&window1[1]));

    // Deliver rest of window 1.
    var acked: u64 = 0;
    for (window1[2..]) |*c| {
        acked = try receiver.onChunk(c);
    }
    try std.testing.expectEqual(@as(u64, xfer.MAX_CHUNK_BYTES * 8), acked);
    try sender.onAck(acked);
    try std.testing.expectEqual(@as(usize, 0), sender.inFlightChunks());

    // Remaining 2 chunks finish the transfer.
    while (sender.nextChunk(RUN_ID, hdr)) |c| {
        acked = try receiver.onChunk(&c);
    }
    try sender.onAck(acked);
    try std.testing.expect(sender.isFullyAcked());
    try std.testing.expect(receiver.isComplete());

    const verified = try receiver.verifyComplete();
    try std.testing.expectEqualSlices(u8, payload, verified);
}

test "ArtifactReceiver rejects corruption, budget overflow, path traversal, and 0-byte works" {
    const alloc = std.testing.allocator;
    const hdr = ctrl.ControlHeader{ .protocol_major = 1, .run_id = .{ .value = RUN_ID }, .command_id = 1 };

    // Reserved / traversal names rejected
    try std.testing.expectError(error.InvalidArtifactName, xfer.ArtifactSender.init(1, "COMPLETE", 1, 1, "abc", 1024));
    try std.testing.expectError(error.InvalidArtifactName, xfer.ArtifactSender.init(1, "../bad", 1, 1, "abc", 1024));
    try std.testing.expectError(error.BudgetExceeded, xfer.ArtifactSender.init(1, "ok.bin", 1, 1, "abcdef", 4));

    // Corrupted payload fails SHA-256 verification
    var s = try xfer.ArtifactSender.init(9, "sample.bin", 1, 1, "hello-world", 1024);
    var c = s.nextChunk(RUN_ID, hdr).?;
    c.data.buf[0] ^= 0xff;
    var r = try xfer.ArtifactReceiver.init(alloc, &c, 1024);
    defer r.deinit();
    _ = try r.onChunk(&c);
    try std.testing.expectError(error.HashMismatch, r.verifyComplete());

    // 0-byte artifact succeeds cleanly
    var s0 = try xfer.ArtifactSender.init(10, "empty.log", 1, 1, "", 1024);
    const c0 = s0.nextChunk(RUN_ID, hdr).?;
    var r0 = try xfer.ArtifactReceiver.init(alloc, &c0, 1024);
    defer r0.deinit();
    const ack0 = try r0.onChunk(&c0);
    try s0.onAck(ack0);
    try std.testing.expect(s0.isFullyAcked());
    const v0 = try r0.verifyComplete();
    try std.testing.expectEqual(@as(usize, 0), v0.len);
}

test "Live zzest.control.v1 DDS management plane: 2 nodes, full state lifecycle, artifact transfer, and bundle" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    // Create a dummy preinstalled worker binary to hash for NodeStatus advertisement.
    try tmp.dir.writeFile(io, .{ .sub_path = "dummy-worker.bin", .data = "zzest-worker-test-binary" });
    const worker_path = try std.fs.path.join(alloc, &.{ ".zig-cache", "tmp", &tmp.sub_path, "dummy-worker.bin" });
    defer alloc.free(worker_path);
    const bundle_dir = try std.fs.path.join(alloc, &.{ ".zig-cache", "tmp", &tmp.sub_path, "bundle" });
    defer alloc.free(bundle_dir);

    // Build a minimal 2-node scenario (population + arrival) with short durations.
    const res_toml =
        \\schema_version = 1
        \\[qos_library.Discovery.qos_profile.RV.datawriter_qos.reliability]
        \\kind = "RELIABLE_RELIABILITY_QOS"
        \\[qos_library.Discovery.qos_profile.RV.datareader_qos.reliability]
        \\kind = "RELIABLE_RELIABILITY_QOS"
        \\[domain_library.Discovery.domain.Test.register_type.Probe]
        \\type_ref = "zzest_types::Probe"
        \\[domain_library.Discovery.domain.Test.topic.Announcement]
        \\register_type_ref = "Probe"
        \\[application_library.Discovery.application.W.domain_participant.main]
        \\domain_ref = "Discovery::Test"
        \\[application_library.Discovery.application.W.domain_participant.main.publisher.pub.data_writer.ep]
        \\topic_ref = "Announcement"
        \\[application_library.Discovery.application.W.domain_participant.main.publisher.pub.data_writer.ep.datawriter_qos]
        \\base_name = "Discovery::RV"
        \\[application_library.Discovery.application.R.domain_participant.main]
        \\domain_ref = "Discovery::Test"
        \\[application_library.Discovery.application.R.domain_participant.main.subscriber.sub.data_reader.ep]
        \\topic_ref = "Announcement"
        \\[application_library.Discovery.application.R.domain_participant.main.subscriber.sub.data_reader.ep.datareader_qos]
        \\base_name = "Discovery::RV"
    ;
    const scen_toml =
        \\schema_version = 1
        \\name = "m2b-mgmt-test"
        \\resource_files = ["r.toml"]
        \\state_order = ["establish", "steady"]
        \\[run]
        \\timeout = "30s"
        \\repetitions = 1
        \\seed = 7
        \\[domain_bindings."Discovery::Test"]
        \\allocation = "reserved_per_run"
        \\[roles.writers]
        \\application_ref = "Discovery::W"
        \\count = 2
        \\node = "population"
        \\processes = "one_per_instance"
        \\initial_entities = "absent"
        \\[roles.observer]
        \\application_ref = "Discovery::R"
        \\count = 1
        \\node = "arrival"
        \\processes = "one_per_instance"
        \\initial_entities = "absent"
        \\[measurement]
        \\clock = "local_monotonic"
        \\distributions = ["match_observation"]
        \\retain_event_timestamps = true
        \\event_buffer_bytes_per_worker = 65536
        \\[states.establish]
        \\members = ["writers", "observer"]
        \\entry = [{ operation = "create_and_enable", roles = ["writers", "observer"] }]
        \\completion = "expected_graph_ready"
        \\timeout = "10s"
        \\measure_entry = true
        \\[states.steady]
        \\members = ["writers", "observer"]
        \\completion = "duration"
        \\duration = "50ms"
        \\timeout = "5s"
    ;

    var diag: planner.Diagnostic = .{};
    var plan = try planner.planFromMemory(
        alloc,
        .{ .source_name = "s.toml", .bytes = scen_toml },
        &.{.{ .source_name = "r.toml", .bytes = res_toml }},
        .{},
        &diag,
    );
    defer plan.deinit();

    // Management domain == candidate domain must fail before DDS setup (spec §5).
    try std.testing.expectError(error.ManagementCandidateDomainCollision, controller_run.executeOverDds(io, alloc, &plan, .{
        .mgmt_domain_id = 180,
        .candidate_domain_id = 180,
        .dry_run = true,
    }));
    // Non-dry-run requires CAP_WORKER_EXEC nodes; with no worker-exec nodes present it times out cleanly.
    try std.testing.expectError(error.NodeDiscoveryTimeout, controller_run.executeOverDds(io, alloc, &plan, .{
        .mgmt_domain_id = 180,
        .candidate_domain_id = 181,
        .discovery_timeout_ms = 200,
        .dry_run = false,
    }));

    // Launch two live zzest-node serve threads on management domain 180 (in dry-run mode).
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
                .dry_run = true,
                .once = true,
                .max_lifetime_ms = 15_000,
            }) catch |e| {
                a.err = e;
            };
        }
    };

    var n1 = NodeThreadArgs{ .io = io, .alloc = alloc, .label = "population", .worker_path = worker_path, .mgmt_domain = 180 };
    var n2 = NodeThreadArgs{ .io = io, .alloc = alloc, .label = "arrival", .worker_path = worker_path, .mgmt_domain = 180 };
    var res: controller_run.RunResult = undefined;
    {
        const th1 = try std.Thread.spawn(.{}, Runner.run, .{&n1});
        defer th1.join();
        const th2 = try std.Thread.spawn(.{}, Runner.run, .{&n2});
        defer th2.join();

        res = try controller_run.executeOverDds(io, alloc, &plan, .{
            .mgmt_domain_id = 180,
            .candidate_domain_id = 181,
            .discovery_timeout_ms = 10_000,
            .command_timeout_ms = 5_000,
            .artifact_dir = bundle_dir,
            .dry_run = true,
        });
    }
    try std.testing.expectEqual(@as(?anyerror, null), n1.err);
    try std.testing.expectEqual(@as(?anyerror, null), n2.err);
    try std.testing.expect(res.ok);
    try std.testing.expectEqual(@as(usize, 2), res.states_completed);
    try std.testing.expectEqual(@as(usize, 2), res.artifacts_collected);
    try std.testing.expect(res.stats.commands_sent >= 12);
    try std.testing.expect(res.stats.chunks_received >= 2);
    try std.testing.expectEqual(bundle.BundleStatus.complete, try bundle.inspectStatus(io, alloc, bundle_dir));
}

test "M2: long-lived NodeEndpoint accepts > 64 distinct keyed ArtifactChunk run_ids" {
    const io = std.testing.io;
    const alloc = std.testing.allocator;

    var ctrl_ep = try control.mgmt_dds.ControllerEndpoint.init(alloc, 182);
    defer ctrl_ep.deinit();
    var node_ep = try control.mgmt_dds.NodeEndpoint.init(alloc, 182);
    defer node_ep.deinit();

    // Wait for management endpoints to match.
    const match_deadline = common.clock.monotonicNs(io) + 10 * std.time.ns_per_s;
    while (!ctrl_ep.managementReady(1)) {
        try std.testing.expect(common.clock.monotonicNs(io) < match_deadline);
        const pause = std.Io.Clock.Duration{ .raw = .{ .nanoseconds = 10 * std.time.ns_per_ms }, .clock = .awake };
        pause.sleep(io) catch {};
    }

    // Write 80 distinct keyed ArtifactChunk instances (> the previous 64-instance cap).
    const total_instances: usize = 80;
    const write_deadline = common.clock.monotonicNs(io) + 10 * std.time.ns_per_s;
    var received: usize = 0;
    var out_chk: ctrl.ArtifactChunk = .{};
    for (0..total_instances) |i| {
        var run_id: [16]u8 = @splat(0);
        std.mem.writeInt(u64, run_id[0..8], @intCast(i + 1), .little);
        const chk = ctrl.ArtifactChunk{
            .run_id = .{ .value = run_id },
            .transfer_id = @intCast(i + 1),
            .header = .{
                .protocol_major = common.frame.PROTOCOL_MAJOR,
                .protocol_minor = common.frame.PROTOCOL_MINOR,
                .controller_incarnation = .{ .value = @splat(1) },
                .run_id = .{ .value = run_id },
                .node_incarnation = .{ .value = @splat(2) },
                .process_id = 0,
                .state_id = 0,
                .occurrence_epoch = 0,
                .command_id = @intCast(i + 1),
            },
            .artifact_id = try codec.makeBoundedStr(64, "node_plan.zznp"),
            .artifact_kind = 2,
            .schema_version = 1,
            .total_bytes = 4,
            .artifact_sha256 = .{ .value = @splat(0) },
            .chunk_index = 0,
            .chunk_offset = 0,
            .data = try codec.makeBoundedStr(codec.MAX_CHUNK_BYTES, "test"),
        };
        try ctrl_ep.writeChunk(io, chk, write_deadline);
        while (try node_ep.takeChunk(&out_chk)) {
            received += 1;
        }
    }

    const drain_deadline = common.clock.monotonicNs(io) + 5 * std.time.ns_per_s;
    while (received < total_instances and common.clock.monotonicNs(io) < drain_deadline) {
        if (try node_ep.takeChunk(&out_chk)) {
            received += 1;
        } else {
            const pause = std.Io.Clock.Duration{ .raw = .{ .nanoseconds = 10 * std.time.ns_per_ms }, .clock = .awake };
            pause.sleep(io) catch {};
        }
    }
    try std.testing.expectEqual(total_instances, received);
}
