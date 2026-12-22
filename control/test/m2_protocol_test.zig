//! M2a deterministic protocol, wire codec, idempotency, preemption, partial-apply,
//! deadline-race, and artifact-bundle tests (spec §6, §7, §10, §11, A08, A09).

const std = @import("std");
const common = @import("zzest_common");
const control = @import("zzest_control_lib");
const codec = control.control_codec;
const ctrl = codec.types;
const proto = control.protocol;
const bundle = control.bundle;

const CTRL_ID: [16]u8 = .{ 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16 };
const RUN_ID: [16]u8 = .{ 0xaa, 0xbb, 0xcc, 0xdd, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12 };
const NODE_ID: [16]u8 = .{ 0x10, 0x20, 0x30, 0x40, 0x50, 0x60, 0x70, 0x80, 1, 2, 3, 4, 5, 6, 7, 8 };
const PLAN_HASH: [32]u8 = @splat(0x5a);

fn baseHeader(cmd_id: u64, state_id: u32, epoch: u64) ctrl.ControlHeader {
    return .{
        .protocol_major = common.frame.PROTOCOL_MAJOR,
        .protocol_minor = common.frame.PROTOCOL_MINOR,
        .controller_incarnation = .{ .value = CTRL_ID },
        .run_id = .{ .value = RUN_ID },
        .node_incarnation = .{ .value = NODE_ID },
        .process_id = 1,
        .state_id = state_id,
        .occurrence_epoch = epoch,
        .command_id = cmd_id,
    };
}

fn makeCmd(kind: ctrl.ControlCommandKind, cmd_id: u64, state_id: u32, epoch: u64) ctrl.ControlCommand {
    return proto.makeCommand(.{
        .run_id = .{ .value = RUN_ID },
        .node_incarnation = .{ .value = NODE_ID },
        .process_id = 1,
        .header = baseHeader(cmd_id, state_id, epoch),
        .kind = kind,
        .plan_hash = .{ .value = PLAN_HASH },
        .deadline_ms = 5_000,
        .mutate = (kind == .CMD_APPLY),
    });
}

test "zzest_control CDR1-LE roundtrip, trailing-byte, and enum validation" {
    var buf: [4096]u8 = undefined;

    // 1. NodeStatus roundtrip
    const ns = ctrl.NodeStatus{
        .node_incarnation = .{ .value = NODE_ID },
        .protocol_major = 1,
        .protocol_minor = 0,
        .availability = .NODE_AVAILABLE,
        .node_label = try codec.makeBoundedStr(64, "population"),
        .os_arch = try codec.makeBoundedStr(64, "linux-x86_64"),
        .worker_version = try codec.makeBoundedStr(128, "zzdds-v0.4.1"),
        .worker_binary_sha256 = .{ .value = PLAN_HASH },
        .capabilities_mask = 0x7,
        .local_monotonic_ns = 123_456_789,
    };
    const ns_bytes = try codec.encode(ctrl.NodeStatus, &ns, &buf);
    const ns_dec = try codec.decode(ctrl.NodeStatus, ns_bytes);
    try std.testing.expectEqual(ctrl.NodeAvailability.NODE_AVAILABLE, ns_dec.availability);
    try std.testing.expectEqualStrings("population", ns_dec.node_label.slice());

    // Trailing bytes rejected
    var with_extra: [4097]u8 = undefined;
    @memcpy(with_extra[0..ns_bytes.len], ns_bytes);
    with_extra[ns_bytes.len] = 0x00;
    try std.testing.expectError(error.TrailingBytes, codec.decode(ctrl.NodeStatus, with_extra[0 .. ns_bytes.len + 1]));

    // Invalid enum discriminant rejected
    var bad_ns = ns;
    bad_ns.availability = @fromBackingInt(99);
    const bad_ns_bytes = try codec.encode(ctrl.NodeStatus, &bad_ns, &buf);
    try std.testing.expectError(error.InvalidEnumValue, codec.decode(ctrl.NodeStatus, bad_ns_bytes));

    // 2. ControlCommand roundtrip & payload hash sensitivity
    const cmd = makeCmd(.CMD_APPLY, 42, 1, 1);
    const cmd_bytes = try codec.encode(ctrl.ControlCommand, &cmd, &buf);
    const cmd_dec = try codec.decode(ctrl.ControlCommand, cmd_bytes);
    try std.testing.expectEqual(ctrl.ControlCommandKind.CMD_APPLY, cmd_dec.kind);
    try std.testing.expectEqualSlices(u8, &cmd.payload_hash.value, &cmd_dec.payload_hash.value);

    // 3. ControlEvent roundtrip
    const ev = ctrl.ControlEvent{
        .run_id = .{ .value = RUN_ID },
        .node_incarnation = .{ .value = NODE_ID },
        .process_id = 1,
        .header = baseHeader(42, 1, 1),
        .kind = .EVT_ACK_APPLIED,
        .ref_command_id = 42,
        .worker_state = .STATE_EXECUTING,
        .matched_count = 16,
        .ready_count = 16,
    };
    const ev_bytes = try codec.encode(ctrl.ControlEvent, &ev, &buf);
    const ev_dec = try codec.decode(ctrl.ControlEvent, ev_bytes);
    try std.testing.expectEqual(ctrl.ControlEventKind.EVT_ACK_APPLIED, ev_dec.kind);
    try std.testing.expectEqual(@as(u32, 16), ev_dec.ready_count);

    // 4. ArtifactChunk roundtrip
    var chunk = ctrl.ArtifactChunk{
        .run_id = .{ .value = RUN_ID },
        .transfer_id = 7,
        .header = baseHeader(99, 0, 0),
        .artifact_id = try codec.makeBoundedStr(64, "worker_1.events"),
        .artifact_kind = 1,
        .schema_version = 1,
        .total_bytes = 5,
        .artifact_sha256 = .{ .value = PLAN_HASH },
        .chunk_index = 0,
        .chunk_offset = 0,
    };
    chunk.data = try codec.makeBoundedStr(32768, "hello");
    const chunk_bytes = try codec.encode(ctrl.ArtifactChunk, &chunk, &buf);
    const chunk_dec = try codec.decode(ctrl.ArtifactChunk, chunk_bytes);
    try std.testing.expectEqualStrings("hello", chunk_dec.data.slice());
}

test "A08: full lifecycle, duplicate command idempotency, and command-ID conflict rejection" {
    var target = proto.TargetProtocol.init(.{
        .controller_incarnation = CTRL_ID,
        .run_id = RUN_ID,
        .node_incarnation = NODE_ID,
        .process_id = 1,
        .plan_hash = PLAN_HASH,
        .run_deadline_ns = 100 * std.time.ns_per_s,
        .initial_state = .STATE_CONFIGURING,
    });

    // LAUNCH transitions CONFIGURING -> IDLE
    const launch = makeCmd(.CMD_LAUNCH, 1, 0, 0);
    const d_launch = target.handleCommand(&launch, 100);
    try std.testing.expectEqual(ctrl.ControlEventKind.EVT_ACK_APPLIED, d_launch.event_kind);
    try std.testing.expectEqual(ctrl.WorkerLifecycleState.STATE_IDLE, target.lifecycle);
    try std.testing.expect(d_launch.should_execute);

    // PREPARE -> ARM -> APPLY
    const prep = makeCmd(.CMD_PREPARE, 2, 1, 1);
    try std.testing.expectEqual(ctrl.ControlEventKind.EVT_ACK_APPLIED, target.handleCommand(&prep, 200).event_kind);

    const arm = makeCmd(.CMD_ARM, 3, 1, 1);
    try std.testing.expectEqual(ctrl.ControlEventKind.EVT_ACK_APPLIED, target.handleCommand(&arm, 300).event_kind);

    const apply = makeCmd(.CMD_APPLY, 4, 1, 1);
    const d_apply = target.handleCommand(&apply, 400);
    try std.testing.expectEqual(ctrl.ControlEventKind.EVT_ACK_RECEIVED, d_apply.event_kind);
    try std.testing.expect(d_apply.should_execute);

    // Duplicate APPLY while in-flight does NOT re-execute mutation
    const d_apply_dup_inflight = target.handleCommand(&apply, 450);
    try std.testing.expectEqual(ctrl.ControlEventKind.EVT_ACK_RECEIVED, d_apply_dup_inflight.event_kind);
    try std.testing.expect(!d_apply_dup_inflight.should_execute);
    try std.testing.expect(d_apply_dup_inflight.duplicate_cached);

    // Housekeeping QUERY_STATUS is allowed during in-flight APPLY without mutating state
    const q = makeCmd(.CMD_QUERY_STATUS, 5, 1, 1);
    const d_q = target.handleCommand(&q, 460);
    try std.testing.expectEqual(ctrl.ControlEventKind.EVT_STATUS_REPLY, d_q.event_kind);
    try std.testing.expectEqual(ctrl.WorkerLifecycleState.STATE_EXECUTING, d_q.worker_state);
    try std.testing.expect(!d_q.should_execute);

    // Finish APPLY (mutates once)
    const d_done = try target.finishApply(true, true);
    try std.testing.expectEqual(ctrl.ControlEventKind.EVT_ACK_APPLIED, d_done.event_kind);
    try std.testing.expectEqual(@as(u64, 1), target.mutation_count);

    // Duplicate APPLY retransmission after completion returns cached EVT_ACK_APPLIED without re-mutating!
    const d_apply_replay = target.handleCommand(&apply, 500);
    try std.testing.expectEqual(ctrl.ControlEventKind.EVT_ACK_APPLIED, d_apply_replay.event_kind);
    try std.testing.expect(!d_apply_replay.should_execute);
    try std.testing.expect(d_apply_replay.duplicate_cached);
    try std.testing.expectEqual(@as(u64, 1), target.mutation_count);

    // Reusing command_id=4 with different content is a protocol error!
    var conflicting = makeCmd(.CMD_APPLY, 4, 1, 1);
    conflicting.expected_peers = 999;
    conflicting.payload_hash.value = codec.computeCommandPayloadHash(&conflicting);
    const d_conflict = target.handleCommand(&conflicting, 510);
    try std.testing.expectEqual(ctrl.ControlEventKind.EVT_ACK_REJECTED, d_conflict.event_kind);
    try std.testing.expectEqual(proto.RejectReason.command_id_conflict, d_conflict.reason);

    // Complete state -> END_STATE -> FINALIZE
    try target.markStateComplete();
    const end_st = makeCmd(.CMD_END_STATE, 6, 1, 1);
    try std.testing.expectEqual(ctrl.ControlEventKind.EVT_ACK_APPLIED, target.handleCommand(&end_st, 600).event_kind);
    try std.testing.expectEqual(ctrl.WorkerLifecycleState.STATE_IDLE, target.lifecycle);

    // Stale epoch <= last_ended_epoch rejected
    const stale_prep = makeCmd(.CMD_PREPARE, 7, 2, 1);
    const d_stale = target.handleCommand(&stale_prep, 700);
    try std.testing.expectEqual(ctrl.ControlEventKind.EVT_ACK_REJECTED, d_stale.event_kind);
    try std.testing.expectEqual(proto.RejectReason.stale_epoch, d_stale.reason);

    const fin = makeCmd(.CMD_FINALIZE, 8, 0, 0);
    try std.testing.expectEqual(ctrl.ControlEventKind.EVT_ACK_APPLIED, target.handleCommand(&fin, 800).event_kind);
    try std.testing.expectEqual(ctrl.WorkerLifecycleState.STATE_EXITED, target.lifecycle);
}

test "A08: stale incarnations, out-of-order frames, preemptive CANCEL, and deadline races" {
    var target = proto.TargetProtocol.init(.{
        .controller_incarnation = CTRL_ID,
        .run_id = RUN_ID,
        .node_incarnation = NODE_ID,
        .process_id = 1,
        .plan_hash = PLAN_HASH,
        .run_deadline_ns = 10 * std.time.ns_per_s,
    });

    // Stale controller incarnation rejected
    var stale_ctrl = makeCmd(.CMD_PREPARE, 1, 1, 1);
    stale_ctrl.header.controller_incarnation.value[0] ^= 0xff;
    stale_ctrl.payload_hash.value = codec.computeCommandPayloadHash(&stale_ctrl);
    const d_sc = target.handleCommand(&stale_ctrl, 100);
    try std.testing.expectEqual(ctrl.ControlEventKind.EVT_ACK_REJECTED, d_sc.event_kind);
    try std.testing.expectEqual(proto.RejectReason.stale_incarnation, d_sc.reason);

    // Out-of-order APPLY before PREPARE/ARM rejected
    const early_apply = makeCmd(.CMD_APPLY, 2, 1, 1);
    const d_oo = target.handleCommand(&early_apply, 100);
    try std.testing.expectEqual(ctrl.ControlEventKind.EVT_ACK_REJECTED, d_oo.event_kind);
    try std.testing.expectEqual(proto.RejectReason.out_of_order, d_oo.reason);

    // Prepare -> Arm -> Stuck Apply -> Preemptive CANCEL
    const prep = makeCmd(.CMD_PREPARE, 3, 1, 1);
    _ = target.handleCommand(&prep, 100);
    const arm = makeCmd(.CMD_ARM, 4, 1, 1);
    _ = target.handleCommand(&arm, 200);
    const apply = makeCmd(.CMD_APPLY, 5, 1, 1);
    _ = target.handleCommand(&apply, 300);

    // Another ordinary command while APPLY is stuck is rejected
    const end_early = makeCmd(.CMD_END_STATE, 6, 1, 1);
    try std.testing.expectEqual(proto.RejectReason.command_in_flight, target.handleCommand(&end_early, 350).reason);

    // CANCEL preempts the stuck APPLY immediately and is idempotent
    const cancel1 = makeCmd(.CMD_CANCEL, 7, 1, 1);
    const d_c1 = target.handleCommand(&cancel1, 400);
    try std.testing.expectEqual(ctrl.ControlEventKind.EVT_ACK_APPLIED, d_c1.event_kind);
    try std.testing.expect(d_c1.preempted_in_flight);
    try std.testing.expectEqual(ctrl.WorkerLifecycleState.STATE_CANCELLED, target.lifecycle);

    const cancel2 = makeCmd(.CMD_CANCEL, 8, 1, 1);
    const d_c2 = target.handleCommand(&cancel2, 410);
    try std.testing.expectEqual(ctrl.ControlEventKind.EVT_ACK_APPLIED, d_c2.event_kind);
    try std.testing.expectEqual(proto.RejectReason.already_cancelled, d_c2.reason);
    try std.testing.expect(!d_c2.should_execute);

    // Deadline expiry test on a fresh target
    var t2 = proto.TargetProtocol.init(.{
        .controller_incarnation = CTRL_ID,
        .run_id = RUN_ID,
        .node_incarnation = NODE_ID,
        .process_id = 1,
        .plan_hash = PLAN_HASH,
        .run_deadline_ns = 10 * std.time.ns_per_s,
    });
    const p2 = makeCmd(.CMD_PREPARE, 1, 1, 1); // deadline_ms = 5_000 -> state_deadline = 5_000_000_100
    _ = t2.handleCommand(&p2, 100);
    try std.testing.expect(!t2.checkDeadline(5_000_000_099));
    try std.testing.expect(t2.checkDeadline(5_000_000_100));
    try std.testing.expectEqual(ctrl.WorkerLifecycleState.STATE_FAILED, t2.lifecycle);
}

test "PhaseBarrier: fixed absolute deadline, disconnect after apply, and partial state apply" {
    const alloc = std.testing.allocator;
    var next_id: u64 = 10;

    // 1. Partial apply when worker 1 applies and worker 2 disconnects after receiving APPLY
    var b1 = try proto.PhaseBarrier.init(alloc, .CMD_APPLY, 1, 1, 1_000, 5_000, &.{ 1, 2 }, &next_id);
    defer b1.deinit(alloc);

    // EVT_ACK_RECEIVED does not satisfy the barrier
    try std.testing.expectEqual(proto.BarrierStatus.pending, b1.onEvent(1, 10, .EVT_ACK_RECEIVED));
    try std.testing.expectEqual(proto.BarrierStatus.pending, b1.onEvent(2, 11, .EVT_ACK_RECEIVED));
    try std.testing.expect(b1.canRetry(1, 3_000));

    // Worker 1 applies; worker 2 disconnects before ACK_APPLIED -> failed_partial_apply
    try std.testing.expectEqual(proto.BarrierStatus.pending, b1.onEvent(1, 10, .EVT_ACK_APPLIED));
    try std.testing.expectEqual(proto.BarrierStatus.failed_partial_apply, b1.onDisconnect(2));

    // 2. Fixed absolute deadline never extends on retries
    var b2 = try proto.PhaseBarrier.init(alloc, .CMD_ARM, 1, 1, 10_000, 5_000, &.{ 1, 2 }, &next_id);
    defer b2.deinit(alloc);
    try std.testing.expect(b2.canRetry(1, 14_999));
    try std.testing.expect(!b2.canRetry(1, 15_000));
    try std.testing.expectEqual(proto.BarrierStatus.failed_timeout, b2.checkDeadline(15_000));
}

test "A09: BundleWriter atomic publication, path-traversal rejection, budget limit, and PARTIAL markers" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const dir_path = try std.fs.path.join(alloc, &.{ ".zig-cache", "tmp", &tmp.sub_path, "run-bundle" });
    defer alloc.free(dir_path);

    var bw = try bundle.BundleWriter.init(io, alloc, dir_path, 128);
    defer bw.deinit();

    // Path traversal rejected (spec §7.4)
    try std.testing.expectError(error.InvalidArtifactName, bw.writeArtifact(io, "../escape.txt", "bad"));
    try std.testing.expectError(error.InvalidArtifactName, bw.writeArtifact(io, "sub/file.txt", "bad"));
    try std.testing.expectError(error.InvalidArtifactName, bw.writeArtifact(io, "C:drive.txt", "bad"));

    // Valid artifact staged atomically
    const entry = try bw.writeArtifact(io, "worker_1.log", "hello-worker\n");
    try std.testing.expectEqual(@as(u64, 13), entry.byte_len);

    // Budget exceeded rejected
    const too_big: [120]u8 = @splat('x');
    try std.testing.expectError(error.BudgetExceeded, bw.writeArtifact(io, "big.bin", &too_big));

    // Before publication, bundle is NOT complete
    try std.testing.expectEqual(bundle.BundleStatus.missing, try bundle.inspectStatus(io, alloc, dir_path));

    // Partial publication writes PARTIAL marker and preserves surviving artifacts
    try bw.publishPartial(io, "worker_timeout");
    try std.testing.expectEqual(bundle.BundleStatus.partial, try bundle.inspectStatus(io, alloc, dir_path));

    // Complete publication replaces PARTIAL with COMPLETE
    try bw.publishComplete(io);
    try std.testing.expectEqual(bundle.BundleStatus.complete, try bundle.inspectStatus(io, alloc, dir_path));
}
