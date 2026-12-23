//! Unit, golden wire-byte, checked-decode, and M0 report-audit tests.

const std = @import("std");
const testing = std.testing;
const common = @import("zzest_common");
const lib = @import("zzest_control_lib");
const codec = lib.ipc_codec;
const report = lib.report;
const ipc = codec.types;

test "CDR1-LE wire encode/decode roundtrip and golden encapsulation header" {
    const cmd = ipc.Command{
        .header = .{
            .protocol_major = 1,
            .protocol_minor = 0,
            .controller_incarnation = .{ .value = @splat(0x11) },
            .run_id = .{ .value = @splat(0x22) },
            .node_incarnation = .{ .value = @splat(0x33) },
            .process_id = 1,
            .state_id = 1,
            .occurrence_epoch = 1,
            .command_id = 42,
        },
        .kind = .CMD_APPLY,
        .state_name = try codec.makeBoundedStr(128, "establish"),
        .domain_id = 77,
        .role = .ROLE_WRITER,
        .timeout_ms = 10_000,
        .expected_peers = 1,
        .mutate = true,
        .delete_entities = false,
    };

    var buf: [4096]u8 = undefined;
    const wire = try codec.encode(ipc.Command, &cmd, &buf);

    // Golden CDR1-LE byte sequence lock-in (shared with worker's independent build).
    try testing.expectEqualSlices(u8, &common.fixture.GOLDEN_APPLY_COMMAND_CDR1_LE, wire);

    const decoded = try codec.decode(ipc.Command, wire);
    try testing.expectEqual(ipc.CommandKind.CMD_APPLY, decoded.kind);
    try testing.expectEqual(ipc.RoleKind.ROLE_WRITER, decoded.role);
    try testing.expectEqual(@as(u64, 42), decoded.header.command_id);
    try testing.expectEqualStrings("establish", codec.boundedStrSlice(&decoded.state_name));
    try testing.expectEqual(@as(u32, 77), decoded.domain_id);
    try testing.expect(decoded.mutate);
    try testing.expect(!decoded.delete_entities);

    // Reject truncated input.
    try testing.expectError(error.EndOfStream, codec.decode(ipc.Command, wire[0 .. wire.len - 1]));

    // Reject trailing garbage bytes.
    var with_trailing: [4096]u8 = undefined;
    @memcpy(with_trailing[0..wire.len], wire);
    with_trailing[wire.len] = 0xAA;
    try testing.expectError(error.TrailingBytes, codec.decode(ipc.Command, with_trailing[0 .. wire.len + 1]));

    // Reject non-CDR1-LE encapsulation (e.g., XCDR2-LE 0x0007).
    var wrong_encap: [4096]u8 = undefined;
    @memcpy(wrong_encap[0..wire.len], wire);
    wrong_encap[1] = 0x07;
    try testing.expectError(error.EncapsulationMismatch, codec.decode(ipc.Command, wrong_encap[0..wire.len]));
}

test "checked decoder rejects out-of-range enum discriminants and string bound overflow" {
    const ack = ipc.CommandAck{
        .header = .{ .protocol_major = 1, .command_id = 7 },
        .status = @fromBackingInt(@as(u32, 99)),
        .local_monotonic_ns = 12345,
        .detail = try codec.makeBoundedStr(128, "bad"),
    };
    var buf: [512]u8 = undefined;
    const wire = try codec.encode(ipc.CommandAck, &ack, &buf);
    try testing.expectError(error.InvalidEnumValue, codec.decode(ipc.CommandAck, wire));

    var rep = ipc.WorkerReport{};
    try rep.events.append(.{
        .event_id = 1,
        .state_id = 1,
        .occurrence_epoch = 1,
        .entity_id = 101,
        .generation = 1,
        .kind = @fromBackingInt(@as(u32, 777)),
        .local_monotonic_ns = 100,
        .peer_guid = .{ .value = common.guid.NIL },
        .peer_guid_known = false,
    });
    var rbuf: [1024]u8 = undefined;
    const rwire = try codec.encode(ipc.WorkerReport, &rep, &rbuf);
    try testing.expectError(error.InvalidEnumValue, codec.decode(ipc.WorkerReport, rwire));

    // Reject oversized bounded string on wire (string<128> with 129 chars + NUL = 130 bytes).
    const ok_ack = ipc.CommandAck{
        .header = .{ .protocol_major = 1, .command_id = 8 },
        .status = .ACK_APPLIED,
        .local_monotonic_ns = 999,
        .detail = try codec.makeBoundedStr(128, "ok"),
    };
    var sbuf: [512]u8 = undefined;
    const ok_wire = try codec.encode(ipc.CommandAck, &ok_ack, &sbuf);
    var bad_str_wire: [512]u8 = undefined;
    const len_offset = ok_wire.len - 7; // 4-byte CDR string length + "ok\0"
    @memcpy(bad_str_wire[0..len_offset], ok_wire[0..len_offset]);
    std.mem.writeInt(u32, bad_str_wire[len_offset..][0..4], 130, .little);
    @memset(bad_str_wire[len_offset + 4 ..][0..129], 'a');
    bad_str_wire[len_offset + 4 + 129] = 0;
    const bad_len = len_offset + 4 + 130;
    try testing.expectError(error.StringTooLong, codec.decode(ipc.CommandAck, bad_str_wire[0..bad_len]));
}

fn makeValidReports() !struct { w: ipc.WorkerReport, r: ipc.WorkerReport } {
    const wp: common.guid.Guid = .{ 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 0, 0, 1, 0xc1 };
    const we: common.guid.Guid = .{ 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 0, 0, 1, 0x03 };
    const rp: common.guid.Guid = .{ 2, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 0, 0, 1, 0xc1 };
    const re: common.guid.Guid = .{ 2, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 0, 0, 1, 0x04 };

    var w = ipc.WorkerReport{};
    w.candidate_version = try codec.makeBoundedStr(128, "zzdds-test");
    w.clock_source = try codec.makeBoundedStr(64, "std.Io.Clock.awake");
    try w.entities.append(.{
        .entity_id = 101,
        .generation = 1,
        .role = .ROLE_WRITER,
        .participant_guid = .{ .value = wp },
        .endpoint_guid = .{ .value = we },
        .topic_name = try codec.makeBoundedStr(128, common.fixture.TOPIC_NAME),
    });
    try w.events.append(.{ .event_id = 1, .state_id = 1, .occurrence_epoch = 1, .entity_id = 101, .generation = 1, .kind = .EVT_ENTITY_CREATED, .local_monotonic_ns = 1_000, .peer_guid = .{ .value = common.guid.NIL }, .peer_guid_known = false });
    try w.events.append(.{ .event_id = 2, .state_id = 1, .occurrence_epoch = 1, .entity_id = 101, .generation = 1, .kind = .EVT_MATCHED, .local_monotonic_ns = 2_000, .peer_guid = .{ .value = re }, .peer_guid_known = true });
    try w.events.append(.{ .event_id = 3, .state_id = 1, .occurrence_epoch = 1, .entity_id = 101, .generation = 1, .kind = .EVT_RELIABLE_READY, .local_monotonic_ns = 3_500, .peer_guid = .{ .value = re }, .peer_guid_known = true });
    try w.events.append(.{ .event_id = 4, .state_id = 2, .occurrence_epoch = 2, .entity_id = 101, .generation = 1, .kind = .EVT_RELIABLE_NOT_READY, .local_monotonic_ns = 9_000, .peer_guid = .{ .value = re }, .peer_guid_known = true });
    try w.events.append(.{ .event_id = 5, .state_id = 2, .occurrence_epoch = 2, .entity_id = 101, .generation = 1, .kind = .EVT_UNMATCHED, .local_monotonic_ns = 9_200, .peer_guid = .{ .value = re }, .peer_guid_known = true });

    var r = ipc.WorkerReport{};
    r.candidate_version = try codec.makeBoundedStr(128, "zzdds-test");
    r.clock_source = try codec.makeBoundedStr(64, "std.Io.Clock.awake");
    try r.entities.append(.{
        .entity_id = 201,
        .generation = 1,
        .role = .ROLE_READER,
        .participant_guid = .{ .value = rp },
        .endpoint_guid = .{ .value = re },
        .topic_name = try codec.makeBoundedStr(128, common.fixture.TOPIC_NAME),
    });
    try r.events.append(.{ .event_id = 1, .state_id = 1, .occurrence_epoch = 1, .entity_id = 201, .generation = 1, .kind = .EVT_ENTITY_CREATED, .local_monotonic_ns = 10_000, .peer_guid = .{ .value = common.guid.NIL }, .peer_guid_known = false });
    try r.events.append(.{ .event_id = 2, .state_id = 1, .occurrence_epoch = 1, .entity_id = 201, .generation = 1, .kind = .EVT_MATCHED, .local_monotonic_ns = 11_000, .peer_guid = .{ .value = we }, .peer_guid_known = true });
    try r.events.append(.{ .event_id = 3, .state_id = 1, .occurrence_epoch = 1, .entity_id = 201, .generation = 1, .kind = .EVT_RELIABLE_READY, .local_monotonic_ns = 12_000, .peer_guid = .{ .value = we }, .peer_guid_known = true });
    try r.events.append(.{ .event_id = 4, .state_id = 2, .occurrence_epoch = 2, .entity_id = 201, .generation = 1, .kind = .EVT_ENTITY_DELETED, .local_monotonic_ns = 20_000, .peer_guid = .{ .value = common.guid.NIL }, .peer_guid_known = false });

    return .{ .w = w, .r = r };
}

test "M0 report audit passes on valid reconciled GUIDs and catches regressions, duplicates, order bugs, and drops" {
    const Pair = struct { w: ipc.WorkerReport, r: ipc.WorkerReport };
    const valid = try testing.allocator.create(Pair);
    defer testing.allocator.destroy(valid);
    const base = try makeValidReports();
    valid.* = .{ .w = base.w, .r = base.r };

    const scratch = try testing.allocator.create(Pair);
    defer testing.allocator.destroy(scratch);

    var ok_audit = try report.auditM0(testing.allocator, &valid.w, &valid.r);
    defer ok_audit.deinit(testing.allocator);
    try testing.expect(ok_audit.overallPass());
    try testing.expectEqual(@as(?u64, 1_000), ok_audit.writer_match_latency_ns);
    try testing.expectEqual(@as(?u64, 2_500), ok_audit.writer_ready_latency_ns);
    try testing.expectEqual(@as(?u64, 200), ok_audit.writer_unmatch_gap_ns);
    try testing.expectEqual(@as(?u64, 1_000), ok_audit.reader_match_latency_ns);
    try testing.expectEqual(@as(?u64, 2_000), ok_audit.reader_ready_latency_ns);

    const txt = try report.formatTextReport(testing.allocator, .{
        .run_id = @splat(0xaa),
        .plan_hash = common.fixture.planHash(77),
        .domain_id = 77,
        .control_zzdds_pin = "v0.4.2-zig.0.17.1",
        .writer_candidate_version = "zzdds-test",
        .reader_candidate_version = "zzdds-test",
        .writer_clock_source = "std.Io.Clock.awake",
        .reader_clock_source = "std.Io.Clock.awake",
    }, &ok_audit);
    defer testing.allocator.free(txt);
    try testing.expect(std.mem.indexOf(u8, txt, "overall:              PASS") != null);

    // A10: wrong peer GUID cannot pass by matching counts alone.
    scratch.* = valid.*;
    scratch.w.events.buf[1].peer_guid.value[0] ^= 0xff;
    var a1 = try report.auditM0(testing.allocator, &scratch.w, &scratch.r);
    defer a1.deinit(testing.allocator);
    try testing.expect(!a1.overallPass());
    try testing.expectEqual(report.DimensionStatus.fail, a1.topology_correctness);

    // Identical participant GUIDs must fail.
    scratch.* = valid.*;
    scratch.r.entities.buf[0].participant_guid = scratch.w.entities.buf[0].participant_guid;
    var a_same_p = try report.auditM0(testing.allocator, &scratch.w, &scratch.r);
    defer a_same_p.deinit(testing.allocator);
    try testing.expect(!a_same_p.overallPass());
    try testing.expectEqual(report.DimensionStatus.fail, a_same_p.topology_correctness);

    // Unexpected entity_id in manifest must fail.
    scratch.* = valid.*;
    scratch.w.entities.buf[0].entity_id = 999;
    var a_bad_eid = try report.auditM0(testing.allocator, &scratch.w, &scratch.r);
    defer a_bad_eid.deinit(testing.allocator);
    try testing.expect(!a_bad_eid.overallPass());
    try testing.expectEqual(report.DimensionStatus.fail, a_bad_eid.topology_correctness);

    // Causal order bug: unmatched before reliable_not_ready must fail.
    scratch.* = valid.*;
    const tmp = scratch.w.events.buf[3];
    scratch.w.events.buf[3] = scratch.w.events.buf[4];
    scratch.w.events.buf[4] = tmp;
    scratch.w.events.buf[3].event_id = 4;
    scratch.w.events.buf[4].event_id = 5;
    scratch.w.events.buf[3].local_monotonic_ns = 9_000;
    scratch.w.events.buf[4].local_monotonic_ns = 9_200;
    var a2 = try report.auditM0(testing.allocator, &scratch.w, &scratch.r);
    defer a2.deinit(testing.allocator);
    try testing.expect(!a2.overallPass());
    try testing.expectEqual(report.DimensionStatus.fail, a2.topology_correctness);

    // A10 / §6: reader readiness regression during establish state (monotonic epoch/event_id) must fail.
    scratch.* = valid.*;
    const orig_deleted = scratch.r.events.buf[3];
    scratch.r.events.buf[3] = .{
        .event_id = 4,
        .state_id = 1,
        .occurrence_epoch = 1,
        .entity_id = 201,
        .generation = 1,
        .kind = .EVT_RELIABLE_NOT_READY,
        .local_monotonic_ns = 13_000,
        .peer_guid = .{ .value = valid.w.entities.buf[0].endpoint_guid.value },
        .peer_guid_known = true,
    };
    var shifted_deleted = orig_deleted;
    shifted_deleted.event_id = 5;
    try scratch.r.events.append(shifted_deleted);
    var a_reg = try report.auditM0(testing.allocator, &scratch.w, &scratch.r);
    defer a_reg.deinit(testing.allocator);
    try testing.expect(!a_reg.overallPass());
    try testing.expectEqual(report.DimensionStatus.fail, a_reg.topology_correctness);
    try testing.expectEqualStrings("reader readiness/match regression outside depart state", a_reg.failure_reasons.items[0]);

    // A10 / §6: writer readiness regression during establish state must fail.
    scratch.* = valid.*;
    scratch.w.events.buf[3].state_id = 1;
    scratch.w.events.buf[3].occurrence_epoch = 1;
    var a_wreg = try report.auditM0(testing.allocator, &scratch.w, &scratch.r);
    defer a_wreg.deinit(testing.allocator);
    try testing.expect(!a_wreg.overallPass());
    try testing.expectEqual(report.DimensionStatus.fail, a_wreg.topology_correctness);
    try testing.expectEqualStrings("writer readiness regression: EVT_RELIABLE_NOT_READY outside depart state/epoch", a_wreg.failure_reasons.items[0]);

    // Duplicate singleton transition (second EVT_MATCHED) must fail.
    scratch.* = valid.*;
    try scratch.w.events.append(.{
        .event_id = 6,
        .state_id = 1,
        .occurrence_epoch = 1,
        .entity_id = 101,
        .generation = 1,
        .kind = .EVT_MATCHED,
        .local_monotonic_ns = 9_500,
        .peer_guid = .{ .value = valid.r.entities.buf[0].endpoint_guid.value },
        .peer_guid_known = true,
    });
    var a_dup = try report.auditM0(testing.allocator, &scratch.w, &scratch.r);
    defer a_dup.deinit(testing.allocator);
    try testing.expect(!a_dup.overallPass());
    try testing.expectEqual(report.DimensionStatus.fail, a_dup.topology_correctness);

    // A12: dropped events invalidate measurement_validity.
    scratch.* = valid.*;
    scratch.w.dropped_events = 1;
    var a3 = try report.auditM0(testing.allocator, &scratch.w, &scratch.r);
    defer a3.deinit(testing.allocator);
    try testing.expect(!a3.overallPass());
    try testing.expectEqual(report.DimensionStatus.fail, a3.measurement_validity);
}
