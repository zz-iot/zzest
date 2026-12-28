//! Worker-side checked CDR1-LE wire codec built from the candidate toolchain's
//! own `zidl` and `zidl_cdr` (spec §3, §7.3).

const std = @import("std");
const zidl_cdr = @import("zidl_cdr");
const ipc = @import("zzest_ipc_gen").zzest_ipc;
const common = @import("zzest_common");

pub const types = ipc;
pub const Cdr1Writer = zidl_cdr.Writer(.{ .version = .xcdr1, .order = .little, .output = .fixed });
pub const Cdr1Reader = zidl_cdr.Reader(.{ .version = .xcdr1, .order = .little });

pub fn makeBoundedStr(comptime N: usize, s: []const u8) error{StringBoundExceeded}!zidl_cdr.BoundedArray(u8, N) {
    return zidl_cdr.BoundedArray(u8, N).fromSlice(s) catch return error.StringBoundExceeded;
}

pub fn encode(comptime T: type, value: *const T, buf: []u8) ![]u8 {
    var w = Cdr1Writer.initFixed(buf, .xcdr1, .little);
    try w.writeEncapHeader();
    try T.serialize(&w, value.*);
    return w.bytes();
}

pub fn decodeInto(comptime T: type, out: *T, payload: []const u8) !void {
    var r = try Cdr1Reader.init(payload);
    out.* = .{};
    // Every field in zzest_ipc.idl is inline/bounded, so a 0-byte FixedBufferAllocator
    // guarantees zero dynamic allocations and eliminates any stack UAF hazard.
    var empty: [0]u8 = .{};
    var fba = std.heap.FixedBufferAllocator.init(&empty);
    try T.deserializeValidated(out, &r, fba.allocator());
    if (r.pos != payload.len) return error.TrailingBytes;
    try validateMessage(T, out);
}

pub fn decode(comptime T: type, payload: []const u8) !T {
    var out: T = .{};
    try decodeInto(T, &out, payload);
    return out;
}

pub fn send(conn: anytype, io: std.Io, frame_buf: []u8, kind: common.frame.MessageKind, comptime T: type, value: *const T, timeout_ms: i32) !void {
    const payload = try encode(T, value, frame_buf);
    try common.frame.writeFrame(conn, io, kind, payload, timeout_ms);
}

pub fn recvCommand(conn: anytype, io: std.Io, frame_buf: []u8, timeout_ms: i32) !ipc.Command {
    const f = try common.frame.readFrame(conn, io, frame_buf, timeout_ms);
    if (f.header.kind != .command) return error.UnexpectedMessageKind;
    return try decode(ipc.Command, f.payload);
}

fn validateRoleKind(v: ipc.RoleKind) error{InvalidEnumValue}!void {
    switch (v) {
        .ROLE_NONE, .ROLE_WRITER, .ROLE_READER => {},
        else => return error.InvalidEnumValue,
    }
}

fn validateCommandKind(v: ipc.CommandKind) error{InvalidEnumValue}!void {
    switch (v) {
        .CMD_PREPARE,
        .CMD_ARM,
        .CMD_APPLY,
        .CMD_END_STATE,
        .CMD_FINALIZE,
        .CMD_CANCEL,
        .CMD_QUERY_STATUS,
        .CMD_PROBE,
        .CMD_SNAPSHOT,
        => {},
        else => return error.InvalidEnumValue,
    }
}

fn validateAckStatus(v: ipc.AckStatus) error{InvalidEnumValue}!void {
    switch (v) {
        .ACK_RECEIVED, .ACK_APPLIED, .ACK_REJECTED, .ACK_FAILED => {},
        else => return error.InvalidEnumValue,
    }
}

fn validateEventKind(v: ipc.EventKind) error{InvalidEnumValue}!void {
    switch (v) {
        .EVT_ENTITY_CREATED,
        .EVT_MATCHED,
        .EVT_RELIABLE_READY,
        .EVT_RELIABLE_NOT_READY,
        .EVT_UNMATCHED,
        .EVT_ENTITY_DELETED,
        => {},
        else => return error.InvalidEnumValue,
    }
}

fn validateMessage(comptime T: type, msg: *const T) error{InvalidEnumValue}!void {
    if (T == ipc.Hello) {
        return;
    } else if (T == ipc.Command) {
        try validateCommandKind(msg.kind);
        try validateRoleKind(msg.role);
    } else if (T == ipc.CommandAck) {
        try validateAckStatus(msg.status);
    } else if (T == ipc.StateComplete) {
        return;
    } else if (T == ipc.WorkerReport) {
        for (msg.entities.slice()) |e| {
            try validateRoleKind(e.role);
        }
        for (msg.events.slice()) |ev| {
            try validateEventKind(ev.kind);
        }
    } else {
        @compileError("unsupported IPC wire message type: " ++ @typeName(T));
    }
}

test "worker ipc_codec golden CDR1-LE roundtrip, enum checks, and trailing-byte rejection" {
    const testing = std.testing;
    const cmd = ipc.Command{
        .header = .{
            .protocol_major = 1,
            .protocol_minor = 1,
            .controller_incarnation = .{ .value = @splat(0x11) },
            .run_id = .{ .value = @splat(0x22) },
            .node_incarnation = .{ .value = @splat(0x33) },
            .process_id = 1,
            .state_id = 1,
            .occurrence_epoch = 1,
            .command_id = 42,
        },
        .kind = .CMD_APPLY,
        .state_name = try makeBoundedStr(128, "establish"),
        .domain_id = 77,
        .role = .ROLE_WRITER,
        .timeout_ms = 10_000,
        .expected_peers = 1,
        .mutate = true,
        .delete_entities = false,
    };

    var buf: [4096]u8 = undefined;
    const wire = try encode(ipc.Command, &cmd, &buf);
    // Golden CDR1-LE byte sequence lock-in (shared with control's independent build).
    try testing.expectEqualSlices(u8, &common.fixture.GOLDEN_APPLY_COMMAND_CDR1_LE, wire);

    const decoded = try decode(ipc.Command, wire);
    try testing.expectEqual(ipc.CommandKind.CMD_APPLY, decoded.kind);
    try testing.expectEqualStrings("establish", decoded.state_name.slice());

    // Trailing bytes rejected.
    var trailing: [4096]u8 = undefined;
    @memcpy(trailing[0..wire.len], wire);
    trailing[wire.len] = 0x55;
    try testing.expectError(error.TrailingBytes, decode(ipc.Command, trailing[0 .. wire.len + 1]));

    // Invalid enum rejected.
    var bad_cmd = cmd;
    bad_cmd.kind = @fromBackingInt(@as(u32, 99));
    const bad_wire = try encode(ipc.Command, &bad_cmd, &buf);
    try testing.expectError(error.InvalidEnumValue, decode(ipc.Command, bad_wire));
}
