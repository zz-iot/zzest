//! Checked CDR1-LE wire codec for `idl/zzest_ipc.idl` (spec §7.3).
//!
//! Enforces:
//!   - Strict CDR1 little-endian encapsulation (`0x0001`)
//!   - Zero heap allocation on decode (0-byte `FixedBufferAllocator` — all IDL
//!     strings and sequences are fixed-bound inline `BoundedArray`s)
//!   - Exact payload consumption (rejects trailing bytes)
//!   - Explicit enum discriminant validation (zidl decodes Zig enums with
//!     `@fromBackingInt`, so wire enum values must be checked explicitly)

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

pub fn boundedStrSlice(arr: anytype) []const u8 {
    return arr.slice();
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

pub fn recvInto(conn: anytype, io: std.Io, frame_buf: []u8, expected_kind: common.frame.MessageKind, comptime T: type, out: *T, timeout_ms: i32) !void {
    const f = try common.frame.readFrame(conn, io, frame_buf, timeout_ms);
    if (f.header.kind != expected_kind) return error.UnexpectedMessageKind;
    try decodeInto(T, out, f.payload);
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
