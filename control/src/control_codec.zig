//! Checked CDR1-LE codec and enum validator for `idl/zzest_control.idl`
//! (`zzest.control.v1` DDS management plane topics, spec §7.1–§7.4).

const std = @import("std");
const zidl_cdr = @import("zidl_cdr");
const ctrl = @import("zzest_control_gen").zzest_control;

pub const types = ctrl;
pub const Cdr1Writer = zidl_cdr.Writer(.{ .version = .xcdr1, .order = .little, .output = .fixed });
pub const Cdr1Reader = zidl_cdr.Reader(.{ .version = .xcdr1, .order = .little });

pub const TOPIC_NODE_STATUS = "zzest.control.v1.NodeStatus";
pub const TOPIC_COMMAND = "zzest.control.v1.Command";
pub const TOPIC_EVENT = "zzest.control.v1.Event";
pub const TOPIC_ARTIFACT_CHUNK = "zzest.control.v1.ArtifactChunk";

pub const MAX_CHUNK_BYTES: usize = 32768;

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

/// Computes a deterministic SHA-256 payload digest over the semantic fields of
/// a `ControlCommand` (excluding `payload_hash` itself) so duplicate-command
/// idempotency checks detect any command-ID reuse with altered content (spec §7.1).
pub fn computeCommandPayloadHash(cmd: *const ctrl.ControlCommand) [32]u8 {
    var h = std.crypto.hash.sha2.Sha256.init(.{});
    h.update("zzest.cmd.v1\x00");
    hashInt(&h, cmd.header.protocol_major);
    hashInt(&h, cmd.header.protocol_minor);
    h.update(&cmd.header.controller_incarnation.value);
    h.update(&cmd.header.run_id.value);
    h.update(&cmd.header.node_incarnation.value);
    hashInt(&h, cmd.header.process_id);
    hashInt(&h, cmd.header.state_id);
    hashInt(&h, cmd.header.occurrence_epoch);
    hashInt(&h, cmd.header.command_id);
    hashInt(&h, @as(u32, @backingInt(cmd.kind)));
    h.update(&cmd.plan_hash.value);
    hashBytes(&h, cmd.state_name.slice());
    hashInt(&h, cmd.deadline_ms);
    hashInt(&h, cmd.domain_id);
    hashInt(&h, cmd.expected_peers);
    hashInt(&h, @as(u8, @intFromBool(cmd.mutate)));
    hashInt(&h, @as(u8, @intFromBool(cmd.delete_entities)));
    hashBytes(&h, cmd.artifact_id.slice());
    hashInt(&h, cmd.chunk_offset);
    hashInt(&h, cmd.chunk_count);
    var out: [32]u8 = undefined;
    h.final(&out);
    return out;
}

fn hashBytes(h: *std.crypto.hash.sha2.Sha256, bytes: []const u8) void {
    hashInt(h, @as(u64, bytes.len));
    h.update(bytes);
}

fn hashInt(h: *std.crypto.hash.sha2.Sha256, v: anytype) void {
    var buf: [@sizeOf(@TypeOf(v))]u8 = undefined;
    std.mem.writeInt(@TypeOf(v), &buf, v, .little);
    h.update(&buf);
}

fn validateAvailability(v: ctrl.NodeAvailability) error{InvalidEnumValue}!void {
    switch (v) {
        .NODE_AVAILABLE, .NODE_BUSY, .NODE_DRAINING, .NODE_FAILED => {},
        else => return error.InvalidEnumValue,
    }
}

fn validateCommandKind(v: ctrl.ControlCommandKind) error{InvalidEnumValue}!void {
    switch (v) {
        .CMD_RESERVE,
        .CMD_INSTALL_PLAN,
        .CMD_LAUNCH,
        .CMD_PREPARE,
        .CMD_ARM,
        .CMD_APPLY,
        .CMD_END_STATE,
        .CMD_FINALIZE,
        .CMD_CANCEL,
        .CMD_RELEASE,
        .CMD_QUERY_STATUS,
        .CMD_ACK_EVENT,
        .CMD_ARTIFACT_REQUEST,
        => {},
        else => return error.InvalidEnumValue,
    }
}

fn validateEventKind(v: ctrl.ControlEventKind) error{InvalidEnumValue}!void {
    switch (v) {
        .EVT_ACK_RECEIVED,
        .EVT_ACK_APPLIED,
        .EVT_ACK_REJECTED,
        .EVT_ACK_FAILED,
        .EVT_COMPLETE,
        .EVT_FAILED,
        .EVT_REPORT_AVAILABLE,
        .EVT_STATUS_REPLY,
        => {},
        else => return error.InvalidEnumValue,
    }
}

fn validateWorkerState(v: ctrl.WorkerLifecycleState) error{InvalidEnumValue}!void {
    switch (v) {
        .STATE_CONFIGURING,
        .STATE_IDLE,
        .STATE_EXECUTING,
        .STATE_FINALIZING,
        .STATE_EXITED,
        .STATE_FAILED,
        .STATE_CANCELLED,
        => {},
        else => return error.InvalidEnumValue,
    }
}

fn validateMessage(comptime T: type, msg: *const T) error{InvalidEnumValue}!void {
    if (T == ctrl.NodeStatus) {
        try validateAvailability(msg.availability);
    } else if (T == ctrl.ControlCommand) {
        try validateCommandKind(msg.kind);
    } else if (T == ctrl.ControlEvent) {
        try validateEventKind(msg.kind);
        try validateWorkerState(msg.worker_state);
    } else if (T == ctrl.ArtifactChunk) {
        return;
    } else {
        @compileError("unsupported control wire message type: " ++ @typeName(T));
    }
}
