//! `ZZST` byte-stream local IPC framing (spec §7.3).
//!
//! Wire layout (12-byte fixed header + payload):
//!   bytes 0..4  : literal ASCII "ZZST"
//!   bytes 4..6  : little-endian u16 protocol_major
//!   bytes 6..8  : little-endian u16 message_kind
//!   bytes 8..12 : little-endian u32 payload_len (<= 65,536)
//!   bytes 12..  : exactly `payload_len` bytes of CDR1-LE payload

const std = @import("std");
const clock = @import("clock.zig");

pub const MAGIC: [4]u8 = .{ 'Z', 'Z', 'S', 'T' };
pub const PROTOCOL_MAJOR: u16 = 1;
pub const PROTOCOL_MINOR: u16 = 5;
pub const HEADER_LEN: usize = 12;
pub const MAX_PAYLOAD_LEN: u32 = 262_144;

pub const MessageKind = enum(u16) {
    hello = 1,
    command = 2,
    command_ack = 3,
    state_complete = 4,
    worker_report = 5,

    pub fn fromU16(raw: u16) error{UnknownMessageKind}!MessageKind {
        return switch (raw) {
            1 => .hello,
            2 => .command,
            3 => .command_ack,
            4 => .state_complete,
            5 => .worker_report,
            else => error.UnknownMessageKind,
        };
    }
};

pub const Header = struct {
    protocol_major: u16 = PROTOCOL_MAJOR,
    kind: MessageKind,
    payload_len: u32,

    pub fn encode(self: Header) error{PayloadTooLarge}![HEADER_LEN]u8 {
        if (self.payload_len > MAX_PAYLOAD_LEN) return error.PayloadTooLarge;
        var buf: [HEADER_LEN]u8 = undefined;
        @memcpy(buf[0..4], &MAGIC);
        std.mem.writeInt(u16, buf[4..6], self.protocol_major, .little);
        std.mem.writeInt(u16, buf[6..8], @backingInt(self.kind), .little);
        std.mem.writeInt(u32, buf[8..12], self.payload_len, .little);
        return buf;
    }

    pub fn decode(bytes: []const u8) DecodeError!Header {
        if (bytes.len < HEADER_LEN) return error.TruncatedHeader;
        if (!std.mem.eql(u8, bytes[0..4], &MAGIC)) return error.BadMagic;
        const major = std.mem.readInt(u16, bytes[4..6], .little);
        if (major != PROTOCOL_MAJOR) return error.UnsupportedProtocolMajor;
        const kind = try MessageKind.fromU16(std.mem.readInt(u16, bytes[6..8], .little));
        const len = std.mem.readInt(u32, bytes[8..12], .little);
        if (len > MAX_PAYLOAD_LEN) return error.PayloadTooLarge;
        return .{
            .protocol_major = major,
            .kind = kind,
            .payload_len = len,
        };
    }
};

pub const DecodeError = error{
    TruncatedHeader,
    BadMagic,
    UnsupportedProtocolMajor,
    UnknownMessageKind,
    PayloadTooLarge,
};

pub const Frame = struct {
    header: Header,
    payload: []u8,
};

pub fn writeFrame(conn: anytype, io: std.Io, kind: MessageKind, payload: []const u8, timeout_ms: i32) !void {
    if (payload.len > MAX_PAYLOAD_LEN) return error.PayloadTooLarge;
    const deadline_ns = deadlineFromMs(io, timeout_ms);
    const hdr = try (Header{
        .kind = kind,
        .payload_len = @intCast(payload.len),
    }).encode();
    try conn.writeAll(io, &hdr, clock.remainingMs(io, deadline_ns));
    if (payload.len > 0) try conn.writeAll(io, payload, clock.remainingMs(io, deadline_ns));
}

pub fn readFrame(conn: anytype, io: std.Io, payload_buf: []u8, timeout_ms: i32) !Frame {
    const deadline_ns = deadlineFromMs(io, timeout_ms);
    var hdr_buf: [HEADER_LEN]u8 = undefined;
    try conn.readExact(io, &hdr_buf, clock.remainingMs(io, deadline_ns));
    const hdr = try Header.decode(&hdr_buf);
    if (hdr.payload_len > payload_buf.len) return error.PayloadTooLarge;
    const slice = payload_buf[0..hdr.payload_len];
    if (slice.len > 0) try conn.readExact(io, slice, clock.remainingMs(io, deadline_ns));
    return .{
        .header = hdr,
        .payload = slice,
    };
}

fn deadlineFromMs(io: std.Io, timeout_ms: i32) u64 {
    const now = clock.monotonicNs(io);
    if (timeout_ms <= 0) return now;
    const add_ns = @as(u64, @intCast(timeout_ms)) * std.time.ns_per_ms;
    return std.math.add(u64, now, add_ns) catch std.math.maxInt(u64);
}

test "ZZST frame header golden bytes and error rejection" {
    const hdr = Header{ .kind = .command, .payload_len = 0x0102 };
    const encoded = try hdr.encode();
    const expected = [12]u8{
        'Z', 'Z', 'S', 'T',
        0x01, 0x00, // protocol_major = 1 (LE)
        0x02, 0x00, // kind = command (2) (LE)
        0x02, 0x01, 0x00, 0x00, // payload_len = 258 (LE)
    };
    try std.testing.expectEqualSlices(u8, &expected, &encoded);

    const decoded = try Header.decode(&encoded);
    try std.testing.expectEqual(@as(u16, 1), decoded.protocol_major);
    try std.testing.expectEqual(MessageKind.command, decoded.kind);
    try std.testing.expectEqual(@as(u32, 258), decoded.payload_len);

    // Bad magic
    var bad = encoded;
    bad[0] = 'X';
    try std.testing.expectError(error.BadMagic, Header.decode(&bad));

    // Unsupported protocol major
    bad = encoded;
    std.mem.writeInt(u16, bad[4..6], 2, .little);
    try std.testing.expectError(error.UnsupportedProtocolMajor, Header.decode(&bad));

    // Unknown message kind
    bad = encoded;
    std.mem.writeInt(u16, bad[6..8], 99, .little);
    try std.testing.expectError(error.UnknownMessageKind, Header.decode(&bad));

    // Oversized payload (> 65536)
    bad = encoded;
    std.mem.writeInt(u32, bad[8..12], MAX_PAYLOAD_LEN + 1, .little);
    try std.testing.expectError(error.PayloadTooLarge, Header.decode(&bad));
    try std.testing.expectError(error.PayloadTooLarge, (Header{ .kind = .hello, .payload_len = MAX_PAYLOAD_LEN + 1 }).encode());

    // Truncated header
    try std.testing.expectError(error.TruncatedHeader, Header.decode(encoded[0..11]));
}

test "writeFrame and readFrame roundtrip over byte stream and reject oversized payload buffer" {
    const MockConn = struct {
        buf: [128]u8 = undefined,
        write_len: usize = 0,
        read_pos: usize = 0,

        pub fn writeAll(self: *@This(), _: std.Io, data: []const u8, _: i32) !void {
            if (self.write_len + data.len > self.buf.len) return error.WriteFailed;
            @memcpy(self.buf[self.write_len..][0..data.len], data);
            self.write_len += data.len;
        }

        pub fn readExact(self: *@This(), _: std.Io, dst: []u8, _: i32) !void {
            if (self.read_pos + dst.len > self.write_len) return error.EndOfStream;
            @memcpy(dst, self.buf[self.read_pos..][0..dst.len]);
            self.read_pos += dst.len;
        }
    };

    const io = std.testing.io;
    var conn = MockConn{};
    try writeFrame(&conn, io, .hello, "payload-123", 1000);

    var recv_buf: [64]u8 = undefined;
    const f = try readFrame(&conn, io, &recv_buf, 1000);
    try std.testing.expectEqual(MessageKind.hello, f.header.kind);
    try std.testing.expectEqualStrings("payload-123", f.payload);

    // Reading into a buffer smaller than header.payload_len must fail with PayloadTooLarge.
    conn.read_pos = 0;
    var small_buf: [4]u8 = undefined;
    try std.testing.expectError(error.PayloadTooLarge, readFrame(&conn, io, &small_buf, 1000));
}
