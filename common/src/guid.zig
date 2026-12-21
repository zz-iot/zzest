//! Fixed 16-byte RTPS GUID and 128-bit ID helpers.

const std = @import("std");

pub const Guid = [16]u8;
pub const NIL: Guid = @splat(0);

pub fn eql(a: Guid, b: Guid) bool {
    return std.mem.eql(u8, &a, &b);
}

pub fn isNil(g: Guid) bool {
    return eql(g, NIL);
}

pub fn formatHex(g: Guid) [32]u8 {
    return std.fmt.bytesToHex(g, .lower);
}

pub fn formatColonHex(g: Guid) [47]u8 {
    var out: [47]u8 = undefined;
    const hex = "0123456789abcdef";
    for (g, 0..) |byte, i| {
        const base = i * 3;
        out[base] = hex[byte >> 4];
        out[base + 1] = hex[byte & 0x0f];
        if (i < 15) out[base + 2] = ':';
    }
    return out;
}

pub fn parseHex(text: []const u8) error{InvalidHex}!Guid {
    if (text.len != 32) return error.InvalidHex;
    var out: Guid = undefined;
    for (0..16) |i| {
        const hi = hexNibble(text[i * 2]) orelse return error.InvalidHex;
        const lo = hexNibble(text[i * 2 + 1]) orelse return error.InvalidHex;
        out[i] = (hi << 4) | lo;
    }
    return out;
}

fn hexNibble(c: u8) ?u8 {
    return switch (c) {
        '0'...'9' => c - '0',
        'a'...'f' => c - 'a' + 10,
        'A'...'F' => c - 'A' + 10,
        else => null,
    };
}

test "guid hex roundtrip and colon formatting" {
    const g: Guid = .{ 0x01, 0x0f, 0x10, 0x20, 0x30, 0x40, 0x50, 0x60, 0x70, 0x80, 0x90, 0xa0, 0xb0, 0xc0, 0xd0, 0xfe };
    try std.testing.expect(!isNil(g));
    try std.testing.expect(isNil(NIL));
    const h = formatHex(g);
    try std.testing.expectEqualStrings("010f102030405060708090a0b0c0d0fe", &h);
    const parsed = try parseHex(&h);
    try std.testing.expect(eql(g, parsed));
    const colon = formatColonHex(g);
    try std.testing.expectEqualStrings("01:0f:10:20:30:40:50:60:70:80:90:a0:b0:c0:d0:fe", &colon);
    try std.testing.expectError(error.InvalidHex, parseHex("short"));
    try std.testing.expectError(error.InvalidHex, parseHex("010f102030405060708090a0b0c0d0zz"));
}
