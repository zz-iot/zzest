//! Run artifact bundle staging, atomic publication, SHA-256 manifest, and
//! explicit complete vs. partial markers (spec §7.4, §10, A09).

const std = @import("std");

pub const BundleStatus = enum {
    complete,
    partial,
    missing,
};

pub const ArtifactEntry = struct {
    /// Relative opaque artifact name inside the bundle directory (never a path traversal).
    name: []const u8,
    byte_len: u64,
    sha256: [32]u8,
};

pub const BundleWriter = struct {
    alloc: std.mem.Allocator,
    dir_path: []const u8,
    entries: std.ArrayList(ArtifactEntry) = .empty,
    total_bytes: u64 = 0,
    max_bundle_bytes: u64,

    pub fn init(io: std.Io, alloc: std.mem.Allocator, dir_path: []const u8, max_bundle_bytes: u64) !BundleWriter {
        try std.Io.Dir.cwd().createDirPath(io, dir_path);
        // Clear any stale COMPLETE or PARTIAL markers before staging new run artifacts.
        deleteMarker(io, alloc, dir_path, "COMPLETE");
        deleteMarker(io, alloc, dir_path, "PARTIAL");
        return .{
            .alloc = alloc,
            .dir_path = try alloc.dupe(u8, dir_path),
            .max_bundle_bytes = max_bundle_bytes,
        };
    }

    pub fn deinit(self: *BundleWriter) void {
        for (self.entries.items) |e| self.alloc.free(e.name);
        self.entries.deinit(self.alloc);
        self.alloc.free(self.dir_path);
        self.* = undefined;
    }

    /// Validates that `name` is a flat, opaque artifact filename (spec §7.4:
    /// never allow sender-supplied arbitrary destination paths, traversals,
    /// hidden/temp names, or reserved bundle metadata names).
    pub fn isValidArtifactName(name: []const u8) bool {
        if (name.len == 0 or name.len > 128) return false;
        if (name[0] == '.') return false;
        if (std.ascii.eqlIgnoreCase(name, "COMPLETE") or
            std.ascii.eqlIgnoreCase(name, "PARTIAL") or
            std.ascii.eqlIgnoreCase(name, "manifest.txt"))
        {
            return false;
        }
        for (name) |c| {
            if (c == '/' or c == '\\' or c == ':' or c == 0) return false;
        }
        return true;
    }

    /// Atomically writes one artifact (temp file + rename), enforcing unique
    /// artifact names and `max_bundle_bytes`, and records its SHA-256 digest.
    pub fn writeArtifact(self: *BundleWriter, io: std.Io, name: []const u8, data: []const u8) !ArtifactEntry {
        if (!isValidArtifactName(name)) return error.InvalidArtifactName;
        for (self.entries.items) |existing| {
            if (std.ascii.eqlIgnoreCase(existing.name, name)) return error.DuplicateArtifact;
        }
        const next_total = std.math.add(u64, self.total_bytes, data.len) catch return error.BudgetExceeded;
        if (next_total > self.max_bundle_bytes) return error.BudgetExceeded;

        try writeFileAtomic(io, self.alloc, self.dir_path, name, data);

        var digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(data, &digest, .{});

        const owned_name = try self.alloc.dupe(u8, name);
        errdefer self.alloc.free(owned_name);
        const entry = ArtifactEntry{
            .name = owned_name,
            .byte_len = data.len,
            .sha256 = digest,
        };
        try self.entries.append(self.alloc, entry);
        self.total_bytes = next_total;
        return entry;
    }

    /// Writes `manifest.txt` and atomically publishes the `COMPLETE` marker.
    pub fn publishComplete(self: *BundleWriter, io: std.Io) !void {
        try self.writeManifest(io, "complete");
        deleteMarker(io, self.alloc, self.dir_path, "PARTIAL");
        try writeFileAtomic(io, self.alloc, self.dir_path, "COMPLETE", "complete\n");
    }

    /// Writes `manifest.txt` and atomically publishes an explicit `PARTIAL` marker
    /// preserving all surviving local artifacts (spec §10, A09).
    pub fn publishPartial(self: *BundleWriter, io: std.Io, reason: []const u8) !void {
        try self.writeManifest(io, "partial");
        deleteMarker(io, self.alloc, self.dir_path, "COMPLETE");
        const body = try std.fmt.allocPrint(self.alloc, "partial: {s}\n", .{reason});
        defer self.alloc.free(body);
        try writeFileAtomic(io, self.alloc, self.dir_path, "PARTIAL", body);
    }

    fn writeManifest(self: *BundleWriter, io: std.Io, state: []const u8) !void {
        var out: std.Io.Writer.Allocating = .init(self.alloc);
        defer out.deinit();
        const w = &out.writer;
        try w.print("status={s}\ntotal_bytes={d}\n", .{ state, self.total_bytes });
        for (self.entries.items) |e| {
            var hex: [64]u8 = undefined;
            _ = std.fmt.bufPrint(&hex, "{x}", .{e.sha256}) catch unreachable;
            try w.print("{s} {d} {s}\n", .{ hex, e.byte_len, e.name });
        }
        const bytes = try out.toOwnedSlice();
        defer self.alloc.free(bytes);
        try writeFileAtomic(io, self.alloc, self.dir_path, "manifest.txt", bytes);
    }
};

/// Inspects a bundle directory's publication marker. A directory without
/// `COMPLETE` is never treated as complete (spec §10).
pub fn inspectStatus(io: std.Io, alloc: std.mem.Allocator, dir_path: []const u8) !BundleStatus {
    const p_complete = try std.fs.path.join(alloc, &.{ dir_path, "COMPLETE" });
    defer alloc.free(p_complete);
    if (fileExists(io, p_complete)) return .complete;

    const p_partial = try std.fs.path.join(alloc, &.{ dir_path, "PARTIAL" });
    defer alloc.free(p_partial);
    if (fileExists(io, p_partial)) return .partial;

    return .missing;
}

fn fileExists(io: std.Io, path: []const u8) bool {
    std.Io.Dir.cwd().access(io, path, .{}) catch return false;
    return true;
}

fn deleteMarker(io: std.Io, alloc: std.mem.Allocator, dir_path: []const u8, name: []const u8) void {
    const p = std.fs.path.join(alloc, &.{ dir_path, name }) catch return;
    defer alloc.free(p);
    std.Io.Dir.cwd().deleteFile(io, p) catch {};
}

fn writeFileAtomic(io: std.Io, alloc: std.mem.Allocator, dir_path: []const u8, name: []const u8, data: []const u8) !void {
    const tmp_name = try std.fmt.allocPrint(alloc, ".{s}.tmp", .{name});
    defer alloc.free(tmp_name);
    const tmp_path = try std.fs.path.join(alloc, &.{ dir_path, tmp_name });
    defer alloc.free(tmp_path);
    const final_path = try std.fs.path.join(alloc, &.{ dir_path, name });
    defer alloc.free(final_path);

    {
        const file = try std.Io.Dir.cwd().createFile(io, tmp_path, .{ .truncate = true });
        defer file.close(io);
        try file.writeStreamingAll(io, data);
    }
    errdefer std.Io.Dir.cwd().deleteFile(io, tmp_path) catch {};

    try std.Io.Dir.cwd().rename(tmp_path, std.Io.Dir.cwd(), final_path, io);
}
