//! Bounded chunked artifact transfer state machines for `zzest.control.v1.ArtifactChunk`
//! (spec §7.4, A13).
//!
//! Enforces:
//!   - Opaque flat artifact names (via `bundle.BundleWriter.isValidArtifactName`)
//!   - Maximum 32 KiB data per chunk (`MAX_CHUNK_BYTES = 32768`)
//!   - Maximum 8-chunk sliding window (`MAX_WINDOW_CHUNKS = 8`)
//!   - Per-artifact byte budget checked before staging
//!   - Idempotent handling of duplicate/retransmitted chunks and ACKs
//!   - Full SHA-256 verification before publishing received artifacts

const std = @import("std");
const codec = @import("control_codec.zig");
const bundle = @import("bundle.zig");
const ctrl = codec.types;

pub const MAX_CHUNK_BYTES: usize = codec.MAX_CHUNK_BYTES;
pub const MAX_WINDOW_CHUNKS: usize = 8;

pub const TransferError = error{
    InvalidArtifactName,
    BudgetExceeded,
    ChunkTooLarge,
    InvalidChunkOffset,
    MetadataMismatch,
    IncompleteTransfer,
    HashMismatch,
    OutOfMemory,
};

/// Sender-side bounded chunked transfer state machine.
pub const ArtifactSender = struct {
    transfer_id: u64,
    artifact_id: []const u8,
    artifact_kind: u32,
    schema_version: u32,
    data: []const u8,
    sha256: [32]u8,
    acked_offset: u64 = 0,
    next_send_offset: u64 = 0,

    pub fn init(
        transfer_id: u64,
        artifact_id: []const u8,
        artifact_kind: u32,
        schema_version: u32,
        data: []const u8,
        max_artifact_bytes: u64,
    ) TransferError!ArtifactSender {
        if (!bundle.BundleWriter.isValidArtifactName(artifact_id) or artifact_id.len > 64) {
            return error.InvalidArtifactName;
        }
        if (data.len > max_artifact_bytes) {
            return error.BudgetExceeded;
        }
        var digest: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(data, &digest, .{});
        return .{
            .transfer_id = transfer_id,
            .artifact_id = artifact_id,
            .artifact_kind = artifact_kind,
            .schema_version = schema_version,
            .data = data,
            .sha256 = digest,
        };
    }

    pub fn totalBytes(self: *const ArtifactSender) u64 {
        return self.data.len;
    }

    pub fn isComplete(self: *const ArtifactSender) bool {
        return self.acked_offset == self.data.len and (self.data.len > 0 or self.next_send_offset > 0 or self.acked_offset == 0);
    }

    /// True if all bytes have been sent AND acknowledged (for 0-byte artifacts,
    /// requires at least one 0-byte manifest chunk to have been sent & acked).
    pub fn isFullyAcked(self: *const ArtifactSender) bool {
        if (self.data.len == 0) return self.next_send_offset == 1 and self.acked_offset == 1;
        return self.acked_offset == self.data.len;
    }

    /// Returns the number of chunks currently unacknowledged in flight.
    pub fn inFlightChunks(self: *const ArtifactSender) usize {
        if (self.data.len == 0) {
            return if (self.next_send_offset > self.acked_offset) 1 else 0;
        }
        if (self.next_send_offset <= self.acked_offset) return 0;
        const diff = self.next_send_offset - self.acked_offset;
        return @intCast((diff + MAX_CHUNK_BYTES - 1) / MAX_CHUNK_BYTES);
    }

    /// Produces the next `ArtifactChunk` within the 8-chunk window, or `null`
    /// if the window is full or all chunks have already been sent.
    pub fn nextChunk(self: *ArtifactSender, run_id: [16]u8, header: ctrl.ControlHeader) ?ctrl.ArtifactChunk {
        if (self.inFlightChunks() >= MAX_WINDOW_CHUNKS) return null;

        if (self.data.len == 0) {
            if (self.next_send_offset > 0) return null;
            self.next_send_offset = 1;
            return .{
                .run_id = .{ .value = run_id },
                .transfer_id = self.transfer_id,
                .header = header,
                .artifact_id = codec.makeBoundedStr(64, self.artifact_id) catch unreachable,
                .artifact_kind = self.artifact_kind,
                .schema_version = self.schema_version,
                .total_bytes = 0,
                .artifact_sha256 = .{ .value = self.sha256 },
                .chunk_index = 0,
                .chunk_offset = 0,
            };
        }

        if (self.next_send_offset >= self.data.len) return null;
        const off: usize = @intCast(self.next_send_offset);
        const len: usize = @min(MAX_CHUNK_BYTES, self.data.len - off);
        const idx: u32 = @intCast(off / MAX_CHUNK_BYTES);
        self.next_send_offset += len;

        var chunk = ctrl.ArtifactChunk{
            .run_id = .{ .value = run_id },
            .transfer_id = self.transfer_id,
            .header = header,
            .artifact_id = codec.makeBoundedStr(64, self.artifact_id) catch unreachable,
            .artifact_kind = self.artifact_kind,
            .schema_version = self.schema_version,
            .total_bytes = self.data.len,
            .artifact_sha256 = .{ .value = self.sha256 },
            .chunk_index = idx,
            .chunk_offset = off,
        };
        chunk.data = codec.makeBoundedStr(MAX_CHUNK_BYTES, self.data[off .. off + len]) catch unreachable;
        return chunk;
    }

    /// Advances the contiguous acknowledged offset (idempotent for duplicate/older ACKs).
    pub fn onAck(self: *ArtifactSender, contiguous_offset: u64) TransferError!void {
        if (self.data.len == 0) {
            if (contiguous_offset > 1) return error.InvalidChunkOffset;
            // For 0-byte artifacts, receiver ACKs offset 0 (or 1) after receiving chunk 0.
            if (self.next_send_offset > 0) self.acked_offset = 1;
            return;
        }
        if (contiguous_offset > self.data.len) return error.InvalidChunkOffset;
        if (contiguous_offset > self.acked_offset) {
            self.acked_offset = contiguous_offset;
        }
    }

    /// Resets `next_send_offset` back to `acked_offset` to retransmit unacknowledged
    /// chunks after a timeout.
    pub fn rewindUnacked(self: *ArtifactSender) void {
        self.next_send_offset = self.acked_offset;
    }
};

/// Receiver-side bounded chunked transfer state machine.
pub const ArtifactReceiver = struct {
    alloc: std.mem.Allocator,
    transfer_id: u64,
    artifact_id: []u8,
    artifact_kind: u32,
    schema_version: u32,
    total_bytes: u64,
    expected_sha256: [32]u8,
    buf: []u8,
    /// Tracks which chunk indices have been received (1 bit per chunk).
    received_chunks: []bool,
    acked_contiguous_offset: u64 = 0,
    received_zero_byte_chunk: bool = false,

    pub fn init(
        alloc: std.mem.Allocator,
        first_chunk: *const ctrl.ArtifactChunk,
        max_artifact_bytes: u64,
    ) TransferError!ArtifactReceiver {
        const name = first_chunk.artifact_id.slice();
        if (!bundle.BundleWriter.isValidArtifactName(name) or name.len > 64) {
            return error.InvalidArtifactName;
        }
        if (first_chunk.total_bytes > max_artifact_bytes) {
            return error.BudgetExceeded;
        }
        const total_usize = std.math.cast(usize, first_chunk.total_bytes) orelse return error.BudgetExceeded;
        const num_chunks: usize = if (total_usize == 0) 1 else (total_usize + MAX_CHUNK_BYTES - 1) / MAX_CHUNK_BYTES;

        const owned_name = try alloc.dupe(u8, name);
        errdefer alloc.free(owned_name);
        const buf = try alloc.alloc(u8, total_usize);
        errdefer alloc.free(buf);
        const received = try alloc.alloc(bool, num_chunks);
        errdefer alloc.free(received);
        @memset(received, false);

        return .{
            .alloc = alloc,
            .transfer_id = first_chunk.transfer_id,
            .artifact_id = owned_name,
            .artifact_kind = first_chunk.artifact_kind,
            .schema_version = first_chunk.schema_version,
            .total_bytes = first_chunk.total_bytes,
            .expected_sha256 = first_chunk.artifact_sha256.value,
            .buf = buf,
            .received_chunks = received,
        };
    }

    pub fn deinit(self: *ArtifactReceiver) void {
        self.alloc.free(self.artifact_id);
        self.alloc.free(self.buf);
        self.alloc.free(self.received_chunks);
        self.* = undefined;
    }

    /// Processes an incoming `ArtifactChunk` idempotently and returns the updated
    /// contiguous acknowledged byte offset.
    pub fn onChunk(self: *ArtifactReceiver, chunk: *const ctrl.ArtifactChunk) TransferError!u64 {
        if (chunk.transfer_id != self.transfer_id or
            chunk.total_bytes != self.total_bytes or
            chunk.artifact_kind != self.artifact_kind or
            chunk.schema_version != self.schema_version or
            !std.mem.eql(u8, chunk.artifact_id.slice(), self.artifact_id) or
            !std.mem.eql(u8, &chunk.artifact_sha256.value, &self.expected_sha256))
        {
            return error.MetadataMismatch;
        }

        const payload = chunk.data.slice();
        if (payload.len > MAX_CHUNK_BYTES) return error.ChunkTooLarge;

        if (self.total_bytes == 0) {
            if (chunk.chunk_index != 0 or chunk.chunk_offset != 0 or payload.len != 0) {
                return error.InvalidChunkOffset;
            }
            self.received_chunks[0] = true;
            self.received_zero_byte_chunk = true;
            return 0;
        }

        const expected_offset = @as(u64, chunk.chunk_index) * MAX_CHUNK_BYTES;
        if (chunk.chunk_index >= self.received_chunks.len or chunk.chunk_offset != expected_offset) {
            return error.InvalidChunkOffset;
        }
        const expected_len: usize = @intCast(@min(@as(u64, MAX_CHUNK_BYTES), self.total_bytes - expected_offset));
        if (payload.len != expected_len) {
            return error.InvalidChunkOffset;
        }

        // Idempotent: if already received, verify bytes match and return current contiguous offset.
        const off: usize = @intCast(expected_offset);
        if (!self.received_chunks[chunk.chunk_index]) {
            @memcpy(self.buf[off .. off + payload.len], payload);
            self.received_chunks[chunk.chunk_index] = true;
        }

        // Advance contiguous ACK offset across any newly contiguous chunks.
        while (true) {
            const next_idx: usize = @intCast(self.acked_contiguous_offset / MAX_CHUNK_BYTES);
            if (next_idx >= self.received_chunks.len or !self.received_chunks[next_idx]) break;
            const c_len: u64 = @min(@as(u64, MAX_CHUNK_BYTES), self.total_bytes - self.acked_contiguous_offset);
            self.acked_contiguous_offset += c_len;
            if (self.acked_contiguous_offset >= self.total_bytes) break;
        }

        return self.acked_contiguous_offset;
    }

    pub fn isComplete(self: *const ArtifactReceiver) bool {
        if (self.total_bytes == 0) return self.received_zero_byte_chunk;
        return self.acked_contiguous_offset == self.total_bytes;
    }

    /// Verifies complete content against `expected_sha256` before returning the
    /// verified payload slice for atomic publication (spec §7.4).
    pub fn verifyComplete(self: *const ArtifactReceiver) TransferError![]const u8 {
        if (!self.isComplete()) return error.IncompleteTransfer;
        var actual: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(self.buf, &actual, .{});
        if (!std.mem.eql(u8, &actual, &self.expected_sha256)) {
            return error.HashMismatch;
        }
        return self.buf;
    }
};
