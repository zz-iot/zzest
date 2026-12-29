//! Data-plane workload execution for `zzest-worker` (M6).
//!
//! Supports `throughput`, `rtt_echo`, `transient_local_prepopulate`, and
//! `transient_local_catchup` across both unfragmented `DATA` payloads and
//! fragmented `DATA_FRAG` (> MTU / > socket buffer) payloads.

const std = @import("std");
const zzdds = @import("zzdds");
const DDS = @import("zzdds_generated").DDS;
const probe_gen = @import("zzest_probe_gen");
const common = @import("zzest_common");
const codec = @import("ipc_codec.zig");
const ipc = codec.types;

pub const WORKLOAD_NONE: u8 = 0;
pub const WORKLOAD_THROUGHPUT: u8 = 1;
pub const WORKLOAD_RTT_ECHO: u8 = 2;
pub const WORKLOAD_TL_PREPOPULATE: u8 = 3;
pub const WORKLOAD_TL_CATCHUP: u8 = 4;

pub const SEQ_TRACKING_EXACT: u8 = 0;
pub const SEQ_TRACKING_WINDOW64: u8 = 1;

/// Stamps deterministic boundary markers (first 8B and last 8B so both the
/// first and final fragments of a `DATA_FRAG` sample are uniquely verified)
/// and returns the CRC-32 of the entire payload buffer.
pub fn stampPayload(buf: []u8, sender_id: u32, seq: u64) u32 {
    if (buf.len >= 8) {
        std.mem.writeInt(u64, buf[0..8], seq, .little);
    }
    if (buf.len >= 16) {
        const tail_val: u64 = seq ^ (@as(u64, sender_id) << 32) ^ 0xa5a5_5a5a_1234_5678;
        std.mem.writeInt(u64, buf[buf.len - 8 ..][0..8], tail_val, .little);
    } else if (buf.len > 0 and buf.len < 8) {
        buf[0] = @truncate(seq ^ sender_id);
    }
    return std.hash.Crc32.hash(buf);
}

/// Initializes a reusable payload buffer with a non-trivial byte pattern.
pub fn initPayloadBuffer(buf: []u8, sender_id: u32) void {
    for (buf, 0..) |*b, i| {
        b.* = @truncate((i *% 31 +% sender_id *% 17 +% 0x5a) & 0xff);
    }
}

/// Verifies length (when `expected_bytes > 0`) and CRC-32 of a received sample
/// (works for both `WorkloadSample` and `KeyedWorkloadSample`).
pub fn verifyPayload(sample: anytype, expected_bytes: u32) bool {
    const len = sample.payload._length;
    if (expected_bytes > 0 and len != expected_bytes) return false;
    if (len == 0) return sample.payload_crc == std.hash.Crc32.hash(&.{});
    const ptr = sample.payload._buffer orelse return false;
    const slice = ptr[0..len];
    return std.hash.Crc32.hash(slice) == sample.payload_crc;
}

/// Tracks per-`(sender_id, instance_id)` sequence numbers in either:
/// - `.exact` (default): per-stream `DynamicBitSetUnmanaged` for exact deduplication
///   at any reordering depth (bounded at `MAX_EXACT_BITS` per stream).
/// - `.window64`: 64-entry sliding window per stream (no per-sample bitset growth);
///   conservatively treats arrivals >63 behind `last_seq` as non-unique duplicates
///   so trailing loss is never undercounted.
pub const SenderTracker = struct {
    const MAX_STREAMS: usize = 16_384;
    const MAX_EXACT_BITS: usize = 16_000_000;

    pub const Mode = enum(u8) {
        exact = SEQ_TRACKING_EXACT,
        window64 = SEQ_TRACKING_WINDOW64,

        pub fn fromByte(b: u8) Mode {
            return if (b == SEQ_TRACKING_WINDOW64) .window64 else .exact;
        }
    };

    const Entry = struct {
        last_seq: u64 = 0,
        seen_mask: u64 = 0,
        seen_bits: std.DynamicBitSetUnmanaged = .{},
        exact_fallback: bool = false,
    };

    mode: Mode = .exact,
    entries: std.AutoHashMapUnmanaged(u64, Entry) = .{},
    samples_received: u64 = 0,
    samples_lost: u64 = 0,
    samples_out_of_order: u64 = 0,
    samples_duplicate: u64 = 0,
    exact_overflow: bool = false,

    pub fn init(mode: Mode) SenderTracker {
        return .{ .mode = mode };
    }

    pub fn deinit(self: *SenderTracker, alloc: std.mem.Allocator) void {
        var it = self.entries.valueIterator();
        while (it.next()) |e| {
            if (e.seen_bits.bit_length > 0) {
                e.seen_bits.deinit(alloc);
                e.seen_bits = .{};
            }
        }
        self.entries.deinit(alloc);
    }

    fn ensureExactBit(self: *SenderTracker, e: *Entry, alloc: std.mem.Allocator, bit_idx: usize) bool {
        if (bit_idx >= MAX_EXACT_BITS) {
            e.exact_fallback = true;
            self.exact_overflow = true;
            return false;
        }
        if (bit_idx < e.seen_bits.bit_length) return true;
        var new_cap: usize = if (e.seen_bits.bit_length == 0) 1024 else e.seen_bits.bit_length;
        while (new_cap <= bit_idx) {
            new_cap = @min(MAX_EXACT_BITS, new_cap * 2);
            if (new_cap == MAX_EXACT_BITS) break;
        }
        e.seen_bits.resize(alloc, new_cap, false) catch {
            e.exact_fallback = true;
            self.exact_overflow = true;
            return false;
        };
        return bit_idx < e.seen_bits.bit_length;
    }

    pub fn observe(self: *SenderTracker, alloc: std.mem.Allocator, sender_id: u32, seq: u64) void {
        self.observeStream(alloc, sender_id, 0, seq);
    }

    pub fn observeStream(self: *SenderTracker, alloc: std.mem.Allocator, sender_id: u32, instance_id: u32, seq: u64) void {
        self.samples_received += 1;
        if (seq == 0) return;

        const stream_key: u64 = (@as(u64, sender_id) << 32) | @as(u64, instance_id);
        const e = self.entries.getPtr(stream_key) orelse {
            if (self.entries.count() >= MAX_STREAMS) {
                self.exact_overflow = true;
                return;
            }
            const gop = self.entries.getOrPut(alloc, stream_key) catch {
                self.exact_overflow = true;
                return;
            };
            const new_e = gop.value_ptr;
            new_e.* = .{
                .last_seq = seq,
                .seen_mask = 1,
            };
            if (self.mode == .exact) {
                const bit_idx: usize = std.math.cast(usize, seq - 1) orelse MAX_EXACT_BITS;
                if (self.ensureExactBit(new_e, alloc, bit_idx)) {
                    new_e.seen_bits.set(bit_idx);
                }
            }
            if (seq > 1) {
                self.samples_lost += seq - 1;
            }
            return;
        };
        const use_exact = self.mode == .exact and !e.exact_fallback;
        if (seq > e.last_seq) {
            const advance = seq - e.last_seq;
            if (advance > 1) {
                self.samples_lost += advance - 1;
            }
            if (advance >= 64) {
                e.seen_mask = 1;
            } else {
                e.seen_mask = (e.seen_mask << @intCast(advance)) | 1;
            }
            if (use_exact) {
                const bit_idx: usize = std.math.cast(usize, seq - 1) orelse MAX_EXACT_BITS;
                if (self.ensureExactBit(e, alloc, bit_idx)) {
                    e.seen_bits.set(bit_idx);
                }
            }
            e.last_seq = seq;
        } else {
            const diff = e.last_seq - seq;
            if (use_exact) {
                const bit_idx: usize = std.math.cast(usize, seq - 1) orelse MAX_EXACT_BITS;
                if (bit_idx < e.seen_bits.bit_length) {
                    if (e.seen_bits.isSet(bit_idx)) {
                        self.samples_duplicate += 1;
                    } else {
                        e.seen_bits.set(bit_idx);
                        if (diff < 64) {
                            e.seen_mask |= @as(u64, 1) << @intCast(diff);
                        }
                        self.samples_out_of_order += 1;
                        self.samples_lost -|= 1;
                    }
                    return;
                }
            }
            if (diff < 64) {
                const bit: u64 = @as(u64, 1) << @intCast(diff);
                if ((e.seen_mask & bit) != 0) {
                    self.samples_duplicate += 1;
                } else {
                    e.seen_mask |= bit;
                    self.samples_out_of_order += 1;
                    self.samples_lost -|= 1;
                }
            } else {
                // Conservative window64 fallback: do not count out-of-window
                // arrivals as unique deliveries so trailing loss is never undercounted.
                self.samples_out_of_order += 1;
                self.samples_duplicate += 1;
            }
        }
    }
};

/// Exports a `common.stats.Histogram` into the compact sparse wire fields of
/// `ipc.WorkloadStateResult`.
pub fn exportHistogramInto(hist: *const common.stats.Histogram, out: *ipc.WorkloadStateResult) void {
    out.rtt_valid_count = hist.valid_count;
    out.rtt_invalid_count = hist.invalid_count;
    out.rtt_overflow_count = hist.overflow_count;
    out.rtt_min_ns = hist.moments.min_ns;
    out.rtt_max_ns = hist.moments.max_ns;
    out.rtt_mean_ns = hist.moments.mean;
    out.rtt_m2 = hist.moments.m2;
    out.rtt_bins_truncated = false;
    out.rtt_bins.len = 0;
    for (hist.bins, 0..) |c, i| {
        if (c == 0) continue;
        out.rtt_bins.append(.{
            .bin = @intCast(i),
            .count = c,
        }) catch {
            out.rtt_bins_truncated = true;
            break;
        };
    }
}

pub const RunOutcome = struct {
    ok: bool,
    result: ipc.WorkloadStateResult,
};

fn makeSample(
    comptime SampleT: type,
    instance_id: u32,
    seq: u64,
    sender_id: u32,
    send_ns: u64,
    crc: u32,
    payload_buf: []u8,
) SampleT {
    const payload: @FieldType(SampleT, "payload") = .{
        ._maximum = @as(u32, @intCast(payload_buf.len)),
        ._length = @as(u32, @intCast(payload_buf.len)),
        ._buffer = if (payload_buf.len > 0) payload_buf.ptr else null,
        ._release = false,
    };
    if (SampleT == probe_gen.zzest.KeyedWorkloadSample) {
        return .{
            .instance_id = instance_id,
            .seq = seq,
            .sender_id = sender_id,
            .send_ns = send_ns,
            .payload_crc = crc,
            .payload = payload,
        };
    }
    return .{
        .seq = seq,
        .sender_id = sender_id,
        .send_ns = send_ns,
        .payload_crc = crc,
        .payload = payload,
    };
}

fn runThroughputWriterTyped(
    comptime SampleT: type,
    comptime WriterT: type,
    io: std.Io,
    alloc: std.mem.Allocator,
    writer: *WriterT,
    process_id: u32,
    cmd: ipc.Command,
    deadline_ns: u64,
) !RunOutcome {
    const is_keyed = (SampleT == probe_gen.zzest.KeyedWorkloadSample);
    const inst_count: u32 = if (is_keyed) @max(cmd.workload_instance_count, 1) else 1;
    const inst_seqs = try alloc.alloc(u64, inst_count);
    defer alloc.free(inst_seqs);
    @memset(inst_seqs, 0);

    const payload_len: usize = cmd.workload_payload_bytes;
    const payload_buf = try alloc.alloc(u8, payload_len);
    defer alloc.free(payload_buf);
    initPayloadBuffer(payload_buf, process_id);

    const start_ns = common.clock.monotonicNs(io);
    const dur_ns: u64 = if (cmd.workload_duration_ms > 0)
        @as(u64, cmd.workload_duration_ms) * std.time.ns_per_ms
    else
        0;
    const stop_ns: u64 = if (dur_ns > 0)
        @min(std.math.add(u64, start_ns, dur_ns) catch deadline_ns, deadline_ns)
    else
        deadline_ns;
    const max_samples: u64 = cmd.workload_sample_count;
    const period_ns: u64 = if (cmd.workload_rate_hz > 0)
        @max(@as(u64, 1), std.time.ns_per_s / @as(u64, cmd.workload_rate_hz))
    else
        0;

    var samples_sent: u64 = 0;
    var bytes_sent: u64 = 0;
    var next_send_ns = start_ns;

    while (true) {
        const now_ns = common.clock.monotonicNs(io);
        if (now_ns >= stop_ns) break;
        if (max_samples > 0 and samples_sent >= max_samples) break;

        if (period_ns > 0 and now_ns < next_send_ns) {
            const wait_ns = @min(next_send_ns - now_ns, stop_ns - now_ns);
            if (wait_ns > 0) common.clock.sleepNs(io, @min(wait_ns, 5 * std.time.ns_per_ms));
            continue;
        }

        const inst_idx: usize = @intCast(samples_sent % inst_count);
        const inst_id: u32 = if (is_keyed) @intCast(inst_idx + 1) else 0;
        const next_seq = inst_seqs[inst_idx] + 1;
        const crc = stampPayload(payload_buf, process_id ^ inst_id, next_seq);
        const send_ns = common.clock.monotonicNs(io);
        const sample = makeSample(SampleT, inst_id, next_seq, process_id, send_ns, crc, payload_buf);
        writer.write(sample, DDS.HANDLE_NIL) catch {
            // Brief backoff on transient send backpressure / queue full without advancing seq.
            common.clock.sleepNs(io, 1 * std.time.ns_per_ms);
            continue;
        };
        inst_seqs[inst_idx] = next_seq;
        samples_sent += 1;
        bytes_sent += payload_len;
        if (period_ns > 0) {
            next_send_ns = std.math.add(u64, next_send_ns, period_ns) catch stop_ns;
        }
    }

    const end_ns = common.clock.monotonicNs(io);
    // Brief settle clamped to remaining state deadline so in-flight reliable fragments drain.
    if (samples_sent > 0 and end_ns < deadline_ns) {
        common.clock.sleepNs(io, @min(50 * std.time.ns_per_ms, deadline_ns - end_ns));
    }

    return .{
        .ok = samples_sent > 0 or (max_samples == 0 and dur_ns == 0),
        .result = .{
            .state_id = cmd.header.state_id,
            .occurrence_epoch = cmd.header.occurrence_epoch,
            .workload_kind = cmd.workload_kind,
            .payload_bytes = cmd.workload_payload_bytes,
            .duration_ns = end_ns -| start_ns,
            .samples_sent = samples_sent,
            .bytes_sent = bytes_sent,
        },
    };
}

pub fn runThroughputWriter(
    io: std.Io,
    alloc: std.mem.Allocator,
    writer: *probe_gen.zzest.WorkloadSampleDataWriter,
    process_id: u32,
    cmd: ipc.Command,
    deadline_ns: u64,
) !RunOutcome {
    return runThroughputWriterTyped(
        probe_gen.zzest.WorkloadSample,
        probe_gen.zzest.WorkloadSampleDataWriter,
        io,
        alloc,
        writer,
        process_id,
        cmd,
        deadline_ns,
    );
}

pub fn runKeyedThroughputWriter(
    io: std.Io,
    alloc: std.mem.Allocator,
    writer: *probe_gen.zzest.KeyedWorkloadSampleDataWriter,
    process_id: u32,
    cmd: ipc.Command,
    deadline_ns: u64,
) !RunOutcome {
    return runThroughputWriterTyped(
        probe_gen.zzest.KeyedWorkloadSample,
        probe_gen.zzest.KeyedWorkloadSampleDataWriter,
        io,
        alloc,
        writer,
        process_id,
        cmd,
        deadline_ns,
    );
}

fn runThroughputReaderTyped(
    comptime SampleT: type,
    comptime ReaderT: type,
    io: std.Io,
    alloc: std.mem.Allocator,
    reader: *ReaderT,
    cmd: ipc.Command,
    deadline_ns: u64,
) RunOutcome {
    const is_keyed = (SampleT == probe_gen.zzest.KeyedWorkloadSample);
    const start_ns = common.clock.monotonicNs(io);
    const dur_ns: u64 = if (cmd.workload_duration_ms > 0)
        @as(u64, cmd.workload_duration_ms) * std.time.ns_per_ms
    else
        0;
    // Allow a small 150ms tail grace after duration so in-flight reliable fragments finish arriving.
    const grace_ns: u64 = 150 * std.time.ns_per_ms;
    const stop_ns: u64 = if (dur_ns > 0)
        @min(std.math.add(u64, start_ns, dur_ns + grace_ns) catch deadline_ns, deadline_ns)
    else
        deadline_ns;
    const expected_total: u64 = if (cmd.workload_sample_count > 0)
        @as(u64, cmd.workload_sample_count) * @as(u64, @max(cmd.expected_peers, 1))
    else
        0;

    var tracker = SenderTracker.init(SenderTracker.Mode.fromByte(cmd.workload_sequence_tracking));
    defer tracker.deinit(alloc);
    var bytes_received: u64 = 0;
    var payload_corrupt: u64 = 0;

    while (true) {
        var got_any = false;
        while (common.clock.monotonicNs(io) < stop_ns) {
            var sample: SampleT = .{};
            var info: DDS.SampleInfo = undefined;
            const got = reader.take_next_sample(&sample, &info) catch break;
            if (!got) break;
            defer sample.deinit(alloc);
            if (!info.valid_data) continue;
            got_any = true;
            const inst_id: u32 = if (is_keyed) sample.instance_id else 0;
            tracker.observeStream(alloc, sample.sender_id, inst_id, sample.seq);
            bytes_received += sample.payload._length;
            if (!verifyPayload(&sample, cmd.workload_payload_bytes)) {
                payload_corrupt += 1;
            }
            if (expected_total > 0 and tracker.samples_received >= expected_total) break;
        }
        if (expected_total > 0 and tracker.samples_received >= expected_total) break;
        if (common.clock.monotonicNs(io) >= stop_ns) break;
        if (!got_any) common.clock.sleepNs(io, 1 * std.time.ns_per_ms);
    }

    const end_ns = common.clock.monotonicNs(io);
    const measured_dur = if (dur_ns > 0) @min(end_ns -| start_ns, dur_ns) else (end_ns -| start_ns);
    const delivery_ok = if (expected_total > 0)
        tracker.samples_received >= expected_total
    else
        (cmd.expected_peers == 0 or tracker.samples_received > 0);
    return .{
        .ok = payload_corrupt == 0 and delivery_ok and !tracker.exact_overflow,
        .result = .{
            .state_id = cmd.header.state_id,
            .occurrence_epoch = cmd.header.occurrence_epoch,
            .workload_kind = cmd.workload_kind,
            .payload_bytes = cmd.workload_payload_bytes,
            .duration_ns = measured_dur,
            .samples_received = tracker.samples_received,
            .bytes_received = bytes_received,
            .samples_lost = tracker.samples_lost,
            .samples_out_of_order = tracker.samples_out_of_order,
            .samples_duplicate = tracker.samples_duplicate,
            .payload_corrupt = payload_corrupt,
            .seq_tracking_overflow = tracker.exact_overflow,
        },
    };
}

pub fn runThroughputReader(
    io: std.Io,
    alloc: std.mem.Allocator,
    reader: *probe_gen.zzest.WorkloadSampleDataReader,
    cmd: ipc.Command,
    deadline_ns: u64,
) RunOutcome {
    return runThroughputReaderTyped(
        probe_gen.zzest.WorkloadSample,
        probe_gen.zzest.WorkloadSampleDataReader,
        io,
        alloc,
        reader,
        cmd,
        deadline_ns,
    );
}

pub fn runKeyedThroughputReader(
    io: std.Io,
    alloc: std.mem.Allocator,
    reader: *probe_gen.zzest.KeyedWorkloadSampleDataReader,
    cmd: ipc.Command,
    deadline_ns: u64,
) RunOutcome {
    return runThroughputReaderTyped(
        probe_gen.zzest.KeyedWorkloadSample,
        probe_gen.zzest.KeyedWorkloadSampleDataReader,
        io,
        alloc,
        reader,
        cmd,
        deadline_ns,
    );
}

pub fn runRttPing(
    io: std.Io,
    alloc: std.mem.Allocator,
    writer: *probe_gen.zzest.WorkloadSampleDataWriter,
    reply_reader: *probe_gen.zzest.WorkloadSampleDataReader,
    process_id: u32,
    cmd: ipc.Command,
    deadline_ns: u64,
) !RunOutcome {
    const payload_len: usize = cmd.workload_payload_bytes;
    const payload_buf = try alloc.alloc(u8, payload_len);
    defer alloc.free(payload_buf);
    initPayloadBuffer(payload_buf, process_id);

    var hist = try common.stats.Histogram.init(alloc);
    defer hist.deinit();

    // Brief settle clamped to deadline so companion reply topic finishes SEDP matching before first ping.
    const settle_now = common.clock.monotonicNs(io);
    if (settle_now < deadline_ns) {
        common.clock.sleepNs(io, @min(150 * std.time.ns_per_ms, deadline_ns - settle_now));
    }

    const start_ns = common.clock.monotonicNs(io);
    const dur_ns: u64 = if (cmd.workload_duration_ms > 0)
        @as(u64, cmd.workload_duration_ms) * std.time.ns_per_ms
    else
        0;
    const stop_ns: u64 = if (dur_ns > 0)
        @min(std.math.add(u64, start_ns, dur_ns) catch deadline_ns, deadline_ns)
    else
        deadline_ns;
    const max_samples: u64 = cmd.workload_sample_count;
    const period_ns: u64 = if (cmd.workload_rate_hz > 0)
        @max(@as(u64, 1), std.time.ns_per_s / @as(u64, cmd.workload_rate_hz))
    else
        0;

    var seq: u64 = 0;
    var samples_sent: u64 = 0;
    var samples_received: u64 = 0;
    var bytes_sent: u64 = 0;
    var bytes_received: u64 = 0;
    var samples_lost: u64 = 0;
    var payload_corrupt: u64 = 0;
    var next_send_ns = start_ns;

    while (true) {
        const now_ns = common.clock.monotonicNs(io);
        if (now_ns >= stop_ns) break;
        if (max_samples > 0 and samples_sent >= max_samples) break;

        if (period_ns > 0 and now_ns < next_send_ns) {
            const wait_ns = @min(next_send_ns - now_ns, stop_ns - now_ns);
            if (wait_ns > 0) common.clock.sleepNs(io, @min(wait_ns, 5 * std.time.ns_per_ms));
            continue;
        }

        const next_seq = seq + 1;
        const crc = stampPayload(payload_buf, process_id, next_seq);
        const t_send = common.clock.monotonicNs(io);
        const sample = probe_gen.zzest.WorkloadSample{
            .seq = next_seq,
            .sender_id = process_id,
            .send_ns = t_send,
            .payload_crc = crc,
            .payload = .{
                ._maximum = @intCast(payload_buf.len),
                ._length = @intCast(payload_buf.len),
                ._buffer = if (payload_buf.len > 0) payload_buf.ptr else null,
                ._release = false,
            },
        };
        writer.write(sample, DDS.HANDLE_NIL) catch {
            common.clock.sleepNs(io, 1 * std.time.ns_per_ms);
            continue;
        };
        seq = next_seq;
        samples_sent += 1;
        bytes_sent += payload_len;

        // Wait for matching echo reply (bounded by min(1s, stop_ns), checked every iteration).
        const reply_deadline = @min(
            std.math.add(u64, t_send, 1 * std.time.ns_per_s) catch stop_ns,
            stop_ns,
        );
        var got_reply = false;
        while (common.clock.monotonicNs(io) < reply_deadline) {
            var reply: probe_gen.zzest.WorkloadSample = .{};
            var info: DDS.SampleInfo = undefined;
            const got = reply_reader.take_next_sample(&reply, &info) catch false;
            if (got) {
                defer reply.deinit(alloc);
                if (info.valid_data and reply.sender_id == process_id and reply.seq == seq) {
                    const t_recv = common.clock.monotonicNs(io);
                    samples_received += 1;
                    bytes_received += reply.payload._length;
                    if (!verifyPayload(&reply, cmd.workload_payload_bytes)) {
                        payload_corrupt += 1;
                    } else if (t_recv >= t_send) {
                        hist.recordUnsigned(t_recv - t_send);
                    } else {
                        hist.recordSigned(-1);
                    }
                    got_reply = true;
                    break;
                }
            } else {
                common.clock.sleepNs(io, 200 * std.time.ns_per_us);
            }
        }
        if (!got_reply) {
            samples_lost += 1;
        }
        if (period_ns > 0) {
            next_send_ns = std.math.add(u64, next_send_ns, period_ns) catch stop_ns;
        }
    }

    const end_ns = common.clock.monotonicNs(io);
    var res = ipc.WorkloadStateResult{
        .state_id = cmd.header.state_id,
        .occurrence_epoch = cmd.header.occurrence_epoch,
        .workload_kind = cmd.workload_kind,
        .payload_bytes = cmd.workload_payload_bytes,
        .duration_ns = end_ns -| start_ns,
        .samples_sent = samples_sent,
        .samples_received = samples_received,
        .bytes_sent = bytes_sent,
        .bytes_received = bytes_received,
        .samples_lost = samples_lost,
        .payload_corrupt = payload_corrupt,
    };
    exportHistogramInto(&hist, &res);

    return .{
        .ok = payload_corrupt == 0 and samples_received > 0,
        .result = res,
    };
}

pub fn runRttEcho(
    io: std.Io,
    alloc: std.mem.Allocator,
    reader: *probe_gen.zzest.WorkloadSampleDataReader,
    reply_writer: *probe_gen.zzest.WorkloadSampleDataWriter,
    cmd: ipc.Command,
    deadline_ns: u64,
) RunOutcome {
    const start_ns = common.clock.monotonicNs(io);
    const dur_ns: u64 = if (cmd.workload_duration_ms > 0)
        @as(u64, cmd.workload_duration_ms) * std.time.ns_per_ms
    else
        0;
    // Stay active slightly longer than the pingers' duration + 150ms settle so late pings still get echoed.
    const extra_ns: u64 = 300 * std.time.ns_per_ms;
    const stop_ns: u64 = if (dur_ns > 0)
        @min(std.math.add(u64, start_ns, dur_ns + extra_ns) catch deadline_ns, deadline_ns)
    else
        deadline_ns;
    const expected_total: u64 = if (cmd.workload_sample_count > 0 and dur_ns == 0)
        @as(u64, cmd.workload_sample_count) * @as(u64, @max(cmd.expected_peers, 1))
    else
        0;

    var samples_received: u64 = 0;
    var samples_sent: u64 = 0;
    var bytes_received: u64 = 0;
    var bytes_sent: u64 = 0;
    var payload_corrupt: u64 = 0;

    while (true) {
        var got_any = false;
        while (common.clock.monotonicNs(io) < stop_ns) {
            var sample: probe_gen.zzest.WorkloadSample = .{};
            var info: DDS.SampleInfo = undefined;
            const got = reader.take_next_sample(&sample, &info) catch break;
            if (!got) break;
            defer sample.deinit(alloc);
            if (!info.valid_data) continue;
            got_any = true;
            samples_received += 1;
            bytes_received += sample.payload._length;
            if (!verifyPayload(&sample, cmd.workload_payload_bytes)) {
                payload_corrupt += 1;
            }
            // Reflect verbatim onto the reply topic.
            reply_writer.write(sample, DDS.HANDLE_NIL) catch continue;
            samples_sent += 1;
            bytes_sent += sample.payload._length;
            if (expected_total > 0 and samples_sent >= expected_total) break;
        }
        if (expected_total > 0 and samples_sent >= expected_total) break;
        if (common.clock.monotonicNs(io) >= stop_ns) break;
        if (!got_any) common.clock.sleepNs(io, 200 * std.time.ns_per_us);
    }

    const end_ns = common.clock.monotonicNs(io);
    return .{
        .ok = payload_corrupt == 0,
        .result = .{
            .state_id = cmd.header.state_id,
            .occurrence_epoch = cmd.header.occurrence_epoch,
            .workload_kind = cmd.workload_kind,
            .payload_bytes = cmd.workload_payload_bytes,
            .duration_ns = end_ns -| start_ns,
            .samples_sent = samples_sent,
            .samples_received = samples_received,
            .bytes_sent = bytes_sent,
            .bytes_received = bytes_received,
            .payload_corrupt = payload_corrupt,
        },
    };
}

fn runTransientLocalPrepopulateTyped(
    comptime SampleT: type,
    comptime WriterT: type,
    io: std.Io,
    alloc: std.mem.Allocator,
    writer: *WriterT,
    process_id: u32,
    cmd: ipc.Command,
    deadline_ns: u64,
) !RunOutcome {
    const is_keyed = (SampleT == probe_gen.zzest.KeyedWorkloadSample);
    const inst_count: u32 = if (is_keyed) @max(cmd.workload_instance_count, 1) else 1;
    const inst_seqs = try alloc.alloc(u64, inst_count);
    defer alloc.free(inst_seqs);
    @memset(inst_seqs, 0);

    const payload_len: usize = cmd.workload_payload_bytes;
    const payload_buf = try alloc.alloc(u8, payload_len);
    defer alloc.free(payload_buf);
    initPayloadBuffer(payload_buf, process_id);

    const start_ns = common.clock.monotonicNs(io);
    const target: u64 = cmd.workload_sample_count;
    var samples_sent: u64 = 0;
    var bytes_sent: u64 = 0;

    while (samples_sent < target) {
        if (common.clock.monotonicNs(io) >= deadline_ns) break;
        const inst_idx: usize = @intCast(samples_sent % inst_count);
        const inst_id: u32 = if (is_keyed) @intCast(inst_idx + 1) else 0;
        const next_seq = inst_seqs[inst_idx] + 1;
        const crc = stampPayload(payload_buf, process_id ^ inst_id, next_seq);
        const sample = makeSample(SampleT, inst_id, next_seq, process_id, common.clock.monotonicNs(io), crc, payload_buf);
        writer.write(sample, DDS.HANDLE_NIL) catch {
            common.clock.sleepNs(io, 1 * std.time.ns_per_ms);
            continue;
        };
        inst_seqs[inst_idx] = next_seq;
        samples_sent += 1;
        bytes_sent += payload_len;
    }

    const end_ns = common.clock.monotonicNs(io);
    return .{
        .ok = samples_sent == target,
        .result = .{
            .state_id = cmd.header.state_id,
            .occurrence_epoch = cmd.header.occurrence_epoch,
            .workload_kind = cmd.workload_kind,
            .payload_bytes = cmd.workload_payload_bytes,
            .duration_ns = end_ns -| start_ns,
            .samples_sent = samples_sent,
            .bytes_sent = bytes_sent,
        },
    };
}

pub fn runTransientLocalPrepopulate(
    io: std.Io,
    alloc: std.mem.Allocator,
    writer: *probe_gen.zzest.WorkloadSampleDataWriter,
    process_id: u32,
    cmd: ipc.Command,
    deadline_ns: u64,
) !RunOutcome {
    return runTransientLocalPrepopulateTyped(
        probe_gen.zzest.WorkloadSample,
        probe_gen.zzest.WorkloadSampleDataWriter,
        io,
        alloc,
        writer,
        process_id,
        cmd,
        deadline_ns,
    );
}

pub fn runKeyedTransientLocalPrepopulate(
    io: std.Io,
    alloc: std.mem.Allocator,
    writer: *probe_gen.zzest.KeyedWorkloadSampleDataWriter,
    process_id: u32,
    cmd: ipc.Command,
    deadline_ns: u64,
) !RunOutcome {
    return runTransientLocalPrepopulateTyped(
        probe_gen.zzest.KeyedWorkloadSample,
        probe_gen.zzest.KeyedWorkloadSampleDataWriter,
        io,
        alloc,
        writer,
        process_id,
        cmd,
        deadline_ns,
    );
}

fn runTransientLocalCatchupReaderTyped(
    comptime SampleT: type,
    comptime ReaderT: type,
    io: std.Io,
    alloc: std.mem.Allocator,
    reader: *ReaderT,
    state_start_ns: u64,
    cmd: ipc.Command,
    deadline_ns: u64,
) RunOutcome {
    const is_keyed = (SampleT == probe_gen.zzest.KeyedWorkloadSample);
    const expected_total: u64 = @as(u64, cmd.workload_sample_count) * @as(u64, @max(cmd.expected_peers, 1));

    var tracker = SenderTracker.init(SenderTracker.Mode.fromByte(cmd.workload_sequence_tracking));
    defer tracker.deinit(alloc);
    var bytes_received: u64 = 0;
    var payload_corrupt: u64 = 0;
    var has_first = false;
    var first_ns: u64 = 0;
    var has_complete = false;
    var complete_ns: u64 = 0;

    while (true) {
        var got_any = false;
        while (common.clock.monotonicNs(io) < deadline_ns) {
            var sample: SampleT = .{};
            var info: DDS.SampleInfo = undefined;
            const got = reader.take_next_sample(&sample, &info) catch break;
            if (!got) break;
            defer sample.deinit(alloc);
            if (!info.valid_data) continue;
            got_any = true;
            const now_ns = common.clock.monotonicNs(io);
            if (!has_first) {
                has_first = true;
                first_ns = now_ns -| state_start_ns;
            }
            const inst_id: u32 = if (is_keyed) sample.instance_id else 0;
            tracker.observeStream(alloc, sample.sender_id, inst_id, sample.seq);
            bytes_received += sample.payload._length;
            if (!verifyPayload(&sample, cmd.workload_payload_bytes)) {
                payload_corrupt += 1;
            }
            if (!has_complete and tracker.samples_received >= expected_total) {
                has_complete = true;
                complete_ns = now_ns -| state_start_ns;
                break;
            }
        }
        if (has_complete) break;
        if (common.clock.monotonicNs(io) >= deadline_ns) break;
        if (!got_any) common.clock.sleepNs(io, 200 * std.time.ns_per_us);
    }

    const end_ns = common.clock.monotonicNs(io);
    return .{
        .ok = has_complete and payload_corrupt == 0 and tracker.samples_lost == 0 and !tracker.exact_overflow,
        .result = .{
            .state_id = cmd.header.state_id,
            .occurrence_epoch = cmd.header.occurrence_epoch,
            .workload_kind = cmd.workload_kind,
            .payload_bytes = cmd.workload_payload_bytes,
            .duration_ns = end_ns -| state_start_ns,
            .samples_received = tracker.samples_received,
            .bytes_received = bytes_received,
            .samples_lost = tracker.samples_lost,
            .samples_out_of_order = tracker.samples_out_of_order,
            .samples_duplicate = tracker.samples_duplicate,
            .payload_corrupt = payload_corrupt,
            .seq_tracking_overflow = tracker.exact_overflow,
            .has_catchup_first = has_first,
            .catchup_first_ns = first_ns,
            .has_catchup_complete = has_complete,
            .catchup_complete_ns = complete_ns,
        },
    };
}

pub fn runTransientLocalCatchupReader(
    io: std.Io,
    alloc: std.mem.Allocator,
    reader: *probe_gen.zzest.WorkloadSampleDataReader,
    state_start_ns: u64,
    cmd: ipc.Command,
    deadline_ns: u64,
) RunOutcome {
    return runTransientLocalCatchupReaderTyped(
        probe_gen.zzest.WorkloadSample,
        probe_gen.zzest.WorkloadSampleDataReader,
        io,
        alloc,
        reader,
        state_start_ns,
        cmd,
        deadline_ns,
    );
}

pub fn runKeyedTransientLocalCatchupReader(
    io: std.Io,
    alloc: std.mem.Allocator,
    reader: *probe_gen.zzest.KeyedWorkloadSampleDataReader,
    state_start_ns: u64,
    cmd: ipc.Command,
    deadline_ns: u64,
) RunOutcome {
    return runTransientLocalCatchupReaderTyped(
        probe_gen.zzest.KeyedWorkloadSample,
        probe_gen.zzest.KeyedWorkloadSampleDataReader,
        io,
        alloc,
        reader,
        state_start_ns,
        cmd,
        deadline_ns,
    );
}

test "workload: stampPayload and verifyPayload for DATA and DATA_FRAG sizes" {
    const alloc = std.testing.allocator;
    // Unfragmented DATA (64 B) and fragmented DATA_FRAG (65536 B)
    for ([_]usize{ 0, 4, 64, 65_536 }) |sz| {
        const buf = try alloc.alloc(u8, sz);
        defer alloc.free(buf);
        initPayloadBuffer(buf, 7);
        const crc = stampPayload(buf, 7, 42);
        var sample = probe_gen.zzest.WorkloadSample{
            .seq = 42,
            .sender_id = 7,
            .send_ns = 12345,
            .payload_crc = crc,
            .payload = .{
                ._maximum = @intCast(sz),
                ._length = @intCast(sz),
                ._buffer = if (sz > 0) buf.ptr else null,
                ._release = false,
            },
        };
        try std.testing.expect(verifyPayload(&sample, @intCast(sz)));
        if (sz > 0) {
            // Corrupting last byte (last fragment in DATA_FRAG) must fail CRC check.
            buf[sz - 1] ^= 0xff;
            try std.testing.expect(!verifyPayload(&sample, @intCast(sz)));
            buf[sz - 1] ^= 0xff;
            // Wrong expected size must also fail.
            try std.testing.expect(!verifyPayload(&sample, @intCast(sz + 1)));
        }
    }
}

test "workload: SenderTracker exact and conservative window64 modes" {
    const alloc = std.testing.allocator;

    // 1) Exact mode (default): distinguishes stale duplicates from genuinely late
    //    arrivals even beyond 64 sequence numbers behind last_seq.
    var exact = SenderTracker.init(.exact);
    defer exact.deinit(alloc);
    exact.observe(alloc, 1, 2); // missed 1 -> lost=1
    for (3..81) |s| exact.observe(alloc, 1, @intCast(s));
    try std.testing.expectEqual(@as(u64, 1), exact.samples_lost);
    // Stale duplicate of seq 2 (>63 behind 80): must be duplicate, NOT reduce lost.
    exact.observe(alloc, 1, 2);
    try std.testing.expectEqual(@as(u64, 1), exact.samples_duplicate);
    try std.testing.expectEqual(@as(u64, 1), exact.samples_lost);
    // Very late first arrival of seq 1 (>63 behind 80): must be OOO and reduce lost to 0.
    exact.observe(alloc, 1, 1);
    try std.testing.expectEqual(@as(u64, 1), exact.samples_out_of_order);
    try std.testing.expectEqual(@as(u64, 0), exact.samples_lost);
    try std.testing.expect(!exact.exact_overflow);
    // Exceeding MAX_EXACT_BITS must flag exact_overflow rather than silently switching modes.
    exact.observe(alloc, 1, SenderTracker.MAX_EXACT_BITS + 1);
    try std.testing.expect(exact.exact_overflow);

    // 2) Conservative window64 mode: zero allocation; out-of-window arrivals
    //    (>63 behind last_seq) are conservatively counted as non-unique duplicates
    //    so trailing loss is never undercounted.
    var win = SenderTracker.init(.window64);
    defer win.deinit(alloc);
    win.observe(alloc, 1, 1);
    win.observe(alloc, 1, 2);
    win.observe(alloc, 1, 4); // gap at 3 -> lost=1
    try std.testing.expectEqual(@as(u64, 1), win.samples_lost);
    win.observe(alloc, 1, 3); // fills in-window gap -> lost=0, ooo=1
    try std.testing.expectEqual(@as(u64, 0), win.samples_lost);
    try std.testing.expectEqual(@as(u64, 1), win.samples_out_of_order);
    win.observe(alloc, 1, 4); // in-window duplicate -> dup=1
    try std.testing.expectEqual(@as(u64, 1), win.samples_duplicate);
    win.observe(alloc, 1, 80); // jump far ahead
    win.observe(alloc, 1, 2); // stale duplicate outside 64-entry window -> conservatively dup+=1, ooo+=1
    try std.testing.expectEqual(@as(u64, 2), win.samples_duplicate);
    try std.testing.expectEqual(@as(u64, 2), win.samples_out_of_order);
    win.observe(alloc, 2, 3); // second sender starts at 3 -> lost += 2
    try std.testing.expectEqual(@as(u64, 8), win.samples_received);
}

test "workload: exportHistogramInto roundtrips into common.stats.Histogram.mergeSparse" {
    const alloc = std.testing.allocator;
    var h1 = try common.stats.Histogram.init(alloc);
    defer h1.deinit();
    for ([_]u64{ 10_000, 12_500, 15_000, 20_000, 50_000 }) |v| h1.recordUnsigned(v);

    var res: ipc.WorkloadStateResult = .{};
    exportHistogramInto(&h1, &res);
    try std.testing.expectEqual(@as(u64, 5), res.rtt_valid_count);
    try std.testing.expect(res.rtt_bins.len >= 3);

    var h2 = try common.stats.Histogram.init(alloc);
    defer h2.deinit();
    var sparse: [16]common.stats.Histogram.SparseBin = undefined;
    for (res.rtt_bins.slice(), 0..) |b, i| {
        sparse[i] = .{ .bin = b.bin, .count = b.count };
    }
    h2.mergeSparse(
        res.rtt_valid_count,
        res.rtt_invalid_count,
        res.rtt_overflow_count,
        .{
            .count = res.rtt_valid_count,
            .min_ns = res.rtt_min_ns,
            .max_ns = res.rtt_max_ns,
            .mean = res.rtt_mean_ns,
            .m2 = res.rtt_m2,
        },
        sparse[0..res.rtt_bins.len],
    );
    try std.testing.expectEqual(h1.valid_count, h2.valid_count);
    try std.testing.expectEqual(h1.moments.min_ns, h2.moments.min_ns);
    try std.testing.expectEqual(h1.moments.max_ns, h2.moments.max_ns);
    try std.testing.expectEqual(h1.quantile(0.50).?.midpoint_ns, h2.quantile(0.50).?.midpoint_ns);
    try std.testing.expect(!res.rtt_bins_truncated);

    // More than 512 occupied bins must set rtt_bins_truncated = true.
    var wide = try common.stats.Histogram.init(alloc);
    defer wide.deinit();
    for (0..520) |b| wide.recordUnsigned(@intCast(b));
    var wide_res: ipc.WorkloadStateResult = .{};
    exportHistogramInto(&wide, &wide_res);
    try std.testing.expect(wide_res.rtt_bins_truncated);
    try std.testing.expectEqual(@as(usize, 512), wide_res.rtt_bins.len);
}

test "workload: in-process loopback DDS throughput, rtt_echo, and transient_local catchup with DATA_FRAG" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;

    var factory = try zzdds.createFactory();
    defer factory.deinit();
    const dpf = factory.toDDSFactory();

    const dp_w = dpf.create_participant(93, .{}, null, 0);
    try std.testing.expect(dp_w.ptr != zzdds.dcps.NIL_PTR);
    defer {
        _ = dp_w.delete_contained_entities();
        _ = dpf.delete_participant(dp_w);
    }
    const dp_r = dpf.create_participant(93, .{}, null, 0);
    try std.testing.expect(dp_r.ptr != zzdds.dcps.NIL_PTR);
    defer {
        _ = dp_r.delete_contained_entities();
        _ = dpf.delete_participant(dp_r);
    }

    try std.testing.expect(probe_gen.zzest.WorkloadSampleTypeSupport.register(dp_w, common.fixture.WORKLOAD_TYPE_NAME, alloc));
    try std.testing.expect(probe_gen.zzest.WorkloadSampleTypeSupport.register(dp_r, common.fixture.WORKLOAD_TYPE_NAME, alloc));

    const qos = zzdds.qos_profiles.EndpointQos{
        .reliability = .RELIABLE_RELIABILITY_QOS,
        .durability = .TRANSIENT_LOCAL_DURABILITY_QOS,
        .history_kind = .KEEP_LAST_HISTORY_QOS,
        .history_depth = 32,
        .max_samples = 128,
        .max_instances = 8,
        .max_samples_per_instance = 64,
    };
    var dw_qos = zzdds.qos_profiles.defaultDataWriterQos();
    qos.apply(&dw_qos);
    var dr_qos: DDS.DataReaderQos = .{};
    qos.apply(&dr_qos);

    const t_w = dp_w.create_topic("WlLoop", common.fixture.WORKLOAD_TYPE_NAME, .{}, null, 0);
    _ = dp_r.create_topic("WlLoop", common.fixture.WORKLOAD_TYPE_NAME, .{}, null, 0);
    const t_rep_w = dp_r.create_topic("WlLoopReply", common.fixture.WORKLOAD_TYPE_NAME, .{}, null, 0);
    _ = dp_w.create_topic("WlLoopReply", common.fixture.WORKLOAD_TYPE_NAME, .{}, null, 0);

    const pub_w = dp_w.create_publisher(.{}, null, 0);
    const sub_r = dp_r.create_subscriber(.{}, null, 0);
    const pub_rep = dp_r.create_publisher(.{}, null, 0);
    const sub_rep = dp_w.create_subscriber(.{}, null, 0);

    var dw = probe_gen.zzest.WorkloadSampleDataWriter.init(pub_w.create_datawriter(t_w, dw_qos, null, 0), alloc);
    var dr = probe_gen.zzest.WorkloadSampleDataReader.init(sub_r.create_datareader(dp_r.lookup_topicdescription("WlLoop"), dr_qos, null, 0), alloc);
    var rep_dw = probe_gen.zzest.WorkloadSampleDataWriter.init(pub_rep.create_datawriter(t_rep_w, dw_qos, null, 0), alloc);
    var rep_dr = probe_gen.zzest.WorkloadSampleDataReader.init(sub_rep.create_datareader(dp_w.lookup_topicdescription("WlLoopReply"), dr_qos, null, 0), alloc);

    // Wait briefly for loopback SPDP/SEDP match.
    common.clock.sleepNs(io, 200 * std.time.ns_per_ms);
    const deadline = common.clock.monotonicNs(io) + 5 * std.time.ns_per_s;

    // 1. Throughput (4 KiB DATA_FRAG, 5 samples)
    var cmd = ipc.Command{
        .expected_peers = 1,
        .workload_kind = WORKLOAD_THROUGHPUT,
        .workload_payload_bytes = 4096,
        .workload_rate_hz = 200,
        .workload_sample_count = 5,
        .workload_duration_ms = 0,
    };
    const tp_w = try runThroughputWriter(io, alloc, &dw, 1, cmd, deadline);
    try std.testing.expect(tp_w.ok);
    try std.testing.expectEqual(@as(u64, 5), tp_w.result.samples_sent);
    const tp_r = runThroughputReader(io, alloc, &dr, cmd, deadline);
    try std.testing.expect(tp_r.ok);
    try std.testing.expectEqual(@as(u64, 5), tp_r.result.samples_received);
    try std.testing.expectEqual(@as(u64, 0), tp_r.result.payload_corrupt);

    // 2. RTT echo (4 KiB DATA_FRAG, 3 pings) with echoer on a background thread.
    cmd.workload_kind = WORKLOAD_RTT_ECHO;
    cmd.workload_sample_count = 3;
    cmd.workload_rate_hz = 0;
    const EchoCtx = struct {
        io: std.Io,
        alloc: std.mem.Allocator,
        dr: *probe_gen.zzest.WorkloadSampleDataReader,
        rep_dw: *probe_gen.zzest.WorkloadSampleDataWriter,
        cmd: ipc.Command,
        deadline: u64,
        out: RunOutcome = undefined,
        fn run(self: *@This()) void {
            self.out = runRttEcho(self.io, self.alloc, self.dr, self.rep_dw, self.cmd, self.deadline);
        }
    };
    var ectx = EchoCtx{ .io = io, .alloc = alloc, .dr = &dr, .rep_dw = &rep_dw, .cmd = cmd, .deadline = deadline };
    const th = try std.Thread.spawn(.{}, EchoCtx.run, .{&ectx});
    const ping_out = try runRttPing(io, alloc, &dw, &rep_dr, 1, cmd, deadline);
    th.join();
    try std.testing.expect(ping_out.ok);
    try std.testing.expectEqual(@as(u64, 3), ping_out.result.rtt_valid_count);
    try std.testing.expect(ectx.out.ok);

    // 3. TRANSIENT_LOCAL prepopulate + catch-up (4 KiB DATA_FRAG, 4 samples).
    const t_cu_w = dp_w.create_topic("WlCatchup", common.fixture.WORKLOAD_TYPE_NAME, .{}, null, 0);
    var cu_dw = probe_gen.zzest.WorkloadSampleDataWriter.init(pub_w.create_datawriter(t_cu_w, dw_qos, null, 0), alloc);
    cmd.workload_kind = WORKLOAD_TL_PREPOPULATE;
    cmd.workload_sample_count = 4;
    const pre_out = try runTransientLocalPrepopulate(io, alloc, &cu_dw, 2, cmd, deadline);
    try std.testing.expect(pre_out.ok);
    try std.testing.expectEqual(@as(u64, 4), pre_out.result.samples_sent);

    const t_cu_r = dp_r.create_topic("WlCatchup", common.fixture.WORKLOAD_TYPE_NAME, .{}, null, 0);
    _ = t_cu_r;
    const cu_start = common.clock.monotonicNs(io);
    var cu_dr = probe_gen.zzest.WorkloadSampleDataReader.init(sub_r.create_datareader(dp_r.lookup_topicdescription("WlCatchup"), dr_qos, null, 0), alloc);
    cmd.workload_kind = WORKLOAD_TL_CATCHUP;
    const cu_out = runTransientLocalCatchupReader(io, alloc, &cu_dr, cu_start, cmd, deadline);
    try std.testing.expect(cu_out.ok);
    try std.testing.expectEqual(@as(u64, 4), cu_out.result.samples_received);
    try std.testing.expect(cu_out.result.has_catchup_first);
    try std.testing.expect(cu_out.result.has_catchup_complete);

    // 4. Keyed multi-instance throughput and TRANSIENT_LOCAL catch-up (M9).
    try std.testing.expect(probe_gen.zzest.KeyedWorkloadSampleTypeSupport.register(dp_w, common.fixture.KEYED_WORKLOAD_TYPE_NAME, alloc));
    try std.testing.expect(probe_gen.zzest.KeyedWorkloadSampleTypeSupport.register(dp_r, common.fixture.KEYED_WORKLOAD_TYPE_NAME, alloc));

    const t_kw = dp_w.create_topic("WlKeyed", common.fixture.KEYED_WORKLOAD_TYPE_NAME, .{}, null, 0);
    _ = dp_r.create_topic("WlKeyed", common.fixture.KEYED_WORKLOAD_TYPE_NAME, .{}, null, 0);
    var kdw = probe_gen.zzest.KeyedWorkloadSampleDataWriter.init(pub_w.create_datawriter(t_kw, dw_qos, null, 0), alloc);
    var kdr = probe_gen.zzest.KeyedWorkloadSampleDataReader.init(sub_r.create_datareader(dp_r.lookup_topicdescription("WlKeyed"), dr_qos, null, 0), alloc);

    common.clock.sleepNs(io, 200 * std.time.ns_per_ms);
    var kcmd = ipc.Command{
        .expected_peers = 1,
        .workload_kind = WORKLOAD_THROUGHPUT,
        .workload_payload_bytes = 128,
        .workload_rate_hz = 200,
        .workload_sample_count = 16,
        .workload_duration_ms = 0,
        .use_keyed_workload_type = true,
        .workload_instance_count = 4,
    };
    const ktp_w = try runKeyedThroughputWriter(io, alloc, &kdw, 3, kcmd, deadline);
    try std.testing.expect(ktp_w.ok);
    try std.testing.expectEqual(@as(u64, 16), ktp_w.result.samples_sent);
    const ktp_r = runKeyedThroughputReader(io, alloc, &kdr, kcmd, deadline);
    try std.testing.expect(ktp_r.ok);
    try std.testing.expectEqual(@as(u64, 16), ktp_r.result.samples_received);
    try std.testing.expectEqual(@as(u64, 0), ktp_r.result.samples_lost);
    try std.testing.expectEqual(@as(u64, 0), ktp_r.result.payload_corrupt);

    // Keyed TRANSIENT_LOCAL prepopulate + catchup across 4 instances.
    const t_kcu_w = dp_w.create_topic("WlKeyedCatchup", common.fixture.KEYED_WORKLOAD_TYPE_NAME, .{}, null, 0);
    var kcu_dw = probe_gen.zzest.KeyedWorkloadSampleDataWriter.init(pub_w.create_datawriter(t_kcu_w, dw_qos, null, 0), alloc);
    kcmd.workload_kind = WORKLOAD_TL_PREPOPULATE;
    kcmd.workload_sample_count = 8;
    const kpre_out = try runKeyedTransientLocalPrepopulate(io, alloc, &kcu_dw, 4, kcmd, deadline);
    try std.testing.expect(kpre_out.ok);
    try std.testing.expectEqual(@as(u64, 8), kpre_out.result.samples_sent);

    _ = dp_r.create_topic("WlKeyedCatchup", common.fixture.KEYED_WORKLOAD_TYPE_NAME, .{}, null, 0);
    const kcu_start = common.clock.monotonicNs(io);
    var kcu_dr = probe_gen.zzest.KeyedWorkloadSampleDataReader.init(sub_r.create_datareader(dp_r.lookup_topicdescription("WlKeyedCatchup"), dr_qos, null, 0), alloc);
    kcmd.workload_kind = WORKLOAD_TL_CATCHUP;
    const kcu_out = runKeyedTransientLocalCatchupReader(io, alloc, &kcu_dr, kcu_start, kcmd, deadline);
    try std.testing.expect(kcu_out.ok);
    try std.testing.expectEqual(@as(u64, 8), kcu_out.result.samples_received);
    try std.testing.expectEqual(@as(u64, 0), kcu_out.result.samples_lost);
}

test "workload: SenderTracker tracks distinct (sender_id, instance_id) streams independently" {
    const alloc = std.testing.allocator;
    var tracker = SenderTracker.init(.exact);
    defer tracker.deinit(alloc);

    // Same sender_id=1 publishing seq 1..3 on instance 1 and instance 2 independently.
    tracker.observeStream(alloc, 1, 1, 1);
    tracker.observeStream(alloc, 1, 2, 1);
    tracker.observeStream(alloc, 1, 1, 2);
    tracker.observeStream(alloc, 1, 2, 3); // gap at seq 2 on instance 2 -> lost=1
    try std.testing.expectEqual(@as(u64, 4), tracker.samples_received);
    try std.testing.expectEqual(@as(u64, 1), tracker.samples_lost);
    try std.testing.expectEqual(@as(u64, 0), tracker.samples_duplicate);

    tracker.observeStream(alloc, 1, 2, 2); // fills gap on instance 2 -> lost=0, ooo=1
    try std.testing.expectEqual(@as(u64, 0), tracker.samples_lost);
    try std.testing.expectEqual(@as(u64, 1), tracker.samples_out_of_order);

    // Track >256 distinct streams (e.g., 512 instances from one sender) without overflow.
    var many = SenderTracker.init(.window64);
    defer many.deinit(alloc);
    for (1..513) |inst| {
        many.observeStream(alloc, 10, @intCast(inst), 1);
        many.observeStream(alloc, 10, @intCast(inst), 2);
    }
    try std.testing.expectEqual(@as(u64, 1024), many.samples_received);
    try std.testing.expectEqual(@as(u64, 0), many.samples_lost);
    try std.testing.expect(!many.exact_overflow);
}
