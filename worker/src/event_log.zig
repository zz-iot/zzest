//! Preallocated, bounded, callback-safe worker event capture (spec §8, A12).
//!
//! Zero heap allocations and zero file/network I/O occur on DDS listener
//! threads. Timestamps and `(state_id, occurrence_epoch)` boundaries are
//! captured under `mu` so concurrent threads never produce torn boundaries or
//! out-of-order monotonic timestamps. Pending handle GUID lookups always run
//! OUTSIDE `mu` to prevent AB-BA lock inversion with candidate DDS mutexes.

const std = @import("std");
const zzdds = @import("zzdds");
const DDS = @import("zzdds_generated").DDS;
const common = @import("zzest_common");
const codec = @import("ipc_codec.zig");
const ipc = codec.types;

pub const CAPACITY: usize = 512;

comptime {
    const wire_cap = @typeInfo(@FieldType(ipc.EventRecordSeq, "buf")).array.len;
    if (CAPACITY != wire_cap) {
        @compileError("EventLog.CAPACITY must match IDL EventRecordSeq bound");
    }
}

pub const CapturedEvent = struct {
    event_id: u64 = 0,
    state_id: u32 = 0,
    occurrence_epoch: u64 = 0,
    entity_id: u32 = 0,
    generation: u32 = 0,
    kind: ipc.EventKind = .EVT_ENTITY_CREATED,
    local_monotonic_ns: u64 = 0,
    peer_handle: DDS.InstanceHandle_t = 0,
    peer_guid: common.guid.Guid = common.guid.NIL,
    peer_guid_known: bool = false,
};

pub const EventLog = struct {
    mu: zzdds.util.mutex.Mutex = .{},
    slots: [CAPACITY]CapturedEvent = undefined,
    max_slots: usize = CAPACITY,
    len: usize = 0,
    next_event_id: u64 = 1,
    dropped_events: u64 = 0,
    underflow_anomalies: u64 = 0,

    // Protected by `mu` so state_id and occurrence_epoch never tear.
    active_state_id: u32 = 0,
    active_epoch: u64 = 0,

    // Mutated only under `mu`; mirrored as atomics for lock-free state polling.
    matched_count: std.atomic.Value(u32) = .init(0),
    ready_count: std.atomic.Value(u32) = .init(0),
    saw_any_ready: std.atomic.Value(bool) = .init(false),
    saw_not_ready: std.atomic.Value(bool) = .init(false),
    saw_unmatched: std.atomic.Value(bool) = .init(false),

    pub fn deinit(self: *EventLog) void {
        self.mu.deinit();
    }

    pub fn setStateBoundary(self: *EventLog, state_id: u32, epoch: u64) void {
        self.mu.lock();
        defer self.mu.unlock();
        self.active_state_id = state_id;
        self.active_epoch = epoch;
    }

    pub fn clearDepartureFlags(self: *EventLog) void {
        self.mu.lock();
        defer self.mu.unlock();
        self.saw_not_ready.store(false, .release);
        self.saw_unmatched.store(false, .release);
    }

    pub fn resetLiveCounts(self: *EventLog) void {
        self.mu.lock();
        defer self.mu.unlock();
        self.matched_count.store(0, .release);
        self.ready_count.store(0, .release);
        self.saw_any_ready.store(false, .release);
    }

    /// Constrains retained event slots to fit within `budget_bytes` (spec §4.4, A12).
    /// Any events beyond `max_slots` increment `dropped_events` explicitly.
    pub fn setBudgetBytes(self: *EventLog, budget_bytes: u64) void {
        self.mu.lock();
        defer self.mu.unlock();
        const slot_bytes: u64 = @sizeOf(CapturedEvent);
        const allowed = budget_bytes / slot_bytes;
        self.max_slots = @intCast(@min(allowed, @as(u64, CAPACITY)));
    }

    /// Captures an event under `mu`, sampling the monotonic clock inside the
    /// critical section so slot order and timestamps are strictly monotonic.
    pub fn record(
        self: *EventLog,
        io: std.Io,
        entity_id: u32,
        generation: u32,
        kind: ipc.EventKind,
        peer_handle: DDS.InstanceHandle_t,
        peer_guid: ?common.guid.Guid,
    ) void {
        self.mu.lock();
        defer self.mu.unlock();

        const ts_ns = common.clock.monotonicNs(io);
        const eid = self.next_event_id;
        self.next_event_id += 1;

        // Spec §8: if peer GUID lookup missed (e.g. on EVT_UNMATCHED after
        // the matched handle was already removed), recover the cached GUID
        // from an earlier event for the same (entity_id, peer_handle).
        var resolved_guid = peer_guid;
        if (resolved_guid == null and peer_handle != 0) {
            var idx = self.len;
            while (idx > 0) {
                idx -= 1;
                const prev = self.slots[idx];
                if (prev.entity_id == entity_id and prev.peer_handle == peer_handle and prev.peer_guid_known) {
                    resolved_guid = prev.peer_guid;
                    break;
                }
            }
        }

        if (self.len >= self.max_slots) {
            self.dropped_events += 1;
        } else {
            self.slots[self.len] = .{
                .event_id = eid,
                .state_id = self.active_state_id,
                .occurrence_epoch = self.active_epoch,
                .entity_id = entity_id,
                .generation = generation,
                .kind = kind,
                .local_monotonic_ns = ts_ns,
                .peer_handle = peer_handle,
                .peer_guid = resolved_guid orelse common.guid.NIL,
                .peer_guid_known = resolved_guid != null,
            };
            self.len += 1;
        }

        switch (kind) {
            .EVT_MATCHED => {
                const cur = self.matched_count.load(.monotonic);
                self.matched_count.store(cur +| 1, .release);
            },
            .EVT_UNMATCHED => {
                const cur = self.matched_count.load(.monotonic);
                if (cur > 0) {
                    self.matched_count.store(cur - 1, .release);
                } else {
                    self.underflow_anomalies += 1;
                }
                self.saw_unmatched.store(true, .release);
            },
            .EVT_RELIABLE_READY => {
                const cur = self.ready_count.load(.monotonic);
                self.ready_count.store(cur +| 1, .release);
                self.saw_any_ready.store(true, .release);
            },
            .EVT_RELIABLE_NOT_READY => {
                const cur = self.ready_count.load(.monotonic);
                if (cur > 0) {
                    self.ready_count.store(cur - 1, .release);
                } else {
                    self.underflow_anomalies += 1;
                }
                self.saw_not_ready.store(true, .release);
            },
            else => {},
        }
    }

    const PendingSlot = struct {
        index: usize,
        handle: DDS.InstanceHandle_t,
        resolved: ?common.guid.Guid = null,
    };

    /// Backfills any events whose peer handle arrived during entity creation
    /// before the typed `zdw`/`zdr` handle was published to the callback context.
    /// Runs `lookupFn` strictly OUTSIDE `self.mu` to avoid AB-BA lock inversion
    /// with candidate DDS internal mutexes.
    pub fn resolvePendingHandles(self: *EventLog, ctx: anytype, comptime lookupFn: fn (@TypeOf(ctx), DDS.InstanceHandle_t) ?common.guid.Guid) void {
        self.resolvePendingHandlesForEntity(null, ctx, lookupFn);
    }

    pub fn resolvePendingHandlesForEntity(
        self: *EventLog,
        filter_entity_id: ?u32,
        ctx: anytype,
        comptime lookupFn: fn (@TypeOf(ctx), DDS.InstanceHandle_t) ?common.guid.Guid,
    ) void {
        var pending: [CAPACITY]PendingSlot = undefined;
        var pending_len: usize = 0;

        {
            self.mu.lock();
            defer self.mu.unlock();
            for (self.slots[0..self.len], 0..) |ev, i| {
                if (filter_entity_id) |eid| {
                    if (ev.entity_id != eid) continue;
                }
                if (!ev.peer_guid_known and ev.peer_handle != 0) {
                    pending[pending_len] = .{ .index = i, .handle = ev.peer_handle };
                    pending_len += 1;
                }
            }
        }

        if (pending_len == 0) return;

        var any_resolved = false;
        for (pending[0..pending_len]) |*p| {
            if (lookupFn(ctx, p.handle)) |g| {
                p.resolved = g;
                any_resolved = true;
            }
        }
        if (!any_resolved) return;

        self.mu.lock();
        defer self.mu.unlock();
        for (pending[0..pending_len]) |p| {
            if (p.resolved) |g| {
                if (p.index < self.len and !self.slots[p.index].peer_guid_known) {
                    self.slots[p.index].peer_guid = g;
                    self.slots[p.index].peer_guid_known = true;
                }
            }
        }
    }

    pub fn exportInto(self: *EventLog, dst: *ipc.EventRecordSeq) u64 {
        self.mu.lock();
        defer self.mu.unlock();
        dst.clearRetainingCapacity();
        for (self.slots[0..self.len]) |ev| {
            dst.append(.{
                .event_id = ev.event_id,
                .state_id = ev.state_id,
                .occurrence_epoch = ev.occurrence_epoch,
                .entity_id = ev.entity_id,
                .generation = ev.generation,
                .kind = ev.kind,
                .local_monotonic_ns = ev.local_monotonic_ns,
                .peer_guid = .{ .value = ev.peer_guid },
                .peer_guid_known = ev.peer_guid_known,
            }) catch unreachable;
        }
        return self.dropped_events +| self.underflow_anomalies;
    }

    pub fn droppedCount(self: *EventLog) u64 {
        self.mu.lock();
        defer self.mu.unlock();
        return self.dropped_events +| self.underflow_anomalies;
    }

    pub fn underflowCount(self: *EventLog) u64 {
        self.mu.lock();
        defer self.mu.unlock();
        return self.underflow_anomalies;
    }
};

test "EventLog setBudgetBytes enforces tiny budget and caches peer GUIDs across unmatch" {
    const io = std.testing.io;
    var log = EventLog{};
    defer log.deinit();

    // Budget for 2 events only (A12).
    log.setBudgetBytes(@sizeOf(CapturedEvent) * 2);
    log.setStateBoundary(1, 1);
    const peer_g = common.guid.Guid{ 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16 };
    log.record(io, 101, 1, .EVT_MATCHED, 42, peer_g);
    // Unmatch arrives with null GUID -> should recover cached peer_g for (101, 42).
    log.record(io, 101, 1, .EVT_UNMATCHED, 42, null);
    // 3rd event overflows tiny budget.
    log.record(io, 101, 1, .EVT_ENTITY_DELETED, 0, null);

    var seq = ipc.EventRecordSeq{};
    const dropped = log.exportInto(&seq);
    try std.testing.expectEqual(@as(usize, 2), seq.len);
    try std.testing.expectEqual(@as(u64, 1), dropped);
    try std.testing.expect(seq.slice()[1].peer_guid_known);
    try std.testing.expect(common.guid.eql(peer_g, seq.slice()[1].peer_guid.value));
}

test "EventLog bounds capacity and accounts for dropped events without overwriting" {
    const io = std.testing.io;
    var log = EventLog{};
    defer log.deinit();

    log.setStateBoundary(1, 1);
    for (0..CAPACITY + 5) |_| {
        log.record(io, 101, 1, .EVT_ENTITY_CREATED, 0, null);
    }

    var seq: ipc.EventRecordSeq = .{};
    const dropped = log.exportInto(&seq);
    try std.testing.expectEqual(@as(usize, CAPACITY), seq.len);
    try std.testing.expectEqual(@as(u64, 5), dropped);
    try std.testing.expectEqual(@as(u64, 1), seq.slice()[0].event_id);
    try std.testing.expectEqual(@as(u64, CAPACITY), seq.slice()[CAPACITY - 1].event_id);
}

test "EventLog tracks match/ready counts, departure flags, and prevents unsigned underflow" {
    const io = std.testing.io;
    var log = EventLog{};
    defer log.deinit();

    const peer: common.guid.Guid = @splat(0xab);
    log.setStateBoundary(1, 1);
    log.record(io, 101, 1, .EVT_MATCHED, 7, peer);
    log.record(io, 101, 1, .EVT_RELIABLE_READY, 7, peer);
    try std.testing.expectEqual(@as(u32, 1), log.matched_count.load(.acquire));
    try std.testing.expectEqual(@as(u32, 1), log.ready_count.load(.acquire));

    log.setStateBoundary(2, 2);
    log.record(io, 101, 1, .EVT_RELIABLE_NOT_READY, 7, peer);
    log.record(io, 101, 1, .EVT_UNMATCHED, 7, peer);
    try std.testing.expectEqual(@as(u32, 0), log.matched_count.load(.acquire));
    try std.testing.expectEqual(@as(u32, 0), log.ready_count.load(.acquire));
    try std.testing.expect(log.saw_not_ready.load(.acquire));
    try std.testing.expect(log.saw_unmatched.load(.acquire));

    // Spurious extra unmatch / not-ready must not wrap counters to 0xFFFF_FFFF.
    log.record(io, 101, 1, .EVT_UNMATCHED, 7, peer);
    log.record(io, 101, 1, .EVT_RELIABLE_NOT_READY, 7, peer);
    try std.testing.expectEqual(@as(u32, 0), log.matched_count.load(.acquire));
    try std.testing.expectEqual(@as(u32, 0), log.ready_count.load(.acquire));
    try std.testing.expectEqual(@as(u64, 2), log.droppedCount());
}

test "EventLog resolvePendingHandles backfills outside lock" {
    const io = std.testing.io;
    var log = EventLog{};
    defer log.deinit();

    log.setStateBoundary(1, 1);
    log.record(io, 101, 1, .EVT_MATCHED, 42, null);

    const Resolver = struct {
        expected: common.guid.Guid,
        fn lookup(self: *const @This(), handle: DDS.InstanceHandle_t) ?common.guid.Guid {
            if (handle == 42) return self.expected;
            return null;
        }
    };
    const resolver = Resolver{ .expected = @splat(0xcd) };
    log.resolvePendingHandles(&resolver, Resolver.lookup);

    var seq: ipc.EventRecordSeq = .{};
    _ = log.exportInto(&seq);
    try std.testing.expectEqual(@as(usize, 1), seq.len);
    try std.testing.expect(seq.slice()[0].peer_guid_known);
    try std.testing.expect(common.guid.eql(resolver.expected, seq.slice()[0].peer_guid.value));
}
