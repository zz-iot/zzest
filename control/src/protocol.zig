//! Deterministic state-machine, idempotency, preemption, and deadline engine
//! for the zzest v1 control protocol (spec §6, §7.1, §7.2, §11, A08).
//!
//! Pure, zero-I/O state machines driven by an injected monotonic clock (`now_ns`)
//! so protocol faults (duplicate/reordered frames, disconnect after apply before
//! ack, stale incarnations, partial state apply, preemptive cancel, deadline
//! races, and outcome-cache overflow) are tested deterministically without
//! wall-clock sleeps.

const std = @import("std");
const common = @import("zzest_common");
const codec = @import("control_codec.zig");
const ctrl = codec.types;

pub const CACHE_CAPACITY: usize = 64;
pub const DEFAULT_COMMAND_TIMEOUT_NS: u64 = 5 * std.time.ns_per_s;

pub const RejectReason = enum {
    none,
    protocol_mismatch,
    invalid_command_id,
    stale_incarnation,
    stale_run,
    wrong_target,
    payload_hash_mismatch,
    plan_hash_mismatch,
    command_id_conflict,
    command_in_flight,
    out_of_order,
    stale_epoch,
    deadline_expired,
    already_terminal,
    already_cancelled,
    outcome_cache_full,
};

pub const StatePhase = enum {
    idle,
    prepared,
    armed,
    applied,
    completed,
};

pub const Decision = struct {
    event_kind: ctrl.ControlEventKind,
    worker_state: ctrl.WorkerLifecycleState,
    reason: RejectReason = .none,
    /// True iff the caller should actually execute candidate/local side effects
    /// and then call `finishCommand(...)` upon completion.
    should_execute: bool = false,
    /// True iff this decision came from the idempotency cache (no mutation replayed).
    duplicate_cached: bool = false,
    /// True iff an in-flight ordinary command was preempted by CANCEL.
    preempted_in_flight: bool = false,
};

const CachedOutcome = struct {
    valid: bool = false,
    command_id: u64 = 0,
    kind: ctrl.ControlCommandKind = .CMD_PREPARE,
    payload_hash: [32]u8 = @splat(0),
    event_kind: ctrl.ControlEventKind = .EVT_ACK_APPLIED,
    reason: RejectReason = .none,
};

const InFlightCommand = struct {
    command_id: u64,
    kind: ctrl.ControlCommandKind,
    payload_hash: [32]u8,
    state_id: u32,
    occurrence_epoch: u64,
    deadline_ms: u64,
    accepted_ns: u64,
};

/// Receiver-side deterministic protocol state machine for a single target
/// (node or worker process).
///
/// Every ordinary command (`LAUNCH`, `PREPARE`, `ARM`, `APPLY`, `END_STATE`,
/// `FINALIZE`) transitions to in-flight (`EVT_ACK_RECEIVED`, `should_execute = true`)
/// and only advances phase/lifecycle + persists `EVT_ACK_APPLIED` when the caller
/// invokes `finishCommand(true, ...)` (so failed setup never caches false success).
///
/// Persisted command outcomes are retained until explicitly reclaimed via
/// `CMD_ACK_EVENT` (`chunk_offset` carries the acknowledged `command_id`) or
/// `reclaimOutcome`; filling `CACHE_CAPACITY` fails the session explicitly
/// rather than silently evicting earlier command results (spec §7.2).
pub const TargetProtocol = struct {
    controller_incarnation: [16]u8,
    run_id: [16]u8,
    node_incarnation: [16]u8,
    process_id: u32,
    plan_hash: [32]u8,
    run_deadline_ns: u64,

    lifecycle: ctrl.WorkerLifecycleState = .STATE_CONFIGURING,
    phase: StatePhase = .idle,
    current_state_id: u32 = 0,
    current_epoch: u64 = 0,
    last_ended_epoch: u64 = 0,
    state_deadline_ns: ?u64 = null,

    in_flight: ?InFlightCommand = null,

    mutation_count: u64 = 0,
    cache: [CACHE_CAPACITY]CachedOutcome = @splat(.{}),

    pub fn init(cfg: struct {
        controller_incarnation: [16]u8,
        run_id: [16]u8,
        node_incarnation: [16]u8,
        process_id: u32,
        plan_hash: [32]u8,
        run_deadline_ns: u64,
        initial_state: ctrl.WorkerLifecycleState = .STATE_IDLE,
    }) TargetProtocol {
        return .{
            .controller_incarnation = cfg.controller_incarnation,
            .run_id = cfg.run_id,
            .node_incarnation = cfg.node_incarnation,
            .process_id = cfg.process_id,
            .plan_hash = cfg.plan_hash,
            .run_deadline_ns = cfg.run_deadline_ns,
            .lifecycle = cfg.initial_state,
        };
    }

    /// Evaluates run and active state deadlines against `now_ns`.
    /// Returns true if a deadline expired on this tick.
    pub fn checkDeadline(self: *TargetProtocol, now_ns: u64) bool {
        if (self.isTerminal()) return false;
        const run_expired = now_ns >= self.run_deadline_ns;
        const state_expired = if (self.state_deadline_ns) |sd| now_ns >= sd else false;
        if (!run_expired and !state_expired) return false;

        if (self.in_flight) |inf| {
            _ = self.recordCache(inf.command_id, inf.kind, inf.payload_hash, .EVT_ACK_FAILED, .deadline_expired);
            self.in_flight = null;
        }
        self.lifecycle = .STATE_FAILED;
        self.state_deadline_ns = null;
        return true;
    }

    pub fn isTerminal(self: *const TargetProtocol) bool {
        return switch (self.lifecycle) {
            .STATE_EXITED, .STATE_FAILED, .STATE_CANCELLED => true,
            else => false,
        };
    }

    /// Explicitly reclaims a cached outcome after the controller acknowledges
    /// receipt of its terminal event (spec §7.2). Returns true if an entry was freed.
    pub fn reclaimOutcome(self: *TargetProtocol, command_id: u64) bool {
        for (&self.cache) |*entry| {
            if (entry.valid and entry.command_id == command_id) {
                entry.valid = false;
                return true;
            }
        }
        return false;
    }

    /// Processes an incoming `ControlCommand` at monotonic time `now_ns`.
    pub fn handleCommand(self: *TargetProtocol, cmd: *const ctrl.ControlCommand, now_ns: u64) Decision {
        // 1. Version & addressing checks (never mutate state on mismatch).
        if (cmd.header.protocol_major != common.frame.PROTOCOL_MAJOR) {
            return self.reject(.protocol_mismatch);
        }
        if (!std.mem.eql(u8, &cmd.header.controller_incarnation.value, &self.controller_incarnation)) {
            return self.reject(.stale_incarnation);
        }
        if (!std.mem.eql(u8, &cmd.header.run_id.value, &self.run_id)) {
            return self.reject(.stale_run);
        }
        if (!std.mem.eql(u8, &cmd.header.node_incarnation.value, &self.node_incarnation) or
            cmd.header.process_id != self.process_id)
        {
            return self.reject(.wrong_target);
        }
        if (cmd.header.command_id == 0 or cmd.header.command_id == std.math.maxInt(u64)) {
            return self.reject(.invalid_command_id);
        }

        // Verify payload_hash matches command content.
        const expected_hash = codec.computeCommandPayloadHash(cmd);
        if (!std.mem.eql(u8, &cmd.payload_hash.value, &expected_hash)) {
            return self.reject(.payload_hash_mismatch);
        }

        // 2. Housekeeping commands are outside ordinary sequencing and cannot mutate entities.
        if (cmd.kind == .CMD_QUERY_STATUS) {
            _ = self.checkDeadline(now_ns);
            return .{
                .event_kind = .EVT_STATUS_REPLY,
                .worker_state = self.lifecycle,
                .should_execute = false,
            };
        }
        if (cmd.kind == .CMD_ACK_EVENT) {
            if (cmd.chunk_offset != 0) {
                _ = self.reclaimOutcome(cmd.chunk_offset);
            }
            return .{
                .event_kind = .EVT_ACK_APPLIED,
                .worker_state = self.lifecycle,
                .should_execute = false,
            };
        }

        // 3. Check idempotency cache BEFORE deadlines/ordering so retransmissions
        //    always return the exact persisted terminal outcome (spec §7.1, A08).
        if (self.findCache(cmd.header.command_id)) |cached| {
            if (cached.kind != cmd.kind or !std.mem.eql(u8, &cached.payload_hash, &cmd.payload_hash.value)) {
                return self.reject(.command_id_conflict);
            }
            return .{
                .event_kind = cached.event_kind,
                .worker_state = self.lifecycle,
                .reason = cached.reason,
                .should_execute = false,
                .duplicate_cached = true,
            };
        }

        // Also check if this is a duplicate of the currently in-flight command.
        if (self.in_flight) |inf| {
            if (inf.command_id == cmd.header.command_id) {
                if (inf.kind != cmd.kind or !std.mem.eql(u8, &inf.payload_hash, &cmd.payload_hash.value)) {
                    return self.reject(.command_id_conflict);
                }
                return .{
                    .event_kind = .EVT_ACK_RECEIVED,
                    .worker_state = self.lifecycle,
                    .should_execute = false,
                    .duplicate_cached = true,
                };
            }
        }

        // 4. CANCEL preempts ANY ordinary command (even if stuck in-flight) and is idempotent.
        if (cmd.kind == .CMD_CANCEL) {
            const preempted = self.in_flight != null;
            if (self.in_flight) |inf| {
                _ = self.recordCache(inf.command_id, inf.kind, inf.payload_hash, .EVT_ACK_FAILED, .already_cancelled);
                self.in_flight = null;
            }
            const already = self.lifecycle == .STATE_CANCELLED;
            if (self.lifecycle != .STATE_EXITED) {
                self.lifecycle = .STATE_CANCELLED;
            }
            self.state_deadline_ns = null;
            _ = self.recordCache(cmd.header.command_id, cmd.kind, cmd.payload_hash.value, .EVT_ACK_APPLIED, if (already) .already_cancelled else .none);
            return .{
                .event_kind = .EVT_ACK_APPLIED,
                .worker_state = self.lifecycle,
                .reason = if (already) .already_cancelled else .none,
                .should_execute = !already,
                .preempted_in_flight = preempted,
            };
        }

        // 5. Enforce local deadlines before accepting new ordinary work.
        if (self.checkDeadline(now_ns)) {
            return self.reject(.deadline_expired);
        }
        if (self.isTerminal()) {
            return self.reject(.already_terminal);
        }

        // 6. At most one outstanding ordinary command per target.
        if (self.in_flight != null) {
            return self.reject(.command_in_flight);
        }

        // 7. Ensure outcome cache has room before accepting a new ordinary command
        //    so persisted outcomes are never silently evicted (spec §7.2).
        if (!self.hasFreeCacheSlot()) {
            self.lifecycle = .STATE_FAILED;
            self.state_deadline_ns = null;
            return .{
                .event_kind = .EVT_ACK_FAILED,
                .worker_state = self.lifecycle,
                .reason = .outcome_cache_full,
                .should_execute = false,
            };
        }

        // 8. Validate plan_hash on admission/prepare commands.
        if (cmd.kind == .CMD_INSTALL_PLAN or cmd.kind == .CMD_LAUNCH or cmd.kind == .CMD_PREPARE) {
            if (!std.mem.eql(u8, &cmd.plan_hash.value, &self.plan_hash)) {
                return self.reject(.plan_hash_mismatch);
            }
        }

        // 9. Validate transition eligibility before admitting command as in-flight.
        const valid_transition = switch (cmd.kind) {
            .CMD_LAUNCH => self.lifecycle == .STATE_CONFIGURING,
            .CMD_PREPARE => blk: {
                if (self.lifecycle != .STATE_IDLE or self.phase != .idle) break :blk false;
                if (cmd.header.occurrence_epoch == 0 or cmd.header.occurrence_epoch <= self.last_ended_epoch) {
                    return self.reject(.stale_epoch);
                }
                break :blk true;
            },
            .CMD_ARM => blk: {
                if (self.lifecycle != .STATE_IDLE or self.phase != .prepared) break :blk false;
                if (cmd.header.state_id != self.current_state_id or cmd.header.occurrence_epoch != self.current_epoch) {
                    return self.reject(.stale_epoch);
                }
                break :blk true;
            },
            .CMD_APPLY => blk: {
                if (self.lifecycle != .STATE_IDLE or self.phase != .armed) break :blk false;
                if (cmd.header.state_id != self.current_state_id or cmd.header.occurrence_epoch != self.current_epoch) {
                    return self.reject(.stale_epoch);
                }
                break :blk true;
            },
            .CMD_END_STATE => blk: {
                if (self.lifecycle != .STATE_EXECUTING or (self.phase != .applied and self.phase != .completed)) {
                    break :blk false;
                }
                if (cmd.header.state_id != self.current_state_id or cmd.header.occurrence_epoch != self.current_epoch) {
                    return self.reject(.stale_epoch);
                }
                break :blk true;
            },
            .CMD_FINALIZE => self.lifecycle == .STATE_IDLE and self.phase == .idle,
            else => false,
        };
        if (!valid_transition) return self.reject(.out_of_order);

        if (cmd.kind == .CMD_APPLY) {
            self.lifecycle = .STATE_EXECUTING;
        }
        self.in_flight = .{
            .command_id = cmd.header.command_id,
            .kind = cmd.kind,
            .payload_hash = cmd.payload_hash.value,
            .state_id = cmd.header.state_id,
            .occurrence_epoch = cmd.header.occurrence_epoch,
            .deadline_ms = cmd.deadline_ms,
            .accepted_ns = now_ns,
        };
        return .{
            .event_kind = .EVT_ACK_RECEIVED,
            .worker_state = self.lifecycle,
            .should_execute = true,
        };
    }

    /// Completes the currently in-flight ordinary command at monotonic time `now_ns`.
    /// Only upon `ok == true` (and before deadline expiry) does the state machine
    /// advance its phase/lifecycle and cache `EVT_ACK_APPLIED`.
    pub fn finishCommand(self: *TargetProtocol, ok: bool, mutated: bool, now_ns: u64) error{NoCommandInFlight}!Decision {
        const inf = self.in_flight orelse return error.NoCommandInFlight;

        // Check if a deadline expired before completion finished.
        if (self.checkDeadline(now_ns)) {
            return .{
                .event_kind = .EVT_ACK_FAILED,
                .worker_state = self.lifecycle,
                .reason = .deadline_expired,
            };
        }

        self.in_flight = null;
        if (!ok) {
            self.lifecycle = .STATE_FAILED;
            self.state_deadline_ns = null;
            _ = self.recordCache(inf.command_id, inf.kind, inf.payload_hash, .EVT_ACK_FAILED, .none);
            return .{
                .event_kind = .EVT_ACK_FAILED,
                .worker_state = self.lifecycle,
            };
        }

        if (mutated) self.mutation_count += 1;
        switch (inf.kind) {
            .CMD_LAUNCH => {
                self.lifecycle = .STATE_IDLE;
                self.phase = .idle;
            },
            .CMD_PREPARE => {
                self.current_state_id = inf.state_id;
                self.current_epoch = inf.occurrence_epoch;
                self.phase = .prepared;
                if (inf.deadline_ms > 0) {
                    const add_ns = std.math.mul(u64, inf.deadline_ms, std.time.ns_per_ms) catch std.math.maxInt(u64);
                    self.state_deadline_ns = std.math.add(u64, inf.accepted_ns, add_ns) catch std.math.maxInt(u64);
                }
            },
            .CMD_ARM => {
                self.phase = .armed;
            },
            .CMD_APPLY => {
                self.lifecycle = .STATE_EXECUTING;
                self.phase = .applied;
            },
            .CMD_END_STATE => {
                self.lifecycle = .STATE_IDLE;
                self.phase = .idle;
                self.last_ended_epoch = self.current_epoch;
                self.state_deadline_ns = null;
            },
            .CMD_FINALIZE => {
                self.lifecycle = .STATE_EXITED;
                self.state_deadline_ns = null;
            },
            else => {},
        }

        _ = self.recordCache(inf.command_id, inf.kind, inf.payload_hash, .EVT_ACK_APPLIED, .none);
        return .{
            .event_kind = .EVT_ACK_APPLIED,
            .worker_state = self.lifecycle,
        };
    }

    /// Marks local state completion facts as ready (between APPLY and END_STATE).
    pub fn markStateComplete(self: *TargetProtocol) error{OutOfOrder}!void {
        if (self.lifecycle != .STATE_EXECUTING or self.phase != .applied) return error.OutOfOrder;
        self.phase = .completed;
    }

    fn reject(self: *const TargetProtocol, reason: RejectReason) Decision {
        return .{
            .event_kind = .EVT_ACK_REJECTED,
            .worker_state = self.lifecycle,
            .reason = reason,
            .should_execute = false,
        };
    }

    fn hasFreeCacheSlot(self: *const TargetProtocol) bool {
        for (&self.cache) |*entry| {
            if (!entry.valid) return true;
        }
        return false;
    }

    fn findCache(self: *const TargetProtocol, command_id: u64) ?*const CachedOutcome {
        for (&self.cache) |*entry| {
            if (entry.valid and entry.command_id == command_id) return entry;
        }
        return null;
    }

    fn recordCache(
        self: *TargetProtocol,
        command_id: u64,
        kind: ctrl.ControlCommandKind,
        payload_hash: [32]u8,
        event_kind: ctrl.ControlEventKind,
        reason: RejectReason,
    ) bool {
        for (&self.cache) |*entry| {
            if (entry.valid and entry.command_id == command_id) {
                entry.* = .{
                    .valid = true,
                    .command_id = command_id,
                    .kind = kind,
                    .payload_hash = payload_hash,
                    .event_kind = event_kind,
                    .reason = reason,
                };
                return true;
            }
        }
        for (&self.cache) |*entry| {
            if (!entry.valid) {
                entry.* = .{
                    .valid = true,
                    .command_id = command_id,
                    .kind = kind,
                    .payload_hash = payload_hash,
                    .event_kind = event_kind,
                    .reason = reason,
                };
                return true;
            }
        }
        return false;
    }
};

pub const BarrierStatus = enum {
    pending,
    satisfied,
    failed_partial_apply,
    failed_timeout,
    failed_rejected,
    cancelled,
};

pub const TargetBarrierSlot = struct {
    process_id: u32,
    command_id: u64 = 0,
    payload_hash: [32]u8 = @splat(0),
    received_ack: bool = false,
    applied_ack: bool = false,
    failed: bool = false,
    disconnected: bool = false,
};

/// Controller-side deterministic barrier tracker with fixed absolute deadlines
/// (retries reuse identical command_id and payload_hash; never extend deadline).
pub const PhaseBarrier = struct {
    kind: ctrl.ControlCommandKind,
    state_id: u32,
    occurrence_epoch: u64,
    deadline_ns: u64,
    slots: []TargetBarrierSlot,
    status: BarrierStatus = .pending,

    pub fn init(
        alloc: std.mem.Allocator,
        kind: ctrl.ControlCommandKind,
        state_id: u32,
        occurrence_epoch: u64,
        now_ns: u64,
        timeout_ns: u64,
        process_ids: []const u32,
        next_cmd_id: *u64,
    ) !PhaseBarrier {
        const slots = try alloc.alloc(TargetBarrierSlot, process_ids.len);
        for (process_ids, slots) |pid, *slot| {
            const cid = next_cmd_id.*;
            next_cmd_id.* += 1;
            slot.* = .{
                .process_id = pid,
                .command_id = cid,
            };
        }
        return .{
            .kind = kind,
            .state_id = state_id,
            .occurrence_epoch = occurrence_epoch,
            .deadline_ns = std.math.add(u64, now_ns, timeout_ns) catch std.math.maxInt(u64),
            .slots = slots,
        };
    }

    pub fn deinit(self: *PhaseBarrier, alloc: std.mem.Allocator) void {
        alloc.free(self.slots);
        self.* = undefined;
    }

    /// Returns true if a retry may still be sent for `process_id` within the
    /// original absolute deadline (never extends `deadline_ns`).
    pub fn canRetry(self: *const PhaseBarrier, process_id: u32, now_ns: u64) bool {
        if (self.status != .pending or now_ns >= self.deadline_ns) return false;
        for (self.slots) |slot| {
            if (slot.process_id == process_id) {
                return !slot.applied_ack and !slot.failed;
            }
        }
        return false;
    }

    /// Records a worker/node event at `now_ns`.
    /// - Enforces `deadline_ns` BEFORE allowing transition to `.satisfied`.
    /// - Continues recording slot outcomes even after failure so late APPLY
    ///   confirmations accurately upgrade `.failed_rejected`/`.failed_timeout`
    ///   to `.failed_partial_apply` regardless of message arrival order.
    pub fn onEvent(
        self: *PhaseBarrier,
        process_id: u32,
        ref_command_id: u64,
        event_kind: ctrl.ControlEventKind,
        now_ns: u64,
    ) BarrierStatus {
        const expired = now_ns >= self.deadline_ns;
        for (self.slots) |*slot| {
            if (slot.process_id != process_id or slot.command_id != ref_command_id) continue;
            switch (event_kind) {
                .EVT_ACK_RECEIVED => {
                    slot.received_ack = true;
                },
                .EVT_ACK_APPLIED => {
                    slot.received_ack = true;
                    slot.applied_ack = true;
                },
                .EVT_ACK_REJECTED, .EVT_ACK_FAILED, .EVT_FAILED => {
                    slot.failed = true;
                },
                else => {},
            }
            break;
        }

        if (self.status == .satisfied or self.status == .cancelled) {
            return self.status;
        }

        if (self.anyFailed()) {
            self.status = if (self.kind == .CMD_APPLY and self.anyApplied())
                .failed_partial_apply
            else if (self.status == .failed_partial_apply)
                .failed_partial_apply
            else
                .failed_rejected;
            return self.status;
        }

        if (expired) {
            self.status = if (self.kind == .CMD_APPLY and self.anyApplied())
                .failed_partial_apply
            else
                .failed_timeout;
            return self.status;
        }

        if (self.status == .pending and self.allApplied()) {
            self.status = .satisfied;
        }
        return self.status;
    }

    /// Records a target disconnect before `EVT_ACK_APPLIED` arrived.
    pub fn onDisconnect(self: *PhaseBarrier, process_id: u32) BarrierStatus {
        if (self.status == .satisfied or self.status == .cancelled) return self.status;
        for (self.slots) |*slot| {
            if (slot.process_id == process_id) {
                slot.disconnected = true;
                if (!slot.applied_ack) {
                    slot.failed = true;
                    if (self.kind == .CMD_APPLY and (self.anyApplied() or slot.received_ack)) {
                        self.status = .failed_partial_apply;
                    } else if (self.status != .failed_partial_apply) {
                        self.status = .failed_rejected;
                    }
                }
                break;
            }
        }
        return self.status;
    }

    /// Evaluates the fixed absolute deadline at `now_ns`.
    pub fn checkDeadline(self: *PhaseBarrier, now_ns: u64) BarrierStatus {
        if (self.status != .pending) return self.status;
        if (now_ns >= self.deadline_ns) {
            self.status = if (self.kind == .CMD_APPLY and self.anyApplied())
                .failed_partial_apply
            else
                .failed_timeout;
        }
        return self.status;
    }

    pub fn anyFailed(self: *const PhaseBarrier) bool {
        for (self.slots) |s| {
            if (s.failed) return true;
        }
        return false;
    }

    pub fn anyApplied(self: *const PhaseBarrier) bool {
        for (self.slots) |s| {
            if (s.applied_ack) return true;
        }
        return false;
    }

    pub fn allApplied(self: *const PhaseBarrier) bool {
        for (self.slots) |s| {
            if (!s.applied_ack) return false;
        }
        return true;
    }
};

/// Helper to construct a `ControlCommand` with its `payload_hash` populated.
pub fn makeCommand(base: ctrl.ControlCommand) ctrl.ControlCommand {
    var cmd = base;
    cmd.payload_hash.value = codec.computeCommandPayloadHash(&cmd);
    return cmd;
}
