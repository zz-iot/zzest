//! `zzest-node serve` management daemon (spec §5, §7.1–§7.4, §10).
//!
//! Advertises availability and configured candidate worker identity on
//! `zzest.control.v1.NodeStatus`, handles `RESERVE -> INSTALL_PLAN -> LAUNCH ->
//! PREPARE/ARM/APPLY/END_STATE -> FINALIZE -> ARTIFACT_REQUEST -> RELEASE` over
//! pinned stable `zzdds`, enforces A08 idempotency/preemption via `TargetProtocol`,
//! and streams post-measurement artifacts via `ArtifactSender` (A13).

const std = @import("std");
const builtin = @import("builtin");
const common = @import("zzest_common");
const codec = @import("control_codec.zig");
const proto = @import("protocol.zig");
const xfer = @import("artifact_transfer.zig");
const mgmt = @import("mgmt_dds.zig");
const ctrl = codec.types;

pub const CAP_MGMT_DRY_RUN: u64 = 1 << 0;

pub const ServeConfig = struct {
    node_label: []const u8,
    worker_bin: []const u8,
    worker_version: []const u8 = "zzdds-candidate",
    mgmt_domain_id: u32 = mgmt.DEFAULT_MGMT_DOMAIN_ID,
    /// Management-plane dry-run mode (no candidate workers spawned; advertised via CAP_MGMT_DRY_RUN).
    dry_run: bool = false,
    /// If true, exit cleanly after completing and releasing one run.
    once: bool = false,
    /// Optional hard lifetime cap in milliseconds (0 = run indefinitely).
    max_lifetime_ms: u64 = 0,
};

const ActiveRun = struct {
    controller_incarnation: [16]u8,
    run_id: [16]u8,
    reservation_deadline_ns: u64,
    reserve_cmd_id: u64,
    reserve_payload_hash: [32]u8,
    install_cmd_id: u64 = 0,
    install_payload_hash: [32]u8 = @splat(0),
    plan_installed: bool = false,
    plan_hash: [32]u8 = @splat(0),
    candidate_domain_id: u32 = 0,
    states_executed: u32 = 0,
    target: proto.TargetProtocol,
    artifact_name: ?[]u8 = null,
    artifact_bytes: ?[]u8 = null,
    artifact_sha256: [32]u8 = @splat(0),

    fn deinit(self: *ActiveRun, alloc: std.mem.Allocator) void {
        if (self.artifact_name) |n| alloc.free(n);
        if (self.artifact_bytes) |b| alloc.free(b);
        self.* = undefined;
    }
};

/// Computes SHA-256 of a preinstalled worker binary on disk (spec §10).
pub fn hashBinarySha256(io: std.Io, path: []const u8) ![32]u8 {
    const file = try std.Io.Dir.cwd().openFile(io, path, .{});
    defer file.close(io);
    var h = std.crypto.hash.sha2.Sha256.init(.{});
    var buf: [16384]u8 = undefined;
    while (true) {
        const n = file.readStreaming(io, &.{&buf}) catch |err| switch (err) {
            error.EndOfStream => break,
            else => return err,
        };
        if (n == 0) break;
        h.update(buf[0..n]);
    }
    var out: [32]u8 = undefined;
    h.final(&out);
    return out;
}

pub fn serve(io: std.Io, alloc: std.mem.Allocator, cfg: ServeConfig) !void {
    if (cfg.node_label.len == 0 or cfg.node_label.len > 64) return error.InvalidNodeLabel;
    const worker_sha = try hashBinarySha256(io, cfg.worker_bin);

    var node_inc: [16]u8 = undefined;
    io.random(&node_inc);

    var ep = try mgmt.NodeEndpoint.init(alloc, cfg.mgmt_domain_id);
    defer ep.deinit();

    const start_ns = common.clock.monotonicNs(io);
    const hard_stop_ns: ?u64 = if (cfg.max_lifetime_ms > 0)
        std.math.add(u64, start_ns, std.math.mul(u64, cfg.max_lifetime_ms, std.time.ns_per_ms) catch std.math.maxInt(u64)) catch std.math.maxInt(u64)
    else
        null;

    var active: ?ActiveRun = null;
    defer if (active) |*a| a.deinit(alloc);

    // Publish initial NODE_AVAILABLE status.
    try publishNodeStatus(&ep, io, node_inc, cfg, worker_sha, .NODE_AVAILABLE, @splat(0));

    var last_status_ns = common.clock.monotonicNs(io);
    var cmd: ctrl.ControlCommand = .{};

    while (true) {
        const now_ns = common.clock.monotonicNs(io);
        if (hard_stop_ns) |stop| {
            if (now_ns >= stop) break;
        }

        // Watchdog: release expired reservations automatically even after target
        // enters a terminal state (e.g. controller crash between FINALIZE and RELEASE).
        if (active) |*run| {
            _ = run.target.checkDeadline(now_ns);
            if (now_ns >= run.reservation_deadline_ns) {
                run.deinit(alloc);
                active = null;
                try publishNodeStatus(&ep, io, node_inc, cfg, worker_sha, .NODE_AVAILABLE, @splat(0));
                if (cfg.once) break;
            }
        }

        // Re-announce NodeStatus periodically while idle so late controllers discover quickly.
        if (active == null and now_ns -| last_status_ns >= 500 * std.time.ns_per_ms) {
            try publishNodeStatus(&ep, io, node_inc, cfg, worker_sha, .NODE_AVAILABLE, @splat(0));
            last_status_ns = now_ns;
        }

        var handled_any = false;
        while (try ep.takeCommand(&cmd)) {
            handled_any = true;
            // Strict addressing check: ignore commands addressed to other nodes (spec §7.2).
            if (!std.mem.eql(u8, &cmd.header.node_incarnation.value, &node_inc)) continue;

            const should_exit = try handleIncomingCommand(
                io,
                alloc,
                &ep,
                node_inc,
                cfg,
                worker_sha,
                &active,
                &cmd,
                common.clock.monotonicNs(io),
            );
            if (should_exit) return;
        }

        if (!handled_any) {
            const sleep_dur = std.Io.Clock.Duration{
                .raw = .{ .nanoseconds = 10 * std.time.ns_per_ms },
                .clock = .awake,
            };
            sleep_dur.sleep(io) catch {};
        }
    }
}

fn handleIncomingCommand(
    io: std.Io,
    alloc: std.mem.Allocator,
    ep: *mgmt.NodeEndpoint,
    node_inc: [16]u8,
    cfg: ServeConfig,
    worker_sha: [32]u8,
    active: *?ActiveRun,
    cmd: *const ctrl.ControlCommand,
    now_ns: u64,
) !bool {
    const write_deadline = std.math.add(u64, now_ns, 2 * std.time.ns_per_s) catch std.math.maxInt(u64);

    // Verify protocol version and payload hash first.
    if (cmd.header.protocol_major != common.frame.PROTOCOL_MAJOR) {
        try sendEvent(ep, io, cmd, .EVT_ACK_REJECTED, .STATE_IDLE, "protocol_mismatch", write_deadline);
        return false;
    }
    const expected_hash = codec.computeCommandPayloadHash(cmd);
    if (!std.mem.eql(u8, &cmd.payload_hash.value, &expected_hash)) {
        try sendEvent(ep, io, cmd, .EVT_ACK_REJECTED, .STATE_IDLE, "payload_hash_mismatch", write_deadline);
        return false;
    }

    switch (cmd.kind) {
        .CMD_RESERVE => {
            if (active.*) |*run| {
                if (std.mem.eql(u8, &run.controller_incarnation, &cmd.header.controller_incarnation.value) and
                    std.mem.eql(u8, &run.run_id, &cmd.header.run_id.value) and
                    run.reserve_cmd_id == cmd.header.command_id)
                {
                    if (std.mem.eql(u8, &run.reserve_payload_hash, &cmd.payload_hash.value)) {
                        try sendEvent(ep, io, cmd, .EVT_ACK_APPLIED, run.target.lifecycle, "reserved_cached", write_deadline);
                    } else {
                        try sendEvent(ep, io, cmd, .EVT_ACK_REJECTED, run.target.lifecycle, "command_id_conflict", write_deadline);
                    }
                    return false;
                }
                try sendEvent(ep, io, cmd, .EVT_ACK_REJECTED, run.target.lifecycle, "node_busy", write_deadline);
                return false;
            }
            const ttl_ms: u64 = if (cmd.deadline_ms > 0) cmd.deadline_ms else 60_000;
            const run_deadline_ns = std.math.add(
                u64,
                now_ns,
                std.math.mul(u64, ttl_ms, std.time.ns_per_ms) catch std.math.maxInt(u64),
            ) catch std.math.maxInt(u64);

            active.* = .{
                .controller_incarnation = cmd.header.controller_incarnation.value,
                .run_id = cmd.header.run_id.value,
                .reservation_deadline_ns = run_deadline_ns,
                .reserve_cmd_id = cmd.header.command_id,
                .reserve_payload_hash = cmd.payload_hash.value,
                .target = proto.TargetProtocol.init(.{
                    .controller_incarnation = cmd.header.controller_incarnation.value,
                    .run_id = cmd.header.run_id.value,
                    .node_incarnation = node_inc,
                    .process_id = cmd.header.process_id,
                    .plan_hash = cmd.plan_hash.value,
                    .run_deadline_ns = run_deadline_ns,
                    .initial_state = .STATE_CONFIGURING,
                }),
            };
            try publishNodeStatus(ep, io, node_inc, cfg, worker_sha, .NODE_BUSY, cmd.header.run_id.value);
            try sendEvent(ep, io, cmd, .EVT_ACK_APPLIED, .STATE_CONFIGURING, "reserved", write_deadline);
            return false;
        },
        .CMD_INSTALL_PLAN => {
            const run = if (active.*) |*r| r else {
                try sendEvent(ep, io, cmd, .EVT_ACK_REJECTED, .STATE_IDLE, "not_reserved", write_deadline);
                return false;
            };
            if (!isOwner(run, cmd)) {
                try sendEvent(ep, io, cmd, .EVT_ACK_REJECTED, run.target.lifecycle, "stale_owner", write_deadline);
                return false;
            }
            if (run.plan_installed) {
                if (run.install_cmd_id == cmd.header.command_id and std.mem.eql(u8, &run.install_payload_hash, &cmd.payload_hash.value)) {
                    try sendEvent(ep, io, cmd, .EVT_ACK_APPLIED, run.target.lifecycle, "plan_cached", write_deadline);
                } else {
                    try sendEvent(ep, io, cmd, .EVT_ACK_REJECTED, run.target.lifecycle, "plan_already_installed", write_deadline);
                }
                return false;
            }
            if (cmd.domain_id == cfg.mgmt_domain_id) {
                try sendEvent(ep, io, cmd, .EVT_ACK_REJECTED, run.target.lifecycle, "domain_collision", write_deadline);
                return false;
            }
            run.plan_installed = true;
            run.install_cmd_id = cmd.header.command_id;
            run.install_payload_hash = cmd.payload_hash.value;
            run.plan_hash = cmd.plan_hash.value;
            run.candidate_domain_id = cmd.domain_id;
            run.target.plan_hash = cmd.plan_hash.value;
            try sendEvent(ep, io, cmd, .EVT_ACK_APPLIED, run.target.lifecycle, "plan_installed", write_deadline);
            return false;
        },
        .CMD_ARTIFACT_REQUEST => {
            const run = if (active.*) |*r| r else {
                try sendEvent(ep, io, cmd, .EVT_ACK_REJECTED, .STATE_IDLE, "not_reserved", write_deadline);
                return false;
            };
            if (!isOwner(run, cmd)) {
                try sendEvent(ep, io, cmd, .EVT_ACK_REJECTED, run.target.lifecycle, "stale_owner", write_deadline);
                return false;
            }
            // A13: forbid bulk artifact transfer while a measured state is active.
            if (run.target.lifecycle == .STATE_EXECUTING) {
                try sendEvent(ep, io, cmd, .EVT_ACK_REJECTED, run.target.lifecycle, "transfer_during_measurement", write_deadline);
                return false;
            }
            const art_name = run.artifact_name orelse {
                try sendEvent(ep, io, cmd, .EVT_ACK_REJECTED, run.target.lifecycle, "no_artifact", write_deadline);
                return false;
            };
            const art_bytes = run.artifact_bytes orelse {
                try sendEvent(ep, io, cmd, .EVT_ACK_REJECTED, run.target.lifecycle, "no_artifact", write_deadline);
                return false;
            };
            if (!std.mem.eql(u8, cmd.artifact_id.slice(), art_name)) {
                try sendEvent(ep, io, cmd, .EVT_ACK_REJECTED, run.target.lifecycle, "unknown_artifact", write_deadline);
                return false;
            }

            var sender = xfer.ArtifactSender.init(
                cmd.header.command_id,
                art_name,
                1,
                1,
                art_bytes,
                256 * 1024 * 1024,
            ) catch {
                try sendEvent(ep, io, cmd, .EVT_ACK_FAILED, run.target.lifecycle, "artifact_init_failed", write_deadline);
                return false;
            };
            if (cmd.chunk_offset > 0) {
                sender.onAck(cmd.chunk_offset) catch {
                    try sendEvent(ep, io, cmd, .EVT_ACK_REJECTED, run.target.lifecycle, "invalid_offset", write_deadline);
                    return false;
                };
                sender.rewindUnacked();
            }

            const max_chunks: u32 = if (cmd.chunk_count > 0) @min(cmd.chunk_count, @as(u32, xfer.MAX_WINDOW_CHUNKS)) else @as(u32, xfer.MAX_WINDOW_CHUNKS);
            var sent: u32 = 0;
            while (sent < max_chunks) : (sent += 1) {
                const chunk = sender.nextChunk(run.run_id, cmd.header) orelse break;
                try ep.writeChunk(io, chunk, write_deadline);
            }
            try sendEvent(ep, io, cmd, .EVT_ACK_APPLIED, run.target.lifecycle, "chunks_sent", write_deadline);
            return false;
        },
        .CMD_RELEASE => {
            const run = if (active.*) |*r| r else {
                try sendEvent(ep, io, cmd, .EVT_ACK_APPLIED, .STATE_IDLE, "already_released", write_deadline);
                return cfg.once;
            };
            if (!isOwner(run, cmd)) {
                try sendEvent(ep, io, cmd, .EVT_ACK_REJECTED, run.target.lifecycle, "stale_owner", write_deadline);
                return false;
            }
            try sendEvent(ep, io, cmd, .EVT_ACK_APPLIED, .STATE_EXITED, "released", write_deadline);
            run.deinit(alloc);
            active.* = null;
            try publishNodeStatus(ep, io, node_inc, cfg, worker_sha, .NODE_AVAILABLE, @splat(0));
            return cfg.once;
        },
        else => {
            const run = if (active.*) |*r| r else {
                try sendEvent(ep, io, cmd, .EVT_ACK_REJECTED, .STATE_IDLE, "not_reserved", write_deadline);
                return false;
            };
            // Reject live worker execution unless node was explicitly started in --dry-run mode.
            if (cmd.kind == .CMD_LAUNCH and !cfg.dry_run) {
                try sendEvent(ep, io, cmd, .EVT_ACK_REJECTED, run.target.lifecycle, "worker_exec_not_supported", write_deadline);
                return false;
            }
            const d = run.target.handleCommand(cmd, now_ns);
            if (cmd.kind == .CMD_CANCEL) {
                // TargetProtocol completes CANCEL synchronously (no in-flight command);
                // reply directly with its applied/idempotent outcome.
                try sendEvent(ep, io, cmd, d.event_kind, d.worker_state, @tagName(d.reason), write_deadline);
                return false;
            }
            if (!d.should_execute) {
                try sendEvent(ep, io, cmd, d.event_kind, d.worker_state, @tagName(d.reason), write_deadline);
                return false;
            }

            // Send EVT_ACK_RECEIVED before executing local work, then finishCommand.
            try sendEvent(ep, io, cmd, .EVT_ACK_RECEIVED, d.worker_state, "accepted", write_deadline);

            if (cmd.kind == .CMD_APPLY) {
                run.states_executed += 1;
            }
            const done = run.target.finishCommand(true, cmd.mutate, common.clock.monotonicNs(io)) catch {
                try sendEvent(ep, io, cmd, .EVT_ACK_FAILED, run.target.lifecycle, "finish_failed", write_deadline);
                return false;
            };

            if (cmd.kind == .CMD_FINALIZE and done.event_kind == .EVT_ACK_APPLIED) {
                try stageNodeArtifact(alloc, cfg, node_inc, worker_sha, run, ep.stats);
                var rep_ev = ctrl.ControlEvent{
                    .run_id = cmd.header.run_id,
                    .node_incarnation = cmd.header.node_incarnation,
                    .process_id = cmd.header.process_id,
                    .header = cmd.header,
                    .kind = .EVT_REPORT_AVAILABLE,
                    .ref_command_id = cmd.header.command_id,
                    .worker_state = done.worker_state,
                    .local_monotonic_ns = common.clock.monotonicNs(io),
                    .artifact_id = try codec.makeBoundedStr(64, run.artifact_name.?),
                    .artifact_bytes = run.artifact_bytes.?.len,
                    .artifact_sha256 = .{ .value = run.artifact_sha256 },
                    .detail = try codec.makeBoundedStr(128, "report_ready"),
                };
                try ep.writeEvent(io, rep_ev, write_deadline);
                _ = &rep_ev;
            }

            try sendEvent(ep, io, cmd, done.event_kind, done.worker_state, @tagName(done.reason), write_deadline);
            return false;
        },
    }
}

fn isOwner(run: *const ActiveRun, cmd: *const ctrl.ControlCommand) bool {
    return std.mem.eql(u8, &run.controller_incarnation, &cmd.header.controller_incarnation.value) and
        std.mem.eql(u8, &run.run_id, &cmd.header.run_id.value);
}

fn stageNodeArtifact(
    alloc: std.mem.Allocator,
    cfg: ServeConfig,
    node_inc: [16]u8,
    worker_sha: [32]u8,
    run: *ActiveRun,
    stats: mgmt.Stats,
) !void {
    // Opaque bounded artifact filename independent of display label (spec §7.4).
    const node_hex = common.guid.formatHex(node_inc);
    const name = try std.fmt.allocPrint(alloc, "node_{s}_summary.txt", .{node_hex[0..16]});
    errdefer alloc.free(name);

    var out: std.Io.Writer.Allocating = .init(alloc);
    errdefer out.deinit();
    const w = &out.writer;
    const run_hex = common.guid.formatHex(run.run_id);
    const plan_hex = std.fmt.bytesToHex(run.plan_hash, .lower);
    const wsha_hex = std.fmt.bytesToHex(worker_sha, .lower);

    try w.print("node_label={s}\n", .{cfg.node_label});
    try w.print("node_incarnation={s}\n", .{node_hex});
    try w.print("os_arch={s}-{s}\n", .{ @tagName(builtin.os.tag), @tagName(builtin.cpu.arch) });
    try w.print("worker_version={s}\n", .{cfg.worker_version});
    try w.print("worker_binary_sha256={s}\n", .{wsha_hex});
    try w.print("run_id={s}\n", .{run_hex});
    try w.print("plan_hash={s}\n", .{plan_hex});
    try w.print("candidate_domain_id={d}\n", .{run.candidate_domain_id});
    try w.print("states_executed={d}\n", .{run.states_executed});
    try w.print("commands_received={d}\n", .{stats.commands_received});
    try w.print("events_sent={d}\n", .{stats.events_sent});

    const bytes = try out.toOwnedSlice();
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(bytes, &digest, .{});

    if (run.artifact_name) |old| alloc.free(old);
    if (run.artifact_bytes) |old| alloc.free(old);
    run.artifact_name = name;
    run.artifact_bytes = bytes;
    run.artifact_sha256 = digest;
}

fn publishNodeStatus(
    ep: *mgmt.NodeEndpoint,
    io: std.Io,
    node_inc: [16]u8,
    cfg: ServeConfig,
    worker_sha: [32]u8,
    avail: ctrl.NodeAvailability,
    active_run_id: [16]u8,
) !void {
    const now_ns = common.clock.monotonicNs(io);
    const deadline = std.math.add(u64, now_ns, 2 * std.time.ns_per_s) catch std.math.maxInt(u64);
    var os_buf: [64]u8 = undefined;
    const os_arch = std.fmt.bufPrint(&os_buf, "{s}-{s}", .{ @tagName(builtin.os.tag), @tagName(builtin.cpu.arch) }) catch "unknown";

    const st = ctrl.NodeStatus{
        .node_incarnation = .{ .value = node_inc },
        .protocol_major = common.frame.PROTOCOL_MAJOR,
        .protocol_minor = common.frame.PROTOCOL_MINOR,
        .availability = avail,
        .node_label = try codec.makeBoundedStr(64, cfg.node_label),
        .os_arch = try codec.makeBoundedStr(64, os_arch),
        .worker_version = try codec.makeBoundedStr(128, cfg.worker_version),
        .worker_binary_sha256 = .{ .value = worker_sha },
        .capabilities_mask = if (cfg.dry_run) CAP_MGMT_DRY_RUN else 0,
        .active_run_id = .{ .value = active_run_id },
        .local_monotonic_ns = now_ns,
    };
    try ep.publishStatus(io, st, deadline);
}

fn sendEvent(
    ep: *mgmt.NodeEndpoint,
    io: std.Io,
    cmd: *const ctrl.ControlCommand,
    kind: ctrl.ControlEventKind,
    state: ctrl.WorkerLifecycleState,
    detail: []const u8,
    deadline_ns: u64,
) !void {
    const ev = ctrl.ControlEvent{
        .run_id = cmd.header.run_id,
        .node_incarnation = cmd.header.node_incarnation,
        .process_id = cmd.header.process_id,
        .header = cmd.header,
        .kind = kind,
        .ref_command_id = cmd.header.command_id,
        .worker_state = state,
        .local_monotonic_ns = common.clock.monotonicNs(io),
        .detail = codec.makeBoundedStr(128, detail) catch .{},
    };
    try ep.writeEvent(io, ev, deadline_ns);
}
