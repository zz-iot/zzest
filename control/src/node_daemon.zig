//! `zzest-node serve` management daemon (spec §5, §7.1–§7.4, §8, §10).
//!
//! Advertises availability and configured candidate worker identity on
//! `zzest.control.v1.NodeStatus`, handles `RESERVE -> INSTALL_PLAN -> LAUNCH ->
//! PREPARE/ARM/APPLY/END_STATE -> FINALIZE -> ARTIFACT_REQUEST -> RELEASE` over
//! pinned stable `zzdds`, spawns and supervises real candidate `zzest-worker`
//! processes over `ZZST` local IPC (`CAP_WORKER_EXEC`), enforces A08
//! idempotency/preemption via `TargetProtocol`, samples node-agent vs candidate
//! worker CPU/RSS separately, and streams post-measurement artifacts via
//! `ArtifactSender` (A13).

const std = @import("std");
const builtin = @import("builtin");
const common = @import("zzest_common");
const platform = @import("zzest_platform");
const codec = @import("control_codec.zig");
const ipc_codec = @import("ipc_codec.zig");
const proto = @import("protocol.zig");
const xfer = @import("artifact_transfer.zig");
const mgmt = @import("mgmt_dds.zig");
const node_plan = @import("node_plan.zig");
const ctrl = codec.types;
const ipc = ipc_codec.types;

pub const CAP_MGMT_DRY_RUN: u64 = 1 << 0;
pub const CAP_WORKER_EXEC: u64 = 1 << 1;
pub const CAP_BROKER_EXEC: u64 = 1 << 2;

pub const ServeConfig = struct {
    node_label: []const u8,
    worker_bin: []const u8,
    /// Optional path to `zzdds-broker` executable (enables CAP_BROKER_EXEC for managed broker services).
    broker_bin: ?[]const u8 = null,
    worker_version: []const u8 = "zzdds-candidate",
    mgmt_domain_id: u32 = mgmt.DEFAULT_MGMT_DOMAIN_ID,
    /// Management-plane dry-run mode (no candidate workers spawned; advertised via CAP_MGMT_DRY_RUN).
    dry_run: bool = false,
    /// If true, exit cleanly after completing and releasing one run.
    once: bool = false,
    /// Optional hard lifetime cap in milliseconds (0 = run indefinitely).
    max_lifetime_ms: u64 = 0,
    /// Capture bounded stdout/stderr from managed workers and services into NodeArtifact.logs.
    capture_logs: bool = false,
    /// Optional override for graceful shutdown wait (ms) on workers and managed services.
    /// Useful when wrapping processes under Valgrind/TSan/Callgrind that flush reports on exit.
    exit_grace_ms: ?u64 = null,
    /// Maximum wait (ms) for managed `zzdds-broker` startup readiness before timing out.
    broker_ready_timeout_ms: u64 = 5_000,
};

/// Bounded tail-preserving log buffer (keeps the most recent `max_bytes` bytes
/// so shutdown summaries from Valgrind/TSan/etc. are preserved if truncated).
pub const LogBuffer = struct {
    buf: std.ArrayList(u8) = .empty,
    max_bytes: usize = node_plan.MAX_PROCESS_LOG_BYTES,
    truncated: bool = false,

    pub fn deinit(self: *LogBuffer, alloc: std.mem.Allocator) void {
        self.buf.deinit(alloc);
        self.* = .{};
    }

    pub fn slice(self: *const LogBuffer) []const u8 {
        return self.buf.items;
    }

    pub fn append(self: *LogBuffer, alloc: std.mem.Allocator, chunk: []const u8) void {
        if (chunk.len == 0 or self.max_bytes == 0) return;
        if (chunk.len >= self.max_bytes) {
            self.truncated = true;
            self.buf.clearRetainingCapacity();
            self.buf.appendSlice(alloc, chunk[chunk.len - self.max_bytes ..]) catch {};
            return;
        }
        const total = self.buf.items.len + chunk.len;
        if (total > self.max_bytes) {
            self.truncated = true;
            const drop = total - self.max_bytes;
            const keep = self.buf.items.len - drop;
            std.mem.copyForwards(u8, self.buf.items[0..keep], self.buf.items[drop..]);
            self.buf.items.len = keep;
        }
        self.buf.appendSlice(alloc, chunk) catch {
            self.truncated = true;
        };
    }
};

fn drainPipeNonBlocking(io: std.Io, alloc: std.mem.Allocator, file: std.Io.File, log_buf: ?*LogBuffer) void {
    var sink: [1024]u8 = undefined;
    while (true) {
        const n = readStderrNonBlocking(io, file, &sink, 0);
        if (n == 0) break;
        if (log_buf) |lb| lb.append(alloc, sink[0..n]);
    }
}

const CancelCtx = struct {
    ep: *mgmt.NodeEndpoint,
    node_inc: [16]u8,
    run: *ActiveRun,
    preempted: *bool,
    released: *bool,
};

const ManagedService = struct {
    plan_svc: node_plan.NodeServicePlan,
    child: ?platform.process.ManagedChild = null,
    config_path: ?[]u8 = null,
    resource_start: platform.resource.ProcessSample = .{ .timestamp_ns = 0 },
    resource_end: platform.resource.ProcessSample = .{ .timestamp_ns = 0 },
    peak_rss_bytes: ?u64 = null,
    accumulated_cpu_ns: u64 = 0,
    has_accumulated_cpu: bool = false,
    accumulated_wall_ns: u64 = 0,
    has_accumulated_wall: bool = false,
    stopped: bool = false,
    starting: bool = false,
    stdout_log: LogBuffer = .{},
    stderr_log: LogBuffer = .{},

    fn sampleBaseline(self: *ManagedService, io: std.Io) void {
        if (self.child) |*ch| {
            if (ch.osPid()) |pid| {
                const ss = platform.resource.samplePid(io, pid, common.clock.monotonicNs(io));
                self.resource_start = ss;
                self.resource_end = ss;
                if (ss.peak_rss_bytes orelse ss.rss_bytes) |rss| {
                    self.peak_rss_bytes = if (self.peak_rss_bytes) |prev| @max(prev, rss) else rss;
                }
            }
        }
    }

    fn finalizeIntervalResources(self: *ManagedService, io: std.Io) void {
        if (self.child) |*ch| {
            if (ch.osPid()) |pid| {
                const ss = platform.resource.samplePid(io, pid, common.clock.monotonicNs(io));
                self.resource_end = ss;
                if (ss.peak_rss_bytes orelse ss.rss_bytes) |rss| {
                    self.peak_rss_bytes = if (self.peak_rss_bytes) |prev| @max(prev, rss) else rss;
                }
            }
        }
        const s_cpu: ?u64 = if (self.resource_start.cpu_time_ns != null and self.resource_end.cpu_time_ns != null)
            self.resource_end.cpu_time_ns.? -| self.resource_start.cpu_time_ns.?
        else
            self.resource_end.cpu_time_ns;
        if (s_cpu) |c| {
            self.accumulated_cpu_ns +|= c;
            self.has_accumulated_cpu = true;
        }
        if (self.resource_start.timestamp_ns > 0 and self.resource_end.timestamp_ns >= self.resource_start.timestamp_ns) {
            self.accumulated_wall_ns +|= (self.resource_end.timestamp_ns - self.resource_start.timestamp_ns);
            self.has_accumulated_wall = true;
        }
        self.resource_start = .{ .timestamp_ns = 0 };
        self.resource_end = .{ .timestamp_ns = 0 };
    }

    fn drainLogs(self: *ManagedService, io: std.Io, alloc: std.mem.Allocator, capture: bool) void {
        if (self.child) |*ch| {
            if (ch.child.stdout) |stdout_file| {
                drainPipeNonBlocking(io, alloc, stdout_file, if (capture) &self.stdout_log else null);
            }
            if (ch.child.stderr) |stderr_file| {
                drainPipeNonBlocking(io, alloc, stderr_file, if (capture) &self.stderr_log else null);
            }
        }
    }

    fn closePipes(self: *ManagedService, io: std.Io) void {
        if (self.child) |*ch| {
            if (ch.child.stdout) |f| {
                f.close(io);
                ch.child.stdout = null;
            }
            if (ch.child.stderr) |f| {
                f.close(io);
                ch.child.stderr = null;
            }
        }
    }

    fn terminateAndCleanup(self: *ManagedService, io: std.Io, alloc: std.mem.Allocator, capture: bool, exit_grace_ms: ?u64) void {
        self.terminateAndCleanupBounded(io, alloc, capture, exit_grace_ms, std.math.maxInt(u64), null) catch {};
    }

    fn terminateAndCleanupBounded(
        self: *ManagedService,
        io: std.Io,
        alloc: std.mem.Allocator,
        capture: bool,
        exit_grace_ms: ?u64,
        outer_deadline_ns: u64,
        cancel_ctx: ?CancelCtx,
    ) !void {
        if (self.child) |*ch| {
            const grace: u32 = @intCast(@min(exit_grace_ms orelse 1_500, std.math.maxInt(u32)));
            self.drainLogs(io, alloc, capture);
            ch.sendGracefulTerm();
            const grace_deadline_ns = std.math.add(u64, common.clock.monotonicNs(io), @as(u64, grace) * std.time.ns_per_ms) catch std.math.maxInt(u64);
            const deadline_ns = @min(grace_deadline_ns, outer_deadline_ns);
            var gone = false;
            while (true) {
                self.drainLogs(io, alloc, capture);
                if (ch.tryPollGroupGone(io)) {
                    gone = true;
                    break;
                }
                if (cancel_ctx) |cctx| {
                    // On cancellation or lease expiry, `pollMgmtWhileBusy` already
                    // tears down and frees `run.services` (including `self`), so
                    // return immediately without touching `self` again.
                    try pollMgmtWhileBusy(io, alloc, cctx.ep, cctx.node_inc, cctx.run, cctx.preempted, cctx.released);
                }
                if (common.clock.monotonicNs(io) >= deadline_ns) break;
                const d = std.Io.Clock.Duration{ .raw = .{ .nanoseconds = 10 * std.time.ns_per_ms }, .clock = .awake };
                d.sleep(io) catch {};
            }
            if (!gone and self.child != null) {
                _ = ch.terminateBounded(io, 0, 1_000);
            }
            self.drainLogs(io, alloc, capture);
            self.closePipes(io);
            self.child = null;
        }
        if (self.config_path) |path| {
            std.Io.Dir.cwd().deleteFile(io, path) catch {};
            alloc.free(path);
            self.config_path = null;
        }
    }

    fn deinitLogs(self: *ManagedService, alloc: std.mem.Allocator) void {
        self.stdout_log.deinit(alloc);
        self.stderr_log.deinit(alloc);
    }
};

const ManagedWorker = struct {
    plan_proc: node_plan.NodeProcessPlan,
    child: ?platform.process.ManagedChild = null,
    conn: ?platform.ipc.Conn = null,
    hello: ?ipc.Hello = null,
    report: ?*ipc.WorkerReport = null,
    probe_failed: bool = false,
    intentionally_killed: bool = false,
    resource_start: platform.resource.ProcessSample = .{ .timestamp_ns = 0 },
    resource_end: platform.resource.ProcessSample = .{ .timestamp_ns = 0 },
    peak_rss_bytes: ?u64 = null,
    stdout_log: LogBuffer = .{},
    stderr_log: LogBuffer = .{},

    fn closeConn(self: *ManagedWorker) void {
        if (self.conn) |*c| {
            c.close();
            self.conn = null;
        }
    }

    fn drainLogs(self: *ManagedWorker, io: std.Io, alloc: std.mem.Allocator, capture: bool) void {
        if (self.child) |*ch| {
            if (ch.child.stdout) |stdout_file| {
                drainPipeNonBlocking(io, alloc, stdout_file, if (capture) &self.stdout_log else null);
            }
            if (ch.child.stderr) |stderr_file| {
                drainPipeNonBlocking(io, alloc, stderr_file, if (capture) &self.stderr_log else null);
            }
        }
    }

    fn closePipes(self: *ManagedWorker, io: std.Io) void {
        if (self.child) |*ch| {
            if (ch.child.stdout) |f| {
                f.close(io);
                ch.child.stdout = null;
            }
            if (ch.child.stderr) |f| {
                f.close(io);
                ch.child.stderr = null;
            }
        }
    }

    fn killAbruptly(self: *ManagedWorker, io: std.Io, alloc: std.mem.Allocator, capture: bool) void {
        if (self.child) |*ch| {
            if (ch.osPid()) |pid| {
                const ws = platform.resource.samplePid(io, pid, common.clock.monotonicNs(io));
                self.resource_end = ws;
                if (ws.peak_rss_bytes orelse ws.rss_bytes) |rss| {
                    self.peak_rss_bytes = if (self.peak_rss_bytes) |prev| @max(prev, rss) else rss;
                }
            }
            self.drainLogs(io, alloc, capture);
            // Kill the child BEFORE closing IPC so closing the socket cannot
            // wake the worker's read loop and trigger graceful entity teardown.
            ch.kill(io);
            self.closeConn();
            self.drainLogs(io, alloc, capture);
            self.closePipes(io);
            self.child = null;
        } else {
            self.closeConn();
        }
        self.intentionally_killed = true;
    }

    fn waitAndReap(self: *ManagedWorker, io: std.Io, alloc: std.mem.Allocator, capture: bool, grace_ms: u64) void {
        if (self.child) |*ch| {
            const grace: u32 = @intCast(@min(grace_ms, std.math.maxInt(u32)));
            self.drainLogs(io, alloc, capture);
            const deadline_ns = std.math.add(u64, common.clock.monotonicNs(io), @as(u64, grace) * std.time.ns_per_ms) catch std.math.maxInt(u64);
            var gone = false;
            while (true) {
                self.drainLogs(io, alloc, capture);
                if (ch.tryPollGroupGone(io)) {
                    gone = true;
                    break;
                }
                if (common.clock.monotonicNs(io) >= deadline_ns) break;
                const d = std.Io.Clock.Duration{ .raw = .{ .nanoseconds = 10 * std.time.ns_per_ms }, .clock = .awake };
                d.sleep(io) catch {};
            }
            if (!gone) {
                ch.kill(io);
            }
            self.drainLogs(io, alloc, capture);
            self.closePipes(io);
            self.child = null;
        }
    }

    fn terminateAndCleanup(self: *ManagedWorker, io: std.Io, alloc: std.mem.Allocator, capture: bool, exit_grace_ms: ?u64) void {
        self.closeConn();
        if (self.child) |*ch| {
            const grace: u32 = @intCast(@min(exit_grace_ms orelse 1_000, std.math.maxInt(u32)));
            self.drainLogs(io, alloc, capture);
            ch.sendGracefulTerm();
            const deadline_ns = std.math.add(u64, common.clock.monotonicNs(io), @as(u64, grace) * std.time.ns_per_ms) catch std.math.maxInt(u64);
            var gone = false;
            while (true) {
                self.drainLogs(io, alloc, capture);
                if (ch.tryPollGroupGone(io)) {
                    gone = true;
                    break;
                }
                if (common.clock.monotonicNs(io) >= deadline_ns) break;
                const d = std.Io.Clock.Duration{ .raw = .{ .nanoseconds = 10 * std.time.ns_per_ms }, .clock = .awake };
                d.sleep(io) catch {};
            }
            if (!gone) {
                _ = ch.terminateBounded(io, 0, 1_000);
            }
            self.drainLogs(io, alloc, capture);
            self.closePipes(io);
            self.child = null;
        }
        if (self.report) |rep| {
            alloc.destroy(rep);
            self.report = null;
        }
    }

    fn deinitLogs(self: *ManagedWorker, alloc: std.mem.Allocator) void {
        self.stdout_log.deinit(alloc);
        self.stderr_log.deinit(alloc);
    }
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

    // Real worker orchestration state (M3, used when !cfg.dry_run).
    plan_rx: ?xfer.ArtifactReceiver = null,
    parsed_plan: ?node_plan.NodePlan = null,
    ipc_server: ?platform.ipc.Server = null,
    services: []ManagedService = &.{},
    workers: []ManagedWorker = &.{},
    next_ipc_cmd_id: u64 = 1,
    agent_resource_start: platform.resource.ProcessSample = .{ .timestamp_ns = 0 },
    agent_resource_end: platform.resource.ProcessSample = .{ .timestamp_ns = 0 },
    net_start: platform.net_stats.NetSnapshot = .{},
    net_end: platform.net_stats.NetSnapshot = .{},
    agent_peak_rss_bytes: ?u64 = null,
    total_dropped_events: u64 = 0,
    capture_logs: bool = false,
    exit_grace_ms: ?u64 = null,

    // Staged post-measurement artifact.
    artifact_name: ?[]u8 = null,
    artifact_bytes: ?[]u8 = null,
    artifact_sha256: [32]u8 = @splat(0),

    fn drainAllLogs(self: *ActiveRun, io: std.Io, alloc: std.mem.Allocator) void {
        for (self.services) |*s| {
            if (s.starting) continue;
            s.drainLogs(io, alloc, self.capture_logs);
        }
        for (self.workers) |*w| {
            w.drainLogs(io, alloc, self.capture_logs);
        }
    }

    fn teardownWorkers(self: *ActiveRun, io: std.Io, alloc: std.mem.Allocator) void {
        for (self.workers) |*w| {
            w.terminateAndCleanup(io, alloc, self.capture_logs, self.exit_grace_ms);
            w.deinitLogs(alloc);
        }
        if (self.workers.len > 0) {
            alloc.free(self.workers);
            self.workers = &.{};
        }
        if (self.ipc_server) |*srv| {
            srv.deinit();
            self.ipc_server = null;
        }
    }

    fn teardownServices(self: *ActiveRun, io: std.Io, alloc: std.mem.Allocator) void {
        for (self.services) |*s| {
            s.terminateAndCleanup(io, alloc, self.capture_logs, self.exit_grace_ms);
            s.deinitLogs(alloc);
        }
        if (self.services.len > 0) {
            alloc.free(self.services);
            self.services = &.{};
        }
    }

    fn deinit(self: *ActiveRun, io: std.Io, alloc: std.mem.Allocator) void {
        self.teardownWorkers(io, alloc);
        self.teardownServices(io, alloc);
        if (self.plan_rx) |*rx| rx.deinit();
        if (self.parsed_plan) |*p| p.deinit();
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

    const frame_buf = try alloc.alloc(u8, common.frame.MAX_PAYLOAD_LEN);
    defer alloc.free(frame_buf);

    const start_ns = common.clock.monotonicNs(io);
    const hard_stop_ns: ?u64 = if (cfg.max_lifetime_ms > 0)
        std.math.add(u64, start_ns, std.math.mul(u64, cfg.max_lifetime_ms, std.time.ns_per_ms) catch std.math.maxInt(u64)) catch std.math.maxInt(u64)
    else
        null;

    var active: ?ActiveRun = null;
    defer if (active) |*a| a.deinit(io, alloc);

    // Publish initial NODE_AVAILABLE status.
    try publishNodeStatus(&ep, io, node_inc, cfg, worker_sha, .NODE_AVAILABLE, @splat(0));

    var last_status_ns = common.clock.monotonicNs(io);
    var cmd: ctrl.ControlCommand = .{};
    var chunk: ctrl.ArtifactChunk = .{};

    while (true) {
        const now_ns = common.clock.monotonicNs(io);
        if (hard_stop_ns) |stop| {
            if (now_ns >= stop) break;
        }

        // Watchdog: release expired reservations automatically even after target
        // enters a terminal state (e.g. controller crash between FINALIZE and RELEASE).
        if (active) |*run| {
            run.drainAllLogs(io, alloc);
            _ = run.target.checkDeadline(now_ns);
            if (now_ns >= run.reservation_deadline_ns) {
                run.deinit(io, alloc);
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

        // Drain incoming NodePlan chunks addressed to this node (controller -> node).
        while (try ep.takeChunk(&chunk)) {
            handled_any = true;
            if (!std.mem.eql(u8, &chunk.header.node_incarnation.value, &node_inc)) continue;
            if (active) |*run| {
                handleIncomingPlanChunk(io, alloc, &ep, run, &chunk);
            }
        }

        while (try ep.takeCommand(&cmd)) {
            handled_any = true;
            // Strict addressing check: ignore commands addressed to other nodes (spec §7.2).
            if (!std.mem.eql(u8, &cmd.header.node_incarnation.value, &node_inc)) continue;

            const should_exit = try handleIncomingCommand(
                io,
                alloc,
                &ep,
                frame_buf,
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
            const poll_ms: u64 = if (active == null) 25 else 10;
            const sleep_dur = std.Io.Clock.Duration{
                .raw = .{ .nanoseconds = poll_ms * std.time.ns_per_ms },
                .clock = .awake,
            };
            sleep_dur.sleep(io) catch {};
        }
    }
}

fn handleIncomingPlanChunk(
    io: std.Io,
    alloc: std.mem.Allocator,
    ep: *mgmt.NodeEndpoint,
    run: *ActiveRun,
    chunk: *const ctrl.ArtifactChunk,
) void {
    if (!std.mem.eql(u8, &chunk.run_id.value, &run.run_id)) return;
    if (!std.mem.eql(u8, &chunk.header.controller_incarnation.value, &run.controller_incarnation)) return;

    const write_deadline = std.math.add(u64, common.clock.monotonicNs(io), 2 * std.time.ns_per_s) catch std.math.maxInt(u64);

    // Idempotent re-acknowledgement if plan was already received and decoded.
    if (run.parsed_plan != null) {
        const ack_ev = ctrl.ControlEvent{
            .run_id = chunk.run_id,
            .node_incarnation = chunk.header.node_incarnation,
            .process_id = chunk.header.process_id,
            .header = chunk.header,
            .kind = .EVT_ACK_APPLIED,
            .ref_command_id = chunk.transfer_id,
            .worker_state = run.target.lifecycle,
            .local_monotonic_ns = common.clock.monotonicNs(io),
            .artifact_bytes = chunk.total_bytes,
            .detail = codec.makeBoundedStr(128, "plan_received") catch .{},
        };
        ep.writeEvent(io, ack_ev, write_deadline) catch {};
        return;
    }

    if (run.plan_rx == null) {
        const rx = xfer.ArtifactReceiver.init(alloc, chunk, 64 * 1024 * 1024) catch |err| {
            sendPlanChunkAck(ep, io, chunk, .EVT_ACK_FAILED, run.target.lifecycle, 0, @errorName(err), write_deadline);
            return;
        };
        run.plan_rx = rx;
    }

    const rx = &(run.plan_rx.?);
    const ack_offset = rx.onChunk(chunk) catch |err| {
        sendPlanChunkAck(ep, io, chunk, .EVT_ACK_FAILED, run.target.lifecycle, 0, @errorName(err), write_deadline);
        return;
    };
    if (rx.isComplete()) {
        const verified = rx.verifyComplete() catch |err| {
            sendPlanChunkAck(ep, io, chunk, .EVT_ACK_FAILED, run.target.lifecycle, ack_offset, @errorName(err), write_deadline);
            return;
        };
        const decoded = node_plan.NodePlan.decode(alloc, verified) catch |err| {
            sendPlanChunkAck(ep, io, chunk, .EVT_ACK_FAILED, run.target.lifecycle, ack_offset, @errorName(err), write_deadline);
            return;
        };
        run.parsed_plan = decoded;
        sendPlanChunkAck(ep, io, chunk, .EVT_ACK_APPLIED, run.target.lifecycle, verified.len, "plan_received", write_deadline);
    } else {
        sendPlanChunkAck(ep, io, chunk, .EVT_ACK_RECEIVED, run.target.lifecycle, ack_offset, "plan_chunk", write_deadline);
    }
}

fn sendPlanChunkAck(
    ep: *mgmt.NodeEndpoint,
    io: std.Io,
    chunk: *const ctrl.ArtifactChunk,
    kind: ctrl.ControlEventKind,
    state: ctrl.WorkerLifecycleState,
    ack_offset: u64,
    detail: []const u8,
    deadline_ns: u64,
) void {
    const ev = ctrl.ControlEvent{
        .run_id = chunk.run_id,
        .node_incarnation = chunk.header.node_incarnation,
        .process_id = chunk.header.process_id,
        .header = chunk.header,
        .kind = kind,
        .ref_command_id = chunk.transfer_id,
        .worker_state = state,
        .local_monotonic_ns = common.clock.monotonicNs(io),
        .artifact_bytes = ack_offset,
        .detail = codec.makeBoundedStr(128, detail) catch .{},
    };
    ep.writeEvent(io, ev, deadline_ns) catch {};
}

fn handleIncomingCommand(
    io: std.Io,
    alloc: std.mem.Allocator,
    ep: *mgmt.NodeEndpoint,
    frame_buf: []u8,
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
                .capture_logs = cfg.capture_logs,
                .exit_grace_ms = cfg.exit_grace_ms,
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
            if (!cfg.dry_run) {
                const np = if (run.parsed_plan) |*p| p else {
                    try sendEvent(ep, io, cmd, .EVT_ACK_REJECTED, run.target.lifecycle, "plan_chunks_not_received", write_deadline);
                    return false;
                };
                if (!std.mem.eql(u8, &np.plan_hash, &cmd.plan_hash.value) or np.candidate_domain_id != cmd.domain_id) {
                    try sendEvent(ep, io, cmd, .EVT_ACK_REJECTED, run.target.lifecycle, "plan_hash_or_domain_mismatch", write_deadline);
                    return false;
                }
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

            const max_budget: u64 = if (run.parsed_plan) |*np|
                std.math.mul(u64, np.max_artifact_bytes_per_worker, @max(np.processes.len, 1)) catch 256 * 1024 * 1024
            else
                256 * 1024 * 1024;

            var sender = xfer.ArtifactSender.init(
                cmd.header.command_id,
                art_name,
                node_plan.ARTIFACT_KIND_NODE_REPORT,
                1,
                art_bytes,
                max_budget,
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
            run.deinit(io, alloc);
            active.* = null;
            try publishNodeStatus(ep, io, node_inc, cfg, worker_sha, .NODE_AVAILABLE, @splat(0));
            return cfg.once;
        },
        else => {
            const run = if (active.*) |*r| r else {
                try sendEvent(ep, io, cmd, .EVT_ACK_REJECTED, .STATE_IDLE, "not_reserved", write_deadline);
                return false;
            };
            const d = run.target.handleCommand(cmd, now_ns);
            if (cmd.kind == .CMD_CANCEL) {
                // Only tear down workers when the cancel was accepted (not rejected
                // as a stale run / wrong controller / bad payload hash).
                if (d.event_kind == .EVT_ACK_APPLIED) {
                    run.teardownWorkers(io, alloc);
                    run.teardownServices(io, alloc);
                }
                try sendEvent(ep, io, cmd, d.event_kind, d.worker_state, @tagName(d.reason), write_deadline);
                return false;
            }
            if (!d.should_execute) {
                try sendEvent(ep, io, cmd, d.event_kind, d.worker_state, @tagName(d.reason), write_deadline);
                return false;
            }

            // Send EVT_ACK_RECEIVED before executing local work, then finishCommand.
            try sendEvent(ep, io, cmd, .EVT_ACK_RECEIVED, d.worker_state, "accepted", write_deadline);

            var exec_ok = true;
            var fail_detail: []const u8 = "ok";
            var preempted = false;
            var released = false;

            if (cfg.dry_run) {
                if (cmd.kind == .CMD_APPLY) run.states_executed += 1;
            } else {
                executeWorkerPhase(io, alloc, ep, frame_buf, cfg, node_inc, worker_sha, run, cmd, &preempted, &released) catch |err| {
                    exec_ok = false;
                    fail_detail = @errorName(err);
                };
            }

            if (released) {
                run.deinit(io, alloc);
                active.* = null;
                try publishNodeStatus(ep, io, node_inc, cfg, worker_sha, .NODE_AVAILABLE, @splat(0));
                return cfg.once;
            }
            if (preempted) {
                // Reservation expired or CMD_CANCEL already preempted the in-flight
                // command and sent its terminal event; do not call finishCommand.
                if (common.clock.monotonicNs(io) >= run.reservation_deadline_ns) {
                    run.deinit(io, alloc);
                    active.* = null;
                    try publishNodeStatus(ep, io, node_inc, cfg, worker_sha, .NODE_AVAILABLE, @splat(0));
                    return cfg.once;
                }
                return false;
            }

            const post_deadline = std.math.add(u64, common.clock.monotonicNs(io), 5 * std.time.ns_per_s) catch std.math.maxInt(u64);
            const done = run.target.finishCommand(exec_ok, cmd.mutate, common.clock.monotonicNs(io)) catch {
                try sendEvent(ep, io, cmd, .EVT_ACK_FAILED, run.target.lifecycle, "finish_failed", post_deadline);
                return false;
            };

            if (cmd.kind == .CMD_FINALIZE and done.event_kind == .EVT_ACK_APPLIED) {
                const stage_res = if (cfg.dry_run)
                    stageDryRunArtifact(alloc, cfg, node_inc, worker_sha, run, ep.stats)
                else
                    stageLiveNodeArtifact(io, alloc, cfg, node_inc, worker_sha, run);

                if (stage_res) |_| {
                    const rep_ev = ctrl.ControlEvent{
                        .run_id = cmd.header.run_id,
                        .node_incarnation = cmd.header.node_incarnation,
                        .process_id = cmd.header.process_id,
                        .header = cmd.header,
                        .kind = .EVT_REPORT_AVAILABLE,
                        .ref_command_id = cmd.header.command_id,
                        .worker_state = done.worker_state,
                        .dropped_events = run.total_dropped_events,
                        .local_monotonic_ns = common.clock.monotonicNs(io),
                        .artifact_id = try codec.makeBoundedStr(64, run.artifact_name.?),
                        .artifact_bytes = run.artifact_bytes.?.len,
                        .artifact_sha256 = .{ .value = run.artifact_sha256 },
                        .detail = try codec.makeBoundedStr(128, "report_ready"),
                    };
                    try ep.writeEvent(io, rep_ev, post_deadline);
                } else |err| {
                    try sendEvent(ep, io, cmd, .EVT_ACK_FAILED, run.target.lifecycle, @errorName(err), post_deadline);
                    return false;
                }
            }

            const detail = if (exec_ok) @tagName(done.reason) else fail_detail;
            try sendEvent(ep, io, cmd, done.event_kind, done.worker_state, detail, post_deadline);
            return false;
        },
    }
}

fn pollMgmtWhileBusy(
    io: std.Io,
    alloc: std.mem.Allocator,
    ep: *mgmt.NodeEndpoint,
    node_inc: [16]u8,
    run: *ActiveRun,
    preempted: *bool,
    released: *bool,
) !void {
    run.drainAllLogs(io, alloc);
    const now_ns = common.clock.monotonicNs(io);
    if (now_ns >= run.reservation_deadline_ns) {
        run.teardownWorkers(io, alloc);
        run.teardownServices(io, alloc);
        preempted.* = true;
        return error.LeaseExpired;
    }

    var mg_cmd: ctrl.ControlCommand = .{};
    while (try ep.takeCommand(&mg_cmd)) {
        if (!std.mem.eql(u8, &mg_cmd.header.node_incarnation.value, &node_inc)) continue;
        const write_deadline = std.math.add(u64, common.clock.monotonicNs(io), 2 * std.time.ns_per_s) catch std.math.maxInt(u64);
        if (mg_cmd.kind == .CMD_RELEASE) {
            if (!isOwner(run, &mg_cmd)) {
                try sendEvent(ep, io, &mg_cmd, .EVT_ACK_REJECTED, run.target.lifecycle, "stale_owner", write_deadline);
                continue;
            }
            run.teardownWorkers(io, alloc);
            run.teardownServices(io, alloc);
            try sendEvent(ep, io, &mg_cmd, .EVT_ACK_APPLIED, .STATE_EXITED, "released", write_deadline);
            released.* = true;
            preempted.* = true;
            return error.Cancelled;
        }
        const d = run.target.handleCommand(&mg_cmd, common.clock.monotonicNs(io));
        if (mg_cmd.kind == .CMD_CANCEL) {
            if (d.event_kind == .EVT_ACK_APPLIED) {
                run.teardownWorkers(io, alloc);
                run.teardownServices(io, alloc);
                try sendEvent(ep, io, &mg_cmd, d.event_kind, d.worker_state, @tagName(d.reason), write_deadline);
                preempted.* = true;
                return error.Cancelled;
            }
            try sendEvent(ep, io, &mg_cmd, d.event_kind, d.worker_state, @tagName(d.reason), write_deadline);
            continue;
        }
        try sendEvent(ep, io, &mg_cmd, d.event_kind, d.worker_state, @tagName(d.reason), write_deadline);
    }
}

fn recvWorkerInterruptible(
    io: std.Io,
    alloc: std.mem.Allocator,
    ep: *mgmt.NodeEndpoint,
    node_inc: [16]u8,
    run: *ActiveRun,
    conn: *platform.ipc.Conn,
    frame_buf: []u8,
    expected_type: common.frame.MessageKind,
    comptime T: type,
    out: *T,
    deadline_ns: u64,
    preempted: *bool,
    released: *bool,
) !void {
    while (true) {
        try pollMgmtWhileBusy(io, alloc, ep, node_inc, run, preempted, released);
        const rem = common.clock.remainingMs(io, deadline_ns);
        if (rem <= 0) return error.Timeout;
        const slice_ms: i32 = @min(rem, 50);
        if (try conn.waitReadable(io, slice_ms)) {
            // Once the first byte of a local IPC frame arrives, bound the
            // remaining frame read to 2s so a stalled partial frame cannot
            // block CMD_CANCEL or lease-expiry handling for minutes.
            const frame_rem: i32 = @min(common.clock.remainingMs(io, deadline_ns), 2_000);
            try ipc_codec.recvInto(conn, io, frame_buf, expected_type, T, out, frame_rem);
            return;
        }
    }
}

fn sampleResourcesInto(io: std.Io, alloc: std.mem.Allocator, run: *ActiveRun, is_start: bool) void {
    const sample_ts = common.clock.monotonicNs(io);
    const agent_s = platform.resource.sampleSelf(io, sample_ts);
    const net_s = platform.net_stats.sample(io);
    if (is_start) {
        run.agent_resource_start = agent_s;
        run.net_start = net_s;
    }
    run.agent_resource_end = agent_s;
    run.net_end = net_s;
    if (agent_s.peak_rss_bytes orelse agent_s.rss_bytes) |rss| {
        run.agent_peak_rss_bytes = if (run.agent_peak_rss_bytes) |prev| @max(prev, rss) else rss;
    }
    run.drainAllLogs(io, alloc);
    for (run.services) |*s| {
        if (s.child) |*ch| {
            if (ch.osPid()) |pid| {
                const ss = platform.resource.samplePid(io, pid, sample_ts);
                if (is_start) {
                    s.resource_start = ss;
                }
                s.resource_end = ss;
                if (ss.peak_rss_bytes orelse ss.rss_bytes) |rss| {
                    s.peak_rss_bytes = if (s.peak_rss_bytes) |prev| @max(prev, rss) else rss;
                }
            }
        }
    }
    for (run.workers) |*w| {
        if (w.child) |*ch| {
            if (ch.osPid()) |pid| {
                const ws = platform.resource.samplePid(io, pid, sample_ts);
                if (is_start) {
                    w.resource_start = ws;
                }
                w.resource_end = ws;
                if (ws.peak_rss_bytes orelse ws.rss_bytes) |rss| {
                    w.peak_rss_bytes = if (w.peak_rss_bytes) |prev| @max(prev, rss) else rss;
                }
            }
        }
    }
}

fn executeWorkerPhase(
    io: std.Io,
    alloc: std.mem.Allocator,
    ep: *mgmt.NodeEndpoint,
    frame_buf: []u8,
    cfg: ServeConfig,
    node_inc: [16]u8,
    _: [32]u8,
    run: *ActiveRun,
    cmd: *const ctrl.ControlCommand,
    preempted: *bool,
    released: *bool,
) !void {
    const np = if (run.parsed_plan) |*p| p else return error.PlanNotInstalled;
    const timeout_ms: i32 = @intCast(@min(@max(cmd.deadline_ms, 5_000), 300_000));
    const deadline_ns = std.math.add(u64, common.clock.monotonicNs(io), @as(u64, @intCast(timeout_ms)) * std.time.ns_per_ms) catch std.math.maxInt(u64);

    switch (cmd.kind) {
        .CMD_LAUNCH => {
            const cctx = CancelCtx{
                .ep = ep,
                .node_inc = node_inc,
                .run = run,
                .preempted = preempted,
                .released = released,
            };
            try launchLocalServices(io, alloc, cfg, node_inc, run, np, deadline_ns, cctx);
            try launchLocalWorkers(io, alloc, ep, frame_buf, cfg, node_inc, run, np, deadline_ns, preempted, released);
            // Capture baseline CPU/RSS samples at run start (before state 1).
            sampleResourcesInto(io, alloc, run, true);
        },
        .CMD_PREPARE, .CMD_ARM, .CMD_APPLY, .CMD_END_STATE => {
            const st = findState(np, cmd.header.state_id, cmd.header.occurrence_epoch) orelse return error.UnknownState;
            const ipc_kind: ipc.CommandKind = switch (cmd.kind) {
                .CMD_PREPARE => .CMD_PREPARE,
                .CMD_ARM => .CMD_ARM,
                .CMD_APPLY => .CMD_APPLY,
                .CMD_END_STATE => .CMD_END_STATE,
                else => unreachable,
            };

            // On CMD_APPLY, execute any node-local managed service lifecycle
            // operations (stop_service / restart_service) before worker actions
            // so newly created/reconnecting workers see the updated service state.
            if (cmd.kind == .CMD_APPLY and st.service_actions.len > 0) {
                const cctx = CancelCtx{
                    .ep = ep,
                    .node_inc = node_inc,
                    .run = run,
                    .preempted = preempted,
                    .released = released,
                };
                try applyServiceActions(io, alloc, cfg, node_inc, run, np, st.service_actions, deadline_ns, cctx);
            }

            // Fan out IPC command to all live local workers before awaiting acks so
            // concurrent discovery across workers is not serialized.
            for (run.workers) |*w| {
                if (w.intentionally_killed) continue;
                const act = findAction(st, w.plan_proc.process_id) orelse return error.MissingWorkerAction;
                if (cmd.kind == .CMD_APPLY and act.kill_worker) {
                    // Request a pre-kill identity & event snapshot over IPC while
                    // DDS entities remain alive, then abruptly SIGKILL the worker.
                    const scmd = ipc.Command{
                        .header = .{
                            .protocol_major = common.frame.PROTOCOL_MAJOR,
                            .protocol_minor = common.frame.PROTOCOL_MINOR,
                            .controller_incarnation = .{ .value = run.controller_incarnation },
                            .run_id = .{ .value = run.run_id },
                            .node_incarnation = .{ .value = node_inc },
                            .process_id = w.plan_proc.process_id,
                            .state_id = st.state_id,
                            .occurrence_epoch = st.occurrence_epoch,
                            .command_id = run.next_ipc_cmd_id,
                        },
                        .kind = .CMD_SNAPSHOT,
                        .domain_id = np.candidate_domain_id,
                        .role = if (w.plan_proc.role == .writer) .ROLE_WRITER else .ROLE_READER,
                        .timeout_ms = 5_000,
                    };
                    run.next_ipc_cmd_id += 1;
                    try ipc_codec.send(&w.conn.?, io, frame_buf, .command, ipc.Command, &scmd, common.clock.remainingMs(io, deadline_ns));
                    const rep = try alloc.create(ipc.WorkerReport);
                    errdefer alloc.destroy(rep);
                    rep.* = .{};
                    try recvWorkerInterruptible(io, alloc, ep, node_inc, run, &w.conn.?, frame_buf, .worker_report, ipc.WorkerReport, rep, deadline_ns, preempted, released);
                    run.total_dropped_events +|= rep.dropped_events;
                    w.report = rep;
                    w.killAbruptly(io, alloc, run.capture_logs);
                    continue;
                }
                const c = ipc.Command{
                    .header = .{
                        .protocol_major = common.frame.PROTOCOL_MAJOR,
                        .protocol_minor = common.frame.PROTOCOL_MINOR,
                        .controller_incarnation = .{ .value = run.controller_incarnation },
                        .run_id = .{ .value = run.run_id },
                        .node_incarnation = .{ .value = node_inc },
                        .process_id = w.plan_proc.process_id,
                        .state_id = st.state_id,
                        .occurrence_epoch = st.occurrence_epoch,
                        .command_id = run.next_ipc_cmd_id,
                    },
                    .kind = ipc_kind,
                    .state_name = try ipc_codec.makeBoundedStr(128, st.name),
                    .domain_id = np.candidate_domain_id,
                    .role = if (w.plan_proc.role == .writer) .ROLE_WRITER else .ROLE_READER,
                    .timeout_ms = st.timeout_ms,
                    .expected_peers = act.expected_peers,
                    .expected_ready_peers = act.expected_ready_peers,
                    .mutate = if (act.kill_worker) false else act.mutate,
                    .delete_entities = act.delete_entities,
                    .wait_for_departure = act.wait_for_departure,
                    .best_effort = w.plan_proc.best_effort,
                    .transient_local = w.plan_proc.transient_local,
                    .history_depth = w.plan_proc.history_depth,
                    .participant_count = w.plan_proc.participant_count,
                    .entity_count = w.plan_proc.entity_count,
                    .topic_name = try ipc_codec.makeBoundedStr(128, w.plan_proc.topic_name),
                    .discovery_kind = @intCast(@backingInt(w.plan_proc.discovery.kind)),
                    .has_peer_discovery = w.plan_proc.discovery.peer_discovery_enabled != null,
                    .peer_discovery_enabled = w.plan_proc.discovery.peer_discovery_enabled orelse false,
                    .has_multicast = w.plan_proc.discovery.multicast_enabled != null,
                    .multicast_enabled = w.plan_proc.discovery.multicast_enabled orelse false,
                    .has_broker_enabled = w.plan_proc.discovery.broker_enabled != null,
                    .broker_enabled = w.plan_proc.discovery.broker_enabled orelse false,
                    .broker_view = @intCast(@backingInt(w.plan_proc.discovery.broker_view)),
                    .broker_startup = @intCast(@backingInt(w.plan_proc.discovery.broker_startup)),
                    .broker_address = try ipc_codec.makeBoundedStr(256, w.plan_proc.discovery.broker_address),
                    .lease_duration_ms = w.plan_proc.discovery.lease_duration_ms,
                    .announcement_period_ms = w.plan_proc.discovery.announcement_period_ms,
                    .has_initial_burst_extra_count = w.plan_proc.discovery.initial_burst_extra_count != null,
                    .initial_burst_extra_count = w.plan_proc.discovery.initial_burst_extra_count orelse 0,
                    .initial_burst_period_ms = w.plan_proc.discovery.initial_burst_period_ms,
                    .domain_tag = try ipc_codec.makeBoundedStr(128, w.plan_proc.discovery.domain_tag),
                    .use_workload_type = w.plan_proc.use_workload_type,
                    .workload_kind = @backingInt(st.workload.kind),
                    .workload_sequence_tracking = @backingInt(st.workload.sequence_tracking),
                    .workload_payload_bytes = st.workload.payload_bytes,
                    .workload_rate_hz = st.workload.rate_hz,
                    .workload_sample_count = st.workload.sample_count,
                    .workload_duration_ms = @intCast(@min(st.duration_ms, std.math.maxInt(u32))),
                    .workload_reply_topic = try ipc_codec.makeBoundedStr(128, st.workload.reply_topic),
                    .has_shmem_enabled = w.plan_proc.discovery.shmem_enabled != null,
                    .shmem_enabled = w.plan_proc.discovery.shmem_enabled orelse false,
                    .use_keyed_workload_type = w.plan_proc.use_keyed_workload_type,
                    .max_instances = w.plan_proc.max_instance_count,
                    .workload_instance_count = st.workload.instance_count,
                    .partitions = try encodePartitionsWire(if (act.mutation_kind == common.fixture.MUTATION_UPDATE_PARTITIONS) act.partitions else w.plan_proc.partitions),
                    .fragment_size = w.plan_proc.discovery.fragment_size,
                    .udp_recv_buffer_size = w.plan_proc.discovery.udp_recv_buffer_size,
                    .udp_send_buffer_size = w.plan_proc.discovery.udp_send_buffer_size,
                    .has_tcp_enabled = w.plan_proc.discovery.tcp_enabled != null,
                    .tcp_enabled = w.plan_proc.discovery.tcp_enabled orelse false,
                    .tcp_bind_address = try ipc_codec.makeBoundedStr(128, w.plan_proc.discovery.tcp_bind_address),
                    .mutation_kind = act.mutation_kind,
                };
                try ipc_codec.send(&w.conn.?, io, frame_buf, .command, ipc.Command, &c, common.clock.remainingMs(io, deadline_ns));
            }
            run.next_ipc_cmd_id += 1;

            for (run.workers) |*w| {
                if (w.intentionally_killed) continue;
                var ack: ipc.CommandAck = .{};
                try recvWorkerInterruptible(io, alloc, ep, node_inc, run, &w.conn.?, frame_buf, .command_ack, ipc.CommandAck, &ack, deadline_ns, preempted, released);
                if (ack.status != .ACK_APPLIED) return error.WorkerCommandRejected;
            }

            if (cmd.kind == .CMD_APPLY) {
                var all_ok = true;
                for (run.workers) |*w| {
                    if (w.intentionally_killed) continue;
                    var comp: ipc.StateComplete = .{};
                    try recvWorkerInterruptible(io, alloc, ep, node_inc, run, &w.conn.?, frame_buf, .state_complete, ipc.StateComplete, &comp, deadline_ns, preempted, released);
                    if (!comp.ok) all_ok = false;
                }
                // Update intermediate resource samples after APPLY.
                sampleResourcesInto(io, alloc, run, false);
                run.states_executed += 1;
                if (!all_ok) return error.StateCompletionTimeout;
            }
        },
        .CMD_FINALIZE => {
            // Capture end-of-run CPU/RSS samples AFTER the final state (including
            // any final duration/recovery window) and BEFORE tearing down workers.
            sampleResourcesInto(io, alloc, run, false);

            // Spec A14: run post-measurement Probe exchange strictly after END_STATE
            // and before FINALIZE teardown when enabled.
            if (np.enable_probe) {
                // Writers send first, then readers receive.
                for ([_]node_plan.WorkerRoleKind{ .writer, .reader }) |target_role| {
                    for (run.workers) |*w| {
                        if (w.intentionally_killed or w.plan_proc.role != target_role) continue;
                        const pcmd = ipc.Command{
                            .header = .{
                                .protocol_major = common.frame.PROTOCOL_MAJOR,
                                .protocol_minor = common.frame.PROTOCOL_MINOR,
                                .controller_incarnation = .{ .value = run.controller_incarnation },
                                .run_id = .{ .value = run.run_id },
                                .node_incarnation = .{ .value = node_inc },
                                .process_id = w.plan_proc.process_id,
                                .state_id = 0,
                                .occurrence_epoch = 0,
                                .command_id = run.next_ipc_cmd_id,
                            },
                            .kind = .CMD_PROBE,
                            .domain_id = np.candidate_domain_id,
                            .role = if (w.plan_proc.role == .writer) .ROLE_WRITER else .ROLE_READER,
                            .timeout_ms = 3_000,
                        };
                        try ipc_codec.send(&w.conn.?, io, frame_buf, .command, ipc.Command, &pcmd, common.clock.remainingMs(io, deadline_ns));
                    }
                    run.next_ipc_cmd_id += 1;
                    for (run.workers) |*w| {
                        if (w.intentionally_killed or w.plan_proc.role != target_role) continue;
                        var ack: ipc.CommandAck = .{};
                        try recvWorkerInterruptible(io, alloc, ep, node_inc, run, &w.conn.?, frame_buf, .command_ack, ipc.CommandAck, &ack, deadline_ns, preempted, released);
                        if (ack.status != .ACK_APPLIED) {
                            w.probe_failed = true;
                        }
                    }
                }
            }

            // Finalize all surviving workers and collect WorkerReports.
            for (run.workers) |*w| {
                if (w.intentionally_killed) continue;
                const fcmd = ipc.Command{
                    .header = .{
                        .protocol_major = common.frame.PROTOCOL_MAJOR,
                        .protocol_minor = common.frame.PROTOCOL_MINOR,
                        .controller_incarnation = .{ .value = run.controller_incarnation },
                        .run_id = .{ .value = run.run_id },
                        .node_incarnation = .{ .value = node_inc },
                        .process_id = w.plan_proc.process_id,
                        .state_id = 0,
                        .occurrence_epoch = 0,
                        .command_id = run.next_ipc_cmd_id,
                    },
                    .kind = .CMD_FINALIZE,
                    .domain_id = np.candidate_domain_id,
                    .role = if (w.plan_proc.role == .writer) .ROLE_WRITER else .ROLE_READER,
                    .timeout_ms = 5_000,
                };
                try ipc_codec.send(&w.conn.?, io, frame_buf, .command, ipc.Command, &fcmd, common.clock.remainingMs(io, deadline_ns));
            }
            run.next_ipc_cmd_id += 1;

            for (run.workers) |*w| {
                if (w.intentionally_killed) continue;
                const rep = try alloc.create(ipc.WorkerReport);
                errdefer alloc.destroy(rep);
                rep.* = .{};
                try recvWorkerInterruptible(io, alloc, ep, node_inc, run, &w.conn.?, frame_buf, .worker_report, ipc.WorkerReport, rep, deadline_ns, preempted, released);
                run.total_dropped_events +|= rep.dropped_events;
                w.report = rep;
                w.closeConn();
                w.waitAndReap(io, alloc, run.capture_logs, run.exit_grace_ms orelse 5_000);
            }
            // Terminate managed services (e.g. zzdds-broker) after all workers have exited,
            // preserving their sampled resource stats and captured logs for `stageLiveNodeArtifact`.
            for (run.services) |*s| {
                s.finalizeIntervalResources(io);
                s.terminateAndCleanup(io, alloc, run.capture_logs, run.exit_grace_ms);
            }
        },
        else => {},
    }
}

fn startManagedService(
    io: std.Io,
    alloc: std.mem.Allocator,
    cfg: ServeConfig,
    broker_bin: []const u8,
    node_inc: [16]u8,
    run: *ActiveRun,
    np: *const node_plan.NodePlan,
    s: *ManagedService,
    idx: usize,
    deadline_ns: u64,
    cancel_ctx: ?CancelCtx,
) !void {
    const run_id_hex = common.guid.formatHex(run.run_id);
    const node_hex = common.guid.formatHex(node_inc);
    var nonce: [4]u8 = undefined;
    io.random(&nonce);
    const nonce_hex = std.fmt.bytesToHex(nonce, .lower);
    const cfg_path = try std.fmt.allocPrint(alloc, "{s}zzest_broker_{s}_{s}_{s}_{d}.toml", .{
        if (comptime builtin.os.tag == .windows) "" else "/tmp/",
        run_id_hex[0..12],
        node_hex[0..8],
        nonce_hex,
        idx,
    });
    s.config_path = cfg_path;

    const toml_text = try formatBrokerConfigToml(alloc, s.plan_svc.listen, np.candidate_domain_id, s.plan_svc.domain_tag, s.plan_svc.max_clients);
    defer alloc.free(toml_text);

    const f = try std.Io.Dir.cwd().createFile(io, cfg_path, .{ .exclusive = true });
    defer f.close(io);
    try f.writeStreamingAll(io, toml_text);

    const argv = [_][]const u8{ broker_bin, "--config", cfg_path };
    s.child = try platform.process.ManagedChild.spawnWithOptions(io, &argv, .{
        .stdout = if (cfg.capture_logs) .pipe else .ignore,
        .stderr = .pipe,
    });
    s.stopped = false;
    s.starting = true;
    defer if (run.services.len > idx) {
        run.services[idx].starting = false;
    };

    // Wait for `zzdds-broker` startup log line ("zzdds-broker listening on ")
    // bounded by min(broker_ready_timeout_ms, remaining deadline).
    const ready_timeout_ns = std.math.mul(u64, cfg.broker_ready_timeout_ms, std.time.ns_per_ms) catch std.math.maxInt(u64);
    const ready_deadline = @min(
        deadline_ns,
        std.math.add(u64, common.clock.monotonicNs(io), ready_timeout_ns) catch std.math.maxInt(u64),
    );
    try waitBrokerReady(
        io,
        alloc,
        &s.child.?,
        s.plan_svc.listen,
        ready_deadline,
        if (cfg.capture_logs) &s.stderr_log else null,
        if (cfg.capture_logs) &s.stdout_log else null,
        cancel_ctx,
    );
}

fn applyServiceActions(
    io: std.Io,
    alloc: std.mem.Allocator,
    cfg: ServeConfig,
    node_inc: [16]u8,
    run: *ActiveRun,
    np: *const node_plan.NodePlan,
    actions: []const node_plan.NodeServiceAction,
    deadline_ns: u64,
    cancel_ctx: ?CancelCtx,
) !void {
    for (actions) |sa| {
        var matched_idx: ?usize = null;
        for (run.services, 0..) |*s, idx| {
            if (std.mem.eql(u8, s.plan_svc.name, sa.service_name)) {
                matched_idx = idx;
                break;
            }
        }
        const idx = matched_idx orelse return error.UnknownService;
        const s = &run.services[idx];
        switch (sa.action) {
            .stop_service => {
                s.finalizeIntervalResources(io);
                try s.terminateAndCleanupBounded(io, alloc, run.capture_logs, run.exit_grace_ms, deadline_ns, cancel_ctx);
                s.stopped = true;
            },
            .restart_service => {
                const broker_bin = cfg.broker_bin orelse return error.BrokerBinaryNotConfigured;
                s.finalizeIntervalResources(io);
                try s.terminateAndCleanupBounded(io, alloc, run.capture_logs, run.exit_grace_ms, deadline_ns, cancel_ctx);
                try startManagedService(io, alloc, cfg, broker_bin, node_inc, run, np, s, idx, deadline_ns, cancel_ctx);
                s.sampleBaseline(io);
            },
        }
    }
}

fn launchLocalServices(
    io: std.Io,
    alloc: std.mem.Allocator,
    cfg: ServeConfig,
    node_inc: [16]u8,
    run: *ActiveRun,
    np: *const node_plan.NodePlan,
    deadline_ns: u64,
    cancel_ctx: ?CancelCtx,
) !void {
    if (np.services.len == 0 or run.services.len > 0) return;
    const broker_bin = cfg.broker_bin orelse return error.BrokerBinaryNotConfigured;

    run.services = try alloc.alloc(ManagedService, np.services.len);
    for (run.services, np.services) |*s, svc| {
        s.* = .{ .plan_svc = svc };
    }
    errdefer run.teardownServices(io, alloc);

    for (run.services, 0..) |*s, idx| {
        try startManagedService(io, alloc, cfg, broker_bin, node_inc, run, np, s, idx, deadline_ns, cancel_ctx);
    }
}

/// Formats a `zzdds-broker` TOML config file with properly escaped basic strings.
pub fn formatBrokerConfigToml(
    alloc: std.mem.Allocator,
    listen: []const u8,
    domain_id: u32,
    domain_tag: []const u8,
    max_clients: u32,
) ![]u8 {
    var out: std.Io.Writer.Allocating = .init(alloc);
    errdefer out.deinit();
    const w = &out.writer;
    try w.writeAll("listen = ");
    try writeTomlEscapedString(w, listen);
    try w.print("\ndomain_id = {d}\ndomain_tag = ", .{domain_id});
    try writeTomlEscapedString(w, domain_tag);
    try w.print("\nmax_clients = {d}\n", .{max_clients});
    return out.toOwnedSlice();
}

fn writeTomlEscapedString(w: anytype, s: []const u8) !void {
    try w.writeByte('"');
    for (s) |ch| {
        switch (ch) {
            '\\' => try w.writeAll("\\\\"),
            '"' => try w.writeAll("\\\""),
            '\n' => try w.writeAll("\\n"),
            '\r' => try w.writeAll("\\r"),
            '\t' => try w.writeAll("\\t"),
            0x00...0x08, 0x0b, 0x0c, 0x0e...0x1f, 0x7f => try w.print("\\u{x:0>4}", .{@as(u16, ch)}),
            else => try w.writeByte(ch),
        }
    }
    try w.writeByte('"');
}

fn waitBrokerReady(
    io: std.Io,
    alloc: std.mem.Allocator,
    ch: *platform.process.ManagedChild,
    listen: []const u8,
    deadline_ns: u64,
    stderr_capture: ?*LogBuffer,
    stdout_capture: ?*LogBuffer,
    cancel_ctx: ?CancelCtx,
) !void {
    const marker = "zzdds-broker listening on ";
    var log_buf: [2048]u8 = undefined;
    var log_len: usize = 0;

    while (true) {
        if (cancel_ctx) |cctx| {
            try pollMgmtWhileBusy(io, alloc, cctx.ep, cctx.node_inc, cctx.run, cctx.preempted, cctx.released);
        }
        if (ch.child.stdout) |stdout_file| {
            drainPipeNonBlocking(io, alloc, stdout_file, stdout_capture);
        }
        if (ch.child.stderr) |stderr_file| {
            var tmp: [256]u8 = undefined;
            const got = readStderrNonBlocking(io, stderr_file, &tmp, 10);
            if (got > 0) {
                if (stderr_capture) |lb| lb.append(alloc, tmp[0..got]);
                const take = @min(got, log_buf.len - log_len);
                @memcpy(log_buf[log_len .. log_len + take], tmp[0..take]);
                log_len += take;
                if (std.mem.indexOf(u8, log_buf[0..log_len], marker) != null) {
                    if (std.mem.startsWith(u8, listen, "tcp://")) {
                        try probeTcpListen(io, alloc, listen["tcp://".len..], deadline_ns, cancel_ctx);
                    }
                    return;
                }
            }
        }
        if (common.clock.monotonicNs(io) >= deadline_ns) return error.BrokerReadyTimeout;
        const sleep_dur = std.Io.Clock.Duration{
            .raw = .{ .nanoseconds = 10 * std.time.ns_per_ms },
            .clock = .awake,
        };
        sleep_dur.sleep(io) catch {};
    }
}

fn readStderrNonBlocking(io: std.Io, file: std.Io.File, buf: []u8, timeout_ms: i32) usize {
    if (comptime builtin.os.tag == .windows) {
        const win_peek = struct {
            extern "kernel32" fn PeekNamedPipe(
                hNamedPipe: std.os.windows.HANDLE,
                lpBuffer: ?*anyopaque,
                nBufferSize: std.os.windows.DWORD,
                lpBytesRead: ?*std.os.windows.DWORD,
                lpTotalBytesAvail: ?*std.os.windows.DWORD,
                lpBytesLeftThisMessage: ?*std.os.windows.DWORD,
            ) callconv(.winapi) std.os.windows.BOOL;
        };
        var avail: std.os.windows.DWORD = 0;
        if (win_peek.PeekNamedPipe(file.handle, null, 0, null, &avail, null) == .FALSE or avail == 0) {
            return 0;
        }
        const to_read = @min(@as(usize, avail), buf.len);
        return file.readStreaming(io, &.{buf[0..to_read]}) catch 0;
    } else {
        var fds = [_]std.posix.pollfd{.{
            .fd = file.handle,
            .events = std.posix.POLL.IN,
            .revents = 0,
        }};
        const rc = std.posix.poll(&fds, timeout_ms) catch return 0;
        if (rc <= 0 or (fds[0].revents & std.posix.POLL.IN) == 0) return 0;
        return file.readStreaming(io, &.{buf}) catch 0;
    }
}

fn probeTcpListen(io: std.Io, alloc: std.mem.Allocator, host_port: []const u8, deadline_ns: u64, cancel_ctx: ?CancelCtx) !void {
    const colon = std.mem.lastIndexOfScalar(u8, host_port, ':') orelse return error.InvalidBrokerAddress;
    const raw_host = host_port[0..colon];
    const host = if (raw_host.len >= 2 and raw_host[0] == '[' and raw_host[raw_host.len - 1] == ']')
        raw_host[1 .. raw_host.len - 1]
    else
        raw_host;
    const port = std.fmt.parseInt(u16, host_port[colon + 1 ..], 10) catch return error.InvalidBrokerAddress;
    const addr = std.Io.net.IpAddress.parse(host, port) catch return error.InvalidBrokerAddress;

    while (true) {
        if (cancel_ctx) |cctx| {
            try pollMgmtWhileBusy(io, alloc, cctx.ep, cctx.node_inc, cctx.run, cctx.preempted, cctx.released);
        }
        if (addr.connect(io, .{ .mode = .stream })) |stream| {
            stream.close(io);
            return;
        } else |_| {}
        if (common.clock.monotonicNs(io) >= deadline_ns) return error.BrokerReadyTimeout;
        const sleep_dur = std.Io.Clock.Duration{
            .raw = .{ .nanoseconds = 10 * std.time.ns_per_ms },
            .clock = .awake,
        };
        sleep_dur.sleep(io) catch {};
    }
}

fn launchLocalWorkers(
    io: std.Io,
    alloc: std.mem.Allocator,
    ep: *mgmt.NodeEndpoint,
    frame_buf: []u8,
    cfg: ServeConfig,
    node_inc: [16]u8,
    run: *ActiveRun,
    np: *const node_plan.NodePlan,
    deadline_ns: u64,
    preempted: *bool,
    released: *bool,
) !void {
    if (np.processes.len == 0 or run.workers.len > 0) return;

    var run_token: common.guid.Guid = undefined;
    io.random(&run_token);
    const run_id_hex = common.guid.formatHex(run.run_id);
    const node_hex = common.guid.formatHex(node_inc);
    const token_hex = common.guid.formatHex(run_token);
    const plan_hash_hex = std.fmt.bytesToHex(np.plan_hash, .lower);

    var ep_tag: [16]u8 = undefined;
    @memcpy(ep_tag[0..12], run_id_hex[0..12]);
    @memcpy(ep_tag[12..16], node_hex[0..4]);
    var ep_buf: [108]u8 = undefined;
    const endpoint = try platform.ipc.formatEndpoint(&ep_buf, &ep_tag);

    run.ipc_server = try platform.ipc.Server.listen(endpoint);
    errdefer {
        if (run.ipc_server) |*s| s.deinit();
        run.ipc_server = null;
    }

    run.workers = try alloc.alloc(ManagedWorker, np.processes.len);
    for (run.workers, np.processes) |*w, pp| {
        w.* = .{ .plan_proc = pp };
    }
    errdefer run.teardownWorkers(io, alloc);

    const domain_str = try std.fmt.allocPrint(alloc, "{d}", .{np.candidate_domain_id});
    defer alloc.free(domain_str);
    const ev_buf_str = try std.fmt.allocPrint(alloc, "{d}", .{np.event_buffer_bytes_per_worker});
    defer alloc.free(ev_buf_str);
    const hard_to_str = try std.fmt.allocPrint(alloc, "{d}", .{np.run_timeout_ms});
    defer alloc.free(hard_to_str);

    for (run.workers) |*w| {
        const pid_str = try std.fmt.allocPrint(alloc, "{d}", .{w.plan_proc.process_id});
        defer alloc.free(pid_str);
        const eid_str = try std.fmt.allocPrint(alloc, "{d}", .{w.plan_proc.entity_id_base});
        defer alloc.free(eid_str);
        const role_str = if (w.plan_proc.role == .writer) "writer" else "reader";

        const argv = [_][]const u8{
            cfg.worker_bin,
            "--ipc",
            endpoint,
            "--token",
            &token_hex,
            "--run-id",
            &run_id_hex,
            "--plan-hash",
            &plan_hash_hex,
            "--process-id",
            pid_str,
            "--role",
            role_str,
            "--domain",
            domain_str,
            "--event-buffer-bytes",
            ev_buf_str,
            "--hard-timeout-ms",
            hard_to_str,
            "--entity-id-base",
            eid_str,
        };
        w.child = try platform.process.ManagedChild.spawnWithOptions(io, &argv, .{
            .stdout = if (cfg.capture_logs) .pipe else .ignore,
            .stderr = if (cfg.capture_logs) .pipe else .ignore,
        });
    }

    // Accept all worker connections and bind by declared process_id (spec §7.3).
    var connected: usize = 0;
    while (connected < run.workers.len) : (connected += 1) {
        var conn: platform.ipc.Conn = undefined;
        while (true) {
            try pollMgmtWhileBusy(io, alloc, ep, node_inc, run, preempted, released);
            const rem = common.clock.remainingMs(io, deadline_ns);
            if (rem <= 0) return error.WorkerLaunchTimeout;
            conn = run.ipc_server.?.accept(io, @min(rem, 50)) catch |err| switch (err) {
                error.Timeout => continue,
                else => return err,
            };
            break;
        }
        errdefer conn.close();

        var hello: ipc.Hello = .{};
        try recvWorkerInterruptible(io, alloc, ep, node_inc, run, &conn, frame_buf, .hello, ipc.Hello, &hello, deadline_ns, preempted, released);
        if (hello.header.protocol_major != common.frame.PROTOCOL_MAJOR or
            hello.header.protocol_minor != common.frame.PROTOCOL_MINOR) return error.ProtocolVersionMismatch;
        if (!common.guid.eql(hello.header.run_id.value, run.run_id)) return error.RunIdMismatch;
        if (!common.guid.eql(hello.run_token.value, run_token)) return error.TokenMismatch;
        if (!std.mem.eql(u8, &hello.plan_hash.value, &np.plan_hash)) return error.PlanHashMismatch;

        var matched: ?*ManagedWorker = null;
        for (run.workers) |*w| {
            if (w.plan_proc.process_id == hello.header.process_id) {
                if (w.conn != null) return error.DuplicateProcessId;
                matched = w;
                break;
            }
        }
        const slot = matched orelse return error.UnknownProcessId;
        slot.conn = conn;
        slot.hello = hello;
    }
}

fn findState(np: *const node_plan.NodePlan, state_id: u32, epoch: u64) ?*const node_plan.NodeStatePlan {
    for (np.states) |*st| {
        if (st.state_id == state_id and st.occurrence_epoch == epoch) return st;
    }
    return null;
}

fn findAction(st: *const node_plan.NodeStatePlan, process_id: u32) ?node_plan.NodeProcessAction {
    for (st.actions) |act| {
        if (act.process_id == process_id) return act;
    }
    return null;
}

fn isOwner(run: *const ActiveRun, cmd: *const ctrl.ControlCommand) bool {
    return std.mem.eql(u8, &run.controller_incarnation, &cmd.header.controller_incarnation.value) and
        std.mem.eql(u8, &run.run_id, &cmd.header.run_id.value);
}

fn stageLiveNodeArtifact(
    io: std.Io,
    alloc: std.mem.Allocator,
    cfg: ServeConfig,
    node_inc: [16]u8,
    worker_sha: [32]u8,
    run: *ActiveRun,
) !void {
    const np = if (run.parsed_plan) |*p| p else return error.PlanNotInstalled;
    const node_hex = common.guid.formatHex(node_inc);
    const name = try std.fmt.allocPrint(alloc, "node_{s}_artifact.zzna", .{node_hex[0..16]});
    errdefer alloc.free(name);

    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();

    var os_buf: [64]u8 = undefined;
    const os_arch = std.fmt.bufPrint(&os_buf, "{s}-{s}", .{ @tagName(builtin.os.tag), @tagName(builtin.cpu.arch) }) catch "unknown";

    // Final self resource sample for node-agent overhead (spec §9) if not yet captured.
    if (run.agent_resource_end.timestamp_ns == 0) {
        run.agent_resource_end = platform.resource.sampleSelf(io, common.clock.monotonicNs(io));
    }

    const agent_cpu_delta: ?u64 = if (run.agent_resource_start.cpu_time_ns != null and run.agent_resource_end.cpu_time_ns != null)
        run.agent_resource_end.cpu_time_ns.? -| run.agent_resource_start.cpu_time_ns.?
    else
        run.agent_resource_end.cpu_time_ns;
    const agent_wall_delta: ?u64 = if (run.agent_resource_start.timestamp_ns > 0 and run.agent_resource_end.timestamp_ns >= run.agent_resource_start.timestamp_ns)
        run.agent_resource_end.timestamp_ns - run.agent_resource_start.timestamp_ns
    else
        null;

    var report_workers: usize = 0;
    for (run.workers) |*w| {
        if (w.report != null) report_workers += 1;
    }
    const w_arts = try a.alloc(node_plan.WorkerArtifact, report_workers);
    var out_wi: usize = 0;
    for (run.workers) |*w| {
        const rep = w.report orelse {
            if (w.intentionally_killed) continue;
            return error.MissingWorkerReport;
        };
        const ents = try a.alloc(node_plan.EntityRecord, rep.entities.len);
        for (rep.entities.slice(), 0..) |e, ei| {
            ents[ei] = .{
                .entity_id = e.entity_id,
                .generation = e.generation,
                .role = if (e.role == .ROLE_WRITER) .writer else .reader,
                .participant_guid = e.participant_guid.value,
                .endpoint_guid = e.endpoint_guid.value,
                .topic_name = e.topic_name.slice(),
            };
        }
        const evs = try a.alloc(node_plan.EventEntry, rep.events.len);
        for (rep.events.slice(), 0..) |ev, evi| {
            evs[evi] = .{
                .event_id = ev.event_id,
                .state_id = ev.state_id,
                .occurrence_epoch = ev.occurrence_epoch,
                .entity_id = ev.entity_id,
                .generation = ev.generation,
                .kind = ev.kind,
                .local_monotonic_ns = ev.local_monotonic_ns,
                .peer_guid = ev.peer_guid.value,
                .peer_guid_known = ev.peer_guid_known,
            };
        }
        const wls = try a.alloc(node_plan.WorkloadArtifact, rep.workloads.len);
        for (rep.workloads.slice(), 0..) |wl, wli| {
            const bins = try a.alloc(common.stats.Histogram.SparseBin, wl.rtt_bins.len);
            for (wl.rtt_bins.slice(), 0..) |b, bi| {
                bins[bi] = .{ .bin = b.bin, .count = b.count };
            }
            wls[wli] = .{
                .state_id = wl.state_id,
                .occurrence_epoch = wl.occurrence_epoch,
                .workload_kind = node_plan.WorkloadKind.fromByte(wl.workload_kind) catch .none,
                .payload_bytes = wl.payload_bytes,
                .duration_ns = wl.duration_ns,
                .samples_sent = wl.samples_sent,
                .samples_received = wl.samples_received,
                .bytes_sent = wl.bytes_sent,
                .bytes_received = wl.bytes_received,
                .samples_lost = wl.samples_lost,
                .samples_out_of_order = wl.samples_out_of_order,
                .samples_duplicate = wl.samples_duplicate,
                .payload_corrupt = wl.payload_corrupt,
                .catchup_first_ns = if (wl.has_catchup_first) wl.catchup_first_ns else null,
                .catchup_complete_ns = if (wl.has_catchup_complete) wl.catchup_complete_ns else null,
                .rtt_valid_count = wl.rtt_valid_count,
                .rtt_invalid_count = wl.rtt_invalid_count,
                .rtt_overflow_count = wl.rtt_overflow_count,
                .rtt_min_ns = wl.rtt_min_ns,
                .rtt_max_ns = wl.rtt_max_ns,
                .rtt_mean_ns = wl.rtt_mean_ns,
                .rtt_m2 = wl.rtt_m2,
                .rtt_bins_truncated = wl.rtt_bins_truncated,
                .seq_tracking_overflow = wl.seq_tracking_overflow,
                .rtt_bins = bins,
            };
        }
        const w_cpu_delta: ?u64 = if (w.resource_start.cpu_time_ns != null and w.resource_end.cpu_time_ns != null)
            w.resource_end.cpu_time_ns.? -| w.resource_start.cpu_time_ns.?
        else
            w.resource_end.cpu_time_ns;
        const w_wall_delta: ?u64 = if (w.resource_start.timestamp_ns > 0 and w.resource_end.timestamp_ns >= w.resource_start.timestamp_ns)
            w.resource_end.timestamp_ns - w.resource_start.timestamp_ns
        else
            null;
        w_arts[out_wi] = .{
            .process_id = w.plan_proc.process_id,
            .role_index = w.plan_proc.role_index,
            .candidate_version = rep.candidate_version.slice(),
            .worker_build_mode = if (rep.worker_build_mode.len > 0) rep.worker_build_mode.slice() else "unknown",
            .clock_source = rep.clock_source.slice(),
            .clock_resolution_ns = rep.clock_resolution_ns,
            .wall_start_unix_ns = rep.wall_start_unix_ns,
            .dropped_events = rep.dropped_events,
            .underflow_anomalies = rep.underflow_anomalies,
            .probe_sent = rep.probe_sent,
            .probe_received = rep.probe_received,
            .probe_failed = w.probe_failed,
            .worker_cpu_ns = w_cpu_delta,
            .worker_wall_ns = w_wall_delta,
            .worker_rss_bytes = w.resource_end.rss_bytes,
            .worker_peak_rss_bytes = w.peak_rss_bytes orelse w.resource_end.peak_rss_bytes,
            .entities = ents,
            .events = evs,
            .workloads = wls,
        };
        out_wi += 1;
    }

    var svc_cpu_sum: u64 = 0;
    var svc_cpu_any = false;
    var svc_wall_max: u64 = 0;
    var svc_wall_any = false;
    var svc_peak_sum: u64 = 0;
    var svc_peak_any = false;
    for (run.services) |*s| {
        var s_cpu_total: u64 = s.accumulated_cpu_ns;
        var s_cpu_any = s.has_accumulated_cpu;
        const active_cpu: ?u64 = if (s.resource_start.cpu_time_ns != null and s.resource_end.cpu_time_ns != null)
            s.resource_end.cpu_time_ns.? -| s.resource_start.cpu_time_ns.?
        else
            s.resource_end.cpu_time_ns;
        if (active_cpu) |c| {
            s_cpu_total +|= c;
            s_cpu_any = true;
        }
        if (s_cpu_any) {
            svc_cpu_sum +|= s_cpu_total;
            svc_cpu_any = true;
        }
        var s_wall_total: u64 = s.accumulated_wall_ns;
        var s_wall_any = s.has_accumulated_wall;
        if (s.resource_start.timestamp_ns > 0 and s.resource_end.timestamp_ns >= s.resource_start.timestamp_ns) {
            s_wall_total +|= (s.resource_end.timestamp_ns - s.resource_start.timestamp_ns);
            s_wall_any = true;
        }
        if (s_wall_any) {
            svc_wall_max = @max(svc_wall_max, s_wall_total);
            svc_wall_any = true;
        }
        if (s.peak_rss_bytes orelse s.resource_end.peak_rss_bytes) |rss| {
            svc_peak_sum +|= rss;
            svc_peak_any = true;
        }
    }

    var proc_logs: std.ArrayList(node_plan.ProcessLog) = .empty;
    if (cfg.capture_logs) {
        for (run.workers) |*w| {
            if (w.stdout_log.slice().len > 0) {
                const lname = try std.fmt.allocPrint(a, "worker_{d}_stdout", .{w.plan_proc.process_id});
                try proc_logs.append(a, .{
                    .name = lname,
                    .truncated = w.stdout_log.truncated,
                    .data = w.stdout_log.slice(),
                });
            }
            if (w.stderr_log.slice().len > 0) {
                const lname = try std.fmt.allocPrint(a, "worker_{d}_stderr", .{w.plan_proc.process_id});
                try proc_logs.append(a, .{
                    .name = lname,
                    .truncated = w.stderr_log.truncated,
                    .data = w.stderr_log.slice(),
                });
            }
        }
        for (run.services, 0..) |*s, si| {
            const safe_svc = sanitizeLogComponent(a, s.plan_svc.name) catch null;
            if (s.stdout_log.slice().len > 0) {
                const lname = if (safe_svc) |sn|
                    try std.fmt.allocPrint(a, "svc_{d}_{s}_stdout", .{ si, sn })
                else
                    try std.fmt.allocPrint(a, "svc_{d}_stdout", .{si});
                try proc_logs.append(a, .{
                    .name = lname,
                    .truncated = s.stdout_log.truncated,
                    .data = s.stdout_log.slice(),
                });
            }
            if (s.stderr_log.slice().len > 0) {
                const lname = if (safe_svc) |sn|
                    try std.fmt.allocPrint(a, "svc_{d}_{s}_stderr", .{ si, sn })
                else
                    try std.fmt.allocPrint(a, "svc_{d}_stderr", .{si});
                try proc_logs.append(a, .{
                    .name = lname,
                    .truncated = s.stderr_log.truncated,
                    .data = s.stderr_log.slice(),
                });
            }
        }
    }

    const net_delta = platform.net_stats.delta(run.net_start, run.net_end);
    const na = node_plan.NodeArtifact{
        .arena = std.heap.ArenaAllocator.init(alloc),
        .node_label = cfg.node_label,
        .node_incarnation = node_inc,
        .os_arch = os_arch,
        .worker_version = cfg.worker_version,
        .worker_binary_sha256 = worker_sha,
        .run_id = run.run_id,
        .plan_hash = run.plan_hash,
        .candidate_domain_id = run.candidate_domain_id,
        .states_executed = run.states_executed,
        .node_agent_cpu_ns = agent_cpu_delta,
        .node_agent_wall_ns = agent_wall_delta,
        .node_agent_rss_bytes = run.agent_resource_end.rss_bytes,
        .node_agent_peak_rss_bytes = run.agent_peak_rss_bytes orelse run.agent_resource_end.peak_rss_bytes,
        .peak_rss_semantics = run.agent_resource_end.peak_rss_semantics,
        .service_count = @intCast(np.services.len),
        .services_cpu_ns = if (svc_cpu_any) svc_cpu_sum else null,
        .services_wall_ns = if (svc_wall_any) svc_wall_max else null,
        .services_peak_rss_bytes = if (svc_peak_any) svc_peak_sum else null,
        .net_udp_in_datagrams = net_delta.udp_in_datagrams,
        .net_udp_out_datagrams = net_delta.udp_out_datagrams,
        .net_udp_rcvbuf_errors = net_delta.udp_rcvbuf_errors,
        .net_rx_bytes = net_delta.net_rx_bytes,
        .net_tx_bytes = net_delta.net_tx_bytes,
        .workers = w_arts,
        .logs = proc_logs.items,
    };

    const bytes = try na.encode(alloc);
    errdefer alloc.free(bytes);

    // Enforce per-worker artifact budget (spec §7.4, A12).
    const max_bytes = std.math.mul(u64, np.max_artifact_bytes_per_worker, @max(np.processes.len, 1)) catch std.math.maxInt(u64);
    if (bytes.len > max_bytes) return error.ArtifactBudgetExceeded;

    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(bytes, &digest, .{});

    if (run.artifact_name) |old| alloc.free(old);
    if (run.artifact_bytes) |old| alloc.free(old);
    run.artifact_name = name;
    run.artifact_bytes = bytes;
    run.artifact_sha256 = digest;
}

fn stageDryRunArtifact(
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

    var caps: u64 = if (cfg.dry_run) CAP_MGMT_DRY_RUN else CAP_WORKER_EXEC;
    if (!cfg.dry_run and cfg.broker_bin != null) {
        caps |= CAP_BROKER_EXEC;
    }
    const st = ctrl.NodeStatus{
        .node_incarnation = .{ .value = node_inc },
        .protocol_major = common.frame.PROTOCOL_MAJOR,
        .protocol_minor = common.frame.PROTOCOL_MINOR,
        .availability = avail,
        .node_label = try codec.makeBoundedStr(64, cfg.node_label),
        .os_arch = try codec.makeBoundedStr(64, os_arch),
        .worker_version = try codec.makeBoundedStr(128, cfg.worker_version),
        .worker_binary_sha256 = .{ .value = worker_sha },
        .capabilities_mask = caps,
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

fn encodePartitionsWire(parts: []const []const u8) !@TypeOf(@as(ipc.Command, .{}).partitions) {
    if (parts.len == 0) return .{};
    var buf: [256]u8 = undefined;
    var pos: usize = 0;
    for (parts, 0..) |p, i| {
        if (i > 0) {
            if (pos >= buf.len) return error.PartitionsTooLong;
            buf[pos] = '\n';
            pos += 1;
        }
        if (pos + p.len > buf.len) return error.PartitionsTooLong;
        @memcpy(buf[pos .. pos + p.len], p);
        pos += p.len;
    }
    return ipc_codec.makeBoundedStr(256, buf[0..pos]);
}

fn sanitizeLogComponent(alloc: std.mem.Allocator, raw: []const u8) ![]u8 {
    if (raw.len == 0) return error.EmptyName;
    const cap = @min(raw.len, 24);
    const out = try alloc.alloc(u8, cap);
    for (raw[0..cap], 0..) |ch, i| {
        const ok = (ch >= 'a' and ch <= 'z') or (ch >= 'A' and ch <= 'Z') or (ch >= '0' and ch <= '9') or ch == '_' or ch == '-';
        out[i] = if (ok) ch else '_';
    }
    return out;
}

test "node_daemon: formatBrokerConfigToml escapes control chars and quotes" {
    const alloc = std.testing.allocator;
    const out = try formatBrokerConfigToml(alloc, "tcp://127.0.0.1:7500", 12, "a\"b\\c\nd\re\tf\x01g", 64);
    defer alloc.free(out);
    try std.testing.expect(std.mem.indexOf(u8, out, "listen = \"tcp://127.0.0.1:7500\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, out, "domain_id = 12") != null);
    try std.testing.expect(std.mem.indexOf(u8, out, "domain_tag = \"a\\\"b\\\\c\\nd\\re\\tf\\u0001g\"") != null);
    try std.testing.expect(std.mem.indexOf(u8, out, "max_clients = 64") != null);
}

test "node_daemon: probeTcpListen validation and timeout" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    const past = common.clock.monotonicNs(io);
    try std.testing.expectError(error.InvalidBrokerAddress, probeTcpListen(io, alloc, "127.0.0.1", past, null));
    try std.testing.expectError(error.InvalidBrokerAddress, probeTcpListen(io, alloc, "127.0.0.1:notaport", past, null));
    try std.testing.expectError(error.InvalidBrokerAddress, probeTcpListen(io, alloc, "not-an-ip:7500", past, null));
    // Valid IPv6 bracketed address with already-expired deadline hits BrokerReadyTimeout.
    try std.testing.expectError(error.BrokerReadyTimeout, probeTcpListen(io, alloc, "[::1]:1", past, null));
}

test "node_daemon: managed broker lifecycle, TCP/UDP readiness, stderr draining, and artifact staging" {
    if (comptime builtin.os.tag == .windows) return;

    const alloc = std.testing.allocator;
    const io = std.testing.io;

    // Pick a free ephemeral TCP port on 127.0.0.1 for the mock broker.
    const bind_addr = try std.Io.net.IpAddress.parse("127.0.0.1", 0);
    var probe_srv = try bind_addr.listen(io, .{ .reuse_address = true });
    const tcp_port = probe_srv.socket.address.getPort();
    probe_srv.deinit(io);

    const tcp_listen = try std.fmt.allocPrint(alloc, "tcp://127.0.0.1:{d}", .{tcp_port});
    defer alloc.free(tcp_listen);
    const udp_listen = try std.fmt.allocPrint(alloc, "udp://127.0.0.1:{d}", .{tcp_port});
    defer alloc.free(udp_listen);

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const mock_script =
        \\#!/usr/bin/env python3
        \\import re, signal, socket, sys, time
        \\cfg_path = sys.argv[sys.argv.index("--config") + 1]
        \\with open(cfg_path, "r", encoding="utf-8") as f:
        \\    txt = f.read()
        \\m = re.search(r'listen\s*=\s*"([^"]+)"', txt)
        \\listen = m.group(1) if m else ""
        \\srv = None
        \\if listen.startswith("tcp://"):
        \\    host, port = listen[len("tcp://"):].rsplit(":", 1)
        \\    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        \\    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        \\    srv.bind((host, int(port)))
        \\    srv.listen(4)
        \\    srv.settimeout(0.05)
        \\sys.stderr.write(f"zzdds-broker listening on {listen}\n")
        \\sys.stderr.write("extra-broker-log-line-for-drain\n")
        \\sys.stderr.flush()
        \\running = True
        \\def stop(*_):
        \\    global running
        \\    running = False
        \\signal.signal(signal.SIGTERM, stop)
        \\signal.signal(signal.SIGINT, stop)
        \\while running:
        \\    if srv is not None:
        \\        try:
        \\            conn, _ = srv.accept()
        \\            conn.close()
        \\        except socket.timeout:
        \\            pass
        \\    else:
        \\        time.sleep(0.02)
        \\if srv is not None:
        \\    srv.close()
        \\
    ;
    try tmp.dir.writeFile(io, .{ .sub_path = "mock-broker.py", .data = mock_script });
    const mock_path = try std.fs.path.join(alloc, &.{ ".zig-cache", "tmp", &tmp.sub_path, "mock-broker.py" });
    defer alloc.free(mock_path);
    const mock_file = try std.Io.Dir.cwd().openFile(io, mock_path, .{});
    defer mock_file.close(io);
    try mock_file.setPermissions(io, .executable_file);

    const silent_script =
        \\#!/usr/bin/env python3
        \\import time
        \\time.sleep(2.0)
        \\
    ;
    try tmp.dir.writeFile(io, .{ .sub_path = "silent-broker.py", .data = silent_script });
    const silent_path = try std.fs.path.join(alloc, &.{ ".zig-cache", "tmp", &tmp.sub_path, "silent-broker.py" });
    defer alloc.free(silent_path);
    const silent_file = try std.Io.Dir.cwd().openFile(io, silent_path, .{});
    defer silent_file.close(io);
    try silent_file.setPermissions(io, .executable_file);

    // Build an in-memory NodePlan with 0 workers and 2 managed broker services (TCP + UDP).
    var svcs = [_]node_plan.NodeServicePlan{
        .{
            .name = "broker-tcp",
            .kind = .zzdds_broker,
            .listen = tcp_listen,
            .domain_tag = "unit-tag",
            .max_clients = 16,
        },
        .{
            .name = "broker-udp",
            .kind = .zzdds_broker,
            .listen = udp_listen,
            .domain_tag = "unit-tag",
            .max_clients = 16,
        },
    };
    const np = node_plan.NodePlan{
        .arena = std.heap.ArenaAllocator.init(alloc),
        .plan_hash = @splat(0x42),
        .candidate_domain_id = 77,
        .event_buffer_bytes_per_worker = 65536,
        .max_artifact_bytes_per_worker = 1024 * 1024,
        .run_timeout_ms = 30_000,
        .enable_probe = false,
        .processes = &.{},
        .services = &svcs,
        .states = &.{},
    };

    const node_inc: [16]u8 = @splat(0xaa);
    const run_id: [16]u8 = @splat(0x11);
    const deadline_ns = common.clock.monotonicNs(io) + 5 * std.time.ns_per_s;

    // 1) Missing broker_bin must return BrokerBinaryNotConfigured.
    var run_err = ActiveRun{
        .controller_incarnation = @splat(0x22),
        .run_id = run_id,
        .reservation_deadline_ns = deadline_ns,
        .reserve_cmd_id = 1,
        .reserve_payload_hash = @splat(0),
        .target = proto.TargetProtocol.init(.{
            .controller_incarnation = @splat(0x22),
            .run_id = run_id,
            .node_incarnation = node_inc,
            .process_id = 0,
            .plan_hash = @splat(0x42),
            .run_deadline_ns = deadline_ns,
        }),
    };
    defer run_err.deinit(io, alloc);
    try std.testing.expectError(
        error.BrokerBinaryNotConfigured,
        launchLocalServices(io, alloc, .{ .node_label = "broker_host", .worker_bin = mock_path, .broker_bin = null }, node_inc, &run_err, &np, deadline_ns, null),
    );

    // 2) Full managed broker lifecycle: launch, ready-probe (TCP + UDP), resource sample, finalize, artifact stage, teardown.
    const cfg = ServeConfig{
        .node_label = "broker_host",
        .worker_bin = mock_path,
        .broker_bin = mock_path,
    };
    var run = ActiveRun{
        .controller_incarnation = @splat(0x22),
        .run_id = run_id,
        .reservation_deadline_ns = deadline_ns,
        .reserve_cmd_id = 1,
        .reserve_payload_hash = @splat(0),
        .plan_installed = true,
        .plan_hash = @splat(0x42),
        .candidate_domain_id = 77,
        .states_executed = 1,
        .target = proto.TargetProtocol.init(.{
            .controller_incarnation = @splat(0x22),
            .run_id = run_id,
            .node_incarnation = node_inc,
            .process_id = 0,
            .plan_hash = @splat(0x42),
            .run_deadline_ns = deadline_ns,
        }),
        .parsed_plan = np,
    };
    defer run.deinit(io, alloc);

    try launchLocalServices(io, alloc, cfg, node_inc, &run, &run.parsed_plan.?, deadline_ns, null);
    // Calling launchLocalServices a second time is an idempotent no-op.
    try launchLocalServices(io, alloc, cfg, node_inc, &run, &run.parsed_plan.?, deadline_ns, null);
    try std.testing.expectEqual(@as(usize, 2), run.services.len);

    sampleResourcesInto(io, alloc, &run, true);
    const brief_sleep = std.Io.Clock.Duration{ .raw = .{ .nanoseconds = 25 * std.time.ns_per_ms }, .clock = .awake };
    brief_sleep.sleep(io) catch {};
    sampleResourcesInto(io, alloc, &run, false);

    // Terminate services while preserving sampled resource stats for stageLiveNodeArtifact.
    for (run.services) |*s| {
        s.terminateAndCleanup(io, alloc, run.capture_logs, run.exit_grace_ms);
    }

    // Attach a synthetic worker report containing a WorkloadStateResult to exercise
    // workload + sparse RTT bin forwarding in stageLiveNodeArtifact.
    const synth_rep = try alloc.create(ipc.WorkerReport);
    synth_rep.* = .{
        .candidate_version = try ipc_codec.makeBoundedStr(128, "zzdds-test"),
        .worker_build_mode = try ipc_codec.makeBoundedStr(32, "debug"),
        .clock_source = try ipc_codec.makeBoundedStr(64, "CLOCK_MONOTONIC"),
    };
    var synth_wl = ipc.WorkloadStateResult{
        .state_id = 1,
        .occurrence_epoch = 1,
        .workload_kind = 2,
        .payload_bytes = 64,
        .duration_ns = 1_000_000,
        .samples_sent = 1,
        .samples_received = 1,
        .has_catchup_first = true,
        .catchup_first_ns = 100,
        .has_catchup_complete = true,
        .catchup_complete_ns = 200,
        .rtt_valid_count = 1,
    };
    try synth_wl.rtt_bins.append(.{ .bin = 10, .count = 1 });
    try synth_rep.workloads.append(synth_wl);

    run.workers = try alloc.alloc(ManagedWorker, 1);
    run.workers[0] = .{
        .plan_proc = .{
            .process_id = 1,
            .role_index = 0,
            .role = .writer,
            .participant_count = 1,
            .entity_count = 1,
            .entity_id_base = 1,
            .best_effort = false,
            .transient_local = false,
            .history_depth = 1,
            .topic_name = "Stream",
        },
        .report = synth_rep,
    };

    try stageLiveNodeArtifact(io, alloc, cfg, node_inc, @splat(0xbb), &run);
    try std.testing.expect(run.artifact_bytes != null);

    var decoded = try node_plan.NodeArtifact.decode(alloc, run.artifact_bytes.?);
    defer decoded.deinit();
    try std.testing.expectEqual(@as(u32, 2), decoded.service_count);
    try std.testing.expectEqual(@as(usize, 1), decoded.workers.len);
    try std.testing.expectEqual(@as(usize, 1), decoded.workers[0].workloads.len);
    try std.testing.expectEqual(@as(usize, 1), decoded.workers[0].workloads[0].rtt_bins.len);
    try std.testing.expect(decoded.services_wall_ns != null);
    try std.testing.expect(decoded.services_peak_rss_bytes != null);

    run.teardownServices(io, alloc);
    try std.testing.expectEqual(@as(usize, 0), run.services.len);

    // 3) Silent broker times out cleanly and errdefer cleans up child + temp config.
    const short_deadline = common.clock.monotonicNs(io) + 60 * std.time.ns_per_ms;
    var run_to = ActiveRun{
        .controller_incarnation = @splat(0x22),
        .run_id = @splat(0x33),
        .reservation_deadline_ns = deadline_ns,
        .reserve_cmd_id = 2,
        .reserve_payload_hash = @splat(0),
        .target = proto.TargetProtocol.init(.{
            .controller_incarnation = @splat(0x22),
            .run_id = run_id,
            .node_incarnation = node_inc,
            .process_id = 0,
            .plan_hash = @splat(0x42),
            .run_deadline_ns = deadline_ns,
        }),
    };
    defer run_to.deinit(io, alloc);
    const np_one = node_plan.NodePlan{
        .arena = std.heap.ArenaAllocator.init(alloc),
        .plan_hash = @splat(0x43),
        .candidate_domain_id = 77,
        .event_buffer_bytes_per_worker = 65536,
        .max_artifact_bytes_per_worker = 1024 * 1024,
        .run_timeout_ms = 30_000,
        .enable_probe = false,
        .processes = &.{},
        .services = svcs[1..2],
        .states = &.{},
    };
    try std.testing.expectError(
        error.BrokerReadyTimeout,
        launchLocalServices(io, alloc, .{ .node_label = "broker_host", .worker_bin = mock_path, .broker_bin = silent_path }, node_inc, &run_to, &np_one, short_deadline, null),
    );
    try std.testing.expectEqual(@as(usize, 0), run_to.services.len);
}

test "node_daemon: M7 capture_logs captures worker and broker stdout/stderr into NodeArtifact v5" {
    if (comptime builtin.os.tag == .windows) return;

    const alloc = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const broker_script =
        \\#!/usr/bin/env python3
        \\import signal, sys, time
        \\print("broker-stdout-ready", flush=True)
        \\print("zzdds-broker listening on udp://127.0.0.1:0", file=sys.stderr, flush=True)
        \\def on_term(_s, _f):
        \\    print("broker-stderr-shutdown", file=sys.stderr, flush=True)
        \\    sys.exit(0)
        \\signal.signal(signal.SIGTERM, on_term)
        \\time.sleep(30)
    ;
    const f_b = try tmp.dir.createFile(io, "mock_broker_logs.py", .{ .permissions = .executable_file });
    try f_b.writeStreamingAll(io, broker_script);
    f_b.close(io);

    const broker_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/mock_broker_logs.py", .{tmp.sub_path});
    defer alloc.free(broker_path);

    const node_inc: [16]u8 = @splat(0x7a);
    const run_id: [16]u8 = @splat(0x7b);
    const deadline_ns = common.clock.monotonicNs(io) + 15 * std.time.ns_per_s;

    const svcs = [_]node_plan.NodeServicePlan{
        .{ .name = "broker-main", .kind = .zzdds_broker, .listen = "udp://127.0.0.1:0", .domain_tag = "", .max_clients = 32 },
    };
    const cfg = ServeConfig{
        .node_label = "inst_node",
        .worker_bin = broker_path,
        .broker_bin = broker_path,
        .capture_logs = true,
        .exit_grace_ms = 2_000,
        .broker_ready_timeout_ms = 5_000,
    };

    var run = ActiveRun{
        .controller_incarnation = @splat(0x7c),
        .run_id = run_id,
        .reservation_deadline_ns = deadline_ns,
        .reserve_cmd_id = 1,
        .reserve_payload_hash = @splat(0),
        .capture_logs = cfg.capture_logs,
        .exit_grace_ms = cfg.exit_grace_ms,
        .target = proto.TargetProtocol.init(.{
            .controller_incarnation = @splat(0x7c),
            .run_id = run_id,
            .node_incarnation = node_inc,
            .process_id = 0,
            .plan_hash = @splat(0x7d),
            .run_deadline_ns = deadline_ns,
        }),
        .parsed_plan = .{
            .arena = std.heap.ArenaAllocator.init(alloc),
            .plan_hash = @splat(0x7d),
            .candidate_domain_id = 88,
            .event_buffer_bytes_per_worker = 65536,
            .max_artifact_bytes_per_worker = 4 * 1024 * 1024,
            .run_timeout_ms = 30_000,
            .enable_probe = false,
            .processes = &.{},
            .services = &svcs,
            .states = &.{},
        },
    };
    defer run.deinit(io, alloc);

    try launchLocalServices(io, alloc, cfg, node_inc, &run, &run.parsed_plan.?, deadline_ns, null);

    // Spawn a synthetic worker process that prints to stdout+stderr and exits cleanly.
    const synth_rep = try alloc.create(ipc.WorkerReport);
    synth_rep.* = .{
        .candidate_version = try ipc_codec.makeBoundedStr(128, "zzdds-valgrind"),
        .worker_build_mode = try ipc_codec.makeBoundedStr(32, "ReleaseSafe"),
        .clock_source = try ipc_codec.makeBoundedStr(64, "monotonic"),
    };
    run.workers = try alloc.alloc(ManagedWorker, 1);
    run.workers[0] = .{
        .plan_proc = .{
            .process_id = 1,
            .role_index = 0,
            .role = .writer,
            .participant_count = 1,
            .entity_count = 1,
            .entity_id_base = 1,
            .best_effort = false,
            .transient_local = false,
            .history_depth = 1,
            .topic_name = "Stream",
        },
        .child = try platform.process.ManagedChild.spawnWithOptions(
            io,
            &.{ "/bin/sh", "-c", "echo worker-out-line; echo worker-err-line >&2" },
            .{ .stdout = .pipe, .stderr = .pipe },
        ),
        .report = synth_rep,
    };

    run.workers[0].waitAndReap(io, alloc, run.capture_logs, run.exit_grace_ms orelse 5_000);
    for (run.services) |*s| {
        s.terminateAndCleanup(io, alloc, run.capture_logs, run.exit_grace_ms);
    }

    try stageLiveNodeArtifact(io, alloc, cfg, node_inc, @splat(0xee), &run);
    var decoded = try node_plan.NodeArtifact.decode(alloc, run.artifact_bytes.?);
    defer decoded.deinit();

    var saw_w_out = false;
    var saw_w_err = false;
    var saw_s_out = false;
    var saw_s_err = false;
    for (decoded.logs) |lg| {
        if (std.mem.eql(u8, lg.name, "worker_1_stdout")) {
            saw_w_out = std.mem.indexOf(u8, lg.data, "worker-out-line") != null;
        } else if (std.mem.eql(u8, lg.name, "worker_1_stderr")) {
            saw_w_err = std.mem.indexOf(u8, lg.data, "worker-err-line") != null;
        } else if (std.mem.eql(u8, lg.name, "svc_0_broker-main_stdout")) {
            saw_s_out = std.mem.indexOf(u8, lg.data, "broker-stdout-ready") != null;
        } else if (std.mem.eql(u8, lg.name, "svc_0_broker-main_stderr")) {
            saw_s_err = (std.mem.indexOf(u8, lg.data, "zzdds-broker listening on ") != null) and
                (std.mem.indexOf(u8, lg.data, "broker-stderr-shutdown") != null);
        }
    }
    try std.testing.expect(saw_w_out);
    try std.testing.expect(saw_w_err);
    try std.testing.expect(saw_s_out);
    try std.testing.expect(saw_s_err);

    // Exercise ManagedWorker.terminateAndCleanup (both graceful exit and forced
    // grace-expiry paths), ManagedWorker.waitAndReap timeout kill, and
    // ManagedService.terminateAndCleanup forced kill while draining pipes.
    var w_graceful = ManagedWorker{
        .plan_proc = run.workers[0].plan_proc,
        .child = try platform.process.ManagedChild.spawnWithOptions(
            io,
            &.{ "/bin/sh", "-c", "echo grace-out; exec sleep 30" },
            .{ .stdout = .pipe, .stderr = .pipe },
        ),
    };
    defer w_graceful.deinitLogs(alloc);
    w_graceful.terminateAndCleanup(io, alloc, true, 1_500);
    try std.testing.expect(w_graceful.child == null);

    var w_forced = ManagedWorker{
        .plan_proc = run.workers[0].plan_proc,
        .child = try platform.process.ManagedChild.spawnWithOptions(
            io,
            &.{ "/bin/sh", "-c", "trap '' TERM; exec sleep 30" },
            .{ .stdout = .pipe, .stderr = .pipe },
        ),
    };
    defer w_forced.deinitLogs(alloc);
    w_forced.terminateAndCleanup(io, alloc, true, 40);
    try std.testing.expect(w_forced.child == null);

    var w_reap_kill = ManagedWorker{
        .plan_proc = run.workers[0].plan_proc,
        .child = try platform.process.ManagedChild.spawnWithOptions(
            io,
            &.{ "/bin/sh", "-c", "exec sleep 30" },
            .{ .stdout = .pipe, .stderr = .pipe },
        ),
    };
    defer w_reap_kill.deinitLogs(alloc);
    w_reap_kill.waitAndReap(io, alloc, true, 40);
    try std.testing.expect(w_reap_kill.child == null);

    var svc_forced = ManagedService{
        .plan_svc = svcs[0],
        .child = try platform.process.ManagedChild.spawnWithOptions(
            io,
            &.{ "/bin/sh", "-c", "trap '' TERM; exec sleep 30" },
            .{ .stdout = .pipe, .stderr = .pipe },
        ),
    };
    defer svc_forced.deinitLogs(alloc);
    svc_forced.terminateAndCleanup(io, alloc, true, 40);
    try std.testing.expect(svc_forced.child == null);
}

test "node_daemon: M8 applyServiceActions stop/restart and ManagedWorker.killAbruptly" {
    if (comptime builtin.os.tag == .windows) return;

    const alloc = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const broker_script =
        \\#!/usr/bin/env python3
        \\import signal, sys, time
        \\print("zzdds-broker listening on udp://127.0.0.1:0", file=sys.stderr, flush=True)
        \\signal.signal(signal.SIGTERM, lambda _s, _f: sys.exit(0))
        \\time.sleep(30)
    ;
    const f_b = try tmp.dir.createFile(io, "mock_broker_m8.py", .{ .permissions = .executable_file });
    try f_b.writeStreamingAll(io, broker_script);
    f_b.close(io);

    const broker_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/mock_broker_m8.py", .{tmp.sub_path});
    defer alloc.free(broker_path);

    const node_inc: [16]u8 = @splat(0x8a);
    const run_id: [16]u8 = @splat(0x8b);
    const deadline_ns = common.clock.monotonicNs(io) + 15 * std.time.ns_per_s;

    const svcs = [_]node_plan.NodeServicePlan{
        .{ .name = "broker-main", .kind = .zzdds_broker, .listen = "udp://127.0.0.1:0", .domain_tag = "", .max_clients = 32 },
    };
    const cfg = ServeConfig{
        .node_label = "fault_node",
        .worker_bin = broker_path,
        .broker_bin = broker_path,
        .capture_logs = true,
        .exit_grace_ms = 1_500,
        .broker_ready_timeout_ms = 5_000,
    };

    var run = ActiveRun{
        .controller_incarnation = @splat(0x8c),
        .run_id = run_id,
        .reservation_deadline_ns = deadline_ns,
        .reserve_cmd_id = 1,
        .reserve_payload_hash = @splat(0),
        .capture_logs = cfg.capture_logs,
        .exit_grace_ms = cfg.exit_grace_ms,
        .target = proto.TargetProtocol.init(.{
            .controller_incarnation = @splat(0x8c),
            .run_id = run_id,
            .node_incarnation = node_inc,
            .process_id = 0,
            .plan_hash = @splat(0x8d),
            .run_deadline_ns = deadline_ns,
        }),
        .parsed_plan = .{
            .arena = std.heap.ArenaAllocator.init(alloc),
            .plan_hash = @splat(0x8d),
            .candidate_domain_id = 89,
            .event_buffer_bytes_per_worker = 65536,
            .max_artifact_bytes_per_worker = 4 * 1024 * 1024,
            .run_timeout_ms = 30_000,
            .enable_probe = false,
            .processes = &.{},
            .services = &svcs,
            .states = &.{},
        },
    };
    defer run.deinit(io, alloc);

    try launchLocalServices(io, alloc, cfg, node_inc, &run, &run.parsed_plan.?, deadline_ns, null);
    const pid_before = run.services[0].child.?.osPid().?;
    run.services[0].sampleBaseline(io);
    const short_pause = std.Io.Clock.Duration{ .raw = .{ .nanoseconds = 15 * std.time.ns_per_ms }, .clock = .awake };
    short_pause.sleep(io) catch {};

    // stop_service terminates the broker and marks stopped = true.
    try applyServiceActions(io, alloc, cfg, node_inc, &run, &run.parsed_plan.?, &.{
        .{ .service_name = "broker-main", .action = .stop_service },
    }, deadline_ns, null);
    try std.testing.expect(run.services[0].stopped);
    try std.testing.expect(run.services[0].child == null);

    // restart_service brings the broker back up with a fresh process.
    try applyServiceActions(io, alloc, cfg, node_inc, &run, &run.parsed_plan.?, &.{
        .{ .service_name = "broker-main", .action = .restart_service },
    }, deadline_ns, null);
    try std.testing.expect(!run.services[0].stopped);
    try std.testing.expect(run.services[0].child != null);
    try std.testing.expect(run.services[0].child.?.osPid().? != pid_before);

    // Unknown service name fails cleanly.
    try std.testing.expectError(error.UnknownService, applyServiceActions(io, alloc, cfg, node_inc, &run, &run.parsed_plan.?, &.{
        .{ .service_name = "missing", .action = .stop_service },
    }, deadline_ns, null));

    // Abruptly kill a worker and verify stageLiveNodeArtifact omits it from
    // workers[] while preserving its captured stderr log.
    run.workers = try alloc.alloc(ManagedWorker, 1);
    run.workers[0] = .{
        .plan_proc = .{
            .process_id = 7,
            .role_index = 0,
            .role = .reader,
            .participant_count = 1,
            .entity_count = 1,
            .entity_id_base = 1,
            .best_effort = false,
            .transient_local = false,
            .history_depth = 1,
            .topic_name = "Announcement",
        },
        .child = try platform.process.ManagedChild.spawnWithOptions(
            io,
            &.{ "/bin/sh", "-c", "echo doomed-before-kill >&2; exec sleep 30" },
            .{ .stdout = .pipe, .stderr = .pipe },
        ),
    };
    const brief = std.Io.Clock.Duration{ .raw = .{ .nanoseconds = 40 * std.time.ns_per_ms }, .clock = .awake };
    brief.sleep(io) catch {};
    run.workers[0].killAbruptly(io, alloc, true);
    try std.testing.expect(run.workers[0].intentionally_killed);
    try std.testing.expect(run.workers[0].child == null);
    // Calling killAbruptly when child is already null is a safe no-op.
    run.workers[0].killAbruptly(io, alloc, false);

    for (run.services) |*s| {
        s.terminateAndCleanup(io, alloc, run.capture_logs, run.exit_grace_ms);
    }
    try stageLiveNodeArtifact(io, alloc, cfg, node_inc, @splat(0xef), &run);
    var decoded = try node_plan.NodeArtifact.decode(alloc, run.artifact_bytes.?);
    defer decoded.deinit();
    try std.testing.expectEqual(@as(usize, 0), decoded.workers.len);
    var saw_killed_log = false;
    for (decoded.logs) |lg| {
        if (std.mem.eql(u8, lg.name, "worker_7_stderr") and std.mem.indexOf(u8, lg.data, "doomed-before-kill") != null) {
            saw_killed_log = true;
        }
    }
    try std.testing.expect(saw_killed_log);
}
