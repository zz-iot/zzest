//! Local M0 node orchestrator: spawns the two candidate worker processes,
//! manages ZZST local IPC, verifies HELLO identity/token/plan hash, drives the
//! PREPARE -> ARM -> APPLY -> COMPLETE -> END_STATE lifecycle across fixture
//! states, collects final WorkerReports, and bounds child process cleanup.

const std = @import("std");
const common = @import("zzest_common");
const platform = @import("zzest_platform");
const codec = @import("ipc_codec.zig");
const ipc = codec.types;

pub const RunConfig = struct {
    worker_bin: []const u8,
    domain_id: u32 = common.fixture.DEFAULT_DOMAIN_ID,
    command_timeout_ms: i32 = common.fixture.DEFAULT_COMMAND_TIMEOUT_MS,
};

pub const RunOutcome = struct {
    run_id: common.guid.Guid,
    plan_hash: [32]u8,
    domain_id: u32,
    writer_report: *ipc.WorkerReport,
    reader_report: *ipc.WorkerReport,

    pub fn deinit(self: *RunOutcome, alloc: std.mem.Allocator) void {
        alloc.destroy(self.writer_report);
        alloc.destroy(self.reader_report);
    }
};

const WorkerHandle = struct {
    spec: common.fixture.WorkerSpec,
    child: ?platform.process.ManagedChild = null,
    conn: ?platform.ipc.Conn = null,
    hello: ?ipc.Hello = null,
    report: ?*ipc.WorkerReport = null,

    fn closeConn(self: *WorkerHandle) void {
        if (self.conn) |*c| {
            c.close();
            self.conn = null;
        }
    }

    fn cleanup(self: *WorkerHandle, io: std.Io, alloc: std.mem.Allocator) void {
        self.closeConn();
        if (self.child) |*ch| {
            ch.kill(io);
            self.child = null;
        }
        if (self.report) |rep| {
            alloc.destroy(rep);
            self.report = null;
        }
    }
};

fn deadlineAfterMs(io: std.Io, timeout_ms: i32) u64 {
    const now = common.clock.monotonicNs(io);
    const ms: u64 = @intCast(@max(timeout_ms, 1));
    const add_ns = std.math.mul(u64, ms, std.time.ns_per_ms) catch return std.math.maxInt(u64);
    return std.math.add(u64, now, add_ns) catch std.math.maxInt(u64);
}

pub fn executeM0(io: std.Io, alloc: std.mem.Allocator, cfg: RunConfig) !RunOutcome {
    const frame_buf = try alloc.alloc(u8, common.frame.MAX_PAYLOAD_LEN);
    defer alloc.free(frame_buf);

    var controller_inc: common.guid.Guid = undefined;
    var run_id: common.guid.Guid = undefined;
    var node_inc: common.guid.Guid = undefined;
    var run_token: common.guid.Guid = undefined;
    io.random(&controller_inc);
    io.random(&run_id);
    io.random(&node_inc);
    io.random(&run_token);

    const plan_hash = common.fixture.planHash(cfg.domain_id);
    const run_id_hex = common.guid.formatHex(run_id);
    const token_hex = common.guid.formatHex(run_token);
    const plan_hash_hex = std.fmt.bytesToHex(plan_hash, .lower);

    var ep_buf: [108]u8 = undefined;
    const endpoint = try platform.ipc.formatEndpoint(&ep_buf, run_id_hex[0..16]);

    var server = try platform.ipc.Server.listen(endpoint);
    defer server.deinit();

    var workers = [_]WorkerHandle{
        .{ .spec = common.fixture.WORKERS[0] },
        .{ .spec = common.fixture.WORKERS[1] },
    };
    defer for (&workers) |*wh| wh.cleanup(io, alloc);

    const domain_str = try std.fmt.allocPrint(alloc, "{d}", .{cfg.domain_id});
    defer alloc.free(domain_str);

    // Spawn both candidate workers explicitly pointing at our local IPC endpoint.
    for (&workers) |*wh| {
        const pid_str = try std.fmt.allocPrint(alloc, "{d}", .{wh.spec.process_id});
        defer alloc.free(pid_str);

        const role_str = switch (wh.spec.role) {
            .writer => "writer",
            .reader => "reader",
        };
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
        };
        wh.child = try platform.process.ManagedChild.spawn(io, &argv);
    }

    // Accept both connections within a shared startup deadline and bind by
    // declared process_id (not arrival order, spec §7.3).
    const connect_deadline_ns = deadlineAfterMs(io, cfg.command_timeout_ms);
    var connected: usize = 0;
    while (connected < workers.len) : (connected += 1) {
        const rem_accept = common.clock.remainingMs(io, connect_deadline_ns);
        if (rem_accept <= 0) return error.Timeout;
        var conn = try server.accept(io, rem_accept);
        errdefer conn.close();

        const rem_hello = common.clock.remainingMs(io, connect_deadline_ns);
        if (rem_hello <= 0) return error.Timeout;
        var hello: ipc.Hello = .{};
        try codec.recvInto(&conn, io, frame_buf, .hello, ipc.Hello, &hello, rem_hello);
        if (hello.header.protocol_major != common.frame.PROTOCOL_MAJOR or
            hello.header.protocol_minor != common.frame.PROTOCOL_MINOR) return error.ProtocolVersionMismatch;
        if (!common.guid.eql(hello.header.run_id.value, run_id)) return error.RunIdMismatch;
        if (!common.guid.eql(hello.run_token.value, run_token)) return error.TokenMismatch;
        if (!std.mem.eql(u8, &hello.plan_hash.value, &plan_hash)) return error.PlanHashMismatch;
        if (hello.candidate_version.len == 0) return error.MissingCandidateIdentity;
        if (hello.clock_source.len == 0) return error.MissingClockSource;

        var matched_slot: ?*WorkerHandle = null;
        for (&workers) |*wh| {
            if (wh.spec.process_id == hello.header.process_id) {
                if (wh.conn != null) return error.DuplicateProcessId;
                matched_slot = wh;
                break;
            }
        }
        const slot = matched_slot orelse return error.UnknownProcessId;
        slot.conn = conn;
        slot.hello = hello;
    }

    var cmd_seq: u64 = 1;

    // Drive every state in the compiled M0 fixture plan.
    for (common.fixture.STATES) |st| {
        // 1. PREPARE
        _ = try broadcastPhase(io, frame_buf, &workers, .{
            .controller_inc = controller_inc,
            .run_id = run_id,
            .node_inc = node_inc,
            .state = st,
            .domain_id = cfg.domain_id,
            .kind = .CMD_PREPARE,
            .cmd_seq = &cmd_seq,
            .timeout_ms = cfg.command_timeout_ms,
        });

        // 2. ARM (observers activate capture before APPLY)
        _ = try broadcastPhase(io, frame_buf, &workers, .{
            .controller_inc = controller_inc,
            .run_id = run_id,
            .node_inc = node_inc,
            .state = st,
            .domain_id = cfg.domain_id,
            .kind = .CMD_ARM,
            .cmd_seq = &cmd_seq,
            .timeout_ms = cfg.command_timeout_ms,
        });

        // 3. APPLY
        const apply_cmd_ids = try broadcastPhase(io, frame_buf, &workers, .{
            .controller_inc = controller_inc,
            .run_id = run_id,
            .node_inc = node_inc,
            .state = st,
            .domain_id = cfg.domain_id,
            .kind = .CMD_APPLY,
            .cmd_seq = &cmd_seq,
            .timeout_ms = cfg.command_timeout_ms,
        });

        // 4. Await StateComplete from both workers within a single shared deadline.
        const wait_ms_u64 = std.math.add(u64, st.timeout_ms, 3_000) catch return error.TimeoutOverflow;
        const state_deadline_ns = std.math.add(
            u64,
            common.clock.monotonicNs(io),
            std.math.mul(u64, wait_ms_u64, std.time.ns_per_ms) catch return error.TimeoutOverflow,
        ) catch std.math.maxInt(u64);
        for (&workers, 0..) |*wh, idx| {
            const rem = common.clock.remainingMs(io, state_deadline_ns);
            if (rem <= 0) return error.Timeout;
            var comp: ipc.StateComplete = .{};
            try codec.recvInto(&wh.conn.?, io, frame_buf, .state_complete, ipc.StateComplete, &comp, rem);
            if (comp.header.protocol_major != common.frame.PROTOCOL_MAJOR or
                !common.guid.eql(comp.header.controller_incarnation.value, controller_inc) or
                !common.guid.eql(comp.header.run_id.value, run_id) or
                !common.guid.eql(comp.header.node_incarnation.value, node_inc) or
                comp.header.process_id != wh.spec.process_id or
                comp.header.command_id != apply_cmd_ids[idx] or
                comp.header.state_id != st.state_id or
                comp.header.occurrence_epoch != st.occurrence_epoch)
            {
                return error.StaleStateCompletion;
            }
            if (!comp.ok) {
                std.debug.print("zzest-node: worker {d} failed state '{s}': {s}\n", .{
                    wh.spec.process_id,
                    st.name,
                    codec.boundedStrSlice(&comp.detail),
                });
                return error.WorkerStateFailed;
            }
        }

        // 5. END_STATE
        _ = try broadcastPhase(io, frame_buf, &workers, .{
            .controller_inc = controller_inc,
            .run_id = run_id,
            .node_inc = node_inc,
            .state = st,
            .domain_id = cfg.domain_id,
            .kind = .CMD_END_STATE,
            .cmd_seq = &cmd_seq,
            .timeout_ms = cfg.command_timeout_ms,
        });
    }

    // 6. FINALIZE -> collect full WorkerReport (heap-allocated) from each worker,
    //    then verify bounded exit within a single shared 5s grace deadline.
    const finalize_deadline_ns = deadlineAfterMs(io, cfg.command_timeout_ms);
    for (&workers) |*wh| {
        const cid = cmd_seq;
        cmd_seq += 1;
        const cmd = ipc.Command{
            .header = .{
                .protocol_major = common.frame.PROTOCOL_MAJOR,
                .protocol_minor = common.frame.PROTOCOL_MINOR,
                .controller_incarnation = .{ .value = controller_inc },
                .run_id = .{ .value = run_id },
                .node_incarnation = .{ .value = node_inc },
                .process_id = wh.spec.process_id,
                .state_id = 0,
                .occurrence_epoch = 0,
                .command_id = cid,
            },
            .kind = .CMD_FINALIZE,
            .state_name = try codec.makeBoundedStr(128, "finalize"),
            .domain_id = cfg.domain_id,
            .role = roleToIdl(wh.spec.role),
            .timeout_ms = common.fixture.DEFAULT_STATE_TIMEOUT_MS,
            .expected_peers = 0,
            .mutate = false,
            .delete_entities = false,
        };
        const rem_send = common.clock.remainingMs(io, finalize_deadline_ns);
        if (rem_send <= 0) return error.Timeout;
        try codec.send(&wh.conn.?, io, frame_buf, .command, ipc.Command, &cmd, rem_send);

        const rem_recv = common.clock.remainingMs(io, finalize_deadline_ns);
        if (rem_recv <= 0) return error.Timeout;
        const rep = try alloc.create(ipc.WorkerReport);
        errdefer alloc.destroy(rep);
        try codec.recvInto(&wh.conn.?, io, frame_buf, .worker_report, ipc.WorkerReport, rep, rem_recv);
        if (rep.header.protocol_major != common.frame.PROTOCOL_MAJOR or
            !common.guid.eql(rep.header.controller_incarnation.value, controller_inc) or
            !common.guid.eql(rep.header.run_id.value, run_id) or
            !common.guid.eql(rep.header.node_incarnation.value, node_inc) or
            rep.header.process_id != wh.spec.process_id or
            rep.header.state_id != 0 or
            rep.header.occurrence_epoch != 0 or
            rep.header.command_id != cid)
        {
            return error.InvalidWorkerReportHeader;
        }
        if (wh.hello) |h| {
            if (!std.mem.eql(u8, rep.candidate_version.slice(), h.candidate_version.slice()) or
                !std.mem.eql(u8, rep.clock_source.slice(), h.clock_source.slice()))
            {
                return error.WorkerIdentityMismatch;
            }
        }
        wh.report = rep;
        wh.closeConn();
    }

    const exit_deadline_ns = deadlineAfterMs(io, 5_000);
    for (&workers) |*wh| {
        if (wh.child) |*ch| {
            const rem_exit: u32 = @intCast(@max(common.clock.remainingMs(io, exit_deadline_ns), 0));
            const term = try ch.waitBounded(io, rem_exit);
            wh.child = null;
            if (!term.success()) return error.WorkerNonZeroExit;
        }
    }

    // Transfer ownership of the heap-allocated reports to the caller.
    const w_rep = workers[0].report.?;
    const r_rep = workers[1].report.?;
    workers[0].report = null;
    workers[1].report = null;

    return .{
        .run_id = run_id,
        .plan_hash = plan_hash,
        .domain_id = cfg.domain_id,
        .writer_report = w_rep,
        .reader_report = r_rep,
    };
}

const PhaseArgs = struct {
    controller_inc: common.guid.Guid,
    run_id: common.guid.Guid,
    node_inc: common.guid.Guid,
    state: common.fixture.StateSpec,
    domain_id: u32,
    kind: ipc.CommandKind,
    cmd_seq: *u64,
    timeout_ms: i32,
};

fn broadcastPhase(io: std.Io, frame_buf: []u8, workers: *[2]WorkerHandle, args: PhaseArgs) ![2]u64 {
    const phase_deadline_ns = deadlineAfterMs(io, args.timeout_ms);
    var sent_ids: [2]u64 = undefined;

    for (workers, 0..) |*wh, idx| {
        const cid = args.cmd_seq.*;
        args.cmd_seq.* += 1;
        sent_ids[idx] = cid;

        const action = switch (wh.spec.role) {
            .writer => args.state.writer_action,
            .reader => args.state.reader_action,
        };
        const cmd = ipc.Command{
            .header = .{
                .protocol_major = common.frame.PROTOCOL_MAJOR,
                .protocol_minor = common.frame.PROTOCOL_MINOR,
                .controller_incarnation = .{ .value = args.controller_inc },
                .run_id = .{ .value = args.run_id },
                .node_incarnation = .{ .value = args.node_inc },
                .process_id = wh.spec.process_id,
                .state_id = args.state.state_id,
                .occurrence_epoch = args.state.occurrence_epoch,
                .command_id = cid,
            },
            .kind = args.kind,
            .state_name = try codec.makeBoundedStr(128, args.state.name),
            .domain_id = args.domain_id,
            .role = roleToIdl(wh.spec.role),
            .timeout_ms = args.state.timeout_ms,
            .expected_peers = action.expected_peers,
            .expected_ready_peers = action.expected_peers,
            .mutate = action.mutate,
            .delete_entities = action.delete_entities,
            .wait_for_departure = (action.expected_peers == 0 and !action.delete_entities),
        };
        const rem = common.clock.remainingMs(io, phase_deadline_ns);
        if (rem <= 0) return error.Timeout;
        try codec.send(&wh.conn.?, io, frame_buf, .command, ipc.Command, &cmd, rem);
    }

    for (workers, 0..) |*wh, idx| {
        const rem = common.clock.remainingMs(io, phase_deadline_ns);
        if (rem <= 0) return error.Timeout;
        var ack: ipc.CommandAck = .{};
        try codec.recvInto(&wh.conn.?, io, frame_buf, .command_ack, ipc.CommandAck, &ack, rem);
        if (ack.header.protocol_major != common.frame.PROTOCOL_MAJOR or
            !common.guid.eql(ack.header.controller_incarnation.value, args.controller_inc) or
            !common.guid.eql(ack.header.run_id.value, args.run_id) or
            !common.guid.eql(ack.header.node_incarnation.value, args.node_inc) or
            ack.header.command_id != sent_ids[idx] or
            ack.header.process_id != wh.spec.process_id or
            ack.header.state_id != args.state.state_id or
            ack.header.occurrence_epoch != args.state.occurrence_epoch)
        {
            return error.CommandAckMismatch;
        }
        if (ack.status != .ACK_APPLIED) {
            std.debug.print("zzest-node: worker {d} rejected/failed command {s}: {s}\n", .{
                wh.spec.process_id,
                @tagName(args.kind),
                codec.boundedStrSlice(&ack.detail),
            });
            return error.CommandRejected;
        }
    }

    return sent_ids;
}

fn roleToIdl(role: common.fixture.WorkerRole) ipc.RoleKind {
    return switch (role) {
        .writer => .ROLE_WRITER,
        .reader => .ROLE_READER,
    };
}
