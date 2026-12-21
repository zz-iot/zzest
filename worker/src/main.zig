//! `zzest-worker` binary (build root #2, built against candidate `zzdds`).
//!
//! Connects to `zzest-node` over the `ZZST` local IPC channel, authenticates
//! via `HELLO` (run ID, token, plan hash, candidate label), creates real
//! candidate DDS entities with `create_datawriter_ex` / `create_datareader_ex`,
//! captures causal match/readiness/unmatch events with exact peer RTPS GUIDs
//! into a bounded preallocated log, and reports results on `FINALIZE`.

const std = @import("std");
const zzdds = @import("zzdds");
const DDS = @import("zzdds_generated").DDS;
const ZZDDS = @import("zzdds_ext_generated").zzdds;
const probe_gen = @import("zzest_probe_gen");
const common = @import("zzest_common");
const platform = @import("zzest_platform");
const worker_options = @import("worker_options");
const codec = @import("ipc_codec.zig");
const event_log = @import("event_log.zig");
const ipc = codec.types;

const Args = struct {
    ipc_endpoint: []const u8,
    run_token: common.guid.Guid,
    run_id: common.guid.Guid,
    plan_hash: [32]u8,
    process_id: u32,
    role: common.fixture.WorkerRole,
    domain_id: u32,
};

const Phase = enum {
    idle,
    prepared,
    armed,
    applied,
};

const CallbackCtx = struct {
    io: std.Io,
    log: *event_log.EventLog,
    entity_id: u32,
    generation: u32,
    // Published atomically right after create_datawriter_ex / create_datareader_ex
    // and cleared BEFORE entity destruction; `in_flight_lookups` ensures no DDS
    // handle lookup can race with `e.destroy()`.
    writer_ready: std.atomic.Value(bool) = .init(false),
    reader_ready: std.atomic.Value(bool) = .init(false),
    in_flight_lookups: std.atomic.Value(u32) = .init(0),
    zdw: ZZDDS.DataWriter = undefined,
    zdr: ZZDDS.DataReader = undefined,

    fn lookupWriterPeer(self: *CallbackCtx, handle: DDS.InstanceHandle_t) ?common.guid.Guid {
        _ = self.in_flight_lookups.fetchAdd(1, .seq_cst);
        defer _ = self.in_flight_lookups.fetchSub(1, .acq_rel);
        if (!self.writer_ready.load(.seq_cst)) return null;
        var g: ZZDDS.RtpsGuid = .{ .value = @splat(0) };
        if (self.zdw.get_matched_subscription_rtps_guid(handle, &g) == DDS.RETCODE_OK) {
            return g.value;
        }
        return null;
    }

    fn lookupReaderPeer(self: *CallbackCtx, handle: DDS.InstanceHandle_t) ?common.guid.Guid {
        _ = self.in_flight_lookups.fetchAdd(1, .seq_cst);
        defer _ = self.in_flight_lookups.fetchSub(1, .acq_rel);
        if (!self.reader_ready.load(.seq_cst)) return null;
        var g: ZZDDS.RtpsGuid = .{ .value = @splat(0) };
        if (self.zdr.get_matched_publication_rtps_guid(handle, &g) == DDS.RETCODE_OK) {
            return g.value;
        }
        return null;
    }

    fn quiesceBeforeDestroy(self: *CallbackCtx) void {
        // Dekker store-then-load pair with lookup*Peer requires seq_cst so
        // StoreLoad reordering cannot let a callback observe *_ready == true
        // while teardown observes in_flight_lookups == 0.
        self.writer_ready.store(false, .seq_cst);
        self.reader_ready.store(false, .seq_cst);
        while (self.in_flight_lookups.load(.seq_cst) != 0) {
            std.atomic.spinLoopHint();
        }
    }

    fn onReaderMatchChanged(self: *CallbackCtx, reader_handle: DDS.InstanceHandle_t, matched: bool) void {
        const peer = self.lookupWriterPeer(reader_handle);
        self.log.record(
            self.io,
            self.entity_id,
            self.generation,
            if (matched) .EVT_MATCHED else .EVT_UNMATCHED,
            reader_handle,
            peer,
        );
    }

    fn onReliableReaderReady(self: *CallbackCtx, reader_handle: DDS.InstanceHandle_t, is_ready: bool) void {
        const peer = self.lookupWriterPeer(reader_handle);
        self.log.record(
            self.io,
            self.entity_id,
            self.generation,
            if (is_ready) .EVT_RELIABLE_READY else .EVT_RELIABLE_NOT_READY,
            reader_handle,
            peer,
        );
    }

    fn onWriterMatchChanged(self: *CallbackCtx, writer_handle: DDS.InstanceHandle_t, matched: bool) void {
        const peer = self.lookupReaderPeer(writer_handle);
        self.log.record(
            self.io,
            self.entity_id,
            self.generation,
            if (matched) .EVT_MATCHED else .EVT_UNMATCHED,
            writer_handle,
            peer,
        );
    }

    fn onReliableWriterReady(self: *CallbackCtx, writer_handle: DDS.InstanceHandle_t, is_ready: bool) void {
        const peer = self.lookupReaderPeer(writer_handle);
        self.log.record(
            self.io,
            self.entity_id,
            self.generation,
            if (is_ready) .EVT_RELIABLE_READY else .EVT_RELIABLE_NOT_READY,
            writer_handle,
            peer,
        );
    }
};

const ActiveEntities = struct {
    dpf: DDS.DomainParticipantFactory,
    dp: DDS.DomainParticipant,
    participant_guid: common.guid.Guid,
    endpoint_guid: common.guid.Guid,
    entity_id: u32,
    generation: u32,
    role: common.fixture.WorkerRole,

    fn destroy(self: *ActiveEntities) void {
        _ = self.dp.delete_contained_entities();
        _ = self.dpf.delete_participant(self.dp);
        _ = DDS.DomainParticipantFactory.delete_instance();
    }
};

fn teardownEntities(
    entities: *?ActiveEntities,
    cb_ctx: *CallbackCtx,
    log: *event_log.EventLog,
    role: common.fixture.WorkerRole,
) void {
    if (entities.*) |*e| {
        // Resolve any pending handles while endpoints are still live, then
        // prevent callbacks from touching endpoints before destroying them.
        resolvePending(log, cb_ctx, role);
        cb_ctx.quiesceBeforeDestroy();
        e.destroy();
        entities.* = null;
    } else {
        cb_ctx.quiesceBeforeDestroy();
    }
}

pub fn main(init: std.process.Init) !u8 {
    const io = init.io;
    var gpa = std.heap.DebugAllocator(.{}){};
    defer _ = gpa.deinit();
    const alloc = gpa.allocator();

    var arg_it = try std.process.Args.Iterator.initAllocator(init.minimal.args, init.arena.allocator());
    defer arg_it.deinit();
    _ = arg_it.skip();

    const args = parseArgs(&arg_it) catch |err| {
        std.debug.print("zzest-worker: invalid arguments: {s}\n", .{@errorName(err)});
        return 2;
    };

    const wall_start_ns = common.clock.wallUnixNs(io);
    const clock_info = common.clock.info(io);

    // Local maximum runtime watchdog (spec §10): 60s hard ceiling for M0.
    const hard_deadline_ns = std.math.add(u64, common.clock.monotonicNs(io), 60 * std.time.ns_per_s) catch std.math.maxInt(u64);

    const frame_buf = try alloc.alloc(u8, common.frame.MAX_PAYLOAD_LEN);
    defer alloc.free(frame_buf);

    // Connect to node IPC endpoint with bounded retry (handles brief startup race).
    var conn = try connectWithRetry(io, args.ipc_endpoint, 3_000);
    defer conn.close();

    // Send HELLO carrying identity, run token, plan hash, and candidate label.
    const hello = ipc.Hello{
        .header = .{
            .protocol_major = common.frame.PROTOCOL_MAJOR,
            .protocol_minor = common.frame.PROTOCOL_MINOR,
            .run_id = .{ .value = args.run_id },
            .process_id = args.process_id,
        },
        .run_token = .{ .value = args.run_token },
        .plan_hash = .{ .value = args.plan_hash },
        .candidate_version = try codec.makeBoundedStr(128, worker_options.candidate_label),
        .clock_source = try codec.makeBoundedStr(64, clock_info.source),
        .clock_resolution_ns = clock_info.resolution_ns,
        .capabilities_mask = 1,
    };
    try codec.send(&conn, io, frame_buf, .hello, ipc.Hello, &hello, common.clock.remainingMs(io, hard_deadline_ns));

    var log = event_log.EventLog{};
    defer log.deinit();

    const entity_id: u32 = switch (args.role) {
        .writer => common.fixture.WRITER_ENTITY_ID,
        .reader => common.fixture.READER_ENTITY_ID,
    };
    const expected_idl_role: ipc.RoleKind = switch (args.role) {
        .writer => .ROLE_WRITER,
        .reader => .ROLE_READER,
    };

    var cb_ctx = CallbackCtx{
        .io = io,
        .log = &log,
        .entity_id = entity_id,
        .generation = 1,
    };

    var entities: ?ActiveEntities = null;
    defer teardownEntities(&entities, &cb_ctx, &log, args.role);

    var recorded_identity: ?ipc.EntityIdentity = null;
    var phase: Phase = .idle;
    var active_state_id: u32 = 0;
    var active_epoch: u64 = 0;
    var last_epoch: u64 = 0;
    var last_cmd_id: u64 = 0;
    var pinned_controller_inc: ?common.guid.Guid = null;
    var pinned_node_inc: ?common.guid.Guid = null;

    while (true) {
        const rem_hard = common.clock.remainingMs(io, hard_deadline_ns);
        if (rem_hard <= 0) return error.WorkerHardDeadlineExceeded;

        const cmd = try codec.recvCommand(&conn, io, frame_buf, rem_hard);
        if (cmd.header.protocol_major != common.frame.PROTOCOL_MAJOR or
            !common.guid.eql(cmd.header.run_id.value, args.run_id) or
            cmd.header.process_id != args.process_id)
        {
            try sendAck(&conn, frame_buf, cmd.header, .ACK_REJECTED, io, "addressing/version mismatch", hard_deadline_ns);
            continue;
        }
        if (cmd.domain_id != args.domain_id or cmd.role != expected_idl_role) {
            try sendAck(&conn, frame_buf, cmd.header, .ACK_REJECTED, io, "domain or role mismatch", hard_deadline_ns);
            continue;
        }
        if (common.guid.isNil(cmd.header.controller_incarnation.value) or
            common.guid.isNil(cmd.header.node_incarnation.value))
        {
            try sendAck(&conn, frame_buf, cmd.header, .ACK_REJECTED, io, "missing incarnation identity", hard_deadline_ns);
            continue;
        }
        if (pinned_controller_inc) |c_inc| {
            if (!common.guid.eql(cmd.header.controller_incarnation.value, c_inc) or
                !common.guid.eql(cmd.header.node_incarnation.value, pinned_node_inc.?))
            {
                try sendAck(&conn, frame_buf, cmd.header, .ACK_REJECTED, io, "stale incarnation", hard_deadline_ns);
                continue;
            }
        } else {
            pinned_controller_inc = cmd.header.controller_incarnation.value;
            pinned_node_inc = cmd.header.node_incarnation.value;
        }
        if (cmd.kind != .CMD_QUERY_STATUS and cmd.kind != .CMD_CANCEL) {
            if (cmd.header.command_id <= last_cmd_id) {
                try sendAck(&conn, frame_buf, cmd.header, .ACK_REJECTED, io, "non-monotonic command_id", hard_deadline_ns);
                continue;
            }
            last_cmd_id = cmd.header.command_id;
        }

        switch (cmd.kind) {
            .CMD_PREPARE => {
                if (phase != .idle or cmd.header.state_id == 0 or cmd.header.occurrence_epoch <= last_epoch) {
                    try sendAck(&conn, frame_buf, cmd.header, .ACK_REJECTED, io, "unexpected PREPARE or invalid state/epoch", hard_deadline_ns);
                    continue;
                }
                log.clearDepartureFlags();
                active_state_id = cmd.header.state_id;
                active_epoch = cmd.header.occurrence_epoch;
                last_epoch = cmd.header.occurrence_epoch;
                phase = .prepared;
                try sendAck(&conn, frame_buf, cmd.header, .ACK_APPLIED, io, "prepared", hard_deadline_ns);
            },
            .CMD_ARM => {
                if (phase != .prepared or cmd.header.state_id != active_state_id or cmd.header.occurrence_epoch != active_epoch) {
                    try sendAck(&conn, frame_buf, cmd.header, .ACK_REJECTED, io, "unexpected ARM or state/epoch mismatch", hard_deadline_ns);
                    continue;
                }
                log.setStateBoundary(cmd.header.state_id, cmd.header.occurrence_epoch);
                phase = .armed;
                try sendAck(&conn, frame_buf, cmd.header, .ACK_APPLIED, io, "armed", hard_deadline_ns);
            },
            .CMD_APPLY => {
                if (phase != .armed or cmd.header.state_id != active_state_id or cmd.header.occurrence_epoch != active_epoch) {
                    try sendAck(&conn, frame_buf, cmd.header, .ACK_REJECTED, io, "unexpected APPLY or state/epoch mismatch", hard_deadline_ns);
                    continue;
                }
                if (!cmd.mutate and cmd.delete_entities) {
                    try sendAck(&conn, frame_buf, cmd.header, .ACK_REJECTED, io, "delete_entities requires mutate=true", hard_deadline_ns);
                    continue;
                }
                if (cmd.mutate and !cmd.delete_entities) {
                    if (entities != null) {
                        try sendAck(&conn, frame_buf, cmd.header, .ACK_REJECTED, io, "entities already exist", hard_deadline_ns);
                        continue;
                    }
                    const created = createCandidateEntities(io, alloc, args.domain_id, args.role, &cb_ctx) catch |err| {
                        try sendAck(&conn, frame_buf, cmd.header, .ACK_FAILED, io, @errorName(err), hard_deadline_ns);
                        return err;
                    };
                    entities = created;
                    recorded_identity = .{
                        .entity_id = created.entity_id,
                        .generation = created.generation,
                        .role = expected_idl_role,
                        .participant_guid = .{ .value = created.participant_guid },
                        .endpoint_guid = .{ .value = created.endpoint_guid },
                        .topic_name = try codec.makeBoundedStr(128, common.fixture.TOPIC_NAME),
                    };
                } else if (cmd.mutate and cmd.delete_entities) {
                    if (entities != null) {
                        teardownEntities(&entities, &cb_ctx, &log, args.role);
                        log.record(io, entity_id, cb_ctx.generation, .EVT_ENTITY_DELETED, 0, null);
                    } else {
                        try sendAck(&conn, frame_buf, cmd.header, .ACK_REJECTED, io, "no entities to delete", hard_deadline_ns);
                        continue;
                    }
                }

                phase = .applied;
                try sendAck(&conn, frame_buf, cmd.header, .ACK_APPLIED, io, "applied", hard_deadline_ns);

                // Wait for this state's local completion condition, clamped to hard_deadline_ns.
                const ok = awaitStateCompletion(io, &log, &cb_ctx, args.role, cmd, hard_deadline_ns);
                resolvePending(&log, &cb_ctx, args.role);

                const comp = ipc.StateComplete{
                    .header = cmd.header,
                    .ok = ok,
                    .matched_count = log.matched_count.load(.acquire),
                    .ready_count = log.ready_count.load(.acquire),
                    .dropped_events = log.droppedCount(),
                    .local_monotonic_ns = common.clock.monotonicNs(io),
                    .detail = try codec.makeBoundedStr(128, if (ok) "ok" else "state completion timeout"),
                };
                try codec.send(&conn, io, frame_buf, .state_complete, ipc.StateComplete, &comp, common.clock.remainingMs(io, hard_deadline_ns));
            },
            .CMD_END_STATE => {
                if (phase != .applied or cmd.header.state_id != active_state_id or cmd.header.occurrence_epoch != active_epoch) {
                    try sendAck(&conn, frame_buf, cmd.header, .ACK_REJECTED, io, "unexpected END_STATE or state/epoch mismatch", hard_deadline_ns);
                    continue;
                }
                resolvePending(&log, &cb_ctx, args.role);
                log.setStateBoundary(0, 0);
                active_state_id = 0;
                active_epoch = 0;
                phase = .idle;
                try sendAck(&conn, frame_buf, cmd.header, .ACK_APPLIED, io, "ended", hard_deadline_ns);
            },
            .CMD_FINALIZE => {
                teardownEntities(&entities, &cb_ctx, &log, args.role);

                const rep = try alloc.create(ipc.WorkerReport);
                defer alloc.destroy(rep);
                rep.* = .{
                    .header = cmd.header,
                    .candidate_version = try codec.makeBoundedStr(128, worker_options.candidate_label),
                    .clock_source = try codec.makeBoundedStr(64, clock_info.source),
                    .clock_resolution_ns = clock_info.resolution_ns,
                    .wall_start_unix_ns = wall_start_ns,
                    .dropped_events = 0,
                };
                if (recorded_identity) |id| {
                    try rep.entities.append(id);
                }
                rep.dropped_events = log.exportInto(&rep.events);

                try codec.send(&conn, io, frame_buf, .worker_report, ipc.WorkerReport, rep, common.clock.remainingMs(io, hard_deadline_ns));
                return 0;
            },
            .CMD_CANCEL => {
                teardownEntities(&entities, &cb_ctx, &log, args.role);
                try sendAck(&conn, frame_buf, cmd.header, .ACK_APPLIED, io, "cancelled", hard_deadline_ns);
                return 0;
            },
            .CMD_QUERY_STATUS => {
                try sendAck(&conn, frame_buf, cmd.header, .ACK_APPLIED, io, "alive", hard_deadline_ns);
            },
            else => {
                try sendAck(&conn, frame_buf, cmd.header, .ACK_REJECTED, io, "unknown command", hard_deadline_ns);
            },
        }
    }
}

fn createCandidateEntities(
    io: std.Io,
    alloc: std.mem.Allocator,
    domain_id: u32,
    role: common.fixture.WorkerRole,
    cb_ctx: *CallbackCtx,
) !ActiveEntities {
    const dpf = DDS.DomainParticipantFactory.get_instance();
    if (dpf.ptr == zzdds.dcps.NIL_PTR) return error.FactoryInitFailed;
    errdefer _ = DDS.DomainParticipantFactory.delete_instance();

    const dp = dpf.create_participant(domain_id, .{}, null, 0);
    if (dp.ptr == zzdds.dcps.NIL_PTR) return error.CreateParticipantFailed;
    errdefer {
        cb_ctx.quiesceBeforeDestroy();
        _ = dp.delete_contained_entities();
        _ = dpf.delete_participant(dp);
    }

    if (!probe_gen.zzest.ProbeTypeSupport.register(dp, common.fixture.TYPE_NAME, alloc)) {
        return error.RegisterTypeSupportFailed;
    }

    const topic = dp.create_topic(common.fixture.TOPIC_NAME, common.fixture.TYPE_NAME, .{}, null, 0);
    if (topic.ptr == zzdds.dcps.NIL_PTR) return error.CreateTopicFailed;

    const zdp = zzdds.asZzddsDomainParticipant(dp) orelse return error.ParticipantExtensionUnavailable;
    var p_guid: ZZDDS.RtpsGuid = .{ .value = @splat(0) };
    if (zdp.get_rtps_guid(&p_guid) != DDS.RETCODE_OK) return error.GetParticipantGuidFailed;

    // Configure endpoint QoS through zzdds Layer 1 qos_profiles (PR #283).
    const endpoint_qos = zzdds.qos_profiles.EndpointQos{
        .reliability = .RELIABLE_RELIABILITY_QOS,
        .durability = .VOLATILE_DURABILITY_QOS,
        .history_kind = .KEEP_LAST_HISTORY_QOS,
        .history_depth = 1,
    };
    try endpoint_qos.validate();

    // Record entity creation BEFORE create_*_ex so any synchronous in-creation
    // match callback preserves strict causal ordering (CREATED < MATCHED).
    cb_ctx.log.record(io, cb_ctx.entity_id, cb_ctx.generation, .EVT_ENTITY_CREATED, 0, null);

    var ep_guid: ZZDDS.RtpsGuid = .{ .value = @splat(0) };
    switch (role) {
        .writer => {
            const pub_ = dp.create_publisher(.{}, null, 0);
            if (pub_.ptr == zzdds.dcps.NIL_PTR) return error.CreatePublisherFailed;
            const zpub = zzdds.asZzddsPublisher(pub_) orelse return error.PublisherExtensionUnavailable;

            var dw_qos = zzdds.qos_profiles.defaultDataWriterQos();
            endpoint_qos.apply(&dw_qos);
            var rep_buf: [1]i16 = undefined;
            try endpoint_qos.applyRepresentation(&dw_qos, &rep_buf);

            const dw = zpub.create_datawriter_ex(topic, dw_qos, ZZDDS.dataWriterListenerEx(cb_ctx, .{
                .on_reader_match_changed = CallbackCtx.onReaderMatchChanged,
                .on_reliable_reader_ready = CallbackCtx.onReliableReaderReady,
            }), 0);
            if (dw.ptr == zzdds.dcps.NIL_PTR) return error.CreateDataWriterFailed;

            const zdw = zzdds.asZzddsDataWriter(dw) orelse return error.WriterExtensionUnavailable;
            if (zdw.get_rtps_guid(&ep_guid) != DDS.RETCODE_OK) return error.GetWriterGuidFailed;
            cb_ctx.zdw = zdw;
            cb_ctx.writer_ready.store(true, .release);
            resolvePending(cb_ctx.log, cb_ctx, .writer);
        },
        .reader => {
            const sub = dp.create_subscriber(.{}, null, 0);
            if (sub.ptr == zzdds.dcps.NIL_PTR) return error.CreateSubscriberFailed;
            const zsub = zzdds.asZzddsSubscriber(sub) orelse return error.SubscriberExtensionUnavailable;

            var dr_qos: DDS.DataReaderQos = .{};
            endpoint_qos.apply(&dr_qos);
            var rep_buf: [1]i16 = undefined;
            try endpoint_qos.applyRepresentation(&dr_qos, &rep_buf);

            const topic_desc = dp.lookup_topicdescription(common.fixture.TOPIC_NAME);
            if (topic_desc.ptr == zzdds.dcps.NIL_PTR) return error.LookupTopicDescriptionFailed;
            const dr = zsub.create_datareader_ex(topic_desc, dr_qos, ZZDDS.dataReaderListenerEx(cb_ctx, .{
                .on_writer_match_changed = CallbackCtx.onWriterMatchChanged,
                .on_reliable_writer_ready = CallbackCtx.onReliableWriterReady,
            }), 0);
            if (dr.ptr == zzdds.dcps.NIL_PTR) return error.CreateDataReaderFailed;

            const zdr = zzdds.asZzddsDataReader(dr) orelse return error.ReaderExtensionUnavailable;
            if (zdr.get_rtps_guid(&ep_guid) != DDS.RETCODE_OK) return error.GetReaderGuidFailed;
            cb_ctx.zdr = zdr;
            cb_ctx.reader_ready.store(true, .release);
            resolvePending(cb_ctx.log, cb_ctx, .reader);
        },
    }

    return .{
        .dpf = dpf,
        .dp = dp,
        .participant_guid = p_guid.value,
        .endpoint_guid = ep_guid.value,
        .entity_id = cb_ctx.entity_id,
        .generation = cb_ctx.generation,
        .role = role,
    };
}

fn resolvePending(log: *event_log.EventLog, cb_ctx: *CallbackCtx, role: common.fixture.WorkerRole) void {
    switch (role) {
        .writer => log.resolvePendingHandles(cb_ctx, CallbackCtx.lookupWriterPeer),
        .reader => log.resolvePendingHandles(cb_ctx, CallbackCtx.lookupReaderPeer),
    }
}

fn awaitStateCompletion(
    io: std.Io,
    log: *event_log.EventLog,
    cb_ctx: *CallbackCtx,
    role: common.fixture.WorkerRole,
    cmd: ipc.Command,
    hard_deadline_ns: u64,
) bool {
    if (cmd.delete_entities) return true;

    const state_deadline = std.math.add(
        u64,
        common.clock.monotonicNs(io),
        @as(u64, cmd.timeout_ms) * std.time.ns_per_ms,
    ) catch hard_deadline_ns;
    const deadline = @min(state_deadline, hard_deadline_ns);

    while (true) {
        resolvePending(log, cb_ctx, role);
        const m = log.matched_count.load(.acquire);
        const r = log.ready_count.load(.acquire);
        if (cmd.expected_peers > 0) {
            if (m >= cmd.expected_peers and r >= cmd.expected_peers) return true;
        } else {
            if (m == 0 and r == 0 and log.saw_not_ready.load(.acquire) and log.saw_unmatched.load(.acquire)) {
                return true;
            }
        }
        if (common.clock.monotonicNs(io) >= deadline) return false;
        common.clock.sleepNs(io, 10 * std.time.ns_per_ms);
    }
}

fn sendAck(
    conn: *platform.ipc.Conn,
    frame_buf: []u8,
    hdr: ipc.MessageHeader,
    status: ipc.AckStatus,
    io: std.Io,
    detail: []const u8,
    hard_deadline_ns: u64,
) !void {
    const ack = ipc.CommandAck{
        .header = hdr,
        .status = status,
        .local_monotonic_ns = common.clock.monotonicNs(io),
        .detail = try codec.makeBoundedStr(128, detail),
    };
    try codec.send(conn, io, frame_buf, .command_ack, ipc.CommandAck, &ack, common.clock.remainingMs(io, hard_deadline_ns));
}

fn connectWithRetry(io: std.Io, endpoint: []const u8, timeout_ms: u64) !platform.ipc.Conn {
    const add_ns = std.math.mul(u64, timeout_ms, std.time.ns_per_ms) catch std.math.maxInt(u64);
    const deadline = std.math.add(u64, common.clock.monotonicNs(io), add_ns) catch std.math.maxInt(u64);
    while (true) {
        if (platform.ipc.connect(endpoint)) |c| {
            return c;
        } else |err| {
            if (common.clock.monotonicNs(io) >= deadline) return err;
            common.clock.sleepNs(io, 20 * std.time.ns_per_ms);
        }
    }
}

fn parseArgsFromSlice(argv: []const []const u8) !Args {
    var ipc_endpoint: ?[]const u8 = null;
    var token: ?common.guid.Guid = null;
    var run_id: ?common.guid.Guid = null;
    var plan_hash: ?[32]u8 = null;
    var process_id: ?u32 = null;
    var role: ?common.fixture.WorkerRole = null;
    var domain_id: u32 = common.fixture.DEFAULT_DOMAIN_ID;

    var i: usize = 0;
    while (i < argv.len) : (i += 1) {
        const arg = argv[i];
        if (std.mem.eql(u8, arg, "--ipc")) {
            i += 1;
            if (i >= argv.len) return error.MissingIpc;
            ipc_endpoint = argv[i];
        } else if (std.mem.eql(u8, arg, "--token")) {
            i += 1;
            if (i >= argv.len) return error.MissingToken;
            token = try common.guid.parseHex(argv[i]);
        } else if (std.mem.eql(u8, arg, "--run-id")) {
            i += 1;
            if (i >= argv.len) return error.MissingRunId;
            run_id = try common.guid.parseHex(argv[i]);
        } else if (std.mem.eql(u8, arg, "--plan-hash")) {
            i += 1;
            if (i >= argv.len) return error.MissingPlanHash;
            const hex = argv[i];
            if (hex.len != 64) return error.InvalidPlanHash;
            var h: [32]u8 = undefined;
            _ = try std.fmt.hexToBytes(&h, hex);
            plan_hash = h;
        } else if (std.mem.eql(u8, arg, "--process-id")) {
            i += 1;
            if (i >= argv.len) return error.MissingProcessId;
            const pid = try std.fmt.parseInt(u32, argv[i], 10);
            if (pid == 0) return error.InvalidProcessId;
            process_id = pid;
        } else if (std.mem.eql(u8, arg, "--role")) {
            i += 1;
            if (i >= argv.len) return error.MissingRole;
            const v = argv[i];
            if (std.mem.eql(u8, v, "writer")) {
                role = .writer;
            } else if (std.mem.eql(u8, v, "reader")) {
                role = .reader;
            } else {
                return error.InvalidRole;
            }
        } else if (std.mem.eql(u8, arg, "--domain")) {
            i += 1;
            if (i >= argv.len) return error.MissingDomain;
            domain_id = try std.fmt.parseInt(u32, argv[i], 10);
        } else {
            return error.UnknownArg;
        }
    }

    return .{
        .ipc_endpoint = ipc_endpoint orelse return error.MissingIpc,
        .run_token = token orelse return error.MissingToken,
        .run_id = run_id orelse return error.MissingRunId,
        .plan_hash = plan_hash orelse return error.MissingPlanHash,
        .process_id = process_id orelse return error.MissingProcessId,
        .role = role orelse return error.MissingRole,
        .domain_id = domain_id,
    };
}

fn parseArgs(it: *std.process.Args.Iterator) !Args {
    var buf: [32][]const u8 = undefined;
    var n: usize = 0;
    while (it.next()) |arg| {
        if (n >= buf.len) return error.TooManyArgs;
        buf[n] = arg;
        n += 1;
    }
    return parseArgsFromSlice(buf[0..n]);
}

test "parseArgsFromSlice validates required flags and rejects bad inputs" {
    const testing = std.testing;
    const good = [_][]const u8{
        "--ipc",        "/tmp/zzest.sock",
        "--token",      "0102030405060708090a0b0c0d0e0f10",
        "--run-id",     "1112131415161718191a1b1c1d1e1f20",
        "--plan-hash",  "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f",
        "--process-id", "1",
        "--role",       "writer",
        "--domain",     "77",
    };
    const parsed = try parseArgsFromSlice(&good);
    try testing.expectEqualStrings("/tmp/zzest.sock", parsed.ipc_endpoint);
    try testing.expectEqual(@as(u32, 1), parsed.process_id);
    try testing.expectEqual(common.fixture.WorkerRole.writer, parsed.role);
    try testing.expectEqual(@as(u32, 77), parsed.domain_id);

    try testing.expectError(error.InvalidRole, parseArgsFromSlice(&.{
        "--ipc",        "/tmp/zzest.sock",
        "--token",      "0102030405060708090a0b0c0d0e0f10",
        "--run-id",     "1112131415161718191a1b1c1d1e1f20",
        "--plan-hash",  "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f",
        "--process-id", "1",
        "--role",       "invalid",
    }));
    try testing.expectError(error.InvalidProcessId, parseArgsFromSlice(&.{
        "--ipc",        "/tmp/zzest.sock",
        "--token",      "0102030405060708090a0b0c0d0e0f10",
        "--run-id",     "1112131415161718191a1b1c1d1e1f20",
        "--plan-hash",  "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f",
        "--process-id", "0",
        "--role",       "writer",
    }));
    try testing.expectError(error.MissingIpc, parseArgsFromSlice(&.{}));
}

test {
    _ = codec;
    _ = event_log;
}
