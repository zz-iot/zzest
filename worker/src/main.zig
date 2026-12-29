//! `zzest-worker` binary (build root #2, built against candidate `zzdds`).
//!
//! Connects to `zzest-node` over the `ZZST` local IPC channel, authenticates
//! via `HELLO` (run ID, token, plan hash, candidate label), creates real
//! candidate DDS entities with `create_datawriter_ex` / `create_datareader_ex`
//! (supporting persistent multi-state lifetimes, independent participant and
//! endpoint scaling, and post-measurement Probe exchange), captures causal
//! match/readiness/unmatch events with exact peer RTPS GUIDs into a bounded
//! preallocated log, and reports results on `FINALIZE`.

const std = @import("std");
const builtin = @import("builtin");
const zzdds = @import("zzdds");
const DDS = @import("zzdds_generated").DDS;
const ZZDDS = @import("zzdds_ext_generated").zzdds;
const probe_gen = @import("zzest_probe_gen");
const common = @import("zzest_common");
const platform = @import("zzest_platform");
const worker_options = @import("worker_options");
const codec = @import("ipc_codec.zig");
const event_log = @import("event_log.zig");
const workload = @import("workload.zig");
const ipc = codec.types;

const MAX_ENTITIES: usize = 64;

const Args = struct {
    ipc_endpoint: []const u8,
    run_token: common.guid.Guid,
    run_id: common.guid.Guid,
    plan_hash: [32]u8,
    process_id: u32,
    role: common.fixture.WorkerRole,
    domain_id: u32,
    event_buffer_bytes: u64 = 1024 * 1024,
    hard_timeout_ms: u64 = 120_000,
    entity_id_base: ?u32 = null,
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

const ActiveEndpoint = struct {
    entity_id: u32,
    generation: u32,
    participant_idx: usize = 0,
    participant_guid: common.guid.Guid,
    endpoint_guid: common.guid.Guid,
    cb_ctx: *CallbackCtx,
    pub_handle: ?DDS.Publisher = null,
    sub_handle: ?DDS.Subscriber = null,
    dw_handle: ?DDS.DataWriter = null,
    dr_handle: ?DDS.DataReader = null,
    probe_writer: ?probe_gen.zzest.ProbeDataWriter = null,
    probe_reader: ?probe_gen.zzest.ProbeDataReader = null,
    wl_writer: ?probe_gen.zzest.WorkloadSampleDataWriter = null,
    wl_reader: ?probe_gen.zzest.WorkloadSampleDataReader = null,
    keyed_wl_writer: ?probe_gen.zzest.KeyedWorkloadSampleDataWriter = null,
    keyed_wl_reader: ?probe_gen.zzest.KeyedWorkloadSampleDataReader = null,
};

const ActiveEntities = struct {
    alloc: std.mem.Allocator,
    factory: zzdds.DomainParticipantFactory,
    dpf: DDS.DomainParticipantFactory,
    participants: []DDS.DomainParticipant,
    topics: []DDS.Topic,
    p_guids: []common.guid.Guid,
    topic_name_buf: [129]u8 = @splat(0),
    topic_name_len: usize = 0,
    endpoints: []ActiveEndpoint,
    role: common.fixture.WorkerRole,
    use_workload_type: bool = false,
    use_keyed_workload_type: bool = false,
    reply_topic: ?DDS.Topic = null,
    reply_pub_handle: ?DDS.Publisher = null,
    reply_sub_handle: ?DDS.Subscriber = null,
    reply_dw_handle: ?DDS.DataWriter = null,
    reply_dr_handle: ?DDS.DataReader = null,
    reply_writer: ?probe_gen.zzest.WorkloadSampleDataWriter = null,
    reply_reader: ?probe_gen.zzest.WorkloadSampleDataReader = null,

    fn topicName(self: *const ActiveEntities) [:0]const u8 {
        return self.topic_name_buf[0..self.topic_name_len :0];
    }

    fn destroy(self: *ActiveEntities) void {
        for (self.endpoints) |ep| {
            ep.cb_ctx.quiesceBeforeDestroy();
        }
        for (self.participants) |dp| {
            destroyParticipantHandle(self.dpf, dp);
        }
        for (self.endpoints) |ep| {
            self.alloc.destroy(ep.cb_ctx);
        }
        self.alloc.free(self.endpoints);
        self.alloc.free(self.p_guids);
        self.alloc.free(self.topics);
        self.alloc.free(self.participants);
        self.factory.deinit();
    }
};

fn destroyParticipantHandle(dpf: DDS.DomainParticipantFactory, dp: DDS.DomainParticipant) void {
    if (dp.ptr != zzdds.dcps.NIL_PTR) {
        _ = dp.delete_contained_entities();
        _ = dpf.delete_participant(dp);
    }
}

fn resolveAllPending(entities: *?ActiveEntities, log: *event_log.EventLog) void {
    const active = if (entities.*) |*e| e else return;
    for (active.endpoints) |ep| {
        switch (active.role) {
            .writer => log.resolvePendingHandlesForEntity(ep.entity_id, ep.cb_ctx, CallbackCtx.lookupWriterPeer),
            .reader => log.resolvePendingHandlesForEntity(ep.entity_id, ep.cb_ctx, CallbackCtx.lookupReaderPeer),
        }
    }
}

fn teardownEntities(entities: *?ActiveEntities, log: *event_log.EventLog, io: std.Io, record_deleted: bool) void {
    if (entities.*) |*e| {
        resolveAllPending(entities, log);
        var deleted_ids: [MAX_ENTITIES]u32 = undefined;
        var deleted_gens: [MAX_ENTITIES]u32 = undefined;
        const count = @min(e.endpoints.len, MAX_ENTITIES);
        for (0..count) |i| {
            deleted_ids[i] = e.endpoints[i].entity_id;
            deleted_gens[i] = e.endpoints[i].generation;
        }
        e.destroy();
        entities.* = null;
        log.resetLiveCounts();
        if (record_deleted) {
            for (0..count) |i| {
                log.record(io, deleted_ids[i], deleted_gens[i], .EVT_ENTITY_DELETED, 0, null);
            }
        }
    }
}

fn removeEndpointsKeepParticipants(active: *ActiveEntities, log: *event_log.EventLog, io: std.Io, record_deleted: bool) void {
    for (active.endpoints) |ep| {
        switch (active.role) {
            .writer => log.resolvePendingHandlesForEntity(ep.entity_id, ep.cb_ctx, CallbackCtx.lookupWriterPeer),
            .reader => log.resolvePendingHandlesForEntity(ep.entity_id, ep.cb_ctx, CallbackCtx.lookupReaderPeer),
        }
    }
    var deleted_ids: [MAX_ENTITIES]u32 = undefined;
    var deleted_gens: [MAX_ENTITIES]u32 = undefined;
    const count = @min(active.endpoints.len, MAX_ENTITIES);
    for (0..count) |i| {
        deleted_ids[i] = active.endpoints[i].entity_id;
        deleted_gens[i] = active.endpoints[i].generation;
    }
    for (active.endpoints) |ep| {
        ep.cb_ctx.quiesceBeforeDestroy();
        const dp = active.participants[ep.participant_idx];
        if (ep.pub_handle) |pub_h| {
            if (ep.dw_handle) |dw_h| _ = pub_h.delete_datawriter(dw_h);
            _ = dp.delete_publisher(pub_h);
        }
        if (ep.sub_handle) |sub_h| {
            if (ep.dr_handle) |dr_h| _ = sub_h.delete_datareader(dr_h);
            _ = dp.delete_subscriber(sub_h);
        }
    }
    for (active.endpoints) |ep| {
        active.alloc.destroy(ep.cb_ctx);
    }
    active.alloc.free(active.endpoints);
    active.endpoints = &.{};
    if (active.participants.len > 0) {
        const dp0 = active.participants[0];
        if (active.reply_pub_handle) |pub_h| {
            if (active.reply_dw_handle) |dw_h| _ = pub_h.delete_datawriter(dw_h);
            _ = dp0.delete_publisher(pub_h);
        }
        if (active.reply_sub_handle) |sub_h| {
            if (active.reply_dr_handle) |dr_h| _ = sub_h.delete_datareader(dr_h);
            _ = dp0.delete_subscriber(sub_h);
        }
        if (active.reply_topic) |t| _ = dp0.delete_topic(t);
    }
    active.reply_topic = null;
    active.reply_pub_handle = null;
    active.reply_sub_handle = null;
    active.reply_dw_handle = null;
    active.reply_dr_handle = null;
    active.reply_writer = null;
    active.reply_reader = null;
    log.resetLiveCounts();
    if (record_deleted) {
        for (0..count) |i| {
            log.record(io, deleted_ids[i], deleted_gens[i], .EVT_ENTITY_DELETED, 0, null);
        }
    }
}

fn updatePartitions(active: *ActiveEntities, partitions_wire: []const u8) !void {
    var part_zbuf: [272]u8 = undefined;
    var part_ptrs: [16][*:0]const u8 = undefined;
    const part_qos = populatePartitionQos(partitions_wire, &part_zbuf, &part_ptrs);

    for (active.endpoints) |ep| {
        switch (active.role) {
            .writer => {
                const pub_h = ep.pub_handle orelse return error.MissingPublisher;
                const pub_qos: DDS.PublisherQos = .{ .partition = part_qos };
                if (pub_h.set_qos(pub_qos) != DDS.RETCODE_OK) return error.SetPublisherQosFailed;
            },
            .reader => {
                const sub_h = ep.sub_handle orelse return error.MissingSubscriber;
                const sub_qos: DDS.SubscriberQos = .{ .partition = part_qos };
                if (sub_h.set_qos(sub_qos) != DDS.RETCODE_OK) return error.SetSubscriberQosFailed;
            },
        }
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

    // Local maximum runtime watchdog (spec §10).
    const hard_ns = std.math.mul(u64, @max(args.hard_timeout_ms, 5_000), std.time.ns_per_ms) catch std.math.maxInt(u64);
    const hard_deadline_ns = std.math.add(u64, common.clock.monotonicNs(io), hard_ns) catch std.math.maxInt(u64);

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
    log.setBudgetBytes(args.event_buffer_bytes);

    const entity_id_base: u32 = args.entity_id_base orelse switch (args.role) {
        .writer => common.fixture.WRITER_ENTITY_ID,
        .reader => common.fixture.READER_ENTITY_ID,
    };
    const expected_idl_role: ipc.RoleKind = switch (args.role) {
        .writer => .ROLE_WRITER,
        .reader => .ROLE_READER,
    };

    var entities: ?ActiveEntities = null;
    defer teardownEntities(&entities, &log, io, false);

    var recorded_identities: ipc.EntityIdentitySeq = .{};
    var recorded_workloads: ipc.WorkloadStateResultSeq = .{};
    var generation: u32 = 0;
    var probe_sent: u32 = 0;
    var probe_received: u32 = 0;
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
            cmd.header.protocol_minor != common.frame.PROTOCOL_MINOR or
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
                const apply_start_ns = common.clock.monotonicNs(io);
                if (cmd.mutate) {
                    if (cmd.mutation_kind == common.fixture.MUTATION_CREATE_PARTICIPANTS) {
                        if (entities != null) {
                            try sendAck(&conn, frame_buf, cmd.header, .ACK_REJECTED, io, "participants already exist", hard_deadline_ns);
                            continue;
                        }
                        entities = createParticipantsOnly(alloc, args.domain_id, args.role, cmd) catch |err| {
                            try sendAck(&conn, frame_buf, cmd.header, .ACK_FAILED, io, @errorName(err), hard_deadline_ns);
                            return err;
                        };
                    } else if (cmd.mutation_kind == common.fixture.MUTATION_ADD_ENDPOINTS) {
                        const active = if (entities) |*e| e else {
                            try sendAck(&conn, frame_buf, cmd.header, .ACK_REJECTED, io, "participants not created", hard_deadline_ns);
                            continue;
                        };
                        if (active.endpoints.len > 0) {
                            try sendAck(&conn, frame_buf, cmd.header, .ACK_REJECTED, io, "endpoints already exist", hard_deadline_ns);
                            continue;
                        }
                        generation += 1;
                        addEndpointsToParticipants(io, alloc, active, entity_id_base, generation, cmd, &log) catch |err| {
                            try sendAck(&conn, frame_buf, cmd.header, .ACK_FAILED, io, @errorName(err), hard_deadline_ns);
                            return err;
                        };
                        for (active.endpoints) |ep| {
                            recorded_identities.append(.{
                                .entity_id = ep.entity_id,
                                .generation = ep.generation,
                                .role = expected_idl_role,
                                .participant_guid = .{ .value = ep.participant_guid },
                                .endpoint_guid = .{ .value = ep.endpoint_guid },
                                .topic_name = try codec.makeBoundedStr(128, active.topicName()),
                            }) catch {};
                        }
                    } else if (cmd.mutation_kind == common.fixture.MUTATION_REMOVE_ENDPOINTS) {
                        const active = if (entities) |*e| e else {
                            try sendAck(&conn, frame_buf, cmd.header, .ACK_REJECTED, io, "no participants", hard_deadline_ns);
                            continue;
                        };
                        if (active.endpoints.len == 0) {
                            try sendAck(&conn, frame_buf, cmd.header, .ACK_REJECTED, io, "no endpoints to remove", hard_deadline_ns);
                            continue;
                        }
                        removeEndpointsKeepParticipants(active, &log, io, true);
                    } else if (cmd.mutation_kind == common.fixture.MUTATION_UPDATE_PARTITIONS) {
                        const active = if (entities) |*e| e else {
                            try sendAck(&conn, frame_buf, cmd.header, .ACK_REJECTED, io, "no participants", hard_deadline_ns);
                            continue;
                        };
                        if (active.endpoints.len == 0) {
                            try sendAck(&conn, frame_buf, cmd.header, .ACK_REJECTED, io, "no endpoints for partition update", hard_deadline_ns);
                            continue;
                        }
                        updatePartitions(active, cmd.partitions.slice()) catch |err| {
                            try sendAck(&conn, frame_buf, cmd.header, .ACK_FAILED, io, @errorName(err), hard_deadline_ns);
                            return err;
                        };
                    } else if (!cmd.delete_entities) {
                        if (entities != null) {
                            try sendAck(&conn, frame_buf, cmd.header, .ACK_REJECTED, io, "entities already exist", hard_deadline_ns);
                            continue;
                        }
                        generation += 1;
                        const created = createCandidateEntities(io, alloc, args.domain_id, args.role, entity_id_base, generation, cmd, &log) catch |err| {
                            try sendAck(&conn, frame_buf, cmd.header, .ACK_FAILED, io, @errorName(err), hard_deadline_ns);
                            return err;
                        };
                        entities = created;
                        for (created.endpoints) |ep| {
                            recorded_identities.append(.{
                                .entity_id = ep.entity_id,
                                .generation = ep.generation,
                                .role = expected_idl_role,
                                .participant_guid = .{ .value = ep.participant_guid },
                                .endpoint_guid = .{ .value = ep.endpoint_guid },
                                .topic_name = try codec.makeBoundedStr(128, created.topicName()),
                            }) catch {};
                        }
                    } else {
                        if (entities != null) {
                            teardownEntities(&entities, &log, io, true);
                        } else {
                            try sendAck(&conn, frame_buf, cmd.header, .ACK_REJECTED, io, "no entities to delete", hard_deadline_ns);
                            continue;
                        }
                    }
                }

                phase = .applied;
                try sendAck(&conn, frame_buf, cmd.header, .ACK_APPLIED, io, "applied", hard_deadline_ns);

                // For TRANSIENT_LOCAL catch-up readers, observe samples immediately
                // after entity creation so catchup_first_ns/catchup_complete_ns are
                // not delayed by awaitStateCompletion's 10ms readiness polling.
                var ok = true;
                const is_catchup_reader = cmd.workload_kind == workload.WORKLOAD_TL_CATCHUP and args.role == .reader;
                if (is_catchup_reader) {
                    if (entities) |*active| {
                        const wl_deadline = @min(
                            std.math.add(u64, apply_start_ns, @as(u64, cmd.timeout_ms) * std.time.ns_per_ms) catch hard_deadline_ns,
                            hard_deadline_ns,
                        );
                        const outcome: workload.RunOutcome = executeWorkloadState(io, alloc, active, args.process_id, apply_start_ns, cmd, wl_deadline) catch .{
                            .ok = false,
                            .result = .{
                                .state_id = cmd.header.state_id,
                                .occurrence_epoch = cmd.header.occurrence_epoch,
                                .workload_kind = cmd.workload_kind,
                                .payload_bytes = cmd.workload_payload_bytes,
                            },
                        };
                        recorded_workloads.append(outcome.result) catch {
                            ok = false;
                        };
                        if (!outcome.ok) ok = false;
                    }
                    if (!awaitStateCompletion(io, &log, &entities, cmd, hard_deadline_ns)) ok = false;
                    resolveAllPending(&entities, &log);
                } else {
                    // Wait for this state's local completion condition, clamped to hard_deadline_ns.
                    ok = awaitStateCompletion(io, &log, &entities, cmd, hard_deadline_ns);
                    resolveAllPending(&entities, &log);

                    // Execute optional M6 data-plane workload after graph readiness.
                    if (ok and cmd.workload_kind != workload.WORKLOAD_NONE) {
                        if (entities) |*active| {
                            const wl_deadline = @min(
                                std.math.add(u64, apply_start_ns, @as(u64, cmd.timeout_ms) * std.time.ns_per_ms) catch hard_deadline_ns,
                                hard_deadline_ns,
                            );
                            const outcome: workload.RunOutcome = executeWorkloadState(io, alloc, active, args.process_id, apply_start_ns, cmd, wl_deadline) catch .{
                                .ok = false,
                                .result = .{
                                    .state_id = cmd.header.state_id,
                                    .occurrence_epoch = cmd.header.occurrence_epoch,
                                    .workload_kind = cmd.workload_kind,
                                    .payload_bytes = cmd.workload_payload_bytes,
                                },
                            };
                            recorded_workloads.append(outcome.result) catch {
                                ok = false;
                            };
                            if (!outcome.ok) ok = false;
                        }
                    }
                }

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
                resolveAllPending(&entities, &log);
                // Keep active_epoch in the event log with state_id=0 so any
                // between-state callbacks are attributed to the exact boundary
                // immediately following `active_epoch` (even across silent states).
                log.setStateBoundary(0, active_epoch);
                active_state_id = 0;
                active_epoch = 0;
                phase = .idle;
                try sendAck(&conn, frame_buf, cmd.header, .ACK_APPLIED, io, "ended", hard_deadline_ns);
            },
            .CMD_PROBE => {
                // Spec A14: post-measurement Probe sample exchange runs strictly
                // outside any measured state (phase == .idle) and does not emit
                // discovery events.
                if (phase != .idle) {
                    try sendAck(&conn, frame_buf, cmd.header, .ACK_REJECTED, io, "probe requires idle phase", hard_deadline_ns);
                    continue;
                }
                const res = executeProbeExchange(io, &entities, cmd.timeout_ms, hard_deadline_ns);
                probe_sent += res.sent;
                probe_received += res.received;
                const status: ipc.AckStatus = if (res.ok) .ACK_APPLIED else .ACK_FAILED;
                try sendAck(&conn, frame_buf, cmd.header, status, io, if (res.ok) "probe_ok" else "probe_timeout", hard_deadline_ns);
            },
            .CMD_SNAPSHOT, .CMD_FINALIZE => {
                const is_finalize = (cmd.kind == .CMD_FINALIZE);
                if (is_finalize) {
                    teardownEntities(&entities, &log, io, false);
                }

                const rep = try alloc.create(ipc.WorkerReport);
                defer alloc.destroy(rep);
                rep.* = .{
                    .header = cmd.header,
                    .candidate_version = try codec.makeBoundedStr(128, worker_options.candidate_label),
                    .worker_build_mode = try codec.makeBoundedStr(32, @tagName(builtin.mode)),
                    .clock_source = try codec.makeBoundedStr(64, clock_info.source),
                    .clock_resolution_ns = clock_info.resolution_ns,
                    .wall_start_unix_ns = wall_start_ns,
                    .dropped_events = 0,
                    .underflow_anomalies = log.underflowCount(),
                    .probe_sent = probe_sent,
                    .probe_received = probe_received,
                };
                for (recorded_identities.slice()) |id| {
                    try rep.entities.append(id);
                }
                for (recorded_workloads.slice()) |wl| {
                    rep.workloads.append(wl) catch {};
                }
                rep.dropped_events = log.exportInto(&rep.events);

                try codec.send(&conn, io, frame_buf, .worker_report, ipc.WorkerReport, rep, common.clock.remainingMs(io, hard_deadline_ns));
                if (is_finalize) return 0;
            },
            .CMD_CANCEL => {
                teardownEntities(&entities, &log, io, false);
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

/// Populates `participants[0..p_count]` using `backend`, incrementing
/// `created_dps.*` immediately after each valid participant is stored (before
/// `postCreate` can fail) so `errdefer` cleanup only ever touches valid handles.
fn initParticipantSlots(
    comptime Backend: type,
    backend: *Backend,
    participants: []Backend.Participant,
    created_dps: *usize,
) !void {
    for (0..participants.len) |pi| {
        const dp = try backend.createParticipant(pi);
        participants[pi] = dp;
        created_dps.* += 1;
        try backend.postCreateParticipant(pi, dp);
    }
}

fn destroyParticipantSlots(
    comptime Backend: type,
    backend: *Backend,
    participants: []const Backend.Participant,
    created_dps: usize,
) void {
    for (participants[0..created_dps]) |dp| {
        backend.destroyParticipant(dp);
    }
}

fn populatePartitionQos(
    raw_wire: []const u8,
    zbuf: *[272]u8,
    ptrs: *[16][*:0]const u8,
) DDS.PartitionQosPolicy {
    if (raw_wire.len == 0) return .{};
    var count: usize = 0;
    var off: usize = 0;
    var it = std.mem.splitScalar(u8, raw_wire, '\n');
    while (it.next()) |seg| {
        if (count >= ptrs.len) break;
        if (off + seg.len + 1 > zbuf.len) break;
        @memcpy(zbuf[off .. off + seg.len], seg);
        zbuf[off + seg.len] = 0;
        ptrs[count] = @ptrCast(&zbuf[off]);
        off += seg.len + 1;
        count += 1;
    }
    return .{
        .name = .{
            ._maximum = @intCast(count),
            ._length = @intCast(count),
            ._buffer = if (count > 0) @ptrCast(ptrs) else null,
            ._release = false,
        },
    };
}

fn createParticipantsOnly(
    alloc: std.mem.Allocator,
    domain_id: u32,
    role: common.fixture.WorkerRole,
    cmd: ipc.Command,
) !ActiveEntities {
    const p_count: usize = if (cmd.participant_count == 0) 1 else @min(@as(usize, cmd.participant_count), MAX_ENTITIES);
    const topic_slice = if (cmd.topic_name.len > 0) cmd.topic_name.slice() else common.fixture.TOPIC_NAME;
    var topic_buf: [129]u8 = @splat(0);
    const tlen = @min(topic_slice.len, 128);
    @memcpy(topic_buf[0..tlen], topic_slice[0..tlen]);
    topic_buf[tlen] = 0;
    const topic_name: [:0]const u8 = topic_buf[0..tlen :0];

    var factory = try zzdds.createFactory();
    errdefer factory.deinit();
    const dpf = factory.toDDSFactory();
    const zdpf = factory.toZZDDSFactory();

    const participants = try alloc.alloc(DDS.DomainParticipant, p_count);
    errdefer alloc.free(participants);
    var created_dps: usize = 0;
    const topics = try alloc.alloc(DDS.Topic, p_count);
    errdefer alloc.free(topics);
    const p_guids = try alloc.alloc(common.guid.Guid, p_count);
    errdefer alloc.free(p_guids);

    const broker_addr = cmd.broker_address.slice();
    const domain_tag = cmd.domain_tag.slice();
    const use_custom_cfg = cmd.discovery_kind != 0 or
        cmd.has_peer_discovery or
        cmd.has_multicast or
        cmd.has_broker_enabled or
        broker_addr.len > 0 or
        cmd.broker_view != 0 or
        cmd.broker_startup != 0 or
        cmd.lease_duration_ms > 0 or
        cmd.announcement_period_ms > 0 or
        cmd.has_initial_burst_extra_count or
        cmd.initial_burst_period_ms > 0 or
        cmd.has_shmem_enabled or
        cmd.fragment_size > 0 or
        cmd.udp_recv_buffer_size > 0 or
        cmd.udp_send_buffer_size > 0 or
        cmd.has_tcp_enabled or
        cmd.tcp_bind_address.len > 0 or
        domain_tag.len > 0;

    const RealParticipantBackend = struct {
        pub const Participant = DDS.DomainParticipant;

        alloc: std.mem.Allocator,
        domain_id: u32,
        dpf: DDS.DomainParticipantFactory,
        zdpf: ZZDDS.DomainParticipantFactory,
        cmd: ipc.Command,
        topic_name: [:0]const u8,
        broker_addr: []const u8,
        domain_tag: []const u8,
        use_custom_cfg: bool,
        topics: []DDS.Topic,
        p_guids: []common.guid.Guid,

        pub fn createParticipant(self: *@This(), _: usize) !DDS.DomainParticipant {
            const dp = if (self.use_custom_cfg) blk: {
                var cfg: ZZDDS.DomainParticipantConfig = std.mem.zeroes(ZZDDS.DomainParticipantConfig);
                _ = self.zdpf.get_default_participant_config(&cfg);
                const orig_addrs = cfg.discovery.broker.addresses;
                const orig_tag = cfg.domain.tag;
                const orig_tcp_bind = cfg.transport.tcp.bind_address;
                defer {
                    cfg.discovery.broker.addresses = orig_addrs;
                    cfg.domain.tag = orig_tag;
                    cfg.transport.tcp.bind_address = orig_tcp_bind;
                    cfg.deinit(std.heap.c_allocator);
                }

                cfg.discovery.kind = switch (self.cmd.discovery_kind) {
                    0 => .DISCOVERY_SPDP,
                    1 => .DISCOVERY_BROKER,
                    else => return error.InvalidDiscoveryKind,
                };
                if (self.cmd.has_peer_discovery) cfg.discovery.peer_discovery_enabled = self.cmd.peer_discovery_enabled;
                if (self.cmd.has_multicast) cfg.discovery.multicast_enabled = self.cmd.multicast_enabled;
                if (self.cmd.has_broker_enabled) cfg.discovery.broker.enabled = self.cmd.broker_enabled;
                cfg.discovery.broker.view = switch (self.cmd.broker_view) {
                    0 => .BROKER_VIEW_ALL,
                    1 => .BROKER_VIEW_TOPIC_CANDIDATES,
                    2 => .BROKER_VIEW_TOPIC_PARTITION_CANDIDATES,
                    else => return error.InvalidBrokerView,
                };
                cfg.discovery.broker.startup = switch (self.cmd.broker_startup) {
                    0 => .BROKER_ALLOW_DEGRADED,
                    1 => .BROKER_REQUIRE_READY,
                    else => return error.InvalidBrokerStartup,
                };

                var addr_zbuf: [257]u8 = undefined;
                var addr_ptrs: [1][*:0]const u8 = undefined;
                if (self.broker_addr.len > 0) {
                    if (self.broker_addr.len >= addr_zbuf.len) return error.BrokerAddressTooLong;
                    @memcpy(addr_zbuf[0..self.broker_addr.len], self.broker_addr);
                    addr_zbuf[self.broker_addr.len] = 0;
                    addr_ptrs[0] = @ptrCast(&addr_zbuf);
                    cfg.discovery.broker.addresses = .{
                        ._maximum = 1,
                        ._length = 1,
                        ._buffer = @ptrCast(&addr_ptrs),
                        ._release = false,
                    };
                }

                var tag_zbuf: [129]u8 = undefined;
                if (self.domain_tag.len > 0) {
                    if (self.domain_tag.len >= tag_zbuf.len) return error.DomainTagTooLong;
                    @memcpy(tag_zbuf[0..self.domain_tag.len], self.domain_tag);
                    tag_zbuf[self.domain_tag.len] = 0;
                    cfg.domain.tag = tag_zbuf[0..self.domain_tag.len :0];
                }

                if (self.cmd.lease_duration_ms > 0) cfg.participant.lease_duration_ms = self.cmd.lease_duration_ms;
                if (self.cmd.announcement_period_ms > 0) cfg.participant.announcement_period_ms = self.cmd.announcement_period_ms;
                if (self.cmd.has_initial_burst_extra_count) cfg.participant.initial_burst_extra_count = self.cmd.initial_burst_extra_count;
                if (self.cmd.initial_burst_period_ms > 0) cfg.participant.initial_burst_period_ms = self.cmd.initial_burst_period_ms;
                if (self.cmd.has_shmem_enabled) cfg.transport.shmem.enabled = self.cmd.shmem_enabled;
                if (self.cmd.fragment_size > 0) cfg.rtps.fragment_size = self.cmd.fragment_size;
                if (self.cmd.udp_recv_buffer_size > 0) cfg.transport.udp.recv_buffer_size = self.cmd.udp_recv_buffer_size;
                if (self.cmd.udp_send_buffer_size > 0) cfg.transport.udp.send_buffer_size = self.cmd.udp_send_buffer_size;
                if (self.cmd.has_tcp_enabled) cfg.transport.tcp.enabled = self.cmd.tcp_enabled;
                var tcp_bind_zbuf: [129]u8 = undefined;
                const tcp_bind = self.cmd.tcp_bind_address.slice();
                if (tcp_bind.len > 0) {
                    if (tcp_bind.len >= tcp_bind_zbuf.len) return error.TcpBindAddressTooLong;
                    @memcpy(tcp_bind_zbuf[0..tcp_bind.len], tcp_bind);
                    tcp_bind_zbuf[tcp_bind.len] = 0;
                    cfg.transport.tcp.bind_address = tcp_bind_zbuf[0..tcp_bind.len :0];
                }

                break :blk self.zdpf.create_participant_ex(self.domain_id, .{}, null, 0, cfg);
            } else self.dpf.create_participant(self.domain_id, .{}, null, 0);
            if (dp.ptr == zzdds.dcps.NIL_PTR) return error.CreateParticipantFailed;
            return dp;
        }

        pub fn postCreateParticipant(self: *@This(), pi: usize, dp: DDS.DomainParticipant) !void {
            if (self.cmd.use_keyed_workload_type) {
                if (!probe_gen.zzest.KeyedWorkloadSampleTypeSupport.register(dp, common.fixture.KEYED_WORKLOAD_TYPE_NAME, self.alloc)) {
                    return error.RegisterTypeSupportFailed;
                }
                const topic = dp.create_topic(self.topic_name, common.fixture.KEYED_WORKLOAD_TYPE_NAME, .{}, null, 0);
                if (topic.ptr == zzdds.dcps.NIL_PTR) return error.CreateTopicFailed;
                self.topics[pi] = topic;
            } else if (self.cmd.use_workload_type) {
                if (!probe_gen.zzest.WorkloadSampleTypeSupport.register(dp, common.fixture.WORKLOAD_TYPE_NAME, self.alloc)) {
                    return error.RegisterTypeSupportFailed;
                }
                const topic = dp.create_topic(self.topic_name, common.fixture.WORKLOAD_TYPE_NAME, .{}, null, 0);
                if (topic.ptr == zzdds.dcps.NIL_PTR) return error.CreateTopicFailed;
                self.topics[pi] = topic;
            } else {
                if (!probe_gen.zzest.ProbeTypeSupport.register(dp, common.fixture.TYPE_NAME, self.alloc)) {
                    return error.RegisterTypeSupportFailed;
                }
                const topic = dp.create_topic(self.topic_name, common.fixture.TYPE_NAME, .{}, null, 0);
                if (topic.ptr == zzdds.dcps.NIL_PTR) return error.CreateTopicFailed;
                self.topics[pi] = topic;
            }

            const zdp = zzdds.asZzddsDomainParticipant(dp) orelse return error.ParticipantExtensionUnavailable;
            var pg: ZZDDS.RtpsGuid = .{ .value = @splat(0) };
            if (zdp.get_rtps_guid(&pg) != DDS.RETCODE_OK) return error.GetParticipantGuidFailed;
            self.p_guids[pi] = pg.value;
        }

        pub fn destroyParticipant(self: *@This(), dp: DDS.DomainParticipant) void {
            destroyParticipantHandle(self.dpf, dp);
        }
    };

    var dp_backend = RealParticipantBackend{
        .alloc = alloc,
        .domain_id = domain_id,
        .dpf = dpf,
        .zdpf = zdpf,
        .cmd = cmd,
        .topic_name = topic_name,
        .broker_addr = broker_addr,
        .domain_tag = domain_tag,
        .use_custom_cfg = use_custom_cfg,
        .topics = topics,
        .p_guids = p_guids,
    };

    errdefer destroyParticipantSlots(RealParticipantBackend, &dp_backend, participants, created_dps);
    try initParticipantSlots(RealParticipantBackend, &dp_backend, participants, &created_dps);

    return .{
        .alloc = alloc,
        .factory = factory,
        .dpf = dpf,
        .participants = participants,
        .topics = topics,
        .p_guids = p_guids,
        .topic_name_buf = topic_buf,
        .topic_name_len = tlen,
        .endpoints = &.{},
        .role = role,
        .use_workload_type = cmd.use_workload_type,
        .use_keyed_workload_type = cmd.use_keyed_workload_type,
    };
}

fn addEndpointsToParticipants(
    io: std.Io,
    alloc: std.mem.Allocator,
    active: *ActiveEntities,
    entity_id_base: u32,
    generation: u32,
    cmd: ipc.Command,
    log: *event_log.EventLog,
) !void {
    const p_count = active.participants.len;
    if (p_count == 0) return error.NoParticipant;
    const e_count: usize = if (cmd.entity_count == 0) 1 else @min(@as(usize, cmd.entity_count), MAX_ENTITIES);
    const hist_depth: i32 = if (cmd.history_depth == 0) 1 else @intCast(@min(cmd.history_depth, 1024));
    const topic_name = active.topicName();

    const endpoints = try alloc.alloc(ActiveEndpoint, e_count);
    errdefer alloc.free(endpoints);
    var created_eps: usize = 0;

    errdefer {
        for (endpoints[0..created_eps]) |ep| {
            ep.cb_ctx.quiesceBeforeDestroy();
            const dp = active.participants[ep.participant_idx];
            if (ep.pub_handle) |pub_h| {
                if (ep.dw_handle) |dw_h| _ = pub_h.delete_datawriter(dw_h);
                _ = dp.delete_publisher(pub_h);
            }
            if (ep.sub_handle) |sub_h| {
                if (ep.dr_handle) |dr_h| _ = sub_h.delete_datareader(dr_h);
                _ = dp.delete_subscriber(sub_h);
            }
            alloc.destroy(ep.cb_ctx);
        }
    }

    // Configure endpoint QoS through zzdds Layer 1 qos_profiles.
    const inst_cap: i32 = @intCast(@min(@max(@max(cmd.max_instances, cmd.workload_instance_count), 1), 4096));
    const per_inst_cap: i32 = @max(hist_depth * 2, 64);
    const total_cap: i32 = @max(@max(per_inst_cap, inst_cap), @min(inst_cap *| hist_depth *| 2, 65536));
    const endpoint_qos = zzdds.qos_profiles.EndpointQos{
        .reliability = if (cmd.best_effort) .BEST_EFFORT_RELIABILITY_QOS else .RELIABLE_RELIABILITY_QOS,
        .durability = if (cmd.transient_local) .TRANSIENT_LOCAL_DURABILITY_QOS else .VOLATILE_DURABILITY_QOS,
        .history_kind = .KEEP_LAST_HISTORY_QOS,
        .history_depth = hist_depth,
        .max_samples = total_cap,
        .max_instances = inst_cap,
        .max_samples_per_instance = per_inst_cap,
    };
    try endpoint_qos.validate();

    var part_zbuf: [272]u8 = undefined;
    var part_ptrs: [16][*:0]const u8 = undefined;
    const part_qos = populatePartitionQos(cmd.partitions.slice(), &part_zbuf, &part_ptrs);

    for (0..e_count) |ei| {
        const pi = ei % p_count;
        const dp = active.participants[pi];
        const topic = active.topics[pi];
        const eid = entity_id_base + @as(u32, @intCast(ei));

        const cb_ctx = try alloc.create(CallbackCtx);
        errdefer alloc.destroy(cb_ctx);
        cb_ctx.* = .{
            .io = io,
            .log = log,
            .entity_id = eid,
            .generation = generation,
        };

        // Record entity creation BEFORE create_*_ex so any synchronous in-creation
        // match callback preserves strict causal ordering (CREATED < MATCHED).
        log.record(io, eid, generation, .EVT_ENTITY_CREATED, 0, null);

        var ep_guid: ZZDDS.RtpsGuid = .{ .value = @splat(0) };
        var pub_handle: ?DDS.Publisher = null;
        var sub_handle: ?DDS.Subscriber = null;
        var dw_handle: ?DDS.DataWriter = null;
        var dr_handle: ?DDS.DataReader = null;
        var probe_writer: ?probe_gen.zzest.ProbeDataWriter = null;
        var probe_reader: ?probe_gen.zzest.ProbeDataReader = null;
        var wl_writer: ?probe_gen.zzest.WorkloadSampleDataWriter = null;
        var wl_reader: ?probe_gen.zzest.WorkloadSampleDataReader = null;
        var keyed_wl_writer: ?probe_gen.zzest.KeyedWorkloadSampleDataWriter = null;
        var keyed_wl_reader: ?probe_gen.zzest.KeyedWorkloadSampleDataReader = null;

        switch (active.role) {
            .writer => {
                const pub_qos: DDS.PublisherQos = .{ .partition = part_qos };
                const pub_ = dp.create_publisher(pub_qos, null, 0);
                if (pub_.ptr == zzdds.dcps.NIL_PTR) return error.CreatePublisherFailed;
                pub_handle = pub_;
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
                dw_handle = dw;

                const zdw = zzdds.asZzddsDataWriter(dw) orelse return error.WriterExtensionUnavailable;
                if (zdw.get_rtps_guid(&ep_guid) != DDS.RETCODE_OK) return error.GetWriterGuidFailed;
                cb_ctx.zdw = zdw;
                cb_ctx.writer_ready.store(true, .release);
                if (cmd.use_keyed_workload_type) {
                    keyed_wl_writer = probe_gen.zzest.KeyedWorkloadSampleDataWriter.init(dw, alloc);
                } else if (cmd.use_workload_type) {
                    wl_writer = probe_gen.zzest.WorkloadSampleDataWriter.init(dw, alloc);
                } else {
                    probe_writer = probe_gen.zzest.ProbeDataWriter.init(dw, alloc);
                }
                log.resolvePendingHandlesForEntity(eid, cb_ctx, CallbackCtx.lookupWriterPeer);
            },
            .reader => {
                const sub_qos: DDS.SubscriberQos = .{ .partition = part_qos };
                const sub = dp.create_subscriber(sub_qos, null, 0);
                if (sub.ptr == zzdds.dcps.NIL_PTR) return error.CreateSubscriberFailed;
                sub_handle = sub;
                const zsub = zzdds.asZzddsSubscriber(sub) orelse return error.SubscriberExtensionUnavailable;

                var dr_qos: DDS.DataReaderQos = .{};
                endpoint_qos.apply(&dr_qos);
                var rep_buf: [1]i16 = undefined;
                try endpoint_qos.applyRepresentation(&dr_qos, &rep_buf);

                const topic_desc = dp.lookup_topicdescription(topic_name);
                if (topic_desc.ptr == zzdds.dcps.NIL_PTR) return error.LookupTopicDescriptionFailed;
                const dr = zsub.create_datareader_ex(topic_desc, dr_qos, ZZDDS.dataReaderListenerEx(cb_ctx, .{
                    .on_writer_match_changed = CallbackCtx.onWriterMatchChanged,
                    .on_reliable_writer_ready = CallbackCtx.onReliableWriterReady,
                }), 0);
                if (dr.ptr == zzdds.dcps.NIL_PTR) return error.CreateDataReaderFailed;
                dr_handle = dr;

                const zdr = zzdds.asZzddsDataReader(dr) orelse return error.ReaderExtensionUnavailable;
                if (zdr.get_rtps_guid(&ep_guid) != DDS.RETCODE_OK) return error.GetReaderGuidFailed;
                cb_ctx.zdr = zdr;
                cb_ctx.reader_ready.store(true, .release);
                if (cmd.use_keyed_workload_type) {
                    keyed_wl_reader = probe_gen.zzest.KeyedWorkloadSampleDataReader.init(dr, alloc);
                } else if (cmd.use_workload_type) {
                    wl_reader = probe_gen.zzest.WorkloadSampleDataReader.init(dr, alloc);
                } else {
                    probe_reader = probe_gen.zzest.ProbeDataReader.init(dr, alloc);
                }
                log.resolvePendingHandlesForEntity(eid, cb_ctx, CallbackCtx.lookupReaderPeer);
            },
        }

        endpoints[created_eps] = .{
            .entity_id = eid,
            .generation = generation,
            .participant_idx = pi,
            .participant_guid = active.p_guids[pi],
            .endpoint_guid = ep_guid.value,
            .cb_ctx = cb_ctx,
            .pub_handle = pub_handle,
            .sub_handle = sub_handle,
            .dw_handle = dw_handle,
            .dr_handle = dr_handle,
            .probe_writer = probe_writer,
            .probe_reader = probe_reader,
            .wl_writer = wl_writer,
            .wl_reader = wl_reader,
            .keyed_wl_writer = keyed_wl_writer,
            .keyed_wl_reader = keyed_wl_reader,
        };
        created_eps += 1;
    }

    active.endpoints = endpoints;
}

fn createCandidateEntities(
    io: std.Io,
    alloc: std.mem.Allocator,
    domain_id: u32,
    role: common.fixture.WorkerRole,
    entity_id_base: u32,
    generation: u32,
    cmd: ipc.Command,
    log: *event_log.EventLog,
) !ActiveEntities {
    var active = try createParticipantsOnly(alloc, domain_id, role, cmd);
    errdefer active.destroy();
    try addEndpointsToParticipants(io, alloc, &active, entity_id_base, generation, cmd, log);
    return active;
}

fn ensureReplyEndpoint(
    alloc: std.mem.Allocator,
    active: *ActiveEntities,
    cmd: ipc.Command,
) !void {
    if (active.participants.len == 0) return error.NoParticipant;
    const dp = active.participants[0];

    var reply_buf: [140]u8 = undefined;
    const reply_name: [:0]const u8 = if (cmd.workload_reply_topic.len > 0) blk: {
        const s = cmd.workload_reply_topic.slice();
        const n = @min(s.len, 128);
        @memcpy(reply_buf[0..n], s[0..n]);
        reply_buf[n] = 0;
        break :blk reply_buf[0..n :0];
    } else blk: {
        const base = if (cmd.topic_name.len > 0) cmd.topic_name.slice() else common.fixture.TOPIC_NAME;
        const printed = std.fmt.bufPrint(reply_buf[0 .. reply_buf.len - 1], "{s}_reply", .{base}) catch return error.TopicNameTooLong;
        reply_buf[printed.len] = 0;
        break :blk reply_buf[0..printed.len :0];
    };

    const hist_depth: i32 = if (cmd.history_depth == 0) 1 else @intCast(@min(cmd.history_depth, 1024));
    const endpoint_qos = zzdds.qos_profiles.EndpointQos{
        .reliability = if (cmd.best_effort) .BEST_EFFORT_RELIABILITY_QOS else .RELIABLE_RELIABILITY_QOS,
        .durability = if (cmd.transient_local) .TRANSIENT_LOCAL_DURABILITY_QOS else .VOLATILE_DURABILITY_QOS,
        .history_kind = .KEEP_LAST_HISTORY_QOS,
        .history_depth = hist_depth,
        .max_samples = @max(hist_depth * 2, 64),
        .max_samples_per_instance = @max(hist_depth * 2, 64),
    };
    try endpoint_qos.validate();

    var part_zbuf: [272]u8 = undefined;
    var part_ptrs: [16][*:0]const u8 = undefined;
    const part_qos = populatePartitionQos(cmd.partitions.slice(), &part_zbuf, &part_ptrs);

    switch (active.role) {
        .writer => {
            if (active.reply_reader != null) return;
            const topic = dp.create_topic(reply_name, common.fixture.WORKLOAD_TYPE_NAME, .{}, null, 0);
            if (topic.ptr == zzdds.dcps.NIL_PTR) return error.CreateReplyTopicFailed;
            const sub = dp.create_subscriber(.{ .partition = part_qos }, null, 0);
            if (sub.ptr == zzdds.dcps.NIL_PTR) return error.CreateReplySubscriberFailed;
            var dr_qos: DDS.DataReaderQos = .{};
            endpoint_qos.apply(&dr_qos);
            var rep_buf: [1]i16 = undefined;
            try endpoint_qos.applyRepresentation(&dr_qos, &rep_buf);
            const topic_desc = dp.lookup_topicdescription(reply_name);
            if (topic_desc.ptr == zzdds.dcps.NIL_PTR) return error.LookupReplyTopicFailed;
            const dr = sub.create_datareader(topic_desc, dr_qos, null, 0);
            if (dr.ptr == zzdds.dcps.NIL_PTR) return error.CreateReplyDataReaderFailed;
            active.reply_topic = topic;
            active.reply_sub_handle = sub;
            active.reply_dr_handle = dr;
            active.reply_reader = probe_gen.zzest.WorkloadSampleDataReader.init(dr, alloc);
        },
        .reader => {
            if (active.reply_writer != null) return;
            const topic = dp.create_topic(reply_name, common.fixture.WORKLOAD_TYPE_NAME, .{}, null, 0);
            if (topic.ptr == zzdds.dcps.NIL_PTR) return error.CreateReplyTopicFailed;
            const pub_ = dp.create_publisher(.{ .partition = part_qos }, null, 0);
            if (pub_.ptr == zzdds.dcps.NIL_PTR) return error.CreateReplyPublisherFailed;
            var dw_qos = zzdds.qos_profiles.defaultDataWriterQos();
            endpoint_qos.apply(&dw_qos);
            var rep_buf: [1]i16 = undefined;
            try endpoint_qos.applyRepresentation(&dw_qos, &rep_buf);
            const dw = pub_.create_datawriter(topic, dw_qos, null, 0);
            if (dw.ptr == zzdds.dcps.NIL_PTR) return error.CreateReplyDataWriterFailed;
            active.reply_topic = topic;
            active.reply_pub_handle = pub_;
            active.reply_dw_handle = dw;
            active.reply_writer = probe_gen.zzest.WorkloadSampleDataWriter.init(dw, alloc);
        },
    }
}

fn executeWorkloadState(
    io: std.Io,
    alloc: std.mem.Allocator,
    active: *ActiveEntities,
    process_id: u32,
    apply_start_ns: u64,
    cmd: ipc.Command,
    deadline_ns: u64,
) !workload.RunOutcome {
    if (active.endpoints.len != 1) return error.UnsupportedWorkloadLayout;
    const ep = &active.endpoints[0];
    switch (cmd.workload_kind) {
        workload.WORKLOAD_THROUGHPUT => switch (active.role) {
            .writer => {
                if (ep.keyed_wl_writer) |*kw| {
                    return workload.runKeyedThroughputWriter(io, alloc, kw, process_id, cmd, deadline_ns);
                }
                const w = &(ep.wl_writer orelse return error.MissingWorkloadWriter);
                return workload.runThroughputWriter(io, alloc, w, process_id, cmd, deadline_ns);
            },
            .reader => {
                if (ep.keyed_wl_reader) |*kr| {
                    return workload.runKeyedThroughputReader(io, alloc, kr, cmd, deadline_ns);
                }
                const r = &(ep.wl_reader orelse return error.MissingWorkloadReader);
                return workload.runThroughputReader(io, alloc, r, cmd, deadline_ns);
            },
        },
        workload.WORKLOAD_RTT_ECHO => {
            try ensureReplyEndpoint(alloc, active, cmd);
            switch (active.role) {
                .writer => {
                    const w = &(ep.wl_writer orelse return error.MissingWorkloadWriter);
                    const rr = &(active.reply_reader orelse return error.MissingReplyReader);
                    return workload.runRttPing(io, alloc, w, rr, process_id, cmd, deadline_ns);
                },
                .reader => {
                    const r = &(ep.wl_reader orelse return error.MissingWorkloadReader);
                    const rw = &(active.reply_writer orelse return error.MissingReplyWriter);
                    return workload.runRttEcho(io, alloc, r, rw, cmd, deadline_ns);
                },
            }
        },
        workload.WORKLOAD_TL_PREPOPULATE => switch (active.role) {
            .writer => {
                if (ep.keyed_wl_writer) |*kw| {
                    return workload.runKeyedTransientLocalPrepopulate(io, alloc, kw, process_id, cmd, deadline_ns);
                }
                const w = &(ep.wl_writer orelse return error.MissingWorkloadWriter);
                return workload.runTransientLocalPrepopulate(io, alloc, w, process_id, cmd, deadline_ns);
            },
            .reader => return .{
                .ok = true,
                .result = .{
                    .state_id = cmd.header.state_id,
                    .occurrence_epoch = cmd.header.occurrence_epoch,
                    .workload_kind = cmd.workload_kind,
                    .payload_bytes = cmd.workload_payload_bytes,
                },
            },
        },
        workload.WORKLOAD_TL_CATCHUP => switch (active.role) {
            .writer => return .{
                .ok = true,
                .result = .{
                    .state_id = cmd.header.state_id,
                    .occurrence_epoch = cmd.header.occurrence_epoch,
                    .workload_kind = cmd.workload_kind,
                    .payload_bytes = cmd.workload_payload_bytes,
                },
            },
            .reader => {
                if (ep.keyed_wl_reader) |*kr| {
                    return workload.runKeyedTransientLocalCatchupReader(io, alloc, kr, apply_start_ns, cmd, deadline_ns);
                }
                const r = &(ep.wl_reader orelse return error.MissingWorkloadReader);
                return workload.runTransientLocalCatchupReader(io, alloc, r, apply_start_ns, cmd, deadline_ns);
            },
        },
        else => return error.InvalidWorkloadKind,
    }
}

const ProbeResult = struct {
    ok: bool,
    sent: u32,
    received: u32,
};

fn executeProbeExchange(
    io: std.Io,
    entities: *?ActiveEntities,
    timeout_ms: u32,
    hard_deadline_ns: u64,
) ProbeResult {
    const active = if (entities.*) |*e| e else return .{ .ok = true, .sent = 0, .received = 0 };
    const wait_ms: u64 = if (timeout_ms == 0) 2_000 else timeout_ms;
    const deadline = @min(
        std.math.add(u64, common.clock.monotonicNs(io), wait_ms * std.time.ns_per_ms) catch hard_deadline_ns,
        hard_deadline_ns,
    );

    switch (active.role) {
        .writer => {
            var sent: u32 = 0;
            for (active.endpoints) |*ep| {
                if (ep.probe_writer) |*pw| {
                    pw.write(.{ .seq = 1 }, DDS.HANDLE_NIL) catch continue;
                    sent += 1;
                } else if (ep.keyed_wl_writer) |*kw| {
                    kw.write(.{
                        .instance_id = 1,
                        .seq = 1,
                        .sender_id = 0,
                        .send_ns = 0,
                        .payload_crc = std.hash.Crc32.hash(&.{}),
                        .payload = .{},
                    }, DDS.HANDLE_NIL) catch continue;
                    sent += 1;
                } else if (ep.wl_writer) |*ww| {
                    ww.write(.{
                        .seq = 1,
                        .sender_id = 0,
                        .send_ns = 0,
                        .payload_crc = std.hash.Crc32.hash(&.{}),
                        .payload = .{},
                    }, DDS.HANDLE_NIL) catch continue;
                    sent += 1;
                }
            }
            // Brief settle so reliable readers on peer processes/hosts can receive
            // the Probe sample before FINALIZE tears down the writer participant.
            if (sent > 0) common.clock.sleepNs(io, 150 * std.time.ns_per_ms);
            return .{ .ok = sent == active.endpoints.len, .sent = sent, .received = 0 };
        },
        .reader => {
            var received: u32 = 0;
            while (common.clock.monotonicNs(io) < deadline) {
                for (active.endpoints) |*ep| {
                    if (ep.probe_reader) |*pr| {
                        var sample: probe_gen.zzest.Probe = .{ .seq = 0 };
                        var info: DDS.SampleInfo = undefined;
                        while (common.clock.monotonicNs(io) < deadline) {
                            const got = pr.take_next_sample(&sample, &info) catch break;
                            if (!got) break;
                            if (info.valid_data) received += 1;
                        }
                    } else if (ep.keyed_wl_reader) |*kr| {
                        var sample: probe_gen.zzest.KeyedWorkloadSample = .{};
                        var info: DDS.SampleInfo = undefined;
                        while (common.clock.monotonicNs(io) < deadline) {
                            const got = kr.take_next_sample(&sample, &info) catch break;
                            if (!got) break;
                            defer sample.deinit(active.alloc);
                            if (info.valid_data) received += 1;
                        }
                    } else if (ep.wl_reader) |*wr| {
                        var sample: probe_gen.zzest.WorkloadSample = .{};
                        var info: DDS.SampleInfo = undefined;
                        while (common.clock.monotonicNs(io) < deadline) {
                            const got = wr.take_next_sample(&sample, &info) catch break;
                            if (!got) break;
                            defer sample.deinit(active.alloc);
                            if (info.valid_data) received += 1;
                        }
                    }
                }
                if (received > 0) return .{ .ok = true, .sent = 0, .received = received };
                if (common.clock.monotonicNs(io) >= deadline) break;
                common.clock.sleepNs(io, 10 * std.time.ns_per_ms);
            }
            return .{ .ok = received > 0, .sent = 0, .received = received };
        },
    }
}

fn awaitStateCompletion(
    io: std.Io,
    log: *event_log.EventLog,
    entities: *?ActiveEntities,
    cmd: ipc.Command,
    hard_deadline_ns: u64,
) bool {
    if (cmd.delete_entities or cmd.mutation_kind == common.fixture.MUTATION_REMOVE_ENDPOINTS) return true;

    // Non-mutating duration state with no expected peers or departure check completes immediately.
    if (!cmd.mutate and cmd.expected_peers == 0 and !cmd.wait_for_departure and entities.* == null) {
        return true;
    }

    const state_deadline = std.math.add(
        u64,
        common.clock.monotonicNs(io),
        @as(u64, cmd.timeout_ms) * std.time.ns_per_ms,
    ) catch hard_deadline_ns;
    const deadline = @min(state_deadline, hard_deadline_ns);

    while (true) {
        resolveAllPending(entities, log);
        const m = log.matched_count.load(.acquire);
        const r = log.ready_count.load(.acquire);
        const exp_r: u32 = if (cmd.best_effort) 0 else cmd.expected_ready_peers;
        if (cmd.wait_for_departure) {
            if (cmd.expected_peers == 0) {
                const need_not_ready = !cmd.best_effort and log.saw_any_ready.load(.acquire);
                if (m == 0 and r == 0 and log.saw_unmatched.load(.acquire) and
                    (!need_not_ready or log.saw_not_ready.load(.acquire)))
                {
                    return true;
                }
            } else {
                if (m <= cmd.expected_peers and r <= exp_r and
                    log.saw_unmatched.load(.acquire))
                {
                    return true;
                }
            }
        } else if (cmd.expected_peers > 0) {
            if (m >= cmd.expected_peers and r >= exp_r) return true;
        } else {
            return true;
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
    var event_buffer_bytes: u64 = 1024 * 1024;
    var hard_timeout_ms: u64 = 120_000;
    var entity_id_base: ?u32 = null;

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
        } else if (std.mem.eql(u8, arg, "--event-buffer-bytes")) {
            i += 1;
            if (i >= argv.len) return error.MissingEventBufferBytes;
            event_buffer_bytes = try std.fmt.parseInt(u64, argv[i], 10);
        } else if (std.mem.eql(u8, arg, "--hard-timeout-ms")) {
            i += 1;
            if (i >= argv.len) return error.MissingHardTimeoutMs;
            hard_timeout_ms = try std.fmt.parseInt(u64, argv[i], 10);
        } else if (std.mem.eql(u8, arg, "--entity-id-base")) {
            i += 1;
            if (i >= argv.len) return error.MissingEntityIdBase;
            entity_id_base = try std.fmt.parseInt(u32, argv[i], 10);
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
        .event_buffer_bytes = event_buffer_bytes,
        .hard_timeout_ms = hard_timeout_ms,
        .entity_id_base = entity_id_base,
    };
}

fn parseArgs(it: *std.process.Args.Iterator) !Args {
    var buf: [48][]const u8 = undefined;
    var n: usize = 0;
    while (it.next()) |arg| {
        if (n >= buf.len) return error.TooManyArgs;
        buf[n] = arg;
        n += 1;
    }
    return parseArgsFromSlice(buf[0..n]);
}

test "parseArgsFromSlice validates required and optional M3 flags" {
    const testing = std.testing;
    const good = [_][]const u8{
        "--ipc",                "/tmp/zzest.sock",
        "--token",              "0102030405060708090a0b0c0d0e0f10",
        "--run-id",             "1112131415161718191a1b1c1d1e1f20",
        "--plan-hash",          "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f",
        "--process-id",         "1",
        "--role",               "writer",
        "--domain",             "77",
        "--event-buffer-bytes", "4096",
        "--hard-timeout-ms",    "30000",
        "--entity-id-base",     "500",
    };
    const parsed = try parseArgsFromSlice(&good);
    try testing.expectEqualStrings("/tmp/zzest.sock", parsed.ipc_endpoint);
    try testing.expectEqual(@as(u32, 1), parsed.process_id);
    try testing.expectEqual(common.fixture.WorkerRole.writer, parsed.role);
    try testing.expectEqual(@as(u32, 77), parsed.domain_id);
    try testing.expectEqual(@as(u64, 4096), parsed.event_buffer_bytes);
    try testing.expectEqual(@as(u64, 30000), parsed.hard_timeout_ms);
    try testing.expectEqual(@as(?u32, 500), parsed.entity_id_base);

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

test "participant slot error cleanup skips untouched zeroed slots and releases created prefix" {
    const testing = std.testing;

    const MockBackend = struct {
        pub const Participant = struct { handle: usize };

        fail_create_at: ?usize = null,
        fail_post_at: ?usize = null,
        destroyed: [8]usize = @splat(0),
        destroyed_count: usize = 0,

        pub fn createParticipant(self: *@This(), pi: usize) !Participant {
            if (self.fail_create_at) |at| {
                if (pi == at) return error.CreateParticipantFailed;
            }
            return .{ .handle = pi + 1 };
        }

        pub fn postCreateParticipant(self: *@This(), pi: usize, _: Participant) !void {
            if (self.fail_post_at) |at| {
                if (pi == at) return error.CreateTopicFailed;
            }
        }

        pub fn destroyParticipant(self: *@This(), dp: Participant) void {
            std.debug.assert(dp.handle != 0);
            self.destroyed[self.destroyed_count] = dp.handle;
            self.destroyed_count += 1;
        }
    };

    // Case 1: first participant creation fails — original error returned, no invalid handle touched.
    {
        var slots: [3]MockBackend.Participant = std.mem.zeroes([3]MockBackend.Participant);
        var created_dps: usize = 0;
        var backend = MockBackend{ .fail_create_at = 0 };
        const res = initParticipantSlots(MockBackend, &backend, &slots, &created_dps);
        try testing.expectError(error.CreateParticipantFailed, res);
        try testing.expectEqual(@as(usize, 0), created_dps);
        destroyParticipantSlots(MockBackend, &backend, &slots, created_dps);
        try testing.expectEqual(@as(usize, 0), backend.destroyed_count);
    }

    // Case 2: later participant creation fails — earlier participants cleaned up once, untouched slots skipped.
    {
        var slots: [4]MockBackend.Participant = std.mem.zeroes([4]MockBackend.Participant);
        var created_dps: usize = 0;
        var backend = MockBackend{ .fail_create_at = 2 };
        const res = initParticipantSlots(MockBackend, &backend, &slots, &created_dps);
        try testing.expectError(error.CreateParticipantFailed, res);
        try testing.expectEqual(@as(usize, 2), created_dps);
        destroyParticipantSlots(MockBackend, &backend, &slots, created_dps);
        try testing.expectEqual(@as(usize, 2), backend.destroyed_count);
        try testing.expectEqual(@as(usize, 1), backend.destroyed[0]);
        try testing.expectEqual(@as(usize, 2), backend.destroyed[1]);
    }

    // Case 3: failure after a valid participant is stored (e.g. topic creation) —
    // stored participant is included in created_dps and released during cleanup.
    {
        var slots: [3]MockBackend.Participant = std.mem.zeroes([3]MockBackend.Participant);
        var created_dps: usize = 0;
        var backend = MockBackend{ .fail_post_at = 1 };
        const res = initParticipantSlots(MockBackend, &backend, &slots, &created_dps);
        try testing.expectError(error.CreateTopicFailed, res);
        try testing.expectEqual(@as(usize, 2), created_dps);
        destroyParticipantSlots(MockBackend, &backend, &slots, created_dps);
        try testing.expectEqual(@as(usize, 2), backend.destroyed_count);
        try testing.expectEqual(@as(usize, 1), backend.destroyed[0]);
        try testing.expectEqual(@as(usize, 2), backend.destroyed[1]);
    }
}

test "createCandidateEntities cleans up safely on participant creation failure" {
    const testing = std.testing;
    const io = testing.io;
    const alloc = testing.allocator;

    var log = event_log.EventLog{};
    defer log.deinit();

    // Invalid discovery_kind fails on first participant creation before any handle is stored.
    var cmd_bad_kind = ipc.Command{
        .participant_count = 2,
        .entity_count = 2,
        .discovery_kind = 99,
    };
    try testing.expectError(
        error.InvalidDiscoveryKind,
        createCandidateEntities(io, alloc, 62, .writer, 1, 1, cmd_bad_kind, &log),
    );
    // Invalid broker_view and broker_startup fail inside createParticipant before any handle is stored.
    cmd_bad_kind.discovery_kind = 1;
    cmd_bad_kind.broker_view = 99;
    try testing.expectError(
        error.InvalidBrokerView,
        createCandidateEntities(io, alloc, 62, .writer, 1, 1, cmd_bad_kind, &log),
    );
    cmd_bad_kind.broker_view = 0;
    cmd_bad_kind.broker_startup = 99;
    try testing.expectError(
        error.InvalidBrokerStartup,
        createCandidateEntities(io, alloc, 62, .writer, 1, 1, cmd_bad_kind, &log),
    );

    // Valid custom-config + workload-type creation and clean teardown (covers
    // RealParticipantBackend create/postCreate/destroy on both paths).
    const cmd_ok = ipc.Command{
        .participant_count = 1,
        .entity_count = 1,
        .use_workload_type = true,
        .has_peer_discovery = true,
        .peer_discovery_enabled = true,
        .has_multicast = true,
        .multicast_enabled = false,
        .has_broker_enabled = true,
        .broker_enabled = false,
        .broker_view = 1,
        .broker_address = try codec.makeBoundedStr(256, "tcp://127.0.0.1:7599"),
        .lease_duration_ms = 5_000,
        .announcement_period_ms = 1_000,
        .has_initial_burst_extra_count = true,
        .initial_burst_extra_count = 0,
        .initial_burst_period_ms = 100,
        .domain_tag = try codec.makeBoundedStr(128, "m8_cleanup_test"),
    };
    var active_opt: ?ActiveEntities = try createCandidateEntities(io, alloc, 63, .writer, 1, 1, cmd_ok, &log);
    teardownEntities(&active_opt, &log, io, false);
    try testing.expect(active_opt == null);

    // Default SPDP + Probe type path.
    const cmd_default = ipc.Command{
        .participant_count = 1,
        .entity_count = 1,
    };
    var active_def: ?ActiveEntities = try createCandidateEntities(io, alloc, 64, .reader, 2, 1, cmd_default, &log);
    teardownEntities(&active_def, &log, io, false);
    try testing.expect(active_def == null);
}

test "M9: populatePartitionQos, shmem_enabled, and keyed workload/probe execution" {
    const testing = std.testing;
    const io = testing.io;
    const alloc = testing.allocator;

    // 1. populatePartitionQos empty, single, and multi-partition wire decoding.
    var zbuf: [272]u8 = undefined;
    var ptrs: [16][*:0]const u8 = undefined;
    const empty_p = populatePartitionQos("", &zbuf, &ptrs);
    try testing.expectEqual(@as(u32, 0), empty_p.name._length);
    const multi_p = populatePartitionQos("alpha\nbeta", &zbuf, &ptrs);
    try testing.expectEqual(@as(u32, 2), multi_p.name._length);
    try testing.expectEqualStrings("alpha", std.mem.span(ptrs[0]));
    try testing.expectEqualStrings("beta", std.mem.span(ptrs[1]));

    // 2. Real keyed writer + reader with shmem_enabled and partitions.
    var w_log = event_log.EventLog{};
    defer w_log.deinit();
    var r_log = event_log.EventLog{};
    defer r_log.deinit();

    const base_cmd = ipc.Command{
        .participant_count = 1,
        .entity_count = 1,
        .transient_local = true,
        .history_depth = 16,
        .has_shmem_enabled = true,
        .shmem_enabled = true,
        .use_keyed_workload_type = true,
        .max_instances = 4,
        .partitions = try codec.makeBoundedStr(256, "alpha\nbeta"),
        .topic_name = try codec.makeBoundedStr(128, "M9KeyedUnit"),
    };
    var w_ent: ?ActiveEntities = try createCandidateEntities(io, alloc, 74, .writer, 1, 1, base_cmd, &w_log);
    defer teardownEntities(&w_ent, &w_log, io, false);
    var r_ent: ?ActiveEntities = try createCandidateEntities(io, alloc, 74, .reader, 2, 1, base_cmd, &r_log);
    defer teardownEntities(&r_ent, &r_log, io, false);

    common.clock.sleepNs(io, 200 * std.time.ns_per_ms);
    const deadline = common.clock.monotonicNs(io) + 5 * std.time.ns_per_s;

    // Keyed throughput via executeWorkloadState.
    var tp_cmd = base_cmd;
    tp_cmd.expected_peers = 1;
    tp_cmd.workload_kind = workload.WORKLOAD_THROUGHPUT;
    tp_cmd.workload_payload_bytes = 64;
    tp_cmd.workload_sample_count = 8;
    tp_cmd.workload_instance_count = 4;
    const w_out = try executeWorkloadState(io, alloc, &(w_ent.?), 10, common.clock.monotonicNs(io), tp_cmd, deadline);
    try testing.expect(w_out.ok);
    try testing.expectEqual(@as(u64, 8), w_out.result.samples_sent);
    const r_out = try executeWorkloadState(io, alloc, &(r_ent.?), 11, common.clock.monotonicNs(io), tp_cmd, deadline);
    try testing.expect(r_out.ok);
    try testing.expectEqual(@as(u64, 8), r_out.result.samples_received);

    // Keyed TRANSIENT_LOCAL prepopulate + catch-up via executeWorkloadState.
    var pre_cmd = base_cmd;
    pre_cmd.expected_peers = 1;
    pre_cmd.workload_kind = workload.WORKLOAD_TL_PREPOPULATE;
    pre_cmd.workload_payload_bytes = 64;
    pre_cmd.workload_sample_count = 4;
    pre_cmd.workload_instance_count = 4;
    const pre_out = try executeWorkloadState(io, alloc, &(w_ent.?), 12, common.clock.monotonicNs(io), pre_cmd, deadline);
    try testing.expect(pre_out.ok);
    var cu_cmd = pre_cmd;
    cu_cmd.workload_kind = workload.WORKLOAD_TL_CATCHUP;
    const cu_out = try executeWorkloadState(io, alloc, &(r_ent.?), 13, common.clock.monotonicNs(io), cu_cmd, deadline);
    try testing.expect(cu_out.ok);

    // Keyed Probe exchange via executeProbeExchange.
    const pw_res = executeProbeExchange(io, &w_ent, 2_000, deadline);
    try testing.expect(pw_res.ok);
    try testing.expectEqual(@as(u32, 1), pw_res.sent);
    const pr_res = executeProbeExchange(io, &r_ent, 2_000, deadline);
    try testing.expect(pr_res.ok);
    try testing.expect(pr_res.received >= 1);
}

test "M10: RTPS fragment_size, UDP buffer sizes, and TCP transport config wiring" {
    const testing = std.testing;
    const io = testing.io;
    const alloc = testing.allocator;

    var log = event_log.EventLog{};
    defer log.deinit();

    const cmd_udp = ipc.Command{
        .participant_count = 1,
        .entity_count = 1,
        .fragment_size = 1280,
        .udp_recv_buffer_size = 1048576,
        .udp_send_buffer_size = 524288,
        .topic_name = try codec.makeBoundedStr(128, "M10UdpCfg"),
    };
    var udp_ent: ?ActiveEntities = try createCandidateEntities(io, alloc, 75, .writer, 1, 1, cmd_udp, &log);
    teardownEntities(&udp_ent, &log, io, false);
    try testing.expect(udp_ent == null);

    const cmd_tcp = ipc.Command{
        .participant_count = 1,
        .entity_count = 1,
        .has_tcp_enabled = true,
        .tcp_enabled = true,
        .tcp_bind_address = try codec.makeBoundedStr(128, "127.0.0.1"),
        .topic_name = try codec.makeBoundedStr(128, "M10TcpCfg"),
    };
    var tcp_ent: ?ActiveEntities = try createCandidateEntities(io, alloc, 76, .reader, 2, 1, cmd_tcp, &log);
    teardownEntities(&tcp_ent, &log, io, false);
    try testing.expect(tcp_ent == null);
}

test "M11: dynamic participants, add/remove endpoints, and live updatePartitions" {
    const testing = std.testing;
    const io = testing.io;
    const alloc = testing.allocator;

    var w_log = event_log.EventLog{};
    defer w_log.deinit();
    var r_log = event_log.EventLog{};
    defer r_log.deinit();

    const w_cmd = ipc.Command{
        .participant_count = 1,
        .entity_count = 1,
        .partitions = try codec.makeBoundedStr(256, "alpha"),
        .topic_name = try codec.makeBoundedStr(128, "M11DynUnit"),
    };
    const r_cmd = ipc.Command{
        .participant_count = 1,
        .entity_count = 1,
        .partitions = try codec.makeBoundedStr(256, "beta"),
        .topic_name = try codec.makeBoundedStr(128, "M11DynUnit"),
    };

    // 1. Create participants only (no endpoints yet).
    var w_ent: ?ActiveEntities = try createParticipantsOnly(alloc, 82, .writer, w_cmd);
    defer teardownEntities(&w_ent, &w_log, io, false);
    var r_ent: ?ActiveEntities = try createParticipantsOnly(alloc, 82, .reader, r_cmd);
    defer teardownEntities(&r_ent, &r_log, io, false);
    try testing.expectEqual(@as(usize, 0), w_ent.?.endpoints.len);
    try testing.expectEqual(@as(usize, 0), r_ent.?.endpoints.len);

    // 2. Add endpoints on live participants (mismatched partitions alpha vs beta).
    try addEndpointsToParticipants(io, alloc, &(w_ent.?), 1, 1, w_cmd, &w_log);
    try addEndpointsToParticipants(io, alloc, &(r_ent.?), 2, 1, r_cmd, &r_log);
    try testing.expectEqual(@as(usize, 1), w_ent.?.endpoints.len);
    try testing.expectEqual(@as(usize, 1), r_ent.?.endpoints.len);
    const p_guid_before = r_ent.?.endpoints[0].participant_guid;

    // 3. Live partition mutation on both writer and reader: beta -> a* (matches alpha!).
    try updatePartitions(&(w_ent.?), "alpha");
    try updatePartitions(&(r_ent.?), "a*");
    const deadline = common.clock.monotonicNs(io) + 5 * std.time.ns_per_s;
    while (common.clock.monotonicNs(io) < deadline) {
        if (w_log.matched_count.load(.acquire) >= 1 and r_log.matched_count.load(.acquire) >= 1) break;
        common.clock.sleepNs(io, 10 * std.time.ns_per_ms);
    }
    try testing.expect(w_log.matched_count.load(.acquire) >= 1);
    try testing.expect(r_log.matched_count.load(.acquire) >= 1);

    // 4. Create RTT reply endpoints on both writer & reader, then remove endpoints
    // on both while keeping participants alive, then re-add generation 2 on reader.
    var wl_w_cmd = w_cmd;
    wl_w_cmd.use_workload_type = true;
    var wl_r_cmd = r_cmd;
    wl_r_cmd.use_workload_type = true;
    var w_wl_ent: ?ActiveEntities = try createCandidateEntities(io, alloc, 82, .writer, 11, 1, wl_w_cmd, &w_log);
    defer teardownEntities(&w_wl_ent, &w_log, io, false);
    var r_wl_ent: ?ActiveEntities = try createCandidateEntities(io, alloc, 82, .reader, 12, 1, wl_r_cmd, &r_log);
    defer teardownEntities(&r_wl_ent, &r_log, io, false);
    try ensureReplyEndpoint(alloc, &(w_wl_ent.?), wl_w_cmd);
    try ensureReplyEndpoint(alloc, &(r_wl_ent.?), wl_r_cmd);
    removeEndpointsKeepParticipants(&(w_wl_ent.?), &w_log, io, true);
    removeEndpointsKeepParticipants(&(r_wl_ent.?), &r_log, io, true);
    try testing.expect(w_wl_ent.?.reply_reader == null);
    try testing.expect(r_wl_ent.?.reply_writer == null);

    removeEndpointsKeepParticipants(&(w_ent.?), &w_log, io, true);
    removeEndpointsKeepParticipants(&(r_ent.?), &r_log, io, true);
    try testing.expectEqual(@as(usize, 0), w_ent.?.endpoints.len);
    try testing.expectEqual(@as(usize, 0), r_ent.?.endpoints.len);
    try addEndpointsToParticipants(io, alloc, &(r_ent.?), 2, 2, w_cmd, &r_log);
    try testing.expectEqual(@as(usize, 1), r_ent.?.endpoints.len);
    try testing.expect(common.guid.eql(p_guid_before, r_ent.?.endpoints[0].participant_guid));
}

test {
    _ = codec;
    _ = event_log;
    _ = workload;
}
