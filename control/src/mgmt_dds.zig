//! Live `zzest.control.v1` DDS management plane transport built on the control
//! plane's pinned stable `zzdds` (spec §7.2).
//!
//! Topics and QoS (spec §7.2):
//!   - `zzest.control.v1.NodeStatus`:    RELIABLE, TRANSIENT_LOCAL, KEEP_LAST(1)
//!   - `zzest.control.v1.Command`:       RELIABLE, VOLATILE, KEEP_LAST(8), max_blocking_time=100ms
//!   - `zzest.control.v1.Event`:         RELIABLE, VOLATILE, KEEP_LAST(32), max_blocking_time=100ms
//!   - `zzest.control.v1.ArtifactChunk`: RELIABLE, VOLATILE, KEEP_LAST(8), max_blocking_time=100ms

const std = @import("std");
const zzdds = @import("zzdds");
const DDS = @import("zzdds_generated").DDS;
const ctrl_gen = @import("zzest_control_gen").zzest_control;
const common = @import("zzest_common");
const codec = @import("control_codec.zig");
const ctrl = codec.types;

pub const DEFAULT_MGMT_DOMAIN_ID: u32 = 0;

const TYPE_NODE_STATUS = "zzest_control::NodeStatus";
const TYPE_COMMAND = "zzest_control::ControlCommand";
const TYPE_EVENT = "zzest_control::ControlEvent";
const TYPE_ARTIFACT_CHUNK = "zzest_control::ArtifactChunk";

pub const Stats = struct {
    statuses_published: u64 = 0,
    statuses_received: u64 = 0,
    commands_sent: u64 = 0,
    commands_received: u64 = 0,
    events_sent: u64 = 0,
    events_received: u64 = 0,
    chunks_sent: u64 = 0,
    chunks_received: u64 = 0,
    write_retries: u64 = 0,
};

fn writerQos(durability: DDS.DurabilityQosPolicyKind, depth: i32) DDS.DataWriterQos {
    var qos = zzdds.qos_profiles.defaultDataWriterQos(); // 100 ms finite max_blocking_time
    qos.reliability.kind = .RELIABLE_RELIABILITY_QOS;
    qos.durability.kind = durability;
    qos.history = .{ .kind = .KEEP_LAST_HISTORY_QOS, .depth = depth };
    // Management topics (`ControlCommand`, `ControlEvent`, `ArtifactChunk`) are
    // keyed by per-run `run_id`. A long-running `zzest-node` daemon serves many
    // sequential runs, so `max_instances` and `max_samples` must be unlimited
    // (bounded per-instance by `KEEP_LAST(depth)`) to avoid hitting
    // `REJECTED_BY_INSTANCE_LIMIT` after ~16 multi-node runs.
    qos.resource_limits = .{
        .max_samples = DDS.LENGTH_UNLIMITED,
        .max_instances = DDS.LENGTH_UNLIMITED,
        .max_samples_per_instance = depth,
    };
    return qos;
}

fn readerQos(durability: DDS.DurabilityQosPolicyKind, depth: i32) DDS.DataReaderQos {
    var qos: DDS.DataReaderQos = .{};
    qos.reliability.kind = .RELIABLE_RELIABILITY_QOS;
    qos.durability.kind = durability;
    qos.history = .{ .kind = .KEEP_LAST_HISTORY_QOS, .depth = depth };
    qos.resource_limits = .{
        .max_samples = DDS.LENGTH_UNLIMITED,
        .max_instances = DDS.LENGTH_UNLIMITED,
        .max_samples_per_instance = depth,
    };
    return qos;
}

fn registerAllTypes(dp: DDS.DomainParticipant, alloc: std.mem.Allocator) !void {
    if (!ctrl_gen.NodeStatusTypeSupport.register(dp, TYPE_NODE_STATUS, alloc)) return error.RegisterTypeFailed;
    if (!ctrl_gen.ControlCommandTypeSupport.register(dp, TYPE_COMMAND, alloc)) return error.RegisterTypeFailed;
    if (!ctrl_gen.ControlEventTypeSupport.register(dp, TYPE_EVENT, alloc)) return error.RegisterTypeFailed;
    if (!ctrl_gen.ArtifactChunkTypeSupport.register(dp, TYPE_ARTIFACT_CHUNK, alloc)) return error.RegisterTypeFailed;
}

fn writeWithDeadline(io: std.Io, writer: anytype, value: anytype, deadline_ns: u64, retries: *u64) !void {
    while (true) {
        writer.write(value, DDS.HANDLE_NIL) catch |err| {
            if (common.clock.monotonicNs(io) >= deadline_ns) return err;
            retries.* += 1;
            const pause = std.Io.Clock.Duration{
                .raw = .{ .nanoseconds = 10 * std.time.ns_per_ms },
                .clock = .awake,
            };
            pause.sleep(io) catch {};
            continue;
        };
        return;
    }
}

/// DDS management endpoint used by `zzest` (the controller).
pub const ControllerEndpoint = struct {
    alloc: std.mem.Allocator,
    dpf: DDS.DomainParticipantFactory,
    dp: DDS.DomainParticipant,
    cmd_writer: ctrl_gen.ControlCommandDataWriter,
    chunk_writer: ctrl_gen.ArtifactChunkDataWriter,
    status_reader: ctrl_gen.NodeStatusDataReader,
    event_reader: ctrl_gen.ControlEventDataReader,
    chunk_reader: ctrl_gen.ArtifactChunkDataReader,
    stats: Stats = .{},

    pub fn init(alloc: std.mem.Allocator, mgmt_domain_id: u32) !ControllerEndpoint {
        const dpf = DDS.DomainParticipantFactory.get_instance();
        if (dpf.ptr == zzdds.dcps.NIL_PTR) return error.FactoryInitFailed;

        const dp = dpf.create_participant(mgmt_domain_id, .{}, null, 0);
        if (dp.ptr == zzdds.dcps.NIL_PTR) return error.CreateParticipantFailed;
        errdefer {
            _ = dp.delete_contained_entities();
            _ = dpf.delete_participant(dp);
        }

        try registerAllTypes(dp, alloc);

        const t_status = dp.create_topic(codec.TOPIC_NODE_STATUS, TYPE_NODE_STATUS, .{}, null, 0);
        const t_cmd = dp.create_topic(codec.TOPIC_COMMAND, TYPE_COMMAND, .{}, null, 0);
        const t_evt = dp.create_topic(codec.TOPIC_EVENT, TYPE_EVENT, .{}, null, 0);
        const t_chunk = dp.create_topic(codec.TOPIC_ARTIFACT_CHUNK, TYPE_ARTIFACT_CHUNK, .{}, null, 0);
        if (t_status.ptr == zzdds.dcps.NIL_PTR or t_cmd.ptr == zzdds.dcps.NIL_PTR or
            t_evt.ptr == zzdds.dcps.NIL_PTR or t_chunk.ptr == zzdds.dcps.NIL_PTR)
        {
            return error.CreateTopicFailed;
        }

        const pub_ent = dp.create_publisher(.{}, null, 0);
        const sub_ent = dp.create_subscriber(.{}, null, 0);
        if (pub_ent.ptr == zzdds.dcps.NIL_PTR or sub_ent.ptr == zzdds.dcps.NIL_PTR) {
            return error.CreateContainerFailed;
        }

        const td_status = dp.lookup_topicdescription(codec.TOPIC_NODE_STATUS);
        const td_evt = dp.lookup_topicdescription(codec.TOPIC_EVENT);
        const td_chunk = dp.lookup_topicdescription(codec.TOPIC_ARTIFACT_CHUNK);
        if (td_status.ptr == zzdds.dcps.NIL_PTR or td_evt.ptr == zzdds.dcps.NIL_PTR or td_chunk.ptr == zzdds.dcps.NIL_PTR) {
            return error.LookupTopicDescriptionFailed;
        }

        const dw_cmd = pub_ent.create_datawriter(t_cmd, writerQos(.VOLATILE_DURABILITY_QOS, 8), null, 0);
        const dw_chunk = pub_ent.create_datawriter(t_chunk, writerQos(.VOLATILE_DURABILITY_QOS, 8), null, 0);
        const dr_status = sub_ent.create_datareader(td_status, readerQos(.TRANSIENT_LOCAL_DURABILITY_QOS, 1), null, 0);
        const dr_evt = sub_ent.create_datareader(td_evt, readerQos(.VOLATILE_DURABILITY_QOS, 32), null, 0);
        const dr_chunk = sub_ent.create_datareader(td_chunk, readerQos(.VOLATILE_DURABILITY_QOS, 8), null, 0);
        if (dw_cmd.ptr == zzdds.dcps.NIL_PTR or dw_chunk.ptr == zzdds.dcps.NIL_PTR or
            dr_status.ptr == zzdds.dcps.NIL_PTR or
            dr_evt.ptr == zzdds.dcps.NIL_PTR or dr_chunk.ptr == zzdds.dcps.NIL_PTR)
        {
            return error.CreateEndpointFailed;
        }

        return .{
            .alloc = alloc,
            .dpf = dpf,
            .dp = dp,
            .cmd_writer = ctrl_gen.ControlCommandDataWriter.init(dw_cmd, alloc),
            .chunk_writer = ctrl_gen.ArtifactChunkDataWriter.init(dw_chunk, alloc),
            .status_reader = ctrl_gen.NodeStatusDataReader.init(dr_status, alloc),
            .event_reader = ctrl_gen.ControlEventDataReader.init(dr_evt, alloc),
            .chunk_reader = ctrl_gen.ArtifactChunkDataReader.init(dr_chunk, alloc),
        };
    }

    pub fn deinit(self: *ControllerEndpoint) void {
        _ = self.dp.delete_contained_entities();
        _ = self.dpf.delete_participant(self.dp);
        self.* = undefined;
    }

    pub fn writeCommand(self: *ControllerEndpoint, io: std.Io, cmd: ctrl.ControlCommand, deadline_ns: u64) !void {
        try writeWithDeadline(io, self.cmd_writer, cmd, deadline_ns, &self.stats.write_retries);
        self.stats.commands_sent += 1;
    }

    pub fn writeChunk(self: *ControllerEndpoint, io: std.Io, chunk: ctrl.ArtifactChunk, deadline_ns: u64) !void {
        try writeWithDeadline(io, self.chunk_writer, chunk, deadline_ns, &self.stats.write_retries);
        self.stats.chunks_sent += 1;
    }

    pub fn takeNodeStatus(self: *ControllerEndpoint, out: *ctrl.NodeStatus) !bool {
        while (true) {
            var info: DDS.SampleInfo = .{};
            out.* = .{};
            if (!try self.status_reader.take_next_sample(out, &info)) return false;
            if (!info.valid_data) continue;
            switch (out.availability) {
                .NODE_AVAILABLE, .NODE_BUSY, .NODE_DRAINING, .NODE_FAILED => {},
                else => continue,
            }
            self.stats.statuses_received += 1;
            return true;
        }
    }

    pub fn takeEvent(self: *ControllerEndpoint, out: *ctrl.ControlEvent) !bool {
        while (true) {
            var info: DDS.SampleInfo = .{};
            out.* = .{};
            if (!try self.event_reader.take_next_sample(out, &info)) return false;
            if (!info.valid_data) continue;
            switch (out.kind) {
                .EVT_ACK_RECEIVED,
                .EVT_ACK_APPLIED,
                .EVT_ACK_REJECTED,
                .EVT_ACK_FAILED,
                .EVT_COMPLETE,
                .EVT_FAILED,
                .EVT_REPORT_AVAILABLE,
                .EVT_STATUS_REPLY,
                => {},
                else => continue,
            }
            switch (out.worker_state) {
                .STATE_CONFIGURING,
                .STATE_IDLE,
                .STATE_EXECUTING,
                .STATE_FINALIZING,
                .STATE_EXITED,
                .STATE_FAILED,
                .STATE_CANCELLED,
                => {},
                else => continue,
            }
            self.stats.events_received += 1;
            return true;
        }
    }

    pub fn takeChunk(self: *ControllerEndpoint, out: *ctrl.ArtifactChunk) !bool {
        while (true) {
            var info: DDS.SampleInfo = .{};
            out.* = .{};
            if (!try self.chunk_reader.take_next_sample(out, &info)) return false;
            if (!info.valid_data) continue;
            // Ignore controller-originated NodePlan chunks (artifact_kind == 2).
            if (out.artifact_kind == 2) continue;
            self.stats.chunks_received += 1;
            return true;
        }
    }

    /// Returns true once at least `min_nodes` have matched Command, Event, and ArtifactChunk.
    pub fn managementReady(self: *const ControllerEndpoint, min_nodes: i32) bool {
        var cmd_pub: DDS.PublicationMatchedStatus = .{};
        var evt_sub: DDS.SubscriptionMatchedStatus = .{};
        var chk_sub: DDS.SubscriptionMatchedStatus = .{};
        var chk_pub: DDS.PublicationMatchedStatus = .{};
        if (self.cmd_writer.dataWriter().get_publication_matched_status(&cmd_pub) != DDS.RETCODE_OK) return false;
        if (self.event_reader.dataReader().get_subscription_matched_status(&evt_sub) != DDS.RETCODE_OK) return false;
        if (self.chunk_reader.dataReader().get_subscription_matched_status(&chk_sub) != DDS.RETCODE_OK) return false;
        if (self.chunk_writer.dataWriter().get_publication_matched_status(&chk_pub) != DDS.RETCODE_OK) return false;
        // Controller's own chunk_writer and chunk_reader match each other (+1).
        return cmd_pub.current_count >= min_nodes and
            evt_sub.current_count >= min_nodes and
            chk_sub.current_count >= min_nodes + 1 and
            chk_pub.current_count >= min_nodes + 1;
    }
};

/// DDS management endpoint used by `zzest-node`.
pub const NodeEndpoint = struct {
    alloc: std.mem.Allocator,
    dpf: DDS.DomainParticipantFactory,
    dp: DDS.DomainParticipant,
    status_writer: ctrl_gen.NodeStatusDataWriter,
    event_writer: ctrl_gen.ControlEventDataWriter,
    chunk_writer: ctrl_gen.ArtifactChunkDataWriter,
    cmd_reader: ctrl_gen.ControlCommandDataReader,
    chunk_reader: ctrl_gen.ArtifactChunkDataReader,
    stats: Stats = .{},

    pub fn init(alloc: std.mem.Allocator, mgmt_domain_id: u32) !NodeEndpoint {
        const dpf = DDS.DomainParticipantFactory.get_instance();
        if (dpf.ptr == zzdds.dcps.NIL_PTR) return error.FactoryInitFailed;

        const dp = dpf.create_participant(mgmt_domain_id, .{}, null, 0);
        if (dp.ptr == zzdds.dcps.NIL_PTR) return error.CreateParticipantFailed;
        errdefer {
            _ = dp.delete_contained_entities();
            _ = dpf.delete_participant(dp);
        }

        try registerAllTypes(dp, alloc);

        const t_status = dp.create_topic(codec.TOPIC_NODE_STATUS, TYPE_NODE_STATUS, .{}, null, 0);
        const t_cmd = dp.create_topic(codec.TOPIC_COMMAND, TYPE_COMMAND, .{}, null, 0);
        const t_evt = dp.create_topic(codec.TOPIC_EVENT, TYPE_EVENT, .{}, null, 0);
        const t_chunk = dp.create_topic(codec.TOPIC_ARTIFACT_CHUNK, TYPE_ARTIFACT_CHUNK, .{}, null, 0);
        if (t_status.ptr == zzdds.dcps.NIL_PTR or t_cmd.ptr == zzdds.dcps.NIL_PTR or
            t_evt.ptr == zzdds.dcps.NIL_PTR or t_chunk.ptr == zzdds.dcps.NIL_PTR)
        {
            return error.CreateTopicFailed;
        }

        const pub_ent = dp.create_publisher(.{}, null, 0);
        const sub_ent = dp.create_subscriber(.{}, null, 0);
        if (pub_ent.ptr == zzdds.dcps.NIL_PTR or sub_ent.ptr == zzdds.dcps.NIL_PTR) {
            return error.CreateContainerFailed;
        }

        const td_cmd = dp.lookup_topicdescription(codec.TOPIC_COMMAND);
        const td_chunk = dp.lookup_topicdescription(codec.TOPIC_ARTIFACT_CHUNK);
        if (td_cmd.ptr == zzdds.dcps.NIL_PTR or td_chunk.ptr == zzdds.dcps.NIL_PTR) return error.LookupTopicDescriptionFailed;

        const dw_status = pub_ent.create_datawriter(t_status, writerQos(.TRANSIENT_LOCAL_DURABILITY_QOS, 1), null, 0);
        const dw_evt = pub_ent.create_datawriter(t_evt, writerQos(.VOLATILE_DURABILITY_QOS, 32), null, 0);
        const dw_chunk = pub_ent.create_datawriter(t_chunk, writerQos(.VOLATILE_DURABILITY_QOS, 8), null, 0);
        const dr_cmd = sub_ent.create_datareader(td_cmd, readerQos(.VOLATILE_DURABILITY_QOS, 8), null, 0);
        const dr_chunk = sub_ent.create_datareader(td_chunk, readerQos(.VOLATILE_DURABILITY_QOS, 8), null, 0);
        if (dw_status.ptr == zzdds.dcps.NIL_PTR or dw_evt.ptr == zzdds.dcps.NIL_PTR or
            dw_chunk.ptr == zzdds.dcps.NIL_PTR or dr_cmd.ptr == zzdds.dcps.NIL_PTR or
            dr_chunk.ptr == zzdds.dcps.NIL_PTR)
        {
            return error.CreateEndpointFailed;
        }

        return .{
            .alloc = alloc,
            .dpf = dpf,
            .dp = dp,
            .status_writer = ctrl_gen.NodeStatusDataWriter.init(dw_status, alloc),
            .event_writer = ctrl_gen.ControlEventDataWriter.init(dw_evt, alloc),
            .chunk_writer = ctrl_gen.ArtifactChunkDataWriter.init(dw_chunk, alloc),
            .cmd_reader = ctrl_gen.ControlCommandDataReader.init(dr_cmd, alloc),
            .chunk_reader = ctrl_gen.ArtifactChunkDataReader.init(dr_chunk, alloc),
        };
    }

    pub fn deinit(self: *NodeEndpoint) void {
        _ = self.dp.delete_contained_entities();
        _ = self.dpf.delete_participant(self.dp);
        self.* = undefined;
    }

    pub fn publishStatus(self: *NodeEndpoint, io: std.Io, status: ctrl.NodeStatus, deadline_ns: u64) !void {
        try writeWithDeadline(io, self.status_writer, status, deadline_ns, &self.stats.write_retries);
        self.stats.statuses_published += 1;
    }

    pub fn writeEvent(self: *NodeEndpoint, io: std.Io, ev: ctrl.ControlEvent, deadline_ns: u64) !void {
        try writeWithDeadline(io, self.event_writer, ev, deadline_ns, &self.stats.write_retries);
        self.stats.events_sent += 1;
    }

    pub fn writeChunk(self: *NodeEndpoint, io: std.Io, chunk: ctrl.ArtifactChunk, deadline_ns: u64) !void {
        try writeWithDeadline(io, self.chunk_writer, chunk, deadline_ns, &self.stats.write_retries);
        self.stats.chunks_sent += 1;
    }

    pub fn takeChunk(self: *NodeEndpoint, out: *ctrl.ArtifactChunk) !bool {
        while (true) {
            var info: DDS.SampleInfo = .{};
            out.* = .{};
            if (!try self.chunk_reader.take_next_sample(out, &info)) return false;
            if (!info.valid_data) continue;
            // Only accept controller-originated NodePlan chunks (artifact_kind == 2).
            if (out.artifact_kind != 2) continue;
            self.stats.chunks_received += 1;
            return true;
        }
    }

    pub fn takeCommand(self: *NodeEndpoint, out: *ctrl.ControlCommand) !bool {
        while (true) {
            var info: DDS.SampleInfo = .{};
            out.* = .{};
            if (!try self.cmd_reader.take_next_sample(out, &info)) return false;
            if (!info.valid_data) continue;
            switch (out.kind) {
                .CMD_RESERVE,
                .CMD_INSTALL_PLAN,
                .CMD_LAUNCH,
                .CMD_PREPARE,
                .CMD_ARM,
                .CMD_APPLY,
                .CMD_END_STATE,
                .CMD_FINALIZE,
                .CMD_CANCEL,
                .CMD_RELEASE,
                .CMD_QUERY_STATUS,
                .CMD_ACK_EVENT,
                .CMD_ARTIFACT_REQUEST,
                => {},
                else => continue,
            }
            self.stats.commands_received += 1;
            return true;
        }
    }
};
