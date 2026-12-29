//! Compact node-local execution plan (`NodePlan`) and collected worker
//! artifact (`NodeArtifact`) binary codecs (spec §7.4, §8, §10).
//!
//! - `NodePlan` (`ZZNP` v1): pushed from controller -> node via `ArtifactChunk`
//!   (`artifact_kind = 2`) before `CMD_INSTALL_PLAN`, giving each node the exact
//!   subset of processes, entities, QoS, and per-state actions it owns.
//! - `NodeArtifact` (`ZZNA` v1): pulled from node -> controller via
//!   `ArtifactChunk` (`artifact_kind = 1`) after `CMD_FINALIZE`, carrying entity
//!   identity manifests, timestamped event logs, probe counts, and separated
//!   node-agent vs candidate-worker CPU/RSS resource samples.

const std = @import("std");
const common = @import("zzest_common");
const planner = @import("planner.zig");
const resources = @import("resources.zig");
const ipc_codec = @import("ipc_codec.zig");
const ipc = ipc_codec.types;

pub const ARTIFACT_KIND_NODE_REPORT: u32 = 1;
pub const ARTIFACT_KIND_NODE_PLAN: u32 = 2;

const PLAN_MAGIC: [4]u8 = .{ 'Z', 'Z', 'N', 'P' };
const ARTIFACT_MAGIC: [4]u8 = .{ 'Z', 'Z', 'N', 'A' };
const PLAN_FORMAT_VERSION: u16 = 7;
const ARTIFACT_FORMAT_VERSION: u16 = 6;

pub const MAX_PROCESS_LOG_BYTES: usize = 256 * 1024;
/// Up to 2 streams (stdout + stderr) for every supported worker (4096) and managed service (64).
pub const MAX_PROCESS_LOGS: usize = (4096 + 64) * 2;

pub const WorkloadKind = enum(u8) {
    none = 0,
    throughput = 1,
    rtt_echo = 2,
    transient_local_prepopulate = 3,
    transient_local_catchup = 4,

    pub fn fromByte(b: u8) error{InvalidWorkloadKind}!WorkloadKind {
        return switch (b) {
            0 => .none,
            1 => .throughput,
            2 => .rtt_echo,
            3 => .transient_local_prepopulate,
            4 => .transient_local_catchup,
            else => error.InvalidWorkloadKind,
        };
    }
};

pub const SequenceTrackingMode = enum(u8) {
    exact = 0,
    window64 = 1,

    pub fn fromByte(b: u8) error{InvalidSequenceTrackingMode}!SequenceTrackingMode {
        return switch (b) {
            0 => .exact,
            1 => .window64,
            else => error.InvalidSequenceTrackingMode,
        };
    }
};

pub const NodeWorkloadPlan = struct {
    kind: WorkloadKind = .none,
    payload_bytes: u32 = 64,
    rate_hz: u32 = 0,
    sample_count: u32 = 0,
    reply_topic: []const u8 = "",
    sequence_tracking: SequenceTrackingMode = .exact,
    instance_count: u32 = 0,
};

pub const ServiceKind = enum(u8) {
    zzdds_broker = 1,
};

pub const NodeServicePlan = struct {
    name: []const u8,
    kind: ServiceKind,
    listen: []const u8,
    domain_tag: []const u8,
    max_clients: u32,
};

pub const CompletionMode = enum(u8) {
    expected_graph_ready = 1,
    expected_graph_remaining = 2,
    duration = 3,
};

pub const WorkerRoleKind = enum(u8) {
    writer = 1,
    reader = 2,
};

pub const NodeProcessPlan = struct {
    process_id: u32,
    role_index: u32,
    role: WorkerRoleKind,
    participant_count: u32,
    entity_count: u32,
    entity_id_base: u32,
    best_effort: bool,
    transient_local: bool,
    history_depth: u32,
    topic_name: []const u8,
    use_workload_type: bool = false,
    use_keyed_workload_type: bool = false,
    max_instance_count: u32 = 1,
    partitions: []const []const u8 = &.{},
    discovery: resources.ParticipantDiscovery = .{},
};

pub const ServiceActionKind = enum(u8) {
    stop_service = 1,
    restart_service = 2,

    pub fn fromByte(b: u8) error{InvalidServiceAction}!ServiceActionKind {
        return switch (b) {
            1 => .stop_service,
            2 => .restart_service,
            else => error.InvalidServiceAction,
        };
    }
};

pub const NodeServiceAction = struct {
    service_name: []const u8,
    action: ServiceActionKind,
};

pub const NodeProcessAction = struct {
    process_id: u32,
    mutate: bool,
    delete_entities: bool,
    kill_worker: bool = false,
    wait_for_departure: bool,
    expected_peers: u32,
    expected_ready_peers: u32,
    mutation_kind: u8 = common.fixture.MUTATION_NONE,
    partitions: []const []const u8 = &.{},
};

pub const NodeStatePlan = struct {
    state_id: u32,
    occurrence_epoch: u64,
    name: []const u8,
    timeout_ms: u32,
    duration_ms: u64,
    completion: CompletionMode,
    workload: NodeWorkloadPlan = .{},
    actions: []const NodeProcessAction,
    service_actions: []const NodeServiceAction = &.{},
};

pub const NodePlan = struct {
    arena: std.heap.ArenaAllocator,
    plan_hash: [32]u8,
    candidate_domain_id: u32,
    event_buffer_bytes_per_worker: u64,
    max_artifact_bytes_per_worker: u64,
    run_timeout_ms: u64,
    enable_probe: bool,
    services: []const NodeServicePlan = &.{},
    processes: []const NodeProcessPlan,
    states: []const NodeStatePlan,

    pub fn deinit(self: *NodePlan) void {
        self.arena.deinit();
    }

    /// Extracts the node-local execution plan for `plan_label` from a global
    /// `ExecutionPlan`.
    pub fn fromExecutionPlan(
        backing_alloc: std.mem.Allocator,
        plan: *const planner.ExecutionPlan,
        plan_label: []const u8,
        candidate_domain_id: u32,
        enable_probe: bool,
    ) !NodePlan {
        var arena = std.heap.ArenaAllocator.init(backing_alloc);
        errdefer arena.deinit();
        const a = arena.allocator();

        var services: std.ArrayList(NodeServicePlan) = .empty;
        for (plan.services) |svc| {
            if (!std.mem.eql(u8, svc.node, plan_label)) continue;
            try services.append(a, .{
                .name = try a.dupe(u8, svc.name),
                .kind = .zzdds_broker,
                .listen = try a.dupe(u8, svc.listen),
                .domain_tag = try a.dupe(u8, svc.domain_tag),
                .max_clients = svc.max_clients,
            });
        }

        var any_workload_state = false;
        for (plan.states) |st| {
            if (st.workload.kind != .none) {
                any_workload_state = true;
            }
        }

        var procs: std.ArrayList(NodeProcessPlan) = .empty;
        for (plan.processes) |pp| {
            if (!std.mem.eql(u8, pp.node, plan_label)) continue;
            if (pp.entities.len == 0) return error.EmptyProcessEntities;
            if (any_workload_state and pp.entities.len != 1) return error.UnsupportedProcessLayout;
            const first = pp.entities[0];
            var proc_max_inst: u32 = 1;
            for (plan.states) |st| {
                var is_member = false;
                for (st.member_role_indices) |ri| {
                    if (ri == pp.role_index) {
                        is_member = true;
                        break;
                    }
                }
                if (!is_member) continue;
                if (st.workload.instance_count > 0) {
                    proc_max_inst = @max(proc_max_inst, st.workload.instance_count);
                }
            }
            const use_keyed = std.mem.eql(u8, first.type_ref, "zzest_types::KeyedWorkloadSample") or
                std.mem.eql(u8, first.type_ref, "zzest::KeyedWorkloadSample");
            const use_wl = !use_keyed and (any_workload_state or
                std.mem.eql(u8, first.type_ref, "zzest_types::WorkloadSample") or
                std.mem.eql(u8, first.type_ref, "zzest::WorkloadSample"));
            const p_count: usize = @max(pp.participant_ids.len, 1);
            // Validate that every entity in this process matches the single-worker
            // homogeneous layout (role, topic, partitions, QoS, contiguous entity IDs, and
            // round-robin participant assignment) so we never silently run a
            // different application than the planner validated.
            for (pp.entities, 0..) |ent, ei| {
                if (ent.role != first.role) return error.UnsupportedProcessLayout;
                if (!std.mem.eql(u8, ent.topic_name, first.topic_name)) return error.UnsupportedProcessLayout;
                if (ent.partitions.len != first.partitions.len) return error.UnsupportedProcessLayout;
                for (ent.partitions, first.partitions) |ep, fp| {
                    if (!std.mem.eql(u8, ep, fp)) return error.UnsupportedProcessLayout;
                }
                if (ent.qos.reliability != first.qos.reliability or
                    ent.qos.durability != first.qos.durability or
                    ent.qos.history_depth != first.qos.history_depth)
                {
                    return error.UnsupportedProcessLayout;
                }
                if (ent.entity_id != first.entity_id + @as(u32, @intCast(ei))) {
                    return error.UnsupportedProcessLayout;
                }
                if (pp.participant_ids.len > 0 and ent.participant_id != pp.participant_ids[ei % p_count]) {
                    return error.UnsupportedProcessLayout;
                }
            }
            const dup_parts = try a.alloc([]const u8, first.partitions.len);
            for (first.partitions, dup_parts) |fp, *dp_out| {
                dp_out.* = try a.dupe(u8, fp);
            }
            try procs.append(a, .{
                .process_id = pp.process_id,
                .role_index = pp.role_index,
                .role = switch (first.role) {
                    .writer => .writer,
                    .reader => .reader,
                },
                .participant_count = @intCast(p_count),
                .entity_count = @intCast(pp.entities.len),
                .entity_id_base = first.entity_id,
                .best_effort = first.qos.reliability == .BEST_EFFORT_RELIABILITY_QOS,
                .transient_local = first.qos.durability == .TRANSIENT_LOCAL_DURABILITY_QOS,
                .history_depth = @intCast(@max(first.qos.history_depth, 1)),
                .topic_name = try a.dupe(u8, first.topic_name),
                .use_workload_type = use_wl,
                .use_keyed_workload_type = use_keyed,
                .max_instance_count = proc_max_inst,
                .partitions = dup_parts,
                .discovery = .{
                    .kind = pp.discovery.kind,
                    .peer_discovery_enabled = pp.discovery.peer_discovery_enabled,
                    .multicast_enabled = pp.discovery.multicast_enabled,
                    .broker_enabled = pp.discovery.broker_enabled,
                    .broker_address = try a.dupe(u8, pp.discovery.broker_address),
                    .broker_view = pp.discovery.broker_view,
                    .broker_startup = pp.discovery.broker_startup,
                    .lease_duration_ms = pp.discovery.lease_duration_ms,
                    .announcement_period_ms = pp.discovery.announcement_period_ms,
                    .initial_burst_extra_count = pp.discovery.initial_burst_extra_count,
                    .initial_burst_period_ms = pp.discovery.initial_burst_period_ms,
                    .domain_tag = try a.dupe(u8, pp.discovery.domain_tag),
                    .shmem_enabled = pp.discovery.shmem_enabled,
                    .fragment_size = pp.discovery.fragment_size,
                    .udp_recv_buffer_size = pp.discovery.udp_recv_buffer_size,
                    .udp_send_buffer_size = pp.discovery.udp_send_buffer_size,
                    .tcp_enabled = pp.discovery.tcp_enabled,
                    .tcp_bind_address = try a.dupe(u8, pp.discovery.tcp_bind_address),
                },
            });
        }

        // Track per-process expected peers across states so `wait_for_departure`
        // is set ONLY on processes whose expected peer count actually decreased
        // (e.g. writers when a reader role departs, not surviving sibling readers).
        const prev_peers = try a.alloc(u64, procs.items.len);
        @memset(prev_peers, 0);

        var states: std.ArrayList(NodeStatePlan) = .empty;
        for (plan.states, 0..) |st, si| {
            var actions: std.ArrayList(NodeProcessAction) = .empty;
            for (procs.items, 0..) |np, pi| {
                var mutate = false;
                var delete_entities = false;
                var kill_worker = false;
                var mutation_kind: u8 = common.fixture.MUTATION_NONE;
                var action_parts: []const []const u8 = &.{};
                for (st.entry_ops) |op| {
                    for (op.role_indices) |ri| {
                        if (ri == np.role_index) {
                            mutate = true;
                            switch (op.operation) {
                                .delete_application_entities => delete_entities = true,
                                .kill_worker => kill_worker = true,
                                .create_participants => mutation_kind = common.fixture.MUTATION_CREATE_PARTICIPANTS,
                                .add_endpoints => mutation_kind = common.fixture.MUTATION_ADD_ENDPOINTS,
                                .remove_endpoints => mutation_kind = common.fixture.MUTATION_REMOVE_ENDPOINTS,
                                .update_partitions => {
                                    mutation_kind = common.fixture.MUTATION_UPDATE_PARTITIONS;
                                    const dup_p = try a.alloc([]const u8, op.partitions.len);
                                    for (op.partitions, dup_p) |pt, *out_pt| {
                                        out_pt.* = try a.dupe(u8, pt);
                                    }
                                    action_parts = dup_p;
                                },
                                else => {},
                            }
                        }
                    }
                }

                // Compute total expected peer associations and reliable-ready
                // associations separately so mixed-reliability pairs (e.g.
                // reliable writer <-> best-effort reader) do not wait for
                // reliable readiness from best-effort peers.
                var exp_peers: u64 = 0;
                var exp_ready_peers: u64 = 0;
                for (st.edges) |edge| {
                    if (np.role == .writer and edge.writer_role_index == np.role_index) {
                        const r_role = plan.roles[edge.reader_role_index];
                        const pairs = @as(u64, r_role.count) * edge.pairs_per_instance_pair;
                        exp_peers += pairs;
                        if (edge.reliable) exp_ready_peers += pairs;
                    } else if (np.role == .reader and edge.reader_role_index == np.role_index) {
                        const w_role = plan.roles[edge.writer_role_index];
                        const pairs = @as(u64, w_role.count) * edge.pairs_per_instance_pair;
                        exp_peers += pairs;
                        if (edge.reliable) exp_ready_peers += pairs;
                    }
                }

                const is_endpoint_removal = (mutation_kind == common.fixture.MUTATION_REMOVE_ENDPOINTS);
                const wait_dep = (st.completion == .expected_graph_remaining) and !delete_entities and !kill_worker and !is_endpoint_removal and (prev_peers[pi] > exp_peers);
                prev_peers[pi] = if (delete_entities or kill_worker or is_endpoint_removal) 0 else exp_peers;
                try actions.append(a, .{
                    .process_id = np.process_id,
                    .mutate = mutate,
                    .delete_entities = delete_entities,
                    .kill_worker = kill_worker,
                    .wait_for_departure = wait_dep,
                    .expected_peers = @intCast(@min(exp_peers, std.math.maxInt(u32))),
                    .expected_ready_peers = @intCast(@min(exp_ready_peers, std.math.maxInt(u32))),
                    .mutation_kind = mutation_kind,
                    .partitions = action_parts,
                });
            }

            var svc_actions: std.ArrayList(NodeServiceAction) = .empty;
            for (st.service_ops) |sop| {
                const act_kind: ServiceActionKind = switch (sop.operation) {
                    .stop_service => .stop_service,
                    .restart_service => .restart_service,
                    else => return error.InvalidServiceAction,
                };
                for (sop.service_names) |sn| {
                    var on_this_node = false;
                    for (services.items) |local_svc| {
                        if (std.mem.eql(u8, local_svc.name, sn)) {
                            on_this_node = true;
                            break;
                        }
                    }
                    if (on_this_node) {
                        try svc_actions.append(a, .{
                            .service_name = try a.dupe(u8, sn),
                            .action = act_kind,
                        });
                    }
                }
            }

            const comp_mode: CompletionMode = switch (st.completion) {
                .expected_graph_ready => .expected_graph_ready,
                .expected_graph_remaining => .expected_graph_remaining,
                .duration => .duration,
                else => return error.InvalidCompletionMode,
            };

            const wl_kind: WorkloadKind = switch (st.workload.kind) {
                .none => .none,
                .throughput => .throughput,
                .rtt_echo => .rtt_echo,
                .transient_local_prepopulate => .transient_local_prepopulate,
                .transient_local_catchup => .transient_local_catchup,
                else => .none,
            };

            const seq_mode: SequenceTrackingMode = switch (st.workload.sequence_tracking) {
                .exact => .exact,
                .window64 => .window64,
                else => .exact,
            };

            try states.append(a, .{
                .state_id = st.state_id,
                .occurrence_epoch = @intCast(si + 1),
                .name = try a.dupe(u8, st.name),
                .timeout_ms = @intCast(@max(st.timeout_ns / std.time.ns_per_ms, 1_000)),
                .duration_ms = if (st.duration_ns) |d| d / std.time.ns_per_ms else 0,
                .completion = comp_mode,
                .workload = .{
                    .kind = wl_kind,
                    .payload_bytes = st.workload.payload_bytes,
                    .rate_hz = st.workload.rate_hz,
                    .sample_count = st.workload.sample_count,
                    .reply_topic = try a.dupe(u8, st.workload.reply_topic),
                    .sequence_tracking = seq_mode,
                    .instance_count = st.workload.instance_count,
                },
                .actions = try actions.toOwnedSlice(a),
                .service_actions = try svc_actions.toOwnedSlice(a),
            });
        }

        return .{
            .arena = arena,
            .plan_hash = plan.plan_hash,
            .candidate_domain_id = candidate_domain_id,
            .event_buffer_bytes_per_worker = plan.event_buffer_bytes_per_worker,
            .max_artifact_bytes_per_worker = plan.limits.max_artifact_bytes_per_worker,
            .run_timeout_ms = @max(plan.run_timeout_ns / std.time.ns_per_ms, 5_000),
            .enable_probe = enable_probe,
            .services = try services.toOwnedSlice(a),
            .processes = try procs.toOwnedSlice(a),
            .states = try states.toOwnedSlice(a),
        };
    }

    pub fn encode(self: *const NodePlan, alloc: std.mem.Allocator) ![]u8 {
        var buf: std.ArrayList(u8) = .empty;
        errdefer buf.deinit(alloc);

        try buf.appendSlice(alloc, &PLAN_MAGIC);
        try writeInt(&buf, alloc, u16, PLAN_FORMAT_VERSION);
        try buf.appendSlice(alloc, &self.plan_hash);
        try writeInt(&buf, alloc, u32, self.candidate_domain_id);
        try writeInt(&buf, alloc, u64, self.event_buffer_bytes_per_worker);
        try writeInt(&buf, alloc, u64, self.max_artifact_bytes_per_worker);
        try writeInt(&buf, alloc, u64, self.run_timeout_ms);
        try buf.append(alloc, @intFromBool(self.enable_probe));

        try writeInt(&buf, alloc, u32, @intCast(self.processes.len));
        for (self.processes) |p| {
            try writeInt(&buf, alloc, u32, p.process_id);
            try writeInt(&buf, alloc, u32, p.role_index);
            try buf.append(alloc, @backingInt(p.role));
            try writeInt(&buf, alloc, u32, p.participant_count);
            try writeInt(&buf, alloc, u32, p.entity_count);
            try writeInt(&buf, alloc, u32, p.entity_id_base);
            try buf.append(alloc, @intFromBool(p.best_effort));
            try buf.append(alloc, @intFromBool(p.transient_local));
            try writeInt(&buf, alloc, u32, p.history_depth);
            try writeStr(&buf, alloc, p.topic_name);
            try buf.append(alloc, @intFromBool(p.use_workload_type));
            try buf.append(alloc, @intFromBool(p.use_keyed_workload_type));
            try writeInt(&buf, alloc, u32, p.max_instance_count);
            try writeInt(&buf, alloc, u16, @intCast(p.partitions.len));
            for (p.partitions) |part| {
                try writeStr(&buf, alloc, part);
            }
            try buf.append(alloc, @intCast(@backingInt(p.discovery.kind)));
            try writeOptBool(&buf, alloc, p.discovery.peer_discovery_enabled);
            try writeOptBool(&buf, alloc, p.discovery.multicast_enabled);
            try writeOptBool(&buf, alloc, p.discovery.broker_enabled);
            try writeStr(&buf, alloc, p.discovery.broker_address);
            try buf.append(alloc, @intCast(@backingInt(p.discovery.broker_view)));
            try buf.append(alloc, @intCast(@backingInt(p.discovery.broker_startup)));
            try writeInt(&buf, alloc, u32, p.discovery.lease_duration_ms);
            try writeInt(&buf, alloc, u32, p.discovery.announcement_period_ms);
            try writeOptU32(&buf, alloc, p.discovery.initial_burst_extra_count);
            try writeInt(&buf, alloc, u32, p.discovery.initial_burst_period_ms);
            try writeStr(&buf, alloc, p.discovery.domain_tag);
            try writeOptBool(&buf, alloc, p.discovery.shmem_enabled);
            try writeInt(&buf, alloc, u16, p.discovery.fragment_size);
            try writeInt(&buf, alloc, u32, p.discovery.udp_recv_buffer_size);
            try writeInt(&buf, alloc, u32, p.discovery.udp_send_buffer_size);
            try writeOptBool(&buf, alloc, p.discovery.tcp_enabled);
            try writeStr(&buf, alloc, p.discovery.tcp_bind_address);
        }

        try writeInt(&buf, alloc, u32, @intCast(self.services.len));
        for (self.services) |svc| {
            try writeStr(&buf, alloc, svc.name);
            try buf.append(alloc, @backingInt(svc.kind));
            try writeStr(&buf, alloc, svc.listen);
            try writeStr(&buf, alloc, svc.domain_tag);
            try writeInt(&buf, alloc, u32, svc.max_clients);
        }

        try writeInt(&buf, alloc, u32, @intCast(self.states.len));
        for (self.states) |st| {
            try writeInt(&buf, alloc, u32, st.state_id);
            try writeInt(&buf, alloc, u64, st.occurrence_epoch);
            try writeStr(&buf, alloc, st.name);
            try writeInt(&buf, alloc, u32, st.timeout_ms);
            try writeInt(&buf, alloc, u64, st.duration_ms);
            try buf.append(alloc, @backingInt(st.completion));
            try buf.append(alloc, @backingInt(st.workload.kind));
            try writeInt(&buf, alloc, u32, st.workload.payload_bytes);
            try writeInt(&buf, alloc, u32, st.workload.rate_hz);
            try writeInt(&buf, alloc, u32, st.workload.sample_count);
            try writeStr(&buf, alloc, st.workload.reply_topic);
            try buf.append(alloc, @backingInt(st.workload.sequence_tracking));
            try writeInt(&buf, alloc, u32, st.workload.instance_count);
            try writeInt(&buf, alloc, u32, @intCast(st.actions.len));
            for (st.actions) |act| {
                try writeInt(&buf, alloc, u32, act.process_id);
                try buf.append(alloc, @intFromBool(act.mutate));
                try buf.append(alloc, @intFromBool(act.delete_entities));
                try buf.append(alloc, @intFromBool(act.kill_worker));
                try buf.append(alloc, @intFromBool(act.wait_for_departure));
                try writeInt(&buf, alloc, u32, act.expected_peers);
                try writeInt(&buf, alloc, u32, act.expected_ready_peers);
                try buf.append(alloc, act.mutation_kind);
                try writeInt(&buf, alloc, u16, @intCast(act.partitions.len));
                for (act.partitions) |pt| {
                    try writeStr(&buf, alloc, pt);
                }
            }
            try writeInt(&buf, alloc, u32, @intCast(st.service_actions.len));
            for (st.service_actions) |sa| {
                try writeStr(&buf, alloc, sa.service_name);
                try buf.append(alloc, @backingInt(sa.action));
            }
        }

        return buf.toOwnedSlice(alloc);
    }

    pub fn decode(backing_alloc: std.mem.Allocator, bytes: []const u8) !NodePlan {
        var r = Reader{ .bytes = bytes };
        const magic = try r.readBytes(4);
        if (!std.mem.eql(u8, magic, &PLAN_MAGIC)) return error.InvalidPlanMagic;
        const ver = try r.readInt(u16);
        if (ver < 1 or ver > PLAN_FORMAT_VERSION) return error.UnsupportedPlanVersion;

        var arena = std.heap.ArenaAllocator.init(backing_alloc);
        errdefer arena.deinit();
        const a = arena.allocator();

        var plan_hash: [32]u8 = undefined;
        @memcpy(&plan_hash, try r.readBytes(32));
        const candidate_domain_id = try r.readInt(u32);
        const event_buffer_bytes_per_worker = try r.readInt(u64);
        const max_artifact_bytes_per_worker = try r.readInt(u64);
        const run_timeout_ms = try r.readInt(u64);
        const enable_probe = try r.readBool();

        const proc_count = try r.readInt(u32);
        if (proc_count > 4096) return error.TooManyProcesses;
        const procs = try a.alloc(NodeProcessPlan, proc_count);
        for (procs) |*p| {
            p.process_id = try r.readInt(u32);
            p.role_index = try r.readInt(u32);
            p.role = switch (try r.readByte()) {
                1 => .writer,
                2 => .reader,
                else => return error.InvalidRoleKind,
            };
            p.participant_count = try r.readInt(u32);
            p.entity_count = try r.readInt(u32);
            p.entity_id_base = try r.readInt(u32);
            p.best_effort = try r.readBool();
            p.transient_local = try r.readBool();
            p.history_depth = try r.readInt(u32);
            p.topic_name = try a.dupe(u8, try r.readStr(128));
            p.use_workload_type = if (ver >= 3) try r.readBool() else false;
            p.use_keyed_workload_type = if (ver >= 5) try r.readBool() else false;
            p.max_instance_count = if (ver >= 5) try r.readInt(u32) else 1;
            if (ver >= 5) {
                const part_count = try r.readInt(u16);
                if (part_count > 16) return error.InvalidDiscoveryConfig;
                const parts = try a.alloc([]const u8, part_count);
                for (parts) |*pt| {
                    pt.* = try a.dupe(u8, try r.readStr(64));
                }
                p.partitions = parts;
            } else {
                p.partitions = &.{};
            }
            if (ver >= 2) {
                const dk_raw = try r.readByte();
                const dk: resources.schema.DiscoveryKind = switch (dk_raw) {
                    0 => .DISCOVERY_SPDP,
                    1 => .DISCOVERY_BROKER,
                    else => return error.InvalidDiscoveryConfig,
                };
                const peer_disc = try r.readOptBool();
                const mcast = try r.readOptBool();
                const broker_en = try r.readOptBool();
                const broker_addr = try a.dupe(u8, try r.readStr(256));
                const bv_raw = try r.readByte();
                const bv: resources.schema.BrokerViewPolicy = switch (bv_raw) {
                    0 => .BROKER_VIEW_ALL,
                    1 => .BROKER_VIEW_TOPIC_CANDIDATES,
                    2 => .BROKER_VIEW_TOPIC_PARTITION_CANDIDATES,
                    else => return error.InvalidDiscoveryConfig,
                };
                const bs_raw = try r.readByte();
                const bs: resources.schema.BrokerStartupPolicy = switch (bs_raw) {
                    0 => .BROKER_ALLOW_DEGRADED,
                    1 => .BROKER_REQUIRE_READY,
                    else => return error.InvalidDiscoveryConfig,
                };
                const lease_ms = try r.readInt(u32);
                const ann_ms = try r.readInt(u32);
                const burst_cnt = try r.readOptU32();
                const burst_ms = try r.readInt(u32);
                const tag = try a.dupe(u8, try r.readStr(128));
                const shmem_en = if (ver >= 5) try r.readOptBool() else null;
                const frag_sz: u16 = if (ver >= 6) try r.readInt(u16) else 0;
                const udp_rb: u32 = if (ver >= 6) try r.readInt(u32) else 0;
                const udp_sb: u32 = if (ver >= 6) try r.readInt(u32) else 0;
                const tcp_en: ?bool = if (ver >= 6) try r.readOptBool() else null;
                const tcp_addr: []const u8 = if (ver >= 6) try a.dupe(u8, try r.readStr(128)) else "";
                p.discovery = .{
                    .kind = dk,
                    .peer_discovery_enabled = peer_disc,
                    .multicast_enabled = mcast,
                    .broker_enabled = broker_en,
                    .broker_address = broker_addr,
                    .broker_view = bv,
                    .broker_startup = bs,
                    .lease_duration_ms = lease_ms,
                    .announcement_period_ms = ann_ms,
                    .initial_burst_extra_count = burst_cnt,
                    .initial_burst_period_ms = burst_ms,
                    .domain_tag = tag,
                    .shmem_enabled = shmem_en,
                    .fragment_size = frag_sz,
                    .udp_recv_buffer_size = udp_rb,
                    .udp_send_buffer_size = udp_sb,
                    .tcp_enabled = tcp_en,
                    .tcp_bind_address = tcp_addr,
                };
            } else {
                p.discovery = .{};
            }
        }

        const services: []NodeServicePlan = if (ver >= 2) blk: {
            const svc_count = try r.readInt(u32);
            if (svc_count > 64) return error.TooManyServices;
            const svcs = try a.alloc(NodeServicePlan, svc_count);
            for (svcs) |*svc| {
                svc.name = try a.dupe(u8, try r.readStr(64));
                svc.kind = switch (try r.readByte()) {
                    1 => .zzdds_broker,
                    else => return error.InvalidServiceKind,
                };
                svc.listen = try a.dupe(u8, try r.readStr(256));
                svc.domain_tag = try a.dupe(u8, try r.readStr(128));
                svc.max_clients = try r.readInt(u32);
            }
            break :blk svcs;
        } else &.{};

        const state_count = try r.readInt(u32);
        if (state_count > 1024) return error.TooManyStates;
        const states = try a.alloc(NodeStatePlan, state_count);
        for (states) |*st| {
            st.state_id = try r.readInt(u32);
            st.occurrence_epoch = try r.readInt(u64);
            st.name = try a.dupe(u8, try r.readStr(128));
            st.timeout_ms = try r.readInt(u32);
            st.duration_ms = try r.readInt(u64);
            st.completion = switch (try r.readByte()) {
                1 => .expected_graph_ready,
                2 => .expected_graph_remaining,
                3 => .duration,
                else => return error.InvalidCompletionMode,
            };
            if (ver >= 3) {
                st.workload = .{
                    .kind = try WorkloadKind.fromByte(try r.readByte()),
                    .payload_bytes = try r.readInt(u32),
                    .rate_hz = try r.readInt(u32),
                    .sample_count = try r.readInt(u32),
                    .reply_topic = try a.dupe(u8, try r.readStr(128)),
                    .sequence_tracking = try SequenceTrackingMode.fromByte(try r.readByte()),
                    .instance_count = if (ver >= 5) try r.readInt(u32) else 0,
                };
            } else {
                st.workload = .{};
            }
            const act_count = try r.readInt(u32);
            if (act_count > 4096) return error.TooManyActions;
            const acts = try a.alloc(NodeProcessAction, act_count);
            for (acts) |*act| {
                act.process_id = try r.readInt(u32);
                act.mutate = try r.readBool();
                act.delete_entities = try r.readBool();
                act.kill_worker = if (ver >= 4) try r.readBool() else false;
                act.wait_for_departure = try r.readBool();
                act.expected_peers = try r.readInt(u32);
                act.expected_ready_peers = try r.readInt(u32);
                if (ver >= 7) {
                    act.mutation_kind = try r.readByte();
                    const p_cnt = try r.readInt(u16);
                    if (p_cnt > 16) return error.InvalidDiscoveryConfig;
                    const pts = try a.alloc([]const u8, p_cnt);
                    for (pts) |*pt| {
                        pt.* = try a.dupe(u8, try r.readStr(64));
                    }
                    act.partitions = pts;
                } else {
                    act.mutation_kind = common.fixture.MUTATION_NONE;
                    act.partitions = &.{};
                }
            }
            st.actions = acts;
            if (ver >= 4) {
                const sa_count = try r.readInt(u32);
                if (sa_count > 64) return error.TooManyServices;
                const sas = try a.alloc(NodeServiceAction, sa_count);
                for (sas) |*sa| {
                    sa.service_name = try a.dupe(u8, try r.readStr(64));
                    sa.action = try ServiceActionKind.fromByte(try r.readByte());
                }
                st.service_actions = sas;
            } else {
                st.service_actions = &.{};
            }
        }
        if (r.pos != bytes.len) return error.TrailingBytes;

        return .{
            .arena = arena,
            .plan_hash = plan_hash,
            .candidate_domain_id = candidate_domain_id,
            .event_buffer_bytes_per_worker = event_buffer_bytes_per_worker,
            .max_artifact_bytes_per_worker = max_artifact_bytes_per_worker,
            .run_timeout_ms = run_timeout_ms,
            .enable_probe = enable_probe,
            .services = services,
            .processes = procs,
            .states = states,
        };
    }
};

pub const EntityRecord = struct {
    entity_id: u32,
    generation: u32,
    role: WorkerRoleKind,
    participant_guid: [16]u8,
    endpoint_guid: [16]u8,
    topic_name: []const u8,
};

pub const EventEntry = struct {
    event_id: u64,
    state_id: u32,
    occurrence_epoch: u64,
    entity_id: u32,
    generation: u32,
    kind: ipc.EventKind,
    local_monotonic_ns: u64,
    peer_guid: [16]u8,
    peer_guid_known: bool,
};

pub const WorkloadArtifact = struct {
    state_id: u32,
    occurrence_epoch: u64,
    workload_kind: WorkloadKind,
    payload_bytes: u32,
    duration_ns: u64,
    samples_sent: u64,
    samples_received: u64,
    bytes_sent: u64,
    bytes_received: u64,
    samples_lost: u64,
    samples_out_of_order: u64,
    samples_duplicate: u64,
    payload_corrupt: u64,
    catchup_first_ns: ?u64 = null,
    catchup_complete_ns: ?u64 = null,
    rtt_valid_count: u64 = 0,
    rtt_invalid_count: u64 = 0,
    rtt_overflow_count: u64 = 0,
    rtt_min_ns: u64 = 0,
    rtt_max_ns: u64 = 0,
    rtt_mean_ns: f64 = 0.0,
    rtt_m2: f64 = 0.0,
    rtt_bins_truncated: bool = false,
    seq_tracking_overflow: bool = false,
    rtt_bins: []const common.stats.Histogram.SparseBin = &.{},
};

pub const WorkerArtifact = struct {
    process_id: u32,
    role_index: u32,
    candidate_version: []const u8,
    worker_build_mode: []const u8 = "unknown",
    clock_source: []const u8,
    clock_resolution_ns: u64,
    wall_start_unix_ns: i64,
    dropped_events: u64,
    underflow_anomalies: u64,
    probe_sent: u32,
    probe_received: u32,
    probe_failed: bool = false,
    worker_cpu_ns: ?u64 = null,
    worker_wall_ns: ?u64 = null,
    worker_rss_bytes: ?u64 = null,
    worker_peak_rss_bytes: ?u64 = null,
    entities: []const EntityRecord,
    events: []const EventEntry,
    workloads: []const WorkloadArtifact = &.{},
};

pub const ProcessLog = struct {
    name: []const u8,
    truncated: bool = false,
    data: []const u8,
};

pub const NodeArtifact = struct {
    arena: std.heap.ArenaAllocator,
    node_label: []const u8,
    node_incarnation: [16]u8,
    os_arch: []const u8,
    worker_version: []const u8,
    worker_binary_sha256: [32]u8,
    run_id: [16]u8,
    plan_hash: [32]u8,
    candidate_domain_id: u32,
    states_executed: u32,
    node_agent_cpu_ns: ?u64 = null,
    node_agent_wall_ns: ?u64 = null,
    node_agent_rss_bytes: ?u64 = null,
    node_agent_peak_rss_bytes: ?u64 = null,
    peak_rss_semantics: []const u8 = "unavailable",
    service_count: u32 = 0,
    services_cpu_ns: ?u64 = null,
    services_wall_ns: ?u64 = null,
    services_peak_rss_bytes: ?u64 = null,
    net_udp_in_datagrams: ?u64 = null,
    net_udp_out_datagrams: ?u64 = null,
    net_udp_rcvbuf_errors: ?u64 = null,
    net_rx_bytes: ?u64 = null,
    net_tx_bytes: ?u64 = null,
    workers: []const WorkerArtifact,
    logs: []const ProcessLog = &.{},

    pub fn deinit(self: *NodeArtifact) void {
        self.arena.deinit();
    }

    pub fn encode(self: *const NodeArtifact, alloc: std.mem.Allocator) ![]u8 {
        var buf: std.ArrayList(u8) = .empty;
        errdefer buf.deinit(alloc);

        try buf.appendSlice(alloc, &ARTIFACT_MAGIC);
        try writeInt(&buf, alloc, u16, ARTIFACT_FORMAT_VERSION);
        try writeStr(&buf, alloc, self.node_label);
        try buf.appendSlice(alloc, &self.node_incarnation);
        try writeStr(&buf, alloc, self.os_arch);
        try writeStr(&buf, alloc, self.worker_version);
        try buf.appendSlice(alloc, &self.worker_binary_sha256);
        try buf.appendSlice(alloc, &self.run_id);
        try buf.appendSlice(alloc, &self.plan_hash);
        try writeInt(&buf, alloc, u32, self.candidate_domain_id);
        try writeInt(&buf, alloc, u32, self.states_executed);
        try writeOptU64(&buf, alloc, self.node_agent_cpu_ns);
        try writeOptU64(&buf, alloc, self.node_agent_wall_ns);
        try writeOptU64(&buf, alloc, self.node_agent_rss_bytes);
        try writeOptU64(&buf, alloc, self.node_agent_peak_rss_bytes);
        try writeStr(&buf, alloc, self.peak_rss_semantics);
        try writeInt(&buf, alloc, u32, self.service_count);
        try writeOptU64(&buf, alloc, self.services_cpu_ns);
        try writeOptU64(&buf, alloc, self.services_wall_ns);
        try writeOptU64(&buf, alloc, self.services_peak_rss_bytes);

        try writeInt(&buf, alloc, u32, @intCast(self.workers.len));
        for (self.workers) |w| {
            try writeInt(&buf, alloc, u32, w.process_id);
            try writeInt(&buf, alloc, u32, w.role_index);
            try writeStr(&buf, alloc, w.candidate_version);
            try writeStr(&buf, alloc, w.worker_build_mode);
            try writeStr(&buf, alloc, w.clock_source);
            try writeInt(&buf, alloc, u64, w.clock_resolution_ns);
            try writeInt(&buf, alloc, i64, w.wall_start_unix_ns);
            try writeInt(&buf, alloc, u64, w.dropped_events);
            try writeInt(&buf, alloc, u64, w.underflow_anomalies);
            try writeInt(&buf, alloc, u32, w.probe_sent);
            try writeInt(&buf, alloc, u32, w.probe_received);
            try buf.append(alloc, @intFromBool(w.probe_failed));
            try writeOptU64(&buf, alloc, w.worker_cpu_ns);
            try writeOptU64(&buf, alloc, w.worker_wall_ns);
            try writeOptU64(&buf, alloc, w.worker_rss_bytes);
            try writeOptU64(&buf, alloc, w.worker_peak_rss_bytes);

            try writeInt(&buf, alloc, u32, @intCast(w.entities.len));
            for (w.entities) |e| {
                try writeInt(&buf, alloc, u32, e.entity_id);
                try writeInt(&buf, alloc, u32, e.generation);
                try buf.append(alloc, @backingInt(e.role));
                try buf.appendSlice(alloc, &e.participant_guid);
                try buf.appendSlice(alloc, &e.endpoint_guid);
                try writeStr(&buf, alloc, e.topic_name);
            }

            try writeInt(&buf, alloc, u32, @intCast(w.events.len));
            for (w.events) |ev| {
                try writeInt(&buf, alloc, u64, ev.event_id);
                try writeInt(&buf, alloc, u32, ev.state_id);
                try writeInt(&buf, alloc, u64, ev.occurrence_epoch);
                try writeInt(&buf, alloc, u32, ev.entity_id);
                try writeInt(&buf, alloc, u32, ev.generation);
                try buf.append(alloc, @intCast(@backingInt(ev.kind)));
                try writeInt(&buf, alloc, u64, ev.local_monotonic_ns);
                try buf.appendSlice(alloc, &ev.peer_guid);
                try buf.append(alloc, @intFromBool(ev.peer_guid_known));
            }

            try writeInt(&buf, alloc, u32, @intCast(w.workloads.len));
            for (w.workloads) |wl| {
                try writeInt(&buf, alloc, u32, wl.state_id);
                try writeInt(&buf, alloc, u64, wl.occurrence_epoch);
                try buf.append(alloc, @backingInt(wl.workload_kind));
                try writeInt(&buf, alloc, u32, wl.payload_bytes);
                try writeInt(&buf, alloc, u64, wl.duration_ns);
                try writeInt(&buf, alloc, u64, wl.samples_sent);
                try writeInt(&buf, alloc, u64, wl.samples_received);
                try writeInt(&buf, alloc, u64, wl.bytes_sent);
                try writeInt(&buf, alloc, u64, wl.bytes_received);
                try writeInt(&buf, alloc, u64, wl.samples_lost);
                try writeInt(&buf, alloc, u64, wl.samples_out_of_order);
                try writeInt(&buf, alloc, u64, wl.samples_duplicate);
                try writeInt(&buf, alloc, u64, wl.payload_corrupt);
                try writeOptU64(&buf, alloc, wl.catchup_first_ns);
                try writeOptU64(&buf, alloc, wl.catchup_complete_ns);
                try writeInt(&buf, alloc, u64, wl.rtt_valid_count);
                try writeInt(&buf, alloc, u64, wl.rtt_invalid_count);
                try writeInt(&buf, alloc, u64, wl.rtt_overflow_count);
                try writeInt(&buf, alloc, u64, wl.rtt_min_ns);
                try writeInt(&buf, alloc, u64, wl.rtt_max_ns);
                try writeInt(&buf, alloc, u64, @bitCast(wl.rtt_mean_ns));
                try writeInt(&buf, alloc, u64, @bitCast(wl.rtt_m2));
                try buf.append(alloc, @intFromBool(wl.rtt_bins_truncated));
                try buf.append(alloc, @intFromBool(wl.seq_tracking_overflow));
                try writeInt(&buf, alloc, u32, @intCast(wl.rtt_bins.len));
                for (wl.rtt_bins) |b| {
                    try writeInt(&buf, alloc, u16, b.bin);
                    try writeInt(&buf, alloc, u64, b.count);
                }
            }
        }

        if (self.logs.len > MAX_PROCESS_LOGS) return error.TooManyLogs;
        try writeInt(&buf, alloc, u32, @intCast(self.logs.len));
        for (self.logs) |lg| {
            try writeStr(&buf, alloc, lg.name);
            try buf.append(alloc, @intFromBool(lg.truncated));
            try writeInt(&buf, alloc, u32, @intCast(lg.data.len));
            try buf.appendSlice(alloc, lg.data);
        }

        try writeOptU64(&buf, alloc, self.net_udp_in_datagrams);
        try writeOptU64(&buf, alloc, self.net_udp_out_datagrams);
        try writeOptU64(&buf, alloc, self.net_udp_rcvbuf_errors);
        try writeOptU64(&buf, alloc, self.net_rx_bytes);
        try writeOptU64(&buf, alloc, self.net_tx_bytes);

        return buf.toOwnedSlice(alloc);
    }

    pub fn decode(backing_alloc: std.mem.Allocator, bytes: []const u8) !NodeArtifact {
        var r = Reader{ .bytes = bytes };
        const magic = try r.readBytes(4);
        if (!std.mem.eql(u8, magic, &ARTIFACT_MAGIC)) return error.InvalidArtifactMagic;
        const ver = try r.readInt(u16);
        if (ver < 1 or ver > ARTIFACT_FORMAT_VERSION) return error.UnsupportedArtifactVersion;

        var arena = std.heap.ArenaAllocator.init(backing_alloc);
        errdefer arena.deinit();
        const a = arena.allocator();

        const node_label = try a.dupe(u8, try r.readStr(64));
        var node_inc: [16]u8 = undefined;
        @memcpy(&node_inc, try r.readBytes(16));
        const os_arch = try a.dupe(u8, try r.readStr(64));
        const worker_version = try a.dupe(u8, try r.readStr(128));
        var worker_sha: [32]u8 = undefined;
        @memcpy(&worker_sha, try r.readBytes(32));
        var run_id: [16]u8 = undefined;
        @memcpy(&run_id, try r.readBytes(16));
        var plan_hash: [32]u8 = undefined;
        @memcpy(&plan_hash, try r.readBytes(32));
        const candidate_domain_id = try r.readInt(u32);
        const states_executed = try r.readInt(u32);
        const node_agent_cpu_ns = try r.readOptU64();
        const node_agent_wall_ns = try r.readOptU64();
        const node_agent_rss_bytes = try r.readOptU64();
        const node_agent_peak_rss_bytes = try r.readOptU64();
        const peak_rss_semantics = try a.dupe(u8, try r.readStr(64));
        const service_count: u32 = if (ver >= 3) try r.readInt(u32) else 0;
        const services_cpu_ns: ?u64 = if (ver >= 3) try r.readOptU64() else null;
        const services_wall_ns: ?u64 = if (ver >= 3) try r.readOptU64() else null;
        const services_peak_rss_bytes: ?u64 = if (ver >= 3) try r.readOptU64() else null;

        const worker_count = try r.readInt(u32);
        if (worker_count > 4096) return error.TooManyWorkers;
        const workers = try a.alloc(WorkerArtifact, worker_count);
        for (workers) |*w| {
            w.process_id = try r.readInt(u32);
            w.role_index = try r.readInt(u32);
            w.candidate_version = try a.dupe(u8, try r.readStr(128));
            w.worker_build_mode = if (ver >= 2)
                try a.dupe(u8, try r.readStr(32))
            else
                "unknown";
            w.clock_source = try a.dupe(u8, try r.readStr(64));
            w.clock_resolution_ns = try r.readInt(u64);
            w.wall_start_unix_ns = try r.readInt(i64);
            w.dropped_events = try r.readInt(u64);
            w.underflow_anomalies = try r.readInt(u64);
            w.probe_sent = try r.readInt(u32);
            w.probe_received = try r.readInt(u32);
            w.probe_failed = try r.readBool();
            w.worker_cpu_ns = try r.readOptU64();
            w.worker_wall_ns = try r.readOptU64();
            w.worker_rss_bytes = try r.readOptU64();
            w.worker_peak_rss_bytes = try r.readOptU64();

            const ent_count = try r.readInt(u32);
            if (ent_count > 256) return error.TooManyEntities;
            const ents = try a.alloc(EntityRecord, ent_count);
            for (ents) |*e| {
                e.entity_id = try r.readInt(u32);
                e.generation = try r.readInt(u32);
                e.role = switch (try r.readByte()) {
                    1 => .writer,
                    2 => .reader,
                    else => return error.InvalidRoleKind,
                };
                @memcpy(&e.participant_guid, try r.readBytes(16));
                @memcpy(&e.endpoint_guid, try r.readBytes(16));
                e.topic_name = try a.dupe(u8, try r.readStr(128));
            }
            w.entities = ents;

            const ev_count = try r.readInt(u32);
            if (ev_count > 65536) return error.TooManyEvents;
            const evs = try a.alloc(EventEntry, ev_count);
            for (evs) |*ev| {
                ev.event_id = try r.readInt(u64);
                ev.state_id = try r.readInt(u32);
                ev.occurrence_epoch = try r.readInt(u64);
                ev.entity_id = try r.readInt(u32);
                ev.generation = try r.readInt(u32);
                const raw_kind = try r.readByte();
                ev.kind = switch (raw_kind) {
                    0 => .EVT_ENTITY_CREATED,
                    1 => .EVT_MATCHED,
                    2 => .EVT_RELIABLE_READY,
                    3 => .EVT_RELIABLE_NOT_READY,
                    4 => .EVT_UNMATCHED,
                    5 => .EVT_ENTITY_DELETED,
                    else => return error.InvalidEventKind,
                };
                ev.local_monotonic_ns = try r.readInt(u64);
                @memcpy(&ev.peer_guid, try r.readBytes(16));
                ev.peer_guid_known = try r.readBool();
            }
            w.events = evs;

            if (ver >= 4) {
                const wl_count = try r.readInt(u32);
                if (wl_count > 64) return error.TooManyWorkloads;
                const wls = try a.alloc(WorkloadArtifact, wl_count);
                for (wls) |*wl| {
                    wl.state_id = try r.readInt(u32);
                    wl.occurrence_epoch = try r.readInt(u64);
                    wl.workload_kind = try WorkloadKind.fromByte(try r.readByte());
                    wl.payload_bytes = try r.readInt(u32);
                    wl.duration_ns = try r.readInt(u64);
                    wl.samples_sent = try r.readInt(u64);
                    wl.samples_received = try r.readInt(u64);
                    wl.bytes_sent = try r.readInt(u64);
                    wl.bytes_received = try r.readInt(u64);
                    wl.samples_lost = try r.readInt(u64);
                    wl.samples_out_of_order = try r.readInt(u64);
                    wl.samples_duplicate = try r.readInt(u64);
                    wl.payload_corrupt = try r.readInt(u64);
                    wl.catchup_first_ns = try r.readOptU64();
                    wl.catchup_complete_ns = try r.readOptU64();
                    wl.rtt_valid_count = try r.readInt(u64);
                    wl.rtt_invalid_count = try r.readInt(u64);
                    wl.rtt_overflow_count = try r.readInt(u64);
                    wl.rtt_min_ns = try r.readInt(u64);
                    wl.rtt_max_ns = try r.readInt(u64);
                    wl.rtt_mean_ns = @bitCast(try r.readInt(u64));
                    wl.rtt_m2 = @bitCast(try r.readInt(u64));
                    wl.rtt_bins_truncated = try r.readBool();
                    wl.seq_tracking_overflow = try r.readBool();
                    const bin_count = try r.readInt(u32);
                    if (bin_count > 1024) return error.TooManyHistogramBins;
                    const bins = try a.alloc(common.stats.Histogram.SparseBin, bin_count);
                    for (bins) |*b| {
                        b.bin = try r.readInt(u16);
                        b.count = try r.readInt(u64);
                    }
                    wl.rtt_bins = bins;
                }
                w.workloads = wls;
            } else {
                w.workloads = &.{};
            }
        }

        const logs: []ProcessLog = if (ver >= 5) blk: {
            const log_count = try r.readInt(u32);
            if (log_count > MAX_PROCESS_LOGS) return error.TooManyLogs;
            const out_logs = try a.alloc(ProcessLog, log_count);
            for (out_logs) |*lg| {
                lg.name = try a.dupe(u8, try r.readStr(64));
                lg.truncated = try r.readBool();
                const data_len = try r.readInt(u32);
                if (data_len > MAX_PROCESS_LOG_BYTES * 2) return error.LogTooLarge;
                lg.data = try a.dupe(u8, try r.readBytes(data_len));
            }
            break :blk out_logs;
        } else &.{};

        const net_udp_in_datagrams: ?u64 = if (ver >= 6) try r.readOptU64() else null;
        const net_udp_out_datagrams: ?u64 = if (ver >= 6) try r.readOptU64() else null;
        const net_udp_rcvbuf_errors: ?u64 = if (ver >= 6) try r.readOptU64() else null;
        const net_rx_bytes: ?u64 = if (ver >= 6) try r.readOptU64() else null;
        const net_tx_bytes: ?u64 = if (ver >= 6) try r.readOptU64() else null;

        if (r.pos != bytes.len) return error.TrailingBytes;

        return .{
            .arena = arena,
            .node_label = node_label,
            .node_incarnation = node_inc,
            .os_arch = os_arch,
            .worker_version = worker_version,
            .worker_binary_sha256 = worker_sha,
            .run_id = run_id,
            .plan_hash = plan_hash,
            .candidate_domain_id = candidate_domain_id,
            .states_executed = states_executed,
            .node_agent_cpu_ns = node_agent_cpu_ns,
            .node_agent_wall_ns = node_agent_wall_ns,
            .node_agent_rss_bytes = node_agent_rss_bytes,
            .node_agent_peak_rss_bytes = node_agent_peak_rss_bytes,
            .peak_rss_semantics = peak_rss_semantics,
            .service_count = service_count,
            .services_cpu_ns = services_cpu_ns,
            .services_wall_ns = services_wall_ns,
            .services_peak_rss_bytes = services_peak_rss_bytes,
            .net_udp_in_datagrams = net_udp_in_datagrams,
            .net_udp_out_datagrams = net_udp_out_datagrams,
            .net_udp_rcvbuf_errors = net_udp_rcvbuf_errors,
            .net_rx_bytes = net_rx_bytes,
            .net_tx_bytes = net_tx_bytes,
            .workers = workers,
            .logs = logs,
        };
    }
};

fn writeInt(buf: *std.ArrayList(u8), alloc: std.mem.Allocator, comptime T: type, v: T) !void {
    var tmp: [@sizeOf(T)]u8 = undefined;
    std.mem.writeInt(T, &tmp, v, .little);
    try buf.appendSlice(alloc, &tmp);
}

fn writeStr(buf: *std.ArrayList(u8), alloc: std.mem.Allocator, s: []const u8) !void {
    if (s.len > std.math.maxInt(u16)) return error.StringTooLong;
    try writeInt(buf, alloc, u16, @intCast(s.len));
    try buf.appendSlice(alloc, s);
}

fn writeOptU64(buf: *std.ArrayList(u8), alloc: std.mem.Allocator, v: ?u64) !void {
    if (v) |val| {
        try buf.append(alloc, 1);
        try writeInt(buf, alloc, u64, val);
    } else {
        try buf.append(alloc, 0);
    }
}

fn writeOptU32(buf: *std.ArrayList(u8), alloc: std.mem.Allocator, v: ?u32) !void {
    if (v) |val| {
        try buf.append(alloc, 1);
        try writeInt(buf, alloc, u32, val);
    } else {
        try buf.append(alloc, 0);
    }
}

fn writeOptBool(buf: *std.ArrayList(u8), alloc: std.mem.Allocator, v: ?bool) !void {
    if (v) |val| {
        try buf.append(alloc, 1);
        try buf.append(alloc, @intFromBool(val));
    } else {
        try buf.append(alloc, 0);
    }
}

const Reader = struct {
    bytes: []const u8,
    pos: usize = 0,

    fn readBytes(self: *Reader, n: usize) ![]const u8 {
        if (self.pos + n > self.bytes.len) return error.Truncated;
        const out = self.bytes[self.pos .. self.pos + n];
        self.pos += n;
        return out;
    }

    fn readByte(self: *Reader) !u8 {
        const b = try self.readBytes(1);
        return b[0];
    }

    fn readBool(self: *Reader) !bool {
        return switch (try self.readByte()) {
            0 => false,
            1 => true,
            else => error.InvalidBool,
        };
    }

    fn readInt(self: *Reader, comptime T: type) !T {
        const b = try self.readBytes(@sizeOf(T));
        return std.mem.readInt(T, b[0..@sizeOf(T)], .little);
    }

    fn readStr(self: *Reader, max_len: usize) ![]const u8 {
        const len = try self.readInt(u16);
        if (len > max_len) return error.StringTooLong;
        return self.readBytes(len);
    }

    fn readOptU64(self: *Reader) !?u64 {
        if (try self.readBool()) {
            return try self.readInt(u64);
        }
        return null;
    }

    fn readOptU32(self: *Reader) !?u32 {
        if (try self.readBool()) {
            return try self.readInt(u32);
        }
        return null;
    }

    fn readOptBool(self: *Reader) !?bool {
        if (try self.readBool()) {
            return try self.readBool();
        }
        return null;
    }
};
