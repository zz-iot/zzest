//! Exact offline GUID graph reconciliation and 4-dimension outcome evaluator
//! (spec §6, §9, §10, A05, A10, A12, A14).
//!
//! Never passes by matching raw counts alone: expands every planned `RolePairEdge`
//! to concrete `(writer_guid, reader_guid)` pairs from the collected worker
//! identity manifests, replays timestamped callback histories per epoch, verifies
//! incumbent GUID retention across states, catches missing/unexpected peers and
//! pre-END_STATE readiness regressions, and invalidates measurements on any event
//! drop or clock anomaly.

const std = @import("std");
const common = @import("zzest_common");
const planner = @import("planner.zig");
const node_plan = @import("node_plan.zig");

pub const FailureClass = enum {
    none,
    execution_incomplete,
    topology_deficit,
    unexpected_peer,
    readiness_regression,
    incumbent_guid_changed,
    probe_failed,
    instrumentation_overflow,
    clock_anomaly,
    workload_threshold_exceeded,
};

pub const StateSummary = struct {
    state_id: u32,
    state_name: []const u8,
    expected_pairs: u64,
    validated_pairs: u64,
    missing_pairs: u64,
    missing_ready_pairs: u64,
    unexpected_peers: u64,
    regressions: u64,
    departures_incomplete: u64,
    ok: bool,
};

pub const ReconcileResult = struct {
    arena: std.heap.ArenaAllocator,
    execution_ok: bool,
    topology_ok: bool,
    measurement_valid: bool,
    overall_pass: bool,
    failure_class: FailureClass,
    total_workers_expected: usize,
    total_workers_reported: usize,
    total_dropped_events: u64,
    total_underflow_anomalies: u64,
    total_probe_sent: u64,
    total_probe_received: u64,
    probe_failed_workers: u64,
    incumbent_guid_violations: u64,
    workload_threshold_failures: u64 = 0,
    states: []const StateSummary,

    pub fn deinit(self: *ReconcileResult) void {
        self.arena.deinit();
    }

    pub fn formatSummary(self: *const ReconcileResult, alloc: std.mem.Allocator) ![]u8 {
        var out: std.Io.Writer.Allocating = .init(alloc);
        errdefer out.deinit();
        const w = &out.writer;
        try w.print(
            "overall_pass={}\nexecution_ok={}\ntopology_ok={}\nmeasurement_valid={}\nfailure_class={s}\nworkers={d}/{d}\ndropped_events={d}\nunderflow_anomalies={d}\nprobe_sent={d}\nprobe_received={d}\nprobe_failed_workers={d}\nincumbent_guid_violations={d}\n",
            .{
                self.overall_pass,
                self.execution_ok,
                self.topology_ok,
                self.measurement_valid,
                @tagName(self.failure_class),
                self.total_workers_reported,
                self.total_workers_expected,
                self.total_dropped_events,
                self.total_underflow_anomalies,
                self.total_probe_sent,
                self.total_probe_received,
                self.probe_failed_workers,
                self.incumbent_guid_violations,
            },
        );
        for (self.states) |st| {
            try w.print(
                "state[{d}] {s}: ok={} validated={d}/{d} missing={d} missing_ready={d} unexpected={d} regressions={d} departures_incomplete={d}\n",
                .{
                    st.state_id,
                    st.state_name,
                    st.ok,
                    st.validated_pairs,
                    st.expected_pairs,
                    st.missing_pairs,
                    st.missing_ready_pairs,
                    st.unexpected_peers,
                    st.regressions,
                    st.departures_incomplete,
                },
            );
        }
        return out.toOwnedSlice();
    }
};

const EntityState = struct {
    entity_id: u32,
    generation: u32 = 1,
    role_index: u32,
    role: node_plan.WorkerRoleKind,
    topic_name: []const u8,
    participant_guid: [16]u8,
    endpoint_guid: [16]u8,
    created_epoch: u64 = 0,
    deleted_epoch: u64 = 0,
    alive: bool = false,
    matched: std.AutoHashMapUnmanaged([16]u8, void) = .empty,
    ready: std.AutoHashMapUnmanaged([16]u8, void) = .empty,
};

fn entityGenKey(entity_id: u32, generation: u32) u64 {
    return (@as(u64, entity_id) << 32) | @as(u64, generation);
}

fn isEntityActiveInEpoch(ent: EntityState, epoch: u64) bool {
    if (ent.created_epoch == 0) return true;
    return ent.created_epoch <= epoch and (ent.deleted_epoch == 0 or ent.deleted_epoch > epoch);
}

const IndexedEvent = struct {
    entity_idx: usize,
    effective_epoch: u64,
    in_state: bool,
    worker_order: usize,
    ev: node_plan.EventEntry,
};

/// Reconciles collected `NodeArtifact`s against `plan` offline.
pub fn reconcileRun(
    backing_alloc: std.mem.Allocator,
    plan: *const planner.ExecutionPlan,
    artifacts: []const node_plan.NodeArtifact,
    require_probe: bool,
) !ReconcileResult {
    var arena = std.heap.ArenaAllocator.init(backing_alloc);
    errdefer arena.deinit();
    const a = arena.allocator();

    var workers_by_pid = std.AutoHashMapUnmanaged(u32, *const node_plan.WorkerArtifact){};
    var total_dropped: u64 = 0;
    var total_underflow: u64 = 0;
    var total_probe_sent: u64 = 0;
    var total_probe_received: u64 = 0;
    var probe_failed_workers: u64 = 0;
    var clock_anomaly = false;

    for (artifacts) |*na| {
        for (na.workers) |*wa| {
            try workers_by_pid.put(a, wa.process_id, wa);
            total_dropped +|= wa.dropped_events;
            total_underflow +|= wa.underflow_anomalies;
            total_probe_sent +|= wa.probe_sent;
            total_probe_received +|= wa.probe_received;
            if (wa.probe_failed) probe_failed_workers += 1;

            // Verify monotonic timestamps within each worker.
            var prev_ts: u64 = 0;
            for (wa.events) |ev| {
                if (ev.local_monotonic_ns < prev_ts) {
                    clock_anomaly = true;
                }
                prev_ts = ev.local_monotonic_ns;
            }
        }
    }

    // Identify roles that are intentionally terminated via `kill_worker` (M8)
    // and the epoch in which they are killed. `zzest-node` captures a pre-kill
    // `CMD_SNAPSHOT` report before SIGKILL so killed workers still provide
    // concrete entity GUIDs and pre-kill event histories.
    const role_killed_epoch = try a.alloc(u64, plan.roles.len);
    @memset(role_killed_epoch, 0);
    const role_had_endpoints = try a.alloc(bool, plan.roles.len);
    @memset(role_had_endpoints, false);
    for (plan.states, 0..) |st, si| {
        const ep: u64 = @intCast(si + 1);
        for (st.entry_ops) |op| {
            if (op.operation == .kill_worker) {
                for (op.role_indices) |ri| {
                    if (ri < role_killed_epoch.len) role_killed_epoch[ri] = ep;
                }
            }
            if (op.operation == .create_and_enable or op.operation == .add_endpoints) {
                for (op.role_indices) |ri| {
                    if (ri < role_had_endpoints.len) role_had_endpoints[ri] = true;
                }
            }
        }
    }

    const total_workers_expected = plan.processes.len;
    const total_workers_reported = workers_by_pid.count();
    var execution_ok = (total_workers_reported == total_workers_expected);
    var incumbent_guid_violations: u64 = 0;

    // Build concrete entity table keyed by (entity_id, generation) and indexed by (role_index, topic).
    var entities: std.ArrayList(EntityState) = .empty;
    var entity_idx_by_key = std.AutoHashMapUnmanaged(u64, usize){};
    var seen_entity_ids = std.AutoHashMapUnmanaged(u32, void){};
    var seen_ep_guids = std.AutoHashMapUnmanaged([16]u8, usize){};
    var all_events: std.ArrayList(IndexedEvent) = .empty;

    for (plan.processes) |pp| {
        const wa = workers_by_pid.get(pp.process_id) orelse {
            execution_ok = false;
            continue;
        };

        // Check for duplicate/changed GUIDs for the same (entity_id, generation) (A05 incumbent retention).
        for (wa.entities) |er| {
            if (common.guid.isNil(er.participant_guid) or common.guid.isNil(er.endpoint_guid)) {
                incumbent_guid_violations += 1;
                continue;
            }
            const eg_key = entityGenKey(er.entity_id, er.generation);
            if (entity_idx_by_key.get(eg_key)) |existing_idx| {
                const ex = entities.items[existing_idx];
                if (!common.guid.eql(ex.endpoint_guid, er.endpoint_guid) or
                    !common.guid.eql(ex.participant_guid, er.participant_guid))
                {
                    incumbent_guid_violations += 1;
                }
                continue;
            }
            if (seen_ep_guids.get(er.endpoint_guid)) |_| {
                // Two distinct entities reported the same endpoint GUID.
                incumbent_guid_violations += 1;
                continue;
            }
            const idx = entities.items.len;
            try entities.append(a, .{
                .entity_id = er.entity_id,
                .generation = er.generation,
                .role_index = pp.role_index,
                .role = er.role,
                .topic_name = try a.dupe(u8, er.topic_name),
                .participant_guid = er.participant_guid,
                .endpoint_guid = er.endpoint_guid,
            });
            try entity_idx_by_key.put(a, eg_key, idx);
            try seen_entity_ids.put(a, er.entity_id, {});
            try seen_ep_guids.put(a, er.endpoint_guid, idx);
        }

        // Verify every planned entity in this process was reported (for roles that created endpoints).
        if (pp.role_index < role_had_endpoints.len and role_had_endpoints[pp.role_index]) {
            for (pp.entities) |pe| {
                if (!seen_entity_ids.contains(pe.entity_id)) {
                    execution_ok = false;
                }
            }
        }

        // Preserve each worker's recorded causal order so between-state events
        // (state_id == 0 after CMD_END_STATE) are applied at the exact boundary
        // immediately after the preceding state, even across silent duration states.
        var last_epoch: u64 = 0;
        for (wa.events, 0..) |ev, order| {
            const in_state = ev.state_id > 0 and ev.occurrence_epoch > 0;
            const eff_epoch: u64 = if (in_state) blk: {
                last_epoch = ev.occurrence_epoch;
                break :blk ev.occurrence_epoch;
            } else if (ev.occurrence_epoch > 0) blk: {
                last_epoch = @max(last_epoch, ev.occurrence_epoch);
                break :blk ev.occurrence_epoch + 1;
            } else last_epoch + 1;
            if (entity_idx_by_key.get(entityGenKey(ev.entity_id, ev.generation))) |eidx| {
                if (ev.kind == .EVT_ENTITY_CREATED and entities.items[eidx].created_epoch == 0) {
                    entities.items[eidx].created_epoch = eff_epoch;
                } else if (ev.kind == .EVT_ENTITY_DELETED) {
                    entities.items[eidx].deleted_epoch = eff_epoch;
                }
                try all_events.append(a, .{
                    .entity_idx = eidx,
                    .effective_epoch = eff_epoch,
                    .in_state = in_state,
                    .worker_order = order,
                    .ev = ev,
                });
            }
        }
    }

    // Sort events deterministically by (effective_epoch, in_state, worker_order, event_id).
    // Boundary events (in_state=false) for epoch E run immediately after epoch E-1 and
    // before epoch E's in-state events.
    std.mem.sort(IndexedEvent, all_events.items, {}, struct {
        fn lessThan(_: void, x: IndexedEvent, y: IndexedEvent) bool {
            if (x.effective_epoch != y.effective_epoch) {
                return x.effective_epoch < y.effective_epoch;
            }
            if (x.in_state != y.in_state) {
                return !x.in_state;
            }
            if (x.worker_order != y.worker_order) {
                return x.worker_order < y.worker_order;
            }
            return x.ev.event_id < y.ev.event_id;
        }
    }.lessThan);

    // Evaluate each state in plan order.
    var summaries = try a.alloc(StateSummary, plan.states.len);
    var ev_cursor: usize = 0;

    var all_states_ok = true;
    var any_unexpected = false;
    var any_regression = false;
    var any_deficit = false;

    for (plan.states, 0..) |st, si| {
        const epoch: u64 = @intCast(si + 1);

        // Entities belonging to roles killed in this state terminate abruptly
        // on state entry (without emitting EVT_ENTITY_DELETED).
        for (entities.items) |*ent| {
            if (ent.role_index < role_killed_epoch.len and role_killed_epoch[ent.role_index] == epoch) {
                ent.alive = false;
                ent.matched.clearRetainingCapacity();
                ent.ready.clearRetainingCapacity();
            }
        }

        // Build exact concrete expected peer map for every entity in this state from st.edges.
        var expected_peers = try a.alloc(std.AutoHashMapUnmanaged([16]u8, bool), entities.items.len);
        for (expected_peers) |*m| m.* = .empty;

        for (st.edges) |edge| {
            for (entities.items, 0..) |we, wi| {
                if (we.role != .writer or we.role_index != edge.writer_role_index) continue;
                if (!isEntityActiveInEpoch(we, epoch)) continue;
                if (!std.mem.eql(u8, we.topic_name, edge.topic_name)) continue;
                for (entities.items, 0..) |re, ri| {
                    if (re.role != .reader or re.role_index != edge.reader_role_index) continue;
                    if (!isEntityActiveInEpoch(re, epoch)) continue;
                    if (!std.mem.eql(u8, re.topic_name, edge.topic_name)) continue;
                    try expected_peers[wi].put(a, re.endpoint_guid, edge.reliable);
                    try expected_peers[ri].put(a, we.endpoint_guid, edge.reliable);
                }
            }
        }

        // Apply any between-state boundary events that occurred after state `epoch - 1`
        // and before state `epoch` (e.g. a peer lost between states).
        while (ev_cursor < all_events.items.len and
            all_events.items[ev_cursor].effective_epoch == epoch and
            !all_events.items[ev_cursor].in_state) : (ev_cursor += 1)
        {
            const ie = all_events.items[ev_cursor];
            applyEventSimple(&entities.items[ie.entity_idx], ie.ev, a) catch {};
        }

        // Track every unexpected/foreign peer GUID observed on each entity during
        // this state (including transient matches that unmatch before END_STATE).
        var unexpected_seen = try a.alloc(std.AutoHashMapUnmanaged([16]u8, void), entities.items.len);
        for (unexpected_seen) |*m| m.* = .empty;

        // Replay all in-state events belonging to this occurrence epoch, detecting
        // regressions on expected peers and transient foreign peers before END_STATE (A10).
        // States that inject managed service faults (stop_service / restart_service)
        // allow transient disconnect/reconnect churn so long as all expected pairs
        // converge and are ready by END_STATE.
        const allow_service_fault_churn = (st.service_ops.len > 0);
        var regressions: u64 = 0;
        var unknown_guid_events: u64 = 0;
        while (ev_cursor < all_events.items.len and
            all_events.items[ev_cursor].effective_epoch == epoch and
            all_events.items[ev_cursor].in_state) : (ev_cursor += 1)
        {
            const ie = all_events.items[ev_cursor];
            const ent = &entities.items[ie.entity_idx];
            switch (ie.ev.kind) {
                .EVT_ENTITY_CREATED => ent.alive = true,
                .EVT_ENTITY_DELETED => {
                    ent.alive = false;
                    ent.matched.clearRetainingCapacity();
                    ent.ready.clearRetainingCapacity();
                },
                .EVT_MATCHED => {
                    if (!ie.ev.peer_guid_known or common.guid.isNil(ie.ev.peer_guid)) {
                        unknown_guid_events += 1;
                    } else {
                        try ent.matched.put(a, ie.ev.peer_guid, {});
                        if (!expected_peers[ie.entity_idx].contains(ie.ev.peer_guid)) {
                            try unexpected_seen[ie.entity_idx].put(a, ie.ev.peer_guid, {});
                        }
                    }
                },
                .EVT_UNMATCHED => {
                    if (ie.ev.peer_guid_known and !common.guid.isNil(ie.ev.peer_guid)) {
                        _ = ent.matched.remove(ie.ev.peer_guid);
                        _ = ent.ready.remove(ie.ev.peer_guid);
                        // Unmatching a peer that is EXPECTED to remain matched in this state is a regression (A10).
                        if (!allow_service_fault_churn and expected_peers[ie.entity_idx].contains(ie.ev.peer_guid)) {
                            regressions += 1;
                        }
                    } else if (!allow_service_fault_churn and st.completion == .expected_graph_ready) {
                        regressions += 1;
                    }
                },
                .EVT_RELIABLE_READY => {
                    if (!ie.ev.peer_guid_known or common.guid.isNil(ie.ev.peer_guid)) {
                        unknown_guid_events += 1;
                    } else {
                        try ent.ready.put(a, ie.ev.peer_guid, {});
                    }
                },
                .EVT_RELIABLE_NOT_READY => {
                    if (ie.ev.peer_guid_known and !common.guid.isNil(ie.ev.peer_guid)) {
                        _ = ent.ready.remove(ie.ev.peer_guid);
                        if (!allow_service_fault_churn) {
                            if (expected_peers[ie.entity_idx].get(ie.ev.peer_guid)) |is_rel| {
                                if (is_rel) regressions += 1;
                            }
                        }
                    } else if (!allow_service_fault_churn and st.completion == .expected_graph_ready) {
                        regressions += 1;
                    }
                },
                else => {},
            }
        }

        // Validate every expected concrete (writer_guid, reader_guid) pair.
        var expected_pair_count: u64 = 0;
        var validated_pairs: u64 = 0;
        var missing_pairs: u64 = 0;
        var missing_ready_pairs: u64 = 0;

        for (st.edges) |edge| {
            for (entities.items) |we| {
                if (we.role != .writer or we.role_index != edge.writer_role_index) continue;
                if (!isEntityActiveInEpoch(we, epoch)) continue;
                if (!std.mem.eql(u8, we.topic_name, edge.topic_name)) continue;
                for (entities.items) |re| {
                    if (re.role != .reader or re.role_index != edge.reader_role_index) continue;
                    if (!isEntityActiveInEpoch(re, epoch)) continue;
                    if (!std.mem.eql(u8, re.topic_name, edge.topic_name)) continue;
                    expected_pair_count += 1;

                    const w_sees_r = we.alive and we.matched.contains(re.endpoint_guid);
                    const r_sees_w = re.alive and re.matched.contains(we.endpoint_guid);
                    const w_ready = !edge.reliable or we.ready.contains(re.endpoint_guid);

                    if (!w_sees_r or !r_sees_w) {
                        missing_pairs += 1;
                    } else if (!w_ready) {
                        missing_ready_pairs += 1;
                    } else {
                        validated_pairs += 1;
                    }
                }
            }
        }

        // If the plan expected more pairs than concrete entities existed (e.g. missing worker), count deficit.
        if (st.expected_pairs > expected_pair_count) {
            missing_pairs += (st.expected_pairs - expected_pair_count);
            expected_pair_count = st.expected_pairs;
        }

        // Check for unexpected/foreign peer GUIDs at every entity (both transient
        // matches recorded during the state and any still matched at END_STATE, A10).
        var unexpected_peers: u64 = unknown_guid_events;
        var departures_incomplete: u64 = 0;
        for (entities.items, 0..) |ent, ei| {
            if (ent.alive) {
                var it = ent.matched.keyIterator();
                while (it.next()) |peer_guid| {
                    if (!expected_peers[ei].contains(peer_guid.*)) {
                        if (seen_ep_guids.get(peer_guid.*)) |pidx| {
                            const peer_ri = entities.items[pidx].role_index;
                            if (peer_ri < role_killed_epoch.len and role_killed_epoch[peer_ri] == epoch) {
                                departures_incomplete += 1;
                            }
                        }
                        try unexpected_seen[ei].put(a, peer_guid.*, {});
                    }
                }
            }
            unexpected_peers += unexpected_seen[ei].count();
        }

        // Check that any role deleted or stripped of endpoints in this state has no surviving alive entities.
        for (st.entry_ops) |op| {
            if (op.operation != .delete_application_entities and op.operation != .remove_endpoints) continue;
            for (op.role_indices) |ri| {
                for (entities.items) |ent| {
                    if (ent.role_index == ri and ent.alive) {
                        departures_incomplete += 1;
                    }
                }
            }
        }

        const st_ok = (missing_pairs == 0 and missing_ready_pairs == 0 and
            unexpected_peers == 0 and regressions == 0 and departures_incomplete == 0);
        if (!st_ok) all_states_ok = false;
        if (unexpected_peers > 0) any_unexpected = true;
        if (regressions > 0) any_regression = true;
        if (missing_pairs > 0 or missing_ready_pairs > 0 or departures_incomplete > 0) any_deficit = true;

        summaries[si] = .{
            .state_id = st.state_id,
            .state_name = try a.dupe(u8, st.name),
            .expected_pairs = expected_pair_count,
            .validated_pairs = validated_pairs,
            .missing_pairs = missing_pairs,
            .missing_ready_pairs = missing_ready_pairs,
            .unexpected_peers = unexpected_peers,
            .regressions = regressions,
            .departures_incomplete = departures_incomplete,
            .ok = st_ok,
        };
    }

    var probe_ok = !require_probe or (probe_failed_workers == 0 and total_probe_sent > 0 and total_probe_received > 0);
    if (require_probe and probe_ok and plan.states.len > 0) {
        // Verify every worker with active expected pairs in the final state
        // individually succeeded in sending (writers) or receiving (readers).
        const final_st = plan.states[plan.states.len - 1];
        for (plan.processes) |pp| {
            const wa = workers_by_pid.get(pp.process_id) orelse continue;
            var has_writer_edge = false;
            var has_reader_edge = false;
            for (final_st.edges) |edge| {
                if (edge.writer_role_index == pp.role_index) has_writer_edge = true;
                if (edge.reader_role_index == pp.role_index) has_reader_edge = true;
            }
            if (has_writer_edge and wa.probe_sent == 0) probe_ok = false;
            if (has_reader_edge and wa.probe_received == 0) probe_ok = false;
        }
    }
    // Evaluate optional M10 workload acceptance thresholds per state.
    var workload_threshold_failures: u64 = 0;
    for (plan.states) |st| {
        const wl = st.workload;
        if (wl.kind == .none) continue;
        if (wl.max_loss_ratio == null and wl.min_throughput_mbps == null and
            wl.max_p99_rtt_ms == null and wl.max_catchup_ms == null) continue;

        // Classify role indices from planned edges/processes so writer/pinger
        // vs reader/responder accounting never conflates roles.
        const is_writer_role = try a.alloc(bool, plan.roles.len);
        const is_reader_role = try a.alloc(bool, plan.roles.len);
        @memset(is_writer_role, false);
        @memset(is_reader_role, false);
        for (plan.processes) |pp| {
            if (pp.role_index >= plan.roles.len) continue;
            for (pp.entities) |ep| {
                switch (ep.role) {
                    .writer => is_writer_role[pp.role_index] = true,
                    .reader => is_reader_role[pp.role_index] = true,
                }
            }
        }

        var total_sent: u64 = 0;
        var total_recv: u64 = 0;
        var total_dup: u64 = 0;
        var total_lost: u64 = 0;
        var total_bytes_recv: u64 = 0;
        var max_dur_ns: u64 = 0;
        var catchup_readers: u64 = 0;
        var catchup_complete_readers: u64 = 0;
        var max_catchup_ns: u64 = 0;
        var rtt_hist = try common.stats.Histogram.init(a);
        defer rtt_hist.deinit();

        const sent_by_role = try a.alloc(u64, plan.roles.len);
        @memset(sent_by_role, 0);

        for (artifacts) |na| {
            for (na.workers) |wa| {
                const is_writer = wa.role_index < is_writer_role.len and is_writer_role[wa.role_index];
                const is_reader = wa.role_index < is_reader_role.len and is_reader_role[wa.role_index];
                for (wa.workloads) |wrec| {
                    if (wrec.state_id != st.state_id) continue;
                    if (wa.role_index < sent_by_role.len) sent_by_role[wa.role_index] +|= wrec.samples_sent;
                    if (wrec.duration_ns > max_dur_ns) max_dur_ns = wrec.duration_ns;

                    if (wl.kind == .rtt_echo) {
                        // Only count pinger (writer) workers for echo loss/throughput so
                        // responder receipts never understate round-trip loss.
                        if (is_writer) {
                            total_sent +|= wrec.samples_sent;
                            total_recv +|= wrec.samples_received;
                            total_dup +|= wrec.samples_duplicate;
                            total_lost +|= wrec.samples_lost;
                            total_bytes_recv +|= wrec.bytes_received;
                        }
                    } else {
                        total_sent +|= wrec.samples_sent;
                        total_recv +|= wrec.samples_received;
                        total_dup +|= wrec.samples_duplicate;
                        total_lost +|= wrec.samples_lost;
                        total_bytes_recv +|= wrec.bytes_received;
                    }

                    if (wl.kind == .transient_local_catchup and is_reader) {
                        catchup_readers += 1;
                        if (wrec.catchup_complete_ns) |cu_ns| {
                            catchup_complete_readers += 1;
                            if (cu_ns > max_catchup_ns) max_catchup_ns = cu_ns;
                        }
                    }
                    if (wrec.rtt_valid_count > 0 or wrec.rtt_invalid_count > 0) {
                        rtt_hist.mergeSparse(
                            wrec.rtt_valid_count,
                            wrec.rtt_invalid_count,
                            wrec.rtt_overflow_count,
                            .{
                                .count = wrec.rtt_valid_count,
                                .min_ns = wrec.rtt_min_ns,
                                .max_ns = wrec.rtt_max_ns,
                                .mean = wrec.rtt_mean_ns,
                                .m2 = wrec.rtt_m2,
                            },
                            wrec.rtt_bins,
                        );
                    }
                }
            }
        }

        if (wl.max_loss_ratio) |max_loss| {
            var effective_lost: u64 = total_lost;
            var expected_total: u64 = 0;

            if (wl.kind == .throughput or wl.kind == .transient_local_catchup) {
                // Account for trailing losses per matched reader using st.edges
                // (matching run_report.zig's trailing-loss accounting).
                const expected_per_reader_role = try a.alloc(u64, plan.roles.len);
                @memset(expected_per_reader_role, 0);
                for (st.edges) |edge| {
                    if (edge.reader_role_index >= expected_per_reader_role.len or edge.writer_role_index >= sent_by_role.len) continue;
                    const exp_from_edge: u64 = if (wl.kind == .throughput)
                        sent_by_role[edge.writer_role_index]
                    else
                        std.math.mul(u64, wl.sample_count, plan.roles[edge.writer_role_index].count) catch std.math.maxInt(u64);
                    expected_per_reader_role[edge.reader_role_index] +|= exp_from_edge;
                }

                var reader_lost_sum: u64 = 0;
                for (artifacts) |na| {
                    for (na.workers) |wa| {
                        if (wa.role_index >= expected_per_reader_role.len) continue;
                        const expected_for_reader = expected_per_reader_role[wa.role_index];
                        if (expected_for_reader == 0) continue;
                        expected_total +|= expected_for_reader;
                        var w_recv: u64 = 0;
                        var w_dup: u64 = 0;
                        var w_lost: u64 = 0;
                        for (wa.workloads) |wrec| {
                            if (wrec.state_id != st.state_id) continue;
                            w_recv +|= wrec.samples_received;
                            w_dup +|= wrec.samples_duplicate;
                            w_lost +|= wrec.samples_lost;
                        }
                        const unique_for_reader = w_recv -| w_dup;
                        const tail_lost = expected_for_reader -| unique_for_reader;
                        reader_lost_sum +|= @max(w_lost, tail_lost);
                    }
                }
                if (reader_lost_sum > effective_lost) effective_lost = reader_lost_sum;
            } else if (wl.kind == .rtt_echo) {
                expected_total = total_sent;
                const unique_recv = total_recv -| total_dup;
                const tail_lost = total_sent -| unique_recv;
                if (tail_lost > effective_lost) effective_lost = tail_lost;
            }

            const unique_recv_all = total_recv -| total_dup;
            const denom = @max(expected_total, unique_recv_all +| effective_lost);
            const ratio: f64 = if (denom > 0)
                @as(f64, @floatFromInt(effective_lost)) / @as(f64, @floatFromInt(denom))
            else
                1.0;
            if (ratio > max_loss) workload_threshold_failures += 1;
        }
        if (wl.min_throughput_mbps) |min_mbps| {
            const mbps: f64 = if (max_dur_ns > 0)
                (@as(f64, @floatFromInt(total_bytes_recv)) * 8.0 / 1_000_000.0) /
                    (@as(f64, @floatFromInt(max_dur_ns)) / @as(f64, std.time.ns_per_s))
            else
                0.0;
            if (mbps < min_mbps) workload_threshold_failures += 1;
        }
        if (wl.max_p99_rtt_ms) |max_rtt_ms| {
            const limit_ns: u64 = @as(u64, max_rtt_ms) * std.time.ns_per_ms;
            if (rtt_hist.quantile(0.99)) |q99| {
                if (q99.midpoint_ns > limit_ns) workload_threshold_failures += 1;
            } else {
                workload_threshold_failures += 1;
            }
        }
        if (wl.max_catchup_ms) |max_cu_ms| {
            const limit_ns: u64 = @as(u64, max_cu_ms) * std.time.ns_per_ms;
            if (catchup_readers == 0 or catchup_complete_readers < catchup_readers or max_catchup_ns > limit_ns) {
                workload_threshold_failures += 1;
            }
        }
    }

    const topology_ok = all_states_ok and (incumbent_guid_violations == 0) and probe_ok;
    const measurement_valid = (total_dropped == 0 and total_underflow == 0 and !clock_anomaly);
    const overall_pass = execution_ok and topology_ok and measurement_valid and (workload_threshold_failures == 0);

    const failure_class: FailureClass = if (overall_pass)
        .none
    else if (!execution_ok)
        .execution_incomplete
    else if (total_dropped > 0 or total_underflow > 0)
        .instrumentation_overflow
    else if (clock_anomaly)
        .clock_anomaly
    else if (incumbent_guid_violations > 0)
        .incumbent_guid_changed
    else if (any_regression)
        .readiness_regression
    else if (any_unexpected)
        .unexpected_peer
    else if (any_deficit)
        .topology_deficit
    else if (!probe_ok)
        .probe_failed
    else
        .workload_threshold_exceeded;

    return .{
        .arena = arena,
        .execution_ok = execution_ok,
        .topology_ok = topology_ok,
        .measurement_valid = measurement_valid,
        .overall_pass = overall_pass,
        .failure_class = failure_class,
        .total_workers_expected = total_workers_expected,
        .total_workers_reported = total_workers_reported,
        .total_dropped_events = total_dropped,
        .total_underflow_anomalies = total_underflow,
        .total_probe_sent = total_probe_sent,
        .total_probe_received = total_probe_received,
        .probe_failed_workers = probe_failed_workers,
        .incumbent_guid_violations = incumbent_guid_violations,
        .workload_threshold_failures = workload_threshold_failures,
        .states = summaries,
    };
}

fn applyEventSimple(ent: *EntityState, ev: node_plan.EventEntry, alloc: std.mem.Allocator) !void {
    switch (ev.kind) {
        .EVT_ENTITY_CREATED => ent.alive = true,
        .EVT_ENTITY_DELETED => {
            ent.alive = false;
            ent.matched.clearRetainingCapacity();
            ent.ready.clearRetainingCapacity();
        },
        .EVT_MATCHED => if (ev.peer_guid_known) try ent.matched.put(alloc, ev.peer_guid, {}),
        .EVT_UNMATCHED => if (ev.peer_guid_known) {
            _ = ent.matched.remove(ev.peer_guid);
            _ = ent.ready.remove(ev.peer_guid);
        },
        .EVT_RELIABLE_READY => if (ev.peer_guid_known) try ent.ready.put(alloc, ev.peer_guid, {}),
        .EVT_RELIABLE_NOT_READY => if (ev.peer_guid_known) {
            _ = ent.ready.remove(ev.peer_guid);
        },
        else => {},
    }
}
