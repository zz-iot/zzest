//! M0 reconciliation, causal-order audit, and structured text report (spec §6, §9, §10, A02, A10, A12).
//!
//! Strictly enforces:
//!   - Exact single-entity manifests and non-NIL RTPS GUIDs
//!   - Exact cross-worker RTPS GUID reconciliation (counts alone never pass)
//!   - Strict state_id, occurrence_epoch, entity_id, and generation attribution
//!   - Causal callback order audit (`created -> matched -> ready -> not_ready -> unmatched`)
//!   - Rejection of readiness regressions, duplicate singleton transitions, and stray events
//!   - Zero dropped events for measurement validity
//!   - Local-only monotonic latency deltas (never subtracting across processes/hosts)

const std = @import("std");
const common = @import("zzest_common");
const codec = @import("ipc_codec.zig");
const ipc = codec.types;

pub const DimensionStatus = enum {
    pass,
    fail,
    not_configured,

    pub fn label(self: DimensionStatus) []const u8 {
        return switch (self) {
            .pass => "PASS",
            .fail => "FAIL",
            .not_configured => "NOT_CONFIGURED",
        };
    }
};

pub const AuditResult = struct {
    execution_outcome: DimensionStatus = .pass,
    topology_correctness: DimensionStatus = .pass,
    measurement_validity: DimensionStatus = .pass,
    threshold_result: DimensionStatus = .not_configured,

    writer_participant_guid: common.guid.Guid = common.guid.NIL,
    writer_endpoint_guid: common.guid.Guid = common.guid.NIL,
    reader_participant_guid: common.guid.Guid = common.guid.NIL,
    reader_endpoint_guid: common.guid.Guid = common.guid.NIL,

    writer_match_latency_ns: ?u64 = null,
    writer_ready_latency_ns: ?u64 = null,
    writer_unmatch_gap_ns: ?u64 = null,
    reader_match_latency_ns: ?u64 = null,
    reader_ready_latency_ns: ?u64 = null,

    writer_events_count: usize = 0,
    reader_events_count: usize = 0,
    writer_dropped_events: u64 = 0,
    reader_dropped_events: u64 = 0,

    failure_reasons: std.ArrayListUnmanaged([]const u8) = .empty,

    pub fn deinit(self: *AuditResult, alloc: std.mem.Allocator) void {
        self.failure_reasons.deinit(alloc);
    }

    pub fn overallPass(self: *const AuditResult) bool {
        return self.execution_outcome == .pass and
            self.topology_correctness == .pass and
            self.measurement_validity == .pass;
    }

    fn failTopology(self: *AuditResult, alloc: std.mem.Allocator, msg: []const u8) !void {
        self.topology_correctness = .fail;
        try self.failure_reasons.append(alloc, msg);
    }

    fn failValidity(self: *AuditResult, alloc: std.mem.Allocator, msg: []const u8) !void {
        self.measurement_validity = .fail;
        try self.failure_reasons.append(alloc, msg);
    }
};

const ESTABLISH_EPOCH: u64 = common.fixture.STATES[0].occurrence_epoch;
const DEPART_EPOCH: u64 = common.fixture.STATES[1].occurrence_epoch;

pub fn auditM0(
    alloc: std.mem.Allocator,
    writer_report: *const ipc.WorkerReport,
    reader_report: *const ipc.WorkerReport,
) !AuditResult {
    var res = AuditResult{};
    errdefer res.deinit(alloc);

    res.writer_events_count = writer_report.events.len;
    res.reader_events_count = reader_report.events.len;
    res.writer_dropped_events = writer_report.dropped_events;
    res.reader_dropped_events = reader_report.dropped_events;

    if (writer_report.dropped_events > 0) {
        try res.failValidity(alloc, "writer dropped observation events (event buffer overflow or counter anomaly)");
    }
    if (reader_report.dropped_events > 0) {
        try res.failValidity(alloc, "reader dropped observation events (event buffer overflow or counter anomaly)");
    }

    // 1. Validate exact single-entity identity manifests.
    if (writer_report.entities.len != 1) {
        try res.failTopology(alloc, "writer identity manifest must contain exactly 1 entity");
    }
    if (reader_report.entities.len != 1) {
        try res.failTopology(alloc, "reader identity manifest must contain exactly 1 entity");
    }

    const w_ent = findEntity(writer_report.entities.slice(), .ROLE_WRITER);
    const r_ent = findEntity(reader_report.entities.slice(), .ROLE_READER);

    var w_entity_id: u32 = common.fixture.WRITER_ENTITY_ID;
    var w_gen: u32 = 1;
    if (w_ent == null) {
        try res.failTopology(alloc, "writer identity manifest missing ROLE_WRITER entity");
    } else {
        w_entity_id = w_ent.?.entity_id;
        w_gen = w_ent.?.generation;
        res.writer_participant_guid = w_ent.?.participant_guid.value;
        res.writer_endpoint_guid = w_ent.?.endpoint_guid.value;
        if (w_entity_id != common.fixture.WRITER_ENTITY_ID) {
            try res.failTopology(alloc, "writer manifest entity_id does not match fixture WRITER_ENTITY_ID");
        }
        if (!std.mem.eql(u8, w_ent.?.topic_name.slice(), common.fixture.TOPIC_NAME)) {
            try res.failTopology(alloc, "writer manifest topic_name does not match fixture topic");
        }
        if (w_gen == 0) {
            try res.failValidity(alloc, "writer manifest reported zero entity generation");
        }
        if (common.guid.isNil(res.writer_participant_guid) or common.guid.isNil(res.writer_endpoint_guid)) {
            try res.failTopology(alloc, "writer reported NIL participant or endpoint RTPS GUID");
        }
    }

    var r_entity_id: u32 = common.fixture.READER_ENTITY_ID;
    var r_gen: u32 = 1;
    if (r_ent == null) {
        try res.failTopology(alloc, "reader identity manifest missing ROLE_READER entity");
    } else {
        r_entity_id = r_ent.?.entity_id;
        r_gen = r_ent.?.generation;
        res.reader_participant_guid = r_ent.?.participant_guid.value;
        res.reader_endpoint_guid = r_ent.?.endpoint_guid.value;
        if (r_entity_id != common.fixture.READER_ENTITY_ID) {
            try res.failTopology(alloc, "reader manifest entity_id does not match fixture READER_ENTITY_ID");
        }
        if (!std.mem.eql(u8, r_ent.?.topic_name.slice(), common.fixture.TOPIC_NAME)) {
            try res.failTopology(alloc, "reader manifest topic_name does not match fixture topic");
        }
        if (r_gen == 0) {
            try res.failValidity(alloc, "reader manifest reported zero entity generation");
        }
        if (common.guid.isNil(res.reader_participant_guid) or common.guid.isNil(res.reader_endpoint_guid)) {
            try res.failTopology(alloc, "reader reported NIL participant or endpoint RTPS GUID");
        }
    }

    if (!common.guid.isNil(res.writer_participant_guid) and
        common.guid.eql(res.writer_participant_guid, res.reader_participant_guid))
    {
        try res.failTopology(alloc, "writer and reader reported identical participant GUIDs");
    }
    if (!common.guid.isNil(res.writer_endpoint_guid) and
        common.guid.eql(res.writer_endpoint_guid, res.reader_endpoint_guid))
    {
        try res.failTopology(alloc, "writer and reader reported identical endpoint GUIDs");
    }

    // 2. Audit writer event sequence:
    //    CREATED -> MATCHED(reader_guid) -> RELIABLE_READY(reader_guid) [establish]
    //    -> RELIABLE_NOT_READY(reader_guid) -> UNMATCHED(reader_guid)   [depart]
    try auditWriterEvents(alloc, writer_report.events.slice(), w_entity_id, w_gen, res.reader_endpoint_guid, &res);

    // 3. Audit reader event sequence:
    //    CREATED -> MATCHED(writer_guid) -> RELIABLE_READY(writer_guid) [establish]
    //    -> ENTITY_DELETED                                               [depart]
    try auditReaderEvents(alloc, reader_report.events.slice(), r_entity_id, r_gen, res.writer_endpoint_guid, &res);

    return res;
}

fn findEntity(entities: []const ipc.EntityIdentity, role: ipc.RoleKind) ?ipc.EntityIdentity {
    for (entities) |e| {
        if (e.role == role) return e;
    }
    return null;
}

fn isValidPeer(ev: ipc.EventRecord, expected: common.guid.Guid) bool {
    return ev.peer_guid_known and
        !common.guid.isNil(expected) and
        !common.guid.isNil(ev.peer_guid.value) and
        common.guid.eql(ev.peer_guid.value, expected);
}

fn auditWriterEvents(
    alloc: std.mem.Allocator,
    events: []const ipc.EventRecord,
    expected_entity_id: u32,
    expected_generation: u32,
    expected_reader_guid: common.guid.Guid,
    res: *AuditResult,
) !void {
    var created_idx: ?usize = null;
    var matched_idx: ?usize = null;
    var ready_idx: ?usize = null;
    var not_ready_idx: ?usize = null;
    var unmatched_idx: ?usize = null;

    var prev_ts: u64 = 0;
    var prev_epoch: u64 = 0;
    for (events, 0..) |ev, i| {
        if (i > 0 and ev.local_monotonic_ns < prev_ts) {
            try res.failValidity(alloc, "writer monotonic timestamps went backwards");
        }
        prev_ts = ev.local_monotonic_ns;
        if (i > 0 and ev.occurrence_epoch < prev_epoch) {
            try res.failTopology(alloc, "writer occurrence_epoch went backwards");
        }
        prev_epoch = ev.occurrence_epoch;
        if (ev.event_id != i + 1) {
            try res.failValidity(alloc, "writer event_id sequence is non-monotonic or has gaps");
        }
        if (ev.generation == 0 or ev.generation != expected_generation or ev.entity_id != expected_entity_id) {
            try res.failValidity(alloc, "writer recorded event with unexpected entity_id or generation");
        }

        switch (ev.kind) {
            .EVT_ENTITY_CREATED => {
                if (ev.state_id != common.fixture.STATE_ESTABLISH_ID or ev.occurrence_epoch != ESTABLISH_EPOCH) {
                    try res.failTopology(alloc, "writer EVT_ENTITY_CREATED occurred outside establish state/epoch");
                } else if (created_idx != null) {
                    try res.failTopology(alloc, "writer recorded duplicate EVT_ENTITY_CREATED");
                } else {
                    created_idx = i;
                }
            },
            .EVT_MATCHED => {
                if (!isValidPeer(ev, expected_reader_guid)) {
                    try res.failTopology(alloc, "writer EVT_MATCHED peer GUID does not match reader endpoint GUID");
                } else if (ev.state_id != common.fixture.STATE_ESTABLISH_ID or ev.occurrence_epoch != ESTABLISH_EPOCH) {
                    try res.failTopology(alloc, "writer EVT_MATCHED occurred outside establish state/epoch");
                } else if (matched_idx != null) {
                    try res.failTopology(alloc, "writer recorded duplicate EVT_MATCHED");
                } else {
                    matched_idx = i;
                }
            },
            .EVT_RELIABLE_READY => {
                if (!isValidPeer(ev, expected_reader_guid)) {
                    try res.failTopology(alloc, "writer EVT_RELIABLE_READY peer GUID does not match reader endpoint GUID");
                } else if (ev.state_id != common.fixture.STATE_ESTABLISH_ID or ev.occurrence_epoch != ESTABLISH_EPOCH) {
                    try res.failTopology(alloc, "writer EVT_RELIABLE_READY occurred outside establish state/epoch");
                } else if (ready_idx != null) {
                    try res.failTopology(alloc, "writer recorded duplicate EVT_RELIABLE_READY");
                } else {
                    ready_idx = i;
                }
            },
            .EVT_RELIABLE_NOT_READY => {
                if (!isValidPeer(ev, expected_reader_guid)) {
                    try res.failTopology(alloc, "writer EVT_RELIABLE_NOT_READY lost peer GUID or mismatched reader");
                } else if (ev.state_id != common.fixture.STATE_DEPART_ID or ev.occurrence_epoch != DEPART_EPOCH) {
                    try res.failTopology(alloc, "writer readiness regression: EVT_RELIABLE_NOT_READY outside depart state/epoch");
                } else if (not_ready_idx != null) {
                    try res.failTopology(alloc, "writer recorded duplicate EVT_RELIABLE_NOT_READY");
                } else {
                    not_ready_idx = i;
                }
            },
            .EVT_UNMATCHED => {
                if (!isValidPeer(ev, expected_reader_guid)) {
                    try res.failTopology(alloc, "writer EVT_UNMATCHED failed to resolve peer GUID after unmatch");
                } else if (ev.state_id != common.fixture.STATE_DEPART_ID or ev.occurrence_epoch != DEPART_EPOCH) {
                    try res.failTopology(alloc, "writer unexpected unmatch: EVT_UNMATCHED outside depart state/epoch");
                } else if (unmatched_idx != null) {
                    try res.failTopology(alloc, "writer recorded duplicate EVT_UNMATCHED");
                } else {
                    unmatched_idx = i;
                }
            },
            .EVT_ENTITY_DELETED => {
                try res.failTopology(alloc, "writer recorded unexpected EVT_ENTITY_DELETED during scenario");
            },
            else => {
                try res.failValidity(alloc, "writer recorded unknown EventKind discriminant");
            },
        }
    }

    if (created_idx == null) try res.failTopology(alloc, "writer missing EVT_ENTITY_CREATED");
    if (matched_idx == null) try res.failTopology(alloc, "writer missing verified EVT_MATCHED");
    if (ready_idx == null) try res.failTopology(alloc, "writer missing verified EVT_RELIABLE_READY");
    if (not_ready_idx == null) try res.failTopology(alloc, "writer missing verified EVT_RELIABLE_NOT_READY on departure");
    if (unmatched_idx == null) try res.failTopology(alloc, "writer missing verified EVT_UNMATCHED on departure");

    // Causal order audit (spec §12 + zzdds#275 contract):
    //   created < matched < ready < not_ready < unmatched
    if (created_idx != null and matched_idx != null and created_idx.? >= matched_idx.?) {
        try res.failTopology(alloc, "writer causal order violation: matched before entity creation");
    }
    if (matched_idx != null and ready_idx != null and matched_idx.? >= ready_idx.?) {
        try res.failTopology(alloc, "writer causal order violation: reliable_ready before matched");
    }
    if (ready_idx != null and not_ready_idx != null and ready_idx.? >= not_ready_idx.?) {
        try res.failTopology(alloc, "writer causal order violation: reliable_not_ready before reliable_ready");
    }
    if (not_ready_idx != null and unmatched_idx != null and not_ready_idx.? >= unmatched_idx.?) {
        try res.failTopology(alloc, "writer causal order violation: unmatched before reliable_not_ready");
    }

    if (created_idx != null and matched_idx != null) {
        const c_ts = events[created_idx.?].local_monotonic_ns;
        const m_ts = events[matched_idx.?].local_monotonic_ns;
        if (m_ts >= c_ts) res.writer_match_latency_ns = m_ts - c_ts;
    }
    if (created_idx != null and ready_idx != null) {
        const c_ts = events[created_idx.?].local_monotonic_ns;
        const r_ts = events[ready_idx.?].local_monotonic_ns;
        if (r_ts >= c_ts) res.writer_ready_latency_ns = r_ts - c_ts;
    }
    if (not_ready_idx != null and unmatched_idx != null) {
        const nr_ts = events[not_ready_idx.?].local_monotonic_ns;
        const u_ts = events[unmatched_idx.?].local_monotonic_ns;
        if (u_ts >= nr_ts) res.writer_unmatch_gap_ns = u_ts - nr_ts;
    }
}

fn auditReaderEvents(
    alloc: std.mem.Allocator,
    events: []const ipc.EventRecord,
    expected_entity_id: u32,
    expected_generation: u32,
    expected_writer_guid: common.guid.Guid,
    res: *AuditResult,
) !void {
    var created_idx: ?usize = null;
    var matched_idx: ?usize = null;
    var ready_idx: ?usize = null;
    var deleted_idx: ?usize = null;

    var prev_ts: u64 = 0;
    var prev_epoch: u64 = 0;
    for (events, 0..) |ev, i| {
        if (i > 0 and ev.local_monotonic_ns < prev_ts) {
            try res.failValidity(alloc, "reader monotonic timestamps went backwards");
        }
        prev_ts = ev.local_monotonic_ns;
        if (i > 0 and ev.occurrence_epoch < prev_epoch) {
            try res.failTopology(alloc, "reader occurrence_epoch went backwards");
        }
        prev_epoch = ev.occurrence_epoch;
        if (ev.event_id != i + 1) {
            try res.failValidity(alloc, "reader event_id sequence is non-monotonic or has gaps");
        }
        if (ev.generation == 0 or ev.generation != expected_generation or ev.entity_id != expected_entity_id) {
            try res.failValidity(alloc, "reader recorded event with unexpected entity_id or generation");
        }

        switch (ev.kind) {
            .EVT_ENTITY_CREATED => {
                if (ev.state_id != common.fixture.STATE_ESTABLISH_ID or ev.occurrence_epoch != ESTABLISH_EPOCH) {
                    try res.failTopology(alloc, "reader EVT_ENTITY_CREATED occurred outside establish state/epoch");
                } else if (created_idx != null) {
                    try res.failTopology(alloc, "reader recorded duplicate EVT_ENTITY_CREATED");
                } else {
                    created_idx = i;
                }
            },
            .EVT_MATCHED => {
                if (!isValidPeer(ev, expected_writer_guid)) {
                    try res.failTopology(alloc, "reader EVT_MATCHED peer GUID does not match writer endpoint GUID");
                } else if (ev.state_id != common.fixture.STATE_ESTABLISH_ID or ev.occurrence_epoch != ESTABLISH_EPOCH) {
                    try res.failTopology(alloc, "reader EVT_MATCHED occurred outside establish state/epoch");
                } else if (matched_idx != null) {
                    try res.failTopology(alloc, "reader recorded duplicate EVT_MATCHED");
                } else {
                    matched_idx = i;
                }
            },
            .EVT_RELIABLE_READY => {
                if (!isValidPeer(ev, expected_writer_guid)) {
                    try res.failTopology(alloc, "reader EVT_RELIABLE_READY peer GUID does not match writer endpoint GUID");
                } else if (ev.state_id != common.fixture.STATE_ESTABLISH_ID or ev.occurrence_epoch != ESTABLISH_EPOCH) {
                    try res.failTopology(alloc, "reader EVT_RELIABLE_READY occurred outside establish state/epoch");
                } else if (ready_idx != null) {
                    try res.failTopology(alloc, "reader recorded duplicate EVT_RELIABLE_READY");
                } else {
                    ready_idx = i;
                }
            },
            .EVT_ENTITY_DELETED => {
                if (ev.state_id != common.fixture.STATE_DEPART_ID or ev.occurrence_epoch != DEPART_EPOCH) {
                    try res.failTopology(alloc, "reader EVT_ENTITY_DELETED occurred outside depart state/epoch");
                } else if (deleted_idx != null) {
                    try res.failTopology(alloc, "reader recorded duplicate EVT_ENTITY_DELETED");
                } else {
                    deleted_idx = i;
                }
            },
            .EVT_RELIABLE_NOT_READY, .EVT_UNMATCHED => {
                // Any readiness/match regression before the depart state, before ready,
                // after deletion, or attributing an unexpected peer GUID violates §6 / A10.
                if (ev.state_id != common.fixture.STATE_DEPART_ID or ev.occurrence_epoch != DEPART_EPOCH) {
                    try res.failTopology(alloc, "reader readiness/match regression outside depart state");
                } else if (ready_idx == null) {
                    try res.failTopology(alloc, "reader departure event occurred before EVT_RELIABLE_READY");
                } else if (deleted_idx != null) {
                    try res.failTopology(alloc, "reader recorded match/readiness event after EVT_ENTITY_DELETED");
                } else if (ev.peer_guid_known and !isValidPeer(ev, expected_writer_guid)) {
                    try res.failTopology(alloc, "reader departure event attributed unexpected peer GUID");
                }
            },
            else => {
                try res.failValidity(alloc, "reader recorded unknown EventKind discriminant");
            },
        }
    }

    if (created_idx == null) try res.failTopology(alloc, "reader missing EVT_ENTITY_CREATED");
    if (matched_idx == null) try res.failTopology(alloc, "reader missing verified EVT_MATCHED");
    if (ready_idx == null) try res.failTopology(alloc, "reader missing verified EVT_RELIABLE_READY");
    if (deleted_idx == null) try res.failTopology(alloc, "reader missing EVT_ENTITY_DELETED in depart state");

    if (created_idx != null and matched_idx != null and created_idx.? >= matched_idx.?) {
        try res.failTopology(alloc, "reader causal order violation: matched before entity creation");
    }
    if (matched_idx != null and ready_idx != null and matched_idx.? >= ready_idx.?) {
        try res.failTopology(alloc, "reader causal order violation: reliable_ready before matched");
    }
    if (ready_idx != null and deleted_idx != null and ready_idx.? >= deleted_idx.?) {
        try res.failTopology(alloc, "reader causal order violation: entity deleted before reliable_ready");
    }

    if (created_idx != null and matched_idx != null) {
        const c_ts = events[created_idx.?].local_monotonic_ns;
        const m_ts = events[matched_idx.?].local_monotonic_ns;
        if (m_ts >= c_ts) res.reader_match_latency_ns = m_ts - c_ts;
    }
    if (created_idx != null and ready_idx != null) {
        const c_ts = events[created_idx.?].local_monotonic_ns;
        const r_ts = events[ready_idx.?].local_monotonic_ns;
        if (r_ts >= c_ts) res.reader_ready_latency_ns = r_ts - c_ts;
    }
}

pub const RunMetadata = struct {
    run_id: common.guid.Guid,
    plan_hash: [32]u8,
    domain_id: u32,
    control_zzdds_pin: []const u8,
    writer_candidate_version: []const u8,
    reader_candidate_version: []const u8,
    writer_clock_source: []const u8,
    reader_clock_source: []const u8,
};

pub fn formatTextReport(alloc: std.mem.Allocator, meta: RunMetadata, audit: *const AuditResult) ![]u8 {
    var aw: std.Io.Writer.Allocating = .init(alloc);
    defer aw.deinit();
    const w = &aw.writer;

    const run_hex = common.guid.formatHex(meta.run_id);
    const plan_hex = std.fmt.bytesToHex(meta.plan_hash, .lower);
    const wp_hex = common.guid.formatColonHex(audit.writer_participant_guid);
    const we_hex = common.guid.formatColonHex(audit.writer_endpoint_guid);
    const rp_hex = common.guid.formatColonHex(audit.reader_participant_guid);
    const re_hex = common.guid.formatColonHex(audit.reader_endpoint_guid);

    try w.print("zzest M0 Report ({s})\n", .{common.fixture.FIXTURE_NAME});
    try w.print("============================================================\n", .{});
    try w.print("run_id:                 {s}\n", .{run_hex});
    try w.print("plan_hash:              {s}\n", .{plan_hex});
    try w.print("domain_id:              {d}\n", .{meta.domain_id});
    try w.print("control_zzdds_pin:      {s}\n", .{meta.control_zzdds_pin});
    try w.print("writer_candidate:       {s}\n", .{meta.writer_candidate_version});
    try w.print("reader_candidate:       {s}\n", .{meta.reader_candidate_version});
    try w.print("clock_sources:          writer={s} reader={s}\n", .{ meta.writer_clock_source, meta.reader_clock_source });
    try w.print("\nDimensions (spec §10):\n", .{});
    try w.print("  execution_outcome:    {s}\n", .{audit.execution_outcome.label()});
    try w.print("  topology_correctness: {s}\n", .{audit.topology_correctness.label()});
    try w.print("  measurement_validity: {s}\n", .{audit.measurement_validity.label()});
    try w.print("  threshold_result:     {s}\n", .{audit.threshold_result.label()});
    try w.print("  overall:              {s}\n", .{if (audit.overallPass()) "PASS" else "FAIL"});
    try w.print("\nVerified RTPS Identities:\n", .{});
    try w.print("  writer participant:   {s}\n", .{wp_hex});
    try w.print("  writer endpoint:      {s}\n", .{we_hex});
    try w.print("  reader participant:   {s}\n", .{rp_hex});
    try w.print("  reader endpoint:      {s}\n", .{re_hex});
    try w.print("\nLocal Monotonic Timings (same-process deltas only):\n", .{});
    try printOptNs(w, "  writer create->match: ", audit.writer_match_latency_ns);
    try printOptNs(w, "  writer create->ready: ", audit.writer_ready_latency_ns);
    try printOptNs(w, "  writer !ready->unmat: ", audit.writer_unmatch_gap_ns);
    try printOptNs(w, "  reader create->match: ", audit.reader_match_latency_ns);
    try printOptNs(w, "  reader create->ready: ", audit.reader_ready_latency_ns);
    try w.print("\nEvent Capture Accounting:\n", .{});
    try w.print("  writer:               {d} events, {d} dropped\n", .{ audit.writer_events_count, audit.writer_dropped_events });
    try w.print("  reader:               {d} events, {d} dropped\n", .{ audit.reader_events_count, audit.reader_dropped_events });

    if (audit.failure_reasons.items.len > 0) {
        try w.print("\nFailures:\n", .{});
        for (audit.failure_reasons.items) |reason| {
            try w.print("  - {s}\n", .{reason});
        }
    }

    return aw.toOwnedSlice();
}

fn printOptNs(w: anytype, label: []const u8, val: ?u64) !void {
    if (val) |ns| {
        const ms = @as(f64, @floatFromInt(ns)) / 1_000_000.0;
        try w.print("{s}{d} ns ({d:.3} ms)\n", .{ label, ns, ms });
    } else {
        try w.print("{s}absent\n", .{label});
    }
}
