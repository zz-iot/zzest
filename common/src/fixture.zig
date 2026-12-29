//! Compiled M0 fixture plan (spec §12: "Use a compiled fixture plan, not a
//! throwaway parser").
//!
//! Two candidate workers (process 1 = writer, process 2 = reader) on the built-in
//! `zzest::Probe` topic (`zzest.m0.probe`) using RELIABLE + VOLATILE + KEEP_LAST(1).
//!
//! States:
//!   1. `establish`: both workers create and enable their participant + endpoint,
//!      verify mutual SEDP match and RELIABLE AckNack/Heartbeat readiness.
//!   2. `depart`: reader worker deletes its application entities; writer worker
//!      observes reliable_ready(false) followed by matched(false) with the exact
//!      peer GUID still resolved after unmatching.

const std = @import("std");

pub const FIXTURE_NAME: []const u8 = "m0_two_worker_discovery_proof";
pub const TOPIC_NAME: [:0]const u8 = "zzest.m0.probe";
pub const TYPE_NAME: [:0]const u8 = "zzest::Probe";
pub const WORKLOAD_TYPE_NAME: [:0]const u8 = "zzest::WorkloadSample";
pub const KEYED_WORKLOAD_TYPE_NAME: [:0]const u8 = "zzest::KeyedWorkloadSample";

pub const WRITER_PROCESS_ID: u32 = 1;
pub const READER_PROCESS_ID: u32 = 2;
pub const WRITER_ENTITY_ID: u32 = 101;
pub const READER_ENTITY_ID: u32 = 201;

pub const STATE_ESTABLISH_ID: u32 = 1;
pub const STATE_DEPART_ID: u32 = 2;

pub const DEFAULT_STATE_TIMEOUT_MS: u32 = 15_000;
pub const DEFAULT_COMMAND_TIMEOUT_MS: i32 = 5_000;
pub const DEFAULT_DOMAIN_ID: u32 = 77;

pub const WorkerRole = enum {
    writer,
    reader,
};

pub const WorkerSpec = struct {
    process_id: u32,
    entity_id: u32,
    name: []const u8,
    role: WorkerRole,
};

pub const StateAction = struct {
    mutate: bool,
    delete_entities: bool,
    expected_peers: u32,
};

pub const StateSpec = struct {
    state_id: u32,
    occurrence_epoch: u64,
    name: []const u8,
    timeout_ms: u32,
    writer_action: StateAction,
    reader_action: StateAction,
};

pub const WORKERS = [_]WorkerSpec{
    .{
        .process_id = WRITER_PROCESS_ID,
        .entity_id = WRITER_ENTITY_ID,
        .name = "writer_0",
        .role = .writer,
    },
    .{
        .process_id = READER_PROCESS_ID,
        .entity_id = READER_ENTITY_ID,
        .name = "reader_0",
        .role = .reader,
    },
};

pub const STATES = [_]StateSpec{
    .{
        .state_id = STATE_ESTABLISH_ID,
        .occurrence_epoch = 1,
        .name = "establish",
        .timeout_ms = DEFAULT_STATE_TIMEOUT_MS,
        .writer_action = .{ .mutate = true, .delete_entities = false, .expected_peers = 1 },
        .reader_action = .{ .mutate = true, .delete_entities = false, .expected_peers = 1 },
    },
    .{
        .state_id = STATE_DEPART_ID,
        .occurrence_epoch = 2,
        .name = "depart",
        .timeout_ms = DEFAULT_STATE_TIMEOUT_MS,
        .writer_action = .{ .mutate = false, .delete_entities = false, .expected_peers = 0 },
        .reader_action = .{ .mutate = true, .delete_entities = true, .expected_peers = 0 },
    },
};

/// Deterministic SHA-256 hash of the compiled M0 fixture plan for a given domain.
pub fn planHash(domain_id: u32) [32]u8 {
    var h = std.crypto.hash.sha2.Sha256.init(.{});
    h.update("zzest.plan.v1\x00");
    h.update(FIXTURE_NAME);
    h.update("\x00");
    h.update(TOPIC_NAME);
    h.update("\x00");
    h.update(TYPE_NAME);
    var domain_le: [4]u8 = undefined;
    std.mem.writeInt(u32, &domain_le, domain_id, .little);
    h.update(&domain_le);
    for (WORKERS) |wk| {
        var pid_le: [4]u8 = undefined;
        var eid_le: [4]u8 = undefined;
        std.mem.writeInt(u32, &pid_le, wk.process_id, .little);
        std.mem.writeInt(u32, &eid_le, wk.entity_id, .little);
        h.update(&pid_le);
        h.update(&eid_le);
        h.update(&[_]u8{@backingInt(wk.role)});
        h.update(wk.name);
        h.update("\x00");
    }
    for (STATES) |st| {
        var id_le: [4]u8 = undefined;
        var ep_le: [8]u8 = undefined;
        var to_le: [4]u8 = undefined;
        std.mem.writeInt(u32, &id_le, st.state_id, .little);
        std.mem.writeInt(u64, &ep_le, st.occurrence_epoch, .little);
        std.mem.writeInt(u32, &to_le, st.timeout_ms, .little);
        h.update(&id_le);
        h.update(&ep_le);
        h.update(&to_le);
        for ([_]StateAction{ st.writer_action, st.reader_action }) |act| {
            var exp_le: [4]u8 = undefined;
            std.mem.writeInt(u32, &exp_le, act.expected_peers, .little);
            h.update(&[_]u8{ @intFromBool(act.mutate), @intFromBool(act.delete_entities) });
            h.update(&exp_le);
        }
        h.update(st.name);
        h.update("\x00");
    }
    var out: [32]u8 = undefined;
    h.final(&out);
    return out;
}

pub const MUTATION_NONE: u8 = 0;
pub const MUTATION_CREATE_PARTICIPANTS: u8 = 1;
pub const MUTATION_ADD_ENDPOINTS: u8 = 2;
pub const MUTATION_REMOVE_ENDPOINTS: u8 = 3;
pub const MUTATION_UPDATE_PARTITIONS: u8 = 4;

/// Golden CDR1-LE wire encoding of the canonical `zzest_ipc::Command` test vector
/// (shared across independent control and worker builds per spec §7.3 / §11).
pub const GOLDEN_APPLY_COMMAND_CDR1_LE = [_]u8{
    // CDR1 little-endian encapsulation header (0x0001)
    0x00, 0x01, 0x00, 0x00,
    // MessageHeader: protocol_major=1, protocol_minor=1
    0x01, 0x00, 0x01, 0x00,
    // controller_incarnation = 0x11 * 16
    0x11, 0x11, 0x11, 0x11,
    0x11, 0x11, 0x11, 0x11,
    0x11, 0x11, 0x11, 0x11,
    0x11, 0x11, 0x11, 0x11,
    // run_id = 0x22 * 16
    0x22, 0x22, 0x22, 0x22,
    0x22, 0x22, 0x22, 0x22,
    0x22, 0x22, 0x22, 0x22,
    0x22, 0x22, 0x22, 0x22,
    // node_incarnation = 0x33 * 16
    0x33, 0x33, 0x33, 0x33,
    0x33, 0x33, 0x33, 0x33,
    0x33, 0x33, 0x33, 0x33,
    0x33, 0x33, 0x33, 0x33,
    // process_id=1, state_id=1, 4B alignment pad before u64
    0x01, 0x00, 0x00, 0x00,
    0x01, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00,
    // occurrence_epoch=1, command_id=42 (0x2a)
    0x01, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00,
    0x2a, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00,
    // kind = CMD_APPLY (2)
    0x02, 0x00, 0x00, 0x00,
    // state_name = "establish\0" (length 10) + 2B alignment pad before u32
    0x0a, 0x00, 0x00, 0x00,
    'e',  's',  't',  'a',
    'b',  'l',  'i',  's',
    'h',  0x00, 0x00, 0x00,
    // domain_id=77 (0x4d), role=ROLE_WRITER (1), timeout_ms=10000 (0x2710), expected_peers=1, expected_ready_peers=0
    0x4d, 0x00, 0x00, 0x00,
    0x01, 0x00, 0x00, 0x00,
    0x10, 0x27, 0x00, 0x00,
    0x01, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00,
    // mutate=true, delete_entities=false, wait_for_departure=false, best_effort=false, transient_local=false + 3B pad
    0x01, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00,
    // history_depth=0, participant_count=0, entity_count=0
    0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00,
    // topic_name = "" (length 1 + NUL)
    0x01, 0x00, 0x00, 0x00,
    0x00,
    // discovery_kind=0, has_peer_discovery=false, peer_discovery_enabled=false,
    // has_multicast=false, multicast_enabled=false, has_broker_enabled=false,
    // broker_enabled=false, broker_view=0, broker_startup=0 + 2B pad before u32
    0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00,
    // broker_address = "" (length 1 + NUL) + 3B pad before u32
    0x01, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00,
    // lease_duration_ms=0, announcement_period_ms=0
    0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00,
    // has_initial_burst_extra_count=false + 3B pad, initial_burst_extra_count=0, initial_burst_period_ms=0
    0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00,
    // domain_tag = "" (length 1 + NUL)
    0x01, 0x00, 0x00, 0x00,
    0x00,
    // use_workload_type=false, workload_kind=0, workload_sequence_tracking=0 (aligned to 4B before u32)
    0x00, 0x00, 0x00,
    // workload_payload_bytes=0, workload_rate_hz=0, workload_sample_count=0, workload_duration_ms=0
    0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00,
    // workload_reply_topic = "" (length 1 + NUL)
    0x01, 0x00, 0x00, 0x00,
    0x00,
    // has_shmem_enabled=false, shmem_enabled=false, use_keyed_workload_type=false (aligned to 4B before u32)
    0x00, 0x00, 0x00,
    // max_instances=0, workload_instance_count=0
    0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00,
    // partitions = "" (length 1 + NUL) + 1B pad before u16, fragment_size=0
    0x01, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00,
    // udp_recv_buffer_size=0, udp_send_buffer_size=0
    0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00,
    // has_tcp_enabled=false, tcp_enabled=false + 2B pad before string length u32
    0x00, 0x00, 0x00, 0x00,
    // tcp_bind_address = "" (length 1 + NUL), mutation_kind = 0
    0x01, 0x00, 0x00, 0x00,
    0x00, 0x00,
};

test "fixture plan hash is deterministic and sensitive to domain_id" {
    const h1 = planHash(77);
    const h2 = planHash(77);
    const h3 = planHash(78);
    try std.testing.expectEqualSlices(u8, &h1, &h2);
    try std.testing.expect(!std.mem.eql(u8, &h1, &h3));
}
