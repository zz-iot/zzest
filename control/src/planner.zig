//! Layer 3 experiment scenario validator and deterministic ExecutionPlan
//! expander (spec §4.2, §4.4, A05, A06, A07).

const std = @import("std");
const zzdds = @import("zzdds");
const rt = @import("zidl_bindings");
const generic = rt.authoring;
const schema = @import("zzest_scenario_gen");
const toml = zzdds.toml;
const QP = zzdds.qos_profiles;
const duration = @import("duration.zig");
const resources = @import("resources.zig");

// Default resource budgets from spec §4.4.
pub const DEFAULT_MAX_PLAN_BYTES_PER_NODE: u64 = 64 * 1024 * 1024;
pub const DEFAULT_MAX_EVENT_BUFFER_BYTES_PER_WORKER: u64 = 1024 * 1024;
pub const DEFAULT_MAX_ARTIFACT_BYTES_PER_WORKER: u64 = 256 * 1024 * 1024;
pub const DEFAULT_MAX_BUNDLE_BYTES: u64 = 8 * 1024 * 1024 * 1024;
pub const DEFAULT_MAX_PROCESSES: u32 = 4096;
pub const DEFAULT_MAX_ENTITIES: u32 = 65536;
pub const DEFAULT_MAX_EXPECTED_PAIRS: u64 = 1_000_000;
const EDGE_ESTIMATE_BYTES: u64 = @max(@sizeOf(RolePairEdge), 128);

pub const EffectiveLimits = struct {
    max_plan_bytes_per_node: u64 = DEFAULT_MAX_PLAN_BYTES_PER_NODE,
    max_event_buffer_bytes_per_worker: u64 = DEFAULT_MAX_EVENT_BUFFER_BYTES_PER_WORKER,
    max_artifact_bytes_per_worker: u64 = DEFAULT_MAX_ARTIFACT_BYTES_PER_WORKER,
    max_bundle_bytes: u64 = DEFAULT_MAX_BUNDLE_BYTES,
    max_processes: u32 = DEFAULT_MAX_PROCESSES,
    max_entities: u32 = DEFAULT_MAX_ENTITIES,
    max_expected_pairs: u64 = DEFAULT_MAX_EXPECTED_PAIRS,
};

pub const Diagnostic = struct {
    phase: enum { io, syntax, decode, resources, validate, plan } = .io,
    source_file_buf: [512]u8 = undefined,
    source_file_len: usize = 0,
    detail: generic.Diagnostic = .{},
    resource_diag: resources.Diagnostic = .{},

    pub fn setSourceFile(self: *Diagnostic, name: []const u8) void {
        const n = @min(name.len, self.source_file_buf.len);
        @memcpy(self.source_file_buf[0..n], name[0..n]);
        self.source_file_len = n;
    }

    pub fn sourceFile(self: *const Diagnostic) []const u8 {
        return self.source_file_buf[0..self.source_file_len];
    }
};

pub const RoleCountOverride = struct {
    role_name: []const u8,
    count: u32,
};

pub const ScalarOverrides = struct {
    role_counts: []const RoleCountOverride = &.{},
    repetitions: ?u32 = null,
    seed: ?u64 = null,
    cli_writer_qos: ?QP.EndpointQosOverlay = null,
    cli_reader_qos: ?QP.EndpointQosOverlay = null,
};

pub const DomainBindingPlan = struct {
    domain_ref: []const u8,
    allocation: schema.DomainAllocationMode,
    explicit_domain_id: ?u32,
};

pub const RolePlan = struct {
    role_index: u32,
    name: []const u8,
    application_ref: []const u8,
    count: u32,
    node: []const u8,
    first_process_id: u32,
};

pub const EntityPlan = struct {
    entity_id: u32,
    role: QP.Role,
    participant_id: u32,
    participant_name: []const u8,
    container_name: []const u8,
    endpoint_name: []const u8,
    domain_ref: []const u8,
    topic_name: []const u8,
    type_ref: []const u8,
    partitions: []const []const u8 = &.{},
    qos: QP.EndpointQos,
};

pub const ServicePlan = struct {
    name: []const u8,
    kind: schema.ServiceKind,
    node: []const u8,
    listen: []const u8,
    domain_binding: []const u8,
    domain_tag: []const u8,
    max_clients: u32,
};

pub const ProcessPlan = struct {
    process_id: u32,
    application_instance_id: u32,
    role_index: u32,
    role_name: []const u8,
    instance_index: u32,
    node: []const u8,
    application_ref: []const u8,
    discovery: resources.ParticipantDiscovery = .{},
    participant_ids: []const u32,
    entities: []const EntityPlan,
};

pub const EntryOpPlan = struct {
    operation: schema.EntryOperationKind,
    role_indices: []const u32,
    partitions: []const []const u8 = &.{},
};

pub const ServiceOpPlan = struct {
    operation: schema.ServiceOperationKind,
    service_names: []const []const u8,
};

pub const RolePairEdge = struct {
    writer_role_index: u32,
    reader_role_index: u32,
    domain_ref: []const u8,
    topic_name: []const u8,
    pairs_per_instance_pair: u64,
    total_pairs: u64,
    reliable: bool,
};

pub const WorkloadPlan = struct {
    kind: schema.WorkloadKind = .none,
    payload_bytes: u32 = 64,
    rate_hz: u32 = 0,
    sample_count: u32 = 0,
    reply_topic: []const u8 = "",
    sequence_tracking: schema.SequenceTrackingMode = .exact,
    instance_count: u32 = 0,
    max_loss_ratio: ?f64 = null,
    min_throughput_mbps: ?f64 = null,
    max_p99_rtt_ms: ?u32 = null,
    max_catchup_ms: ?u32 = null,
};

pub const StatePlan = struct {
    state_id: u32,
    name: []const u8,
    member_role_indices: []const u32,
    entry_ops: []const EntryOpPlan,
    service_ops: []const ServiceOpPlan = &.{},
    completion: schema.CompletionKind,
    timeout_ns: u64,
    duration_ns: ?u64,
    measure_entry: bool,
    workload: WorkloadPlan = .{},
    active_participants: u64,
    active_writers: u64,
    active_readers: u64,
    expected_pairs: u64,
    expected_reliable_pairs: u64,
    new_pairs: u64,
    removed_pairs: u64,
    persistent_pairs: u64,
    edges: []const RolePairEdge,
};

pub const NodeBudget = struct {
    node: []const u8,
    process_count: u32,
    entity_count: u32,
    estimated_plan_bytes: u64,
};

pub const BudgetReport = struct {
    total_processes: u32,
    total_participants: u32,
    total_writers: u32,
    total_readers: u32,
    total_entities: u32,
    peak_expected_pairs: u64,
    max_estimated_plan_bytes_per_node: u64,
    event_buffer_bytes_per_worker: u64,
    estimated_artifact_bytes_per_worker: u64,
    estimated_bundle_bytes: u64,
    nodes: []const NodeBudget,
};

pub const ExecutionPlan = struct {
    arena: std.heap.ArenaAllocator,
    catalog: resources.ResolvedCatalog,
    scenario_source: []const u8,
    scenario_sha256: [32]u8,
    plan_hash: [32]u8,
    name: []const u8,
    run_timeout_ns: u64,
    repetitions: u32,
    seed: u64,
    retain_event_timestamps: bool,
    event_buffer_bytes_per_worker: u64,
    resource_sample_period_ns: ?u64,
    distributions: []const schema.DistributionKind,
    domain_bindings: []const DomainBindingPlan,
    services: []const ServicePlan = &.{},
    discovery_mode: []const u8 = "spdp",
    roles: []const RolePlan,
    processes: []const ProcessPlan,
    states: []const StatePlan,
    limits: EffectiveLimits,
    budgets: BudgetReport,

    pub fn deinit(self: *ExecutionPlan) void {
        self.catalog.deinit();
        self.arena.deinit();
        self.* = undefined;
    }

    pub fn formatSummary(self: *const ExecutionPlan, alloc: std.mem.Allocator) ![]u8 {
        var out: std.Io.Writer.Allocating = .init(alloc);
        errdefer out.deinit();
        const w = &out.writer;

        var hash_hex: [64]u8 = undefined;
        _ = std.fmt.bufPrint(&hash_hex, "{x}", .{self.plan_hash}) catch unreachable;

        try w.print("zzest ExecutionPlan: {s}\n", .{self.name});
        try w.print("  plan_hash:     {s}\n", .{hash_hex});
        try w.print("  run:           timeout={d}ns repetitions={d} seed={d}\n", .{
            self.run_timeout_ns,
            self.repetitions,
            self.seed,
        });
        try w.print("  roles:         {d} (processes={d}, participants={d}, writers={d}, readers={d})\n", .{
            self.roles.len,
            self.budgets.total_processes,
            self.budgets.total_participants,
            self.budgets.total_writers,
            self.budgets.total_readers,
        });
        for (self.roles) |r| {
            try w.print("    - {s}: app={s} count={d} node={s} proc_ids={d}..{d}\n", .{
                r.name,
                r.application_ref,
                r.count,
                r.node,
                r.first_process_id,
                r.first_process_id + r.count - 1,
            });
        }
        try w.print("  states ({d}):\n", .{self.states.len});
        for (self.states) |s| {
            try w.print("    [{d}] {s}: completion={s} participants={d} pairs={d} (reliable={d}, +{d}/-{d}/={d})\n", .{
                s.state_id,
                s.name,
                @tagName(s.completion),
                s.active_participants,
                s.expected_pairs,
                s.expected_reliable_pairs,
                s.new_pairs,
                s.removed_pairs,
                s.persistent_pairs,
            });
        }
        try w.print("  budgets:       peak_pairs={d} plan_node_max={d}B worker_buf={d}B worker_art={d}B bundle={d}B\n", .{
            self.budgets.peak_expected_pairs,
            self.budgets.max_estimated_plan_bytes_per_node,
            self.budgets.event_buffer_bytes_per_worker,
            self.budgets.estimated_artifact_bytes_per_worker,
            self.budgets.estimated_bundle_bytes,
        });
        return out.toOwnedSlice();
    }
};

pub const Error = std.mem.Allocator.Error || resources.ResolveError || duration.Error || error{
    MissingResourceFiles,
    DuplicateResourceFile,
    InvalidRepetitions,
    InvalidDomainBinding,
    MissingDomainBinding,
    ConflictingDomainId,
    EmptyRoles,
    InvalidCount,
    InvalidMeasurement,
    DuplicateDistribution,
    EmptyStateOrder,
    DuplicateState,
    UnknownState,
    UnreferencedState,
    InvalidTimeout,
    EmptyMembers,
    DuplicateMember,
    ActiveRoleMissingFromMembers,
    EmptyEntryRoles,
    DuplicateEntryRole,
    EntryRoleNotMember,
    EntityAlreadyExists,
    EntityNotActive,
    RoleAlreadyKilled,
    MissingDuration,
    UnexpectedDuration,
    InvalidStateCompletion,
    InvalidService,
    InvalidWorkload,
    BudgetExceeded,
    ArithmeticOverflow,
};

/// Loads a scenario file and its referenced resource files from disk (resolving
/// resource paths relative to the declaring scenario file, spec §4.3) and
/// expands the validated `ExecutionPlan`.
pub fn planFromFile(
    io: std.Io,
    alloc: std.mem.Allocator,
    scenario_path: []const u8,
    overrides: ScalarOverrides,
    diag: *Diagnostic,
) !ExecutionPlan {
    diag.* = .{ .phase = .io };
    diag.setSourceFile(scenario_path);
    const scenario_bytes = readFileAlloc(io, alloc, scenario_path) catch |err| {
        diag.detail.code = err;
        return err;
    };
    defer alloc.free(scenario_bytes);

    diag.phase = .syntax;
    var syntax_diag: toml.Diagnostic = .{};
    var doc = toml.parseOwned(alloc, scenario_bytes, &syntax_diag, .{}) catch |err| {
        diag.detail.code = err;
        diag.detail.location = .{
            .offset = syntax_diag.location.offset,
            .line = syntax_diag.location.line,
            .column = syntax_diag.location.column,
        };
        return err;
    };
    defer doc.deinit();

    diag.phase = .decode;
    var decoded = try schema.ScenarioDocument.decodeToml(alloc, doc.table, .{ .named_field = "name" }, &diag.detail);
    defer decoded.deinit();

    const rel_files = elements(decoded.value.resource_files);
    if (rel_files.len == 0) {
        return failScenario(diag, scenario_path, &decoded, error.MissingResourceFiles, &.{"resource_files"});
    }

    const base_dir = std.fs.path.dirname(scenario_path) orelse ".";
    const raw_res = try alloc.alloc(resources.RawInput, rel_files.len);
    var loaded: usize = 0;
    defer {
        for (raw_res[0..loaded]) |r| {
            alloc.free(r.source_name);
            alloc.free(r.bytes);
        }
        alloc.free(raw_res);
    }

    for (rel_files, 0..) |rf_raw, i| {
        const rf = std.mem.span(rf_raw);
        if (rf.len == 0) {
            return failScenario(diag, scenario_path, &decoded, error.InvalidName, &.{"resource_files"});
        }
        const resolved_path = if (std.fs.path.isAbsolute(rf))
            try std.fs.path.resolve(alloc, &.{rf})
        else
            try std.fs.path.resolve(alloc, &.{ base_dir, rf });
        errdefer alloc.free(resolved_path);

        for (raw_res[0..loaded]) |prev| {
            if (std.mem.eql(u8, prev.source_name, resolved_path)) {
                return failScenario(diag, scenario_path, &decoded, error.DuplicateResourceFile, &.{"resource_files"});
            }
        }

        const bytes = readFileAlloc(io, alloc, resolved_path) catch |err| {
            diag.phase = .resources;
            diag.setSourceFile(scenario_path);
            diag.detail.code = err;
            diag.detail.path_len = 0;
            diag.detail.path_truncated = false;
            diag.detail.location = decoded.source(&.{"resource_files"}) orelse .{};
            appendDiag(diag, "resource_files:");
            appendDiag(diag, rf);
            return err;
        };
        raw_res[i] = .{ .source_name = resolved_path, .bytes = bytes };
        loaded += 1;
    }

    return planDecoded(alloc, .{ .source_name = scenario_path, .bytes = scenario_bytes }, &decoded, raw_res, overrides, diag);
}

/// Validates and expands a scenario and its resource catalog inputs in memory.
pub fn planFromMemory(
    alloc: std.mem.Allocator,
    scenario_input: resources.RawInput,
    resource_inputs: []const resources.RawInput,
    overrides: ScalarOverrides,
    diag: *Diagnostic,
) !ExecutionPlan {
    diag.* = .{ .phase = .syntax };
    diag.setSourceFile(scenario_input.source_name);
    var syntax_diag: toml.Diagnostic = .{};
    var doc = toml.parseOwned(alloc, scenario_input.bytes, &syntax_diag, .{}) catch |err| {
        diag.detail.code = err;
        diag.detail.location = .{
            .offset = syntax_diag.location.offset,
            .line = syntax_diag.location.line,
            .column = syntax_diag.location.column,
        };
        return err;
    };
    defer doc.deinit();

    diag.phase = .decode;
    var decoded = schema.ScenarioDocument.decodeToml(alloc, doc.table, .{ .named_field = "name" }, &diag.detail) catch |err| {
        return err;
    };
    defer decoded.deinit();

    return planDecoded(alloc, scenario_input, &decoded, resource_inputs, overrides, diag);
}

fn planDecoded(
    alloc: std.mem.Allocator,
    scenario_input: resources.RawInput,
    decoded: *const generic.Decoded(schema.ScenarioDocument),
    resource_inputs: []const resources.RawInput,
    overrides: ScalarOverrides,
    diag: *Diagnostic,
) !ExecutionPlan {
    const s = decoded.value;
    if (s.schema_version != 1) {
        return failScenario(diag, scenario_input.source_name, decoded, error.UnsupportedSchema, &.{"schema_version"});
    }
    if (s.schema_minor) |minor| {
        if (minor != 0) return failScenario(diag, scenario_input.source_name, decoded, error.UnsupportedSchema, &.{"schema_minor"});
    }
    if (!resources.isValidSimpleName(s.name)) {
        return failScenario(diag, scenario_input.source_name, decoded, error.InvalidName, &.{"name"});
    }

    const res_file_list = elements(s.resource_files);
    if (res_file_list.len == 0) {
        return failScenario(diag, scenario_input.source_name, decoded, error.MissingResourceFiles, &.{"resource_files"});
    }
    for (res_file_list, 0..) |rf_raw, i| {
        const rf = std.mem.span(rf_raw);
        if (rf.len == 0) {
            return failScenario(diag, scenario_input.source_name, decoded, error.InvalidName, &.{"resource_files"});
        }
        for (res_file_list[0..i]) |prev_raw| {
            if (std.mem.eql(u8, std.mem.span(prev_raw), rf)) {
                return failScenario(diag, scenario_input.source_name, decoded, error.DuplicateResourceFile, &.{"resource_files"});
            }
        }
    }

    // Resolve Layer 2 resource catalog first.
    diag.phase = .resources;
    var catalog = resources.resolveInputs(alloc, resource_inputs, .{
        .cli_writer_override = overrides.cli_writer_qos,
        .cli_reader_override = overrides.cli_reader_qos,
    }, &diag.resource_diag) catch |err| {
        diag.setSourceFile(diag.resource_diag.sourceFile());
        diag.detail = diag.resource_diag.detail;
        return err;
    };
    errdefer catalog.deinit();

    diag.phase = .validate;
    diag.setSourceFile(scenario_input.source_name);

    var arena = std.heap.ArenaAllocator.init(alloc);
    errdefer arena.deinit();
    const a = arena.allocator();

    // Run policy
    const run_timeout_ns = duration.parsePositiveNs(s.run.timeout) catch |err| {
        return failScenario(diag, scenario_input.source_name, decoded, err, &.{ "run", "timeout" });
    };
    const repetitions = overrides.repetitions orelse s.run.repetitions;
    if (repetitions == 0) {
        return failScenario(diag, scenario_input.source_name, decoded, error.InvalidRepetitions, &.{ "run", "repetitions" });
    }
    const seed = overrides.seed orelse s.run.seed;

    // Effective budget limits
    const limits = EffectiveLimits{
        .max_plan_bytes_per_node = s.limits.max_plan_bytes_per_node orelse DEFAULT_MAX_PLAN_BYTES_PER_NODE,
        .max_event_buffer_bytes_per_worker = s.limits.max_event_buffer_bytes_per_worker orelse DEFAULT_MAX_EVENT_BUFFER_BYTES_PER_WORKER,
        .max_artifact_bytes_per_worker = s.limits.max_artifact_bytes_per_worker orelse DEFAULT_MAX_ARTIFACT_BYTES_PER_WORKER,
        .max_bundle_bytes = s.limits.max_bundle_bytes orelse DEFAULT_MAX_BUNDLE_BYTES,
        .max_processes = s.limits.max_processes orelse DEFAULT_MAX_PROCESSES,
        .max_entities = s.limits.max_entities orelse DEFAULT_MAX_ENTITIES,
        .max_expected_pairs = s.limits.max_expected_pairs orelse DEFAULT_MAX_EXPECTED_PAIRS,
    };

    // Measurement policy
    if (s.measurement.clock != .local_monotonic) {
        return failScenario(diag, scenario_input.source_name, decoded, error.UnsupportedFeature, &.{ "measurement", "clock" });
    }
    if (s.measurement.event_buffer_bytes_per_worker == 0) {
        return failScenario(diag, scenario_input.source_name, decoded, error.InvalidMeasurement, &.{ "measurement", "event_buffer_bytes_per_worker" });
    }
    const sample_period_ns: ?u64 = if (s.measurement.resource_sample_period) |sp|
        duration.parsePositiveNs(sp) catch |err| {
            return failScenario(diag, scenario_input.source_name, decoded, err, &.{ "measurement", "resource_sample_period" });
        }
    else
        null;

    const raw_dists = elements(s.measurement.distributions);
    const distributions = try a.alloc(schema.DistributionKind, raw_dists.len);
    for (raw_dists, distributions, 0..) |d, *out, i| {
        for (raw_dists[0..i]) |prev| {
            if (prev == d) {
                return failScenario(diag, scenario_input.source_name, decoded, error.DuplicateDistribution, &.{ "measurement", "distributions" });
            }
        }
        out.* = d;
    }
    std.mem.sort(schema.DistributionKind, distributions, {}, struct {
        fn lessThan(_: void, lhs: schema.DistributionKind, rhs: schema.DistributionKind) bool {
            return @backingInt(lhs) < @backingInt(rhs);
        }
    }.lessThan);

    // Domain bindings
    const raw_bindings = elements(s.domain_bindings);
    const bindings = try a.alloc(DomainBindingPlan, raw_bindings.len);
    for (raw_bindings, bindings, 0..) |b, *out, i| {
        const bk = try segment(a, decoded, &.{"domain_bindings"}, b.name, i);
        if (catalog.findDomain(b.name) == null) {
            return failScenario(diag, scenario_input.source_name, decoded, error.UnknownReference, &.{ "domain_bindings", bk });
        }
        for (bindings[0..i]) |prev| {
            if (std.mem.eql(u8, prev.domain_ref, b.name)) {
                return failScenario(diag, scenario_input.source_name, decoded, error.DuplicateName, &.{ "domain_bindings", bk });
            }
        }
        const alloc_mode: schema.DomainAllocationMode = b.allocation orelse .explicit;
        switch (alloc_mode) {
            .reserved_per_run => {
                if (b.domain_id != null) {
                    return failScenario(diag, scenario_input.source_name, decoded, error.InvalidDomainBinding, &.{ "domain_bindings", bk, "domain_id" });
                }
            },
            .explicit => {
                const did = b.domain_id orelse {
                    return failScenario(diag, scenario_input.source_name, decoded, error.InvalidDomainBinding, &.{ "domain_bindings", bk });
                };
                for (bindings[0..i]) |prev| {
                    if (prev.explicit_domain_id) |prev_id| {
                        if (prev_id == did) {
                            return failScenario(diag, scenario_input.source_name, decoded, error.ConflictingDomainId, &.{ "domain_bindings", bk, "domain_id" });
                        }
                    }
                }
            },
            else => return failScenario(diag, scenario_input.source_name, decoded, error.UnsupportedFeature, &.{ "domain_bindings", bk, "allocation" }),
        }
        out.* = .{
            .domain_ref = try a.dupe(u8, b.name),
            .allocation = alloc_mode,
            .explicit_domain_id = b.domain_id,
        };
    }
    std.mem.sort(DomainBindingPlan, bindings, {}, struct {
        fn lessThan(_: void, lhs: DomainBindingPlan, rhs: DomainBindingPlan) bool {
            return std.mem.order(u8, lhs.domain_ref, rhs.domain_ref) == .lt;
        }
    }.lessThan);

    // Services (e.g. managed zzdds_broker)
    const raw_services = elements(s.services);
    if (raw_services.len > 64) {
        return failScenario(diag, scenario_input.source_name, decoded, error.BudgetExceeded, &.{"services"});
    }
    const services = try a.alloc(ServicePlan, raw_services.len);
    for (raw_services, services, 0..) |svc, *out_svc, i| {
        const svk = try segment(a, decoded, &.{"services"}, svc.name, i);
        if (!resources.isValidSimpleName(svc.name) or svc.name.len > 64) {
            return failScenario(diag, scenario_input.source_name, decoded, error.InvalidName, &.{ "services", svk });
        }
        for (services[0..i]) |prev| {
            if (std.mem.eql(u8, prev.name, svc.name)) {
                return failScenario(diag, scenario_input.source_name, decoded, error.DuplicateName, &.{ "services", svk });
            }
        }
        if (!resources.isValidSimpleName(svc.node)) {
            return failScenario(diag, scenario_input.source_name, decoded, error.InvalidName, &.{ "services", svk, "node" });
        }
        if (!hasDomainBinding(bindings, svc.domain_binding)) {
            return failScenario(diag, scenario_input.source_name, decoded, error.MissingDomainBinding, &.{ "services", svk, "domain_binding" });
        }
        if (svc.listen.len == 0 or svc.listen.len > 256 or
            (!std.mem.startsWith(u8, svc.listen, "tcp://") and !std.mem.startsWith(u8, svc.listen, "udp://")))
        {
            return failScenario(diag, scenario_input.source_name, decoded, error.InvalidService, &.{ "services", svk, "listen" });
        }
        const tag = svc.domain_tag orelse "";
        if (tag.len > 128) {
            return failScenario(diag, scenario_input.source_name, decoded, error.InvalidService, &.{ "services", svk, "domain_tag" });
        }
        const max_clients = svc.max_clients orelse 64;
        if (max_clients == 0 or max_clients > 65535) {
            return failScenario(diag, scenario_input.source_name, decoded, error.InvalidService, &.{ "services", svk, "max_clients" });
        }
        out_svc.* = .{
            .name = try a.dupe(u8, svc.name),
            .kind = svc.kind,
            .node = try a.dupe(u8, svc.node),
            .listen = try a.dupe(u8, svc.listen),
            .domain_binding = try a.dupe(u8, svc.domain_binding),
            .domain_tag = try a.dupe(u8, tag),
            .max_clients = max_clients,
        };
    }
    std.mem.sort(ServicePlan, services, {}, struct {
        fn lessThan(_: void, lhs: ServicePlan, rhs: ServicePlan) bool {
            return std.mem.order(u8, lhs.name, rhs.name) == .lt;
        }
    }.lessThan);

    // Roles
    const raw_roles = elements(s.roles);
    if (raw_roles.len == 0) {
        return failScenario(diag, scenario_input.source_name, decoded, error.EmptyRoles, &.{"roles"});
    }
    const roles = try a.alloc(RolePlan, raw_roles.len);
    for (raw_roles, roles, 0..) |r, *out, i| {
        const rk = try segment(a, decoded, &.{"roles"}, r.name, i);
        if (!resources.isValidSimpleName(r.name)) {
            return failScenario(diag, scenario_input.source_name, decoded, error.InvalidName, &.{ "roles", rk });
        }
        for (roles[0..i]) |prev| {
            if (std.mem.eql(u8, prev.name, r.name)) {
                return failScenario(diag, scenario_input.source_name, decoded, error.DuplicateName, &.{ "roles", rk });
            }
        }
        const app = catalog.findApplication(r.application_ref) orelse {
            return failScenario(diag, scenario_input.source_name, decoded, error.UnknownReference, &.{ "roles", rk, "application_ref" });
        };
        // Every domain referenced by this role's application must have a domain binding.
        for (app.participants) |dp| {
            if (!hasDomainBinding(bindings, dp.domain_ref)) {
                return failScenario(diag, scenario_input.source_name, decoded, error.MissingDomainBinding, &.{ "roles", rk, "application_ref" });
            }
        }
        if (!resources.isValidSimpleName(r.node)) {
            return failScenario(diag, scenario_input.source_name, decoded, error.InvalidName, &.{ "roles", rk, "node" });
        }
        if (r.processes != .one_per_instance) {
            return failScenario(diag, scenario_input.source_name, decoded, error.UnsupportedFeature, &.{ "roles", rk, "processes" });
        }
        if (r.initial_entities != .absent) {
            return failScenario(diag, scenario_input.source_name, decoded, error.UnsupportedFeature, &.{ "roles", rk, "initial_entities" });
        }

        var count = r.count;
        for (overrides.role_counts) |ov| {
            if (std.mem.eql(u8, ov.role_name, r.name)) count = ov.count;
        }
        if (count == 0) {
            return failScenario(diag, scenario_input.source_name, decoded, error.InvalidCount, &.{ "roles", rk, "count" });
        }

        out.* = .{
            .role_index = 0, // assigned after canonical sort
            .name = try a.dupe(u8, r.name),
            .application_ref = try a.dupe(u8, r.application_ref),
            .count = count,
            .node = try a.dupe(u8, r.node),
            .first_process_id = 0, // assigned below
        };
    }

    // Validate all role-count overrides targeted an existing role.
    for (overrides.role_counts) |ov| {
        if (findRoleIndex(roles, ov.role_name) == null) {
            return failScenario(diag, scenario_input.source_name, decoded, error.UnknownReference, &.{"roles"});
        }
    }

    // Canonical role order (alphabetical by name, independent of TOML order).
    std.mem.sort(RolePlan, roles, {}, struct {
        fn lessThan(_: void, lhs: RolePlan, rhs: RolePlan) bool {
            return std.mem.order(u8, lhs.name, rhs.name) == .lt;
        }
    }.lessThan);
    const max_id_count: u64 = std.math.maxInt(u32) - 1;
    var total_processes_u64: u64 = 0;
    for (roles, 0..) |*r, idx| {
        r.role_index = @intCast(idx);
        r.first_process_id = std.math.cast(u32, total_processes_u64 + 1) orelse {
            return failScenario(diag, scenario_input.source_name, decoded, error.BudgetExceeded, &.{"roles"});
        };
        total_processes_u64 = std.math.add(u64, total_processes_u64, r.count) catch {
            return failScenario(diag, scenario_input.source_name, decoded, error.BudgetExceeded, &.{"roles"});
        };
    }
    if (total_processes_u64 > limits.max_processes or total_processes_u64 > max_id_count) {
        return failScenario(diag, scenario_input.source_name, decoded, error.BudgetExceeded, &.{"roles"});
    }
    const total_processes: u32 = @intCast(total_processes_u64);

    // States & static entity lifecycle validation
    const raw_order = elements(s.state_order);
    if (raw_order.len == 0) {
        return failScenario(diag, scenario_input.source_name, decoded, error.EmptyStateOrder, &.{"state_order"});
    }
    const raw_states = elements(s.states);
    for (raw_states, 0..) |st, i| {
        const sk = try segment(a, decoded, &.{"states"}, st.name, i);
        for (raw_states[0..i]) |prev| {
            if (std.mem.eql(u8, prev.name, st.name)) {
                return failScenario(diag, scenario_input.source_name, decoded, error.DuplicateState, &.{ "states", sk });
            }
        }
    }
    for (raw_order, 0..) |st_raw, i| {
        const st_name = std.mem.span(st_raw);
        if (!resources.isValidSimpleName(st_name)) {
            return failScenario(diag, scenario_input.source_name, decoded, error.InvalidName, &.{"state_order"});
        }
        for (raw_order[0..i]) |prev_raw| {
            if (std.mem.eql(u8, std.mem.span(prev_raw), st_name)) {
                return failScenario(diag, scenario_input.source_name, decoded, error.DuplicateState, &.{"state_order"});
            }
        }
        if (findRawState(raw_states, st_name) == null) {
            return failScenario(diag, scenario_input.source_name, decoded, error.UnknownState, &.{"state_order"});
        }
    }
    for (raw_states, 0..) |st, i| {
        var in_order = false;
        for (raw_order) |n_raw| {
            if (std.mem.eql(u8, std.mem.span(n_raw), st.name)) {
                in_order = true;
                break;
            }
        }
        if (!in_order) {
            const sk = try segment(a, decoded, &.{"states"}, st.name, i);
            return failScenario(diag, scenario_input.source_name, decoded, error.UnreferencedState, &.{ "states", sk });
        }
    }

    diag.phase = .plan;

    // Expand deterministic process & entity IDs (before state graph calculation).
    var total_participants: u64 = 0;
    var total_writers: u64 = 0;
    var total_readers: u64 = 0;
    for (roles) |r| {
        const app = catalog.findApplication(r.application_ref).?;
        const counts = countAppEntities(app);
        total_participants = std.math.add(u64, total_participants, std.math.mul(u64, r.count, counts.participants) catch {
            return failScenario(diag, scenario_input.source_name, decoded, error.BudgetExceeded, &.{"roles"});
        }) catch return failScenario(diag, scenario_input.source_name, decoded, error.BudgetExceeded, &.{"roles"});
        total_writers = std.math.add(u64, total_writers, std.math.mul(u64, r.count, counts.writers) catch {
            return failScenario(diag, scenario_input.source_name, decoded, error.BudgetExceeded, &.{"roles"});
        }) catch return failScenario(diag, scenario_input.source_name, decoded, error.BudgetExceeded, &.{"roles"});
        total_readers = std.math.add(u64, total_readers, std.math.mul(u64, r.count, counts.readers) catch {
            return failScenario(diag, scenario_input.source_name, decoded, error.BudgetExceeded, &.{"roles"});
        }) catch return failScenario(diag, scenario_input.source_name, decoded, error.BudgetExceeded, &.{"roles"});
    }
    const total_entities_u64 = std.math.add(u64, total_participants, std.math.add(u64, total_writers, total_readers) catch {
        return failScenario(diag, scenario_input.source_name, decoded, error.BudgetExceeded, &.{"roles"});
    }) catch return failScenario(diag, scenario_input.source_name, decoded, error.BudgetExceeded, &.{"roles"});
    if (total_entities_u64 > limits.max_entities or total_entities_u64 > max_id_count) {
        return failScenario(diag, scenario_input.source_name, decoded, error.BudgetExceeded, &.{"roles"});
    }

    const processes = try a.alloc(ProcessPlan, total_processes);
    var next_proc_id: u64 = 1;
    var next_part_id: u64 = 1;
    var next_ent_id: u64 = 1;
    var proc_cursor: usize = 0;

    for (roles) |r| {
        const app = catalog.findApplication(r.application_ref).?;
        const counts = countAppEntities(app);

        // Resolve participant discovery config (including service://<name> broker address references).
        var proc_disc: resources.ParticipantDiscovery = .{};
        for (app.participants, 0..) |dp, dpi| {
            var resolved_disc = dp.discovery;
            if (std.mem.startsWith(u8, resolved_disc.broker_address, "service://")) {
                const svc_name = resolved_disc.broker_address["service://".len..];
                const svc = findService(services, svc_name) orelse {
                    return failScenario(diag, scenario_input.source_name, decoded, error.UnknownReference, &.{"services"});
                };
                resolved_disc.broker_address = svc.listen;
                if (resolved_disc.domain_tag.len == 0 and svc.domain_tag.len > 0) {
                    resolved_disc.domain_tag = svc.domain_tag;
                }
            }
            if (dpi == 0) {
                proc_disc = resolved_disc;
            } else if (!proc_disc.eql(resolved_disc)) {
                return failScenario(diag, scenario_input.source_name, decoded, error.UnsupportedFeature, &.{"roles"});
            }
        }

        for (0..r.count) |inst| {
            const p_ids = try a.alloc(u32, @intCast(counts.participants));
            const ents = try a.alloc(EntityPlan, @intCast(counts.writers + counts.readers));
            var pi: usize = 0;
            var ei: usize = 0;
            for (app.participants) |dp| {
                const pid: u32 = @intCast(next_part_id);
                next_part_id += 1;
                p_ids[pi] = pid;
                pi += 1;
                for (dp.publishers) |pub_def| {
                    for (pub_def.writers) |dw| {
                        ents[ei] = .{
                            .entity_id = @intCast(next_ent_id),
                            .role = .writer,
                            .participant_id = pid,
                            .participant_name = dp.name,
                            .container_name = pub_def.name,
                            .endpoint_name = dw.name,
                            .domain_ref = dp.domain_ref,
                            .topic_name = dw.topic_name,
                            .type_ref = dw.type_ref,
                            .partitions = pub_def.partitions,
                            .qos = dw.qos,
                        };
                        next_ent_id += 1;
                        ei += 1;
                    }
                }
                for (dp.subscribers) |sub_def| {
                    for (sub_def.readers) |dr| {
                        ents[ei] = .{
                            .entity_id = @intCast(next_ent_id),
                            .role = .reader,
                            .participant_id = pid,
                            .participant_name = dp.name,
                            .container_name = sub_def.name,
                            .endpoint_name = dr.name,
                            .domain_ref = dp.domain_ref,
                            .topic_name = dr.topic_name,
                            .type_ref = dr.type_ref,
                            .partitions = sub_def.partitions,
                            .qos = dr.qos,
                        };
                        next_ent_id += 1;
                        ei += 1;
                    }
                }
            }
            processes[proc_cursor] = .{
                .process_id = @intCast(next_proc_id),
                .application_instance_id = @intCast(next_proc_id),
                .role_index = r.role_index,
                .role_name = r.name,
                .instance_index = @intCast(inst),
                .node = r.node,
                .application_ref = r.application_ref,
                .discovery = proc_disc,
                .participant_ids = p_ids,
                .entities = ents,
            };
            next_proc_id += 1;
            proc_cursor += 1;
        }
    }

    // Walk state_order to validate static lifecycle and compute compact graphs.
    const participants_alive = try alloc.alloc(bool, roles.len);
    defer alloc.free(participants_alive);
    @memset(participants_alive, false);

    const endpoints_alive = try alloc.alloc(bool, roles.len);
    defer alloc.free(endpoints_alive);
    @memset(endpoints_alive, false);

    const killed_roles = try alloc.alloc(bool, roles.len);
    defer alloc.free(killed_roles);
    @memset(killed_roles, false);

    const prev_endpoints_alive = try alloc.alloc(bool, roles.len);
    defer alloc.free(prev_endpoints_alive);
    @memset(prev_endpoints_alive, false);

    const active_partitions = try alloc.alloc(?[]const []const u8, roles.len);
    defer alloc.free(active_partitions);
    @memset(active_partitions, null);

    const prev_partitions = try alloc.alloc(?[]const []const u8, roles.len);
    defer alloc.free(prev_partitions);
    @memset(prev_partitions, null);

    const mutated_in_state = try alloc.alloc(bool, roles.len);
    defer alloc.free(mutated_in_state);

    const service_stopped = try alloc.alloc(bool, services.len);
    defer alloc.free(service_stopped);
    @memset(service_stopped, false);

    const mutated_svc_in_state = try alloc.alloc(bool, services.len);
    defer alloc.free(mutated_svc_in_state);

    const states = try a.alloc(StatePlan, raw_order.len);
    var peak_expected_pairs: u64 = 0;
    var workload_state_count: usize = 0;
    var total_graph_edges: u64 = 0;
    const base_state_overhead: u64 = 4096 + @as(u64, raw_order.len) * 256;

    for (raw_order, states, 0..) |st_raw, *out_state, si| {
        diag.phase = .validate;
        const st_name = std.mem.span(st_raw);
        const found_st = findRawState(raw_states, st_name).?;
        const st = found_st.state;
        const sk = try segment(a, decoded, &.{"states"}, st.name, found_st.index);

        const timeout_ns = duration.parsePositiveNs(st.timeout) catch |err| {
            return failScenario(diag, scenario_input.source_name, decoded, err, &.{ "states", sk, "timeout" });
        };
        if (timeout_ns > run_timeout_ns) {
            return failScenario(diag, scenario_input.source_name, decoded, error.InvalidTimeout, &.{ "states", sk, "timeout" });
        }

        const raw_members = elements(st.members);
        if (raw_members.len == 0) {
            return failScenario(diag, scenario_input.source_name, decoded, error.EmptyMembers, &.{ "states", sk, "members" });
        }
        const member_indices = try a.alloc(u32, raw_members.len);
        for (raw_members, member_indices, 0..) |m_raw, *out_mi, mi| {
            const m_name = std.mem.span(m_raw);
            const r_idx = findRoleIndex(roles, m_name) orelse {
                return failScenario(diag, scenario_input.source_name, decoded, error.UnknownReference, &.{ "states", sk, "members" });
            };
            for (member_indices[0..mi]) |prev_mi| {
                if (prev_mi == r_idx) {
                    return failScenario(diag, scenario_input.source_name, decoded, error.DuplicateMember, &.{ "states", sk, "members" });
                }
            }
            out_mi.* = r_idx;
        }
        std.mem.sort(u32, member_indices, {}, std.sort.asc(u32));

        // Every currently active role (participants or endpoints alive) must be a member of this state.
        for (participants_alive, 0..) |is_alive, ri| {
            if (is_alive and !containsU32(member_indices, @intCast(ri))) {
                return failScenario(diag, scenario_input.source_name, decoded, error.ActiveRoleMissingFromMembers, &.{ "states", sk, "members" });
            }
        }

        @memcpy(prev_endpoints_alive, endpoints_alive);
        @memcpy(prev_partitions, active_partitions);
        @memset(mutated_in_state, false);

        const raw_entries = elements(st.entry);
        const entry_ops = try a.alloc(EntryOpPlan, raw_entries.len);
        var had_delete = false;
        var had_partition_update = false;
        for (raw_entries, entry_ops) |op, *out_op| {
            const op_roles = elements(op.roles);
            if (op_roles.len == 0) {
                return failScenario(diag, scenario_input.source_name, decoded, error.EmptyEntryRoles, &.{ "states", sk, "entry" });
            }
            if (op.operation != .update_partitions and op.partitions != null) {
                return failScenario(diag, scenario_input.source_name, decoded, error.InvalidQos, &.{ "states", sk, "entry" });
            }
            var op_parts: []const []const u8 = &.{};
            if (op.operation == .update_partitions) {
                const raw_parts_seq = op.partitions orelse {
                    return failScenario(diag, scenario_input.source_name, decoded, error.InvalidQos, &.{ "states", sk, "entry" });
                };
                const raw_parts = elements(raw_parts_seq);
                if (raw_parts.len > 16) {
                    return failScenario(diag, scenario_input.source_name, decoded, error.InvalidQos, &.{ "states", sk, "entry" });
                }
                const duped = try a.alloc([]const u8, raw_parts.len);
                var wire_len: usize = 0;
                for (raw_parts, duped, 0..) |pr_raw, *out_p, pi| {
                    const pr = std.mem.span(pr_raw);
                    if (pr.len > 64 or std.mem.indexOfAny(u8, pr, "\r\n\x00") != null) {
                        return failScenario(diag, scenario_input.source_name, decoded, error.InvalidQos, &.{ "states", sk, "entry" });
                    }
                    wire_len += pr.len + (if (pi > 0) @as(usize, 1) else 0);
                    out_p.* = try a.dupe(u8, pr);
                }
                if (wire_len > 256) {
                    return failScenario(diag, scenario_input.source_name, decoded, error.InvalidQos, &.{ "states", sk, "entry" });
                }
                op_parts = duped;
                had_partition_update = true;
            }
            const op_indices = try a.alloc(u32, op_roles.len);
            for (op_roles, op_indices, 0..) |rn_raw, *out_ri, ri| {
                const rn = std.mem.span(rn_raw);
                const r_idx = findRoleIndex(roles, rn) orelse {
                    return failScenario(diag, scenario_input.source_name, decoded, error.UnknownReference, &.{ "states", sk, "entry" });
                };
                for (op_indices[0..ri]) |prev_ri| {
                    if (prev_ri == r_idx) {
                        return failScenario(diag, scenario_input.source_name, decoded, error.DuplicateEntryRole, &.{ "states", sk, "entry" });
                    }
                }
                if (mutated_in_state[r_idx]) {
                    return failScenario(diag, scenario_input.source_name, decoded, error.DuplicateEntryRole, &.{ "states", sk, "entry" });
                }
                if (!containsU32(member_indices, r_idx)) {
                    return failScenario(diag, scenario_input.source_name, decoded, error.EntryRoleNotMember, &.{ "states", sk, "entry" });
                }
                switch (op.operation) {
                    .create_and_enable => {
                        if (killed_roles[r_idx]) {
                            return failScenario(diag, scenario_input.source_name, decoded, error.RoleAlreadyKilled, &.{ "states", sk, "entry" });
                        }
                        if (participants_alive[r_idx] or endpoints_alive[r_idx]) {
                            return failScenario(diag, scenario_input.source_name, decoded, error.EntityAlreadyExists, &.{ "states", sk, "entry" });
                        }
                        participants_alive[r_idx] = true;
                        endpoints_alive[r_idx] = true;
                        active_partitions[r_idx] = null;
                    },
                    .create_participants => {
                        if (killed_roles[r_idx]) {
                            return failScenario(diag, scenario_input.source_name, decoded, error.RoleAlreadyKilled, &.{ "states", sk, "entry" });
                        }
                        if (participants_alive[r_idx] or endpoints_alive[r_idx]) {
                            return failScenario(diag, scenario_input.source_name, decoded, error.EntityAlreadyExists, &.{ "states", sk, "entry" });
                        }
                        participants_alive[r_idx] = true;
                        active_partitions[r_idx] = null;
                    },
                    .add_endpoints => {
                        if (killed_roles[r_idx]) {
                            return failScenario(diag, scenario_input.source_name, decoded, error.RoleAlreadyKilled, &.{ "states", sk, "entry" });
                        }
                        if (!participants_alive[r_idx]) {
                            return failScenario(diag, scenario_input.source_name, decoded, error.EntityNotActive, &.{ "states", sk, "entry" });
                        }
                        if (endpoints_alive[r_idx]) {
                            return failScenario(diag, scenario_input.source_name, decoded, error.EntityAlreadyExists, &.{ "states", sk, "entry" });
                        }
                        endpoints_alive[r_idx] = true;
                        active_partitions[r_idx] = null;
                    },
                    .remove_endpoints => {
                        if (!endpoints_alive[r_idx]) {
                            return failScenario(diag, scenario_input.source_name, decoded, error.EntityNotActive, &.{ "states", sk, "entry" });
                        }
                        endpoints_alive[r_idx] = false;
                        had_delete = true;
                    },
                    .update_partitions => {
                        if (!endpoints_alive[r_idx]) {
                            return failScenario(diag, scenario_input.source_name, decoded, error.EntityNotActive, &.{ "states", sk, "entry" });
                        }
                        active_partitions[r_idx] = op_parts;
                    },
                    .delete_application_entities => {
                        if (!participants_alive[r_idx]) {
                            return failScenario(diag, scenario_input.source_name, decoded, error.EntityNotActive, &.{ "states", sk, "entry" });
                        }
                        participants_alive[r_idx] = false;
                        endpoints_alive[r_idx] = false;
                        had_delete = true;
                    },
                    .kill_worker => {
                        if (!participants_alive[r_idx]) {
                            return failScenario(diag, scenario_input.source_name, decoded, error.EntityNotActive, &.{ "states", sk, "entry" });
                        }
                        participants_alive[r_idx] = false;
                        endpoints_alive[r_idx] = false;
                        killed_roles[r_idx] = true;
                        had_delete = true;
                    },
                    else => return failScenario(diag, scenario_input.source_name, decoded, error.UnsupportedFeature, &.{ "states", sk, "entry" }),
                }
                mutated_in_state[r_idx] = true;
                out_ri.* = r_idx;
            }
            out_op.* = .{
                .operation = op.operation,
                .role_indices = op_indices,
                .partitions = op_parts,
            };
        }

        // Validate optional managed service lifecycle operations (M8).
        @memset(mutated_svc_in_state, false);
        const raw_svc_ops = elements(st.service_ops);
        const service_ops = try a.alloc(ServiceOpPlan, raw_svc_ops.len);
        for (raw_svc_ops, service_ops) |sop, *out_sop| {
            const sop_svcs = elements(sop.services);
            if (sop_svcs.len == 0) {
                return failScenario(diag, scenario_input.source_name, decoded, error.InvalidService, &.{ "states", sk, "service_ops" });
            }
            const names = try a.alloc([]const u8, sop_svcs.len);
            for (sop_svcs, names, 0..) |sn_raw, *out_sn, sni| {
                const sn = std.mem.span(sn_raw);
                var found_si: ?usize = null;
                for (services, 0..) |svc, idx| {
                    if (std.mem.eql(u8, svc.name, sn)) {
                        found_si = idx;
                        break;
                    }
                }
                const svc_idx = found_si orelse {
                    return failScenario(diag, scenario_input.source_name, decoded, error.UnknownReference, &.{ "states", sk, "service_ops" });
                };
                for (names[0..sni]) |prev_sn| {
                    if (std.mem.eql(u8, prev_sn, sn)) {
                        return failScenario(diag, scenario_input.source_name, decoded, error.InvalidService, &.{ "states", sk, "service_ops" });
                    }
                }
                if (mutated_svc_in_state[svc_idx]) {
                    return failScenario(diag, scenario_input.source_name, decoded, error.InvalidService, &.{ "states", sk, "service_ops" });
                }
                switch (sop.operation) {
                    .stop_service => {
                        if (service_stopped[svc_idx]) {
                            return failScenario(diag, scenario_input.source_name, decoded, error.InvalidService, &.{ "states", sk, "service_ops" });
                        }
                        service_stopped[svc_idx] = true;
                    },
                    .restart_service => {
                        service_stopped[svc_idx] = false;
                    },
                    else => return failScenario(diag, scenario_input.source_name, decoded, error.UnsupportedFeature, &.{ "states", sk, "service_ops" }),
                }
                mutated_svc_in_state[svc_idx] = true;
                out_sn.* = try a.dupe(u8, sn);
            }
            out_sop.* = .{
                .operation = sop.operation,
                .service_names = names,
            };
        }

        // Validate completion policy
        var duration_ns: ?u64 = null;
        switch (st.completion) {
            .duration => {
                const d_str = st.duration orelse {
                    return failScenario(diag, scenario_input.source_name, decoded, error.MissingDuration, &.{ "states", sk, "duration" });
                };
                const d_ns = duration.parsePositiveNs(d_str) catch |err| {
                    return failScenario(diag, scenario_input.source_name, decoded, err, &.{ "states", sk, "duration" });
                };
                if (d_ns > timeout_ns) {
                    return failScenario(diag, scenario_input.source_name, decoded, error.InvalidTimeout, &.{ "states", sk, "duration" });
                }
                duration_ns = d_ns;
            },
            .expected_graph_ready => {
                if (st.duration != null) {
                    return failScenario(diag, scenario_input.source_name, decoded, error.UnexpectedDuration, &.{ "states", sk, "duration" });
                }
            },
            .expected_graph_remaining => {
                if (st.duration != null) {
                    return failScenario(diag, scenario_input.source_name, decoded, error.UnexpectedDuration, &.{ "states", sk, "duration" });
                }
                if (!had_delete and !had_partition_update) {
                    return failScenario(diag, scenario_input.source_name, decoded, error.InvalidStateCompletion, &.{ "states", sk, "completion" });
                }
            },
            else => return failScenario(diag, scenario_input.source_name, decoded, error.UnsupportedFeature, &.{ "states", sk, "completion" }),
        }

        // Validate optional data-plane workload config (M6).
        var workload_plan: WorkloadPlan = .{};
        if (st.workload) |wl| {
            const payload_bytes = wl.payload_bytes orelse 64;
            if (payload_bytes > 4 * 1024 * 1024) {
                return failScenario(diag, scenario_input.source_name, decoded, error.InvalidWorkload, &.{ "states", sk, "workload", "payload_bytes" });
            }
            const rate_hz = wl.rate_hz orelse 0;
            const sample_count = wl.sample_count orelse 0;
            const reply_topic = wl.reply_topic orelse "";
            if (reply_topic.len > 128) {
                return failScenario(diag, scenario_input.source_name, decoded, error.InvalidWorkload, &.{ "states", sk, "workload", "reply_topic" });
            }
            if (wl.kind != .none) {
                workload_state_count += 1;
                if (workload_state_count > 16) {
                    return failScenario(diag, scenario_input.source_name, decoded, error.BudgetExceeded, &.{ "states", sk, "workload" });
                }
                if (duration_ns) |d_ns| {
                    if (d_ns < std.time.ns_per_ms or d_ns / std.time.ns_per_ms > std.math.maxInt(u32)) {
                        return failScenario(diag, scenario_input.source_name, decoded, error.InvalidWorkload, &.{ "states", sk, "duration" });
                    }
                }
            }
            switch (wl.kind) {
                .none => {},
                .throughput, .rtt_echo => {
                    if (duration_ns == null and sample_count == 0) {
                        return failScenario(diag, scenario_input.source_name, decoded, error.InvalidWorkload, &.{ "states", sk, "workload" });
                    }
                },
                .transient_local_prepopulate, .transient_local_catchup => {
                    if (sample_count == 0) {
                        return failScenario(diag, scenario_input.source_name, decoded, error.InvalidWorkload, &.{ "states", sk, "workload", "sample_count" });
                    }
                },
                else => return failScenario(diag, scenario_input.source_name, decoded, error.UnsupportedFeature, &.{ "states", sk, "workload", "kind" }),
            }
            const seq_tracking = wl.sequence_tracking orelse .exact;
            switch (seq_tracking) {
                .exact, .window64 => {},
                else => return failScenario(diag, scenario_input.source_name, decoded, error.UnsupportedFeature, &.{ "states", sk, "workload", "sequence_tracking" }),
            }
            if (seq_tracking == .exact and sample_count > 16_000_000) {
                return failScenario(diag, scenario_input.source_name, decoded, error.InvalidWorkload, &.{ "states", sk, "workload", "sample_count" });
            }
            const instance_count = wl.instance_count orelse 0;
            if (instance_count > 4096) {
                return failScenario(diag, scenario_input.source_name, decoded, error.InvalidWorkload, &.{ "states", sk, "workload", "instance_count" });
            }
            if (instance_count > 0 and wl.kind == .rtt_echo) {
                return failScenario(diag, scenario_input.source_name, decoded, error.UnsupportedFeature, &.{ "states", sk, "workload", "instance_count" });
            }
            if (instance_count > 0) {
                for (member_indices) |ri| {
                    const app = catalog.findApplication(roles[ri].application_ref).?;
                    for (app.participants) |p| {
                        for (p.publishers) |pb| {
                            for (pb.writers) |dw| {
                                if (!std.mem.eql(u8, dw.type_ref, "zzest_types::KeyedWorkloadSample") and
                                    !std.mem.eql(u8, dw.type_ref, "zzest::KeyedWorkloadSample"))
                                {
                                    return failScenario(diag, scenario_input.source_name, decoded, error.InvalidWorkload, &.{ "states", sk, "workload", "instance_count" });
                                }
                            }
                        }
                        for (p.subscribers) |sb| {
                            for (sb.readers) |dr| {
                                if (!std.mem.eql(u8, dr.type_ref, "zzest_types::KeyedWorkloadSample") and
                                    !std.mem.eql(u8, dr.type_ref, "zzest::KeyedWorkloadSample"))
                                {
                                    return failScenario(diag, scenario_input.source_name, decoded, error.InvalidWorkload, &.{ "states", sk, "workload", "instance_count" });
                                }
                            }
                        }
                    }
                }
            }
            if (wl.kind == .rtt_echo) {
                for (member_indices) |ri| {
                    const app = catalog.findApplication(roles[ri].application_ref).?;
                    for (app.participants) |p| {
                        for (p.publishers) |pb| {
                            for (pb.writers) |dw| {
                                if (std.mem.eql(u8, dw.type_ref, "zzest_types::KeyedWorkloadSample") or
                                    std.mem.eql(u8, dw.type_ref, "zzest::KeyedWorkloadSample"))
                                {
                                    return failScenario(diag, scenario_input.source_name, decoded, error.UnsupportedFeature, &.{ "states", sk, "workload", "kind" });
                                }
                            }
                        }
                        for (p.subscribers) |sb| {
                            for (sb.readers) |dr| {
                                if (std.mem.eql(u8, dr.type_ref, "zzest_types::KeyedWorkloadSample") or
                                    std.mem.eql(u8, dr.type_ref, "zzest::KeyedWorkloadSample"))
                                {
                                    return failScenario(diag, scenario_input.source_name, decoded, error.UnsupportedFeature, &.{ "states", sk, "workload", "kind" });
                                }
                            }
                        }
                    }
                }
            }
            if (wl.max_loss_ratio) |mlr| {
                if (wl.kind == .none or std.math.isNan(mlr) or mlr < 0.0 or mlr > 1.0) {
                    return failScenario(diag, scenario_input.source_name, decoded, error.InvalidWorkload, &.{ "states", sk, "workload", "max_loss_ratio" });
                }
            }
            if (wl.min_throughput_mbps) |mt| {
                if (wl.kind != .throughput) {
                    return failScenario(diag, scenario_input.source_name, decoded, error.UnsupportedFeature, &.{ "states", sk, "workload", "min_throughput_mbps" });
                }
                if (std.math.isNan(mt) or std.math.isInf(mt) or mt <= 0.0) {
                    return failScenario(diag, scenario_input.source_name, decoded, error.InvalidWorkload, &.{ "states", sk, "workload", "min_throughput_mbps" });
                }
            }
            if (wl.max_p99_rtt_ms) |mr| {
                if (wl.kind != .rtt_echo) {
                    return failScenario(diag, scenario_input.source_name, decoded, error.UnsupportedFeature, &.{ "states", sk, "workload", "max_p99_rtt_ms" });
                }
                if (mr == 0) {
                    return failScenario(diag, scenario_input.source_name, decoded, error.InvalidWorkload, &.{ "states", sk, "workload", "max_p99_rtt_ms" });
                }
            }
            if (wl.max_catchup_ms) |mc| {
                if (wl.kind != .transient_local_catchup) {
                    return failScenario(diag, scenario_input.source_name, decoded, error.UnsupportedFeature, &.{ "states", sk, "workload", "max_catchup_ms" });
                }
                if (mc == 0) {
                    return failScenario(diag, scenario_input.source_name, decoded, error.InvalidWorkload, &.{ "states", sk, "workload", "max_catchup_ms" });
                }
            }
            workload_plan = .{
                .kind = wl.kind,
                .payload_bytes = payload_bytes,
                .rate_hz = rate_hz,
                .sample_count = sample_count,
                .reply_topic = try a.dupe(u8, reply_topic),
                .sequence_tracking = seq_tracking,
                .instance_count = instance_count,
                .max_loss_ratio = wl.max_loss_ratio,
                .min_throughput_mbps = wl.min_throughput_mbps,
                .max_p99_rtt_ms = wl.max_p99_rtt_ms,
                .max_catchup_ms = wl.max_catchup_ms,
            };
        }

        // Compute active entity counts and expected associations via checked 64-bit math.
        diag.phase = .plan;
        var active_parts: u64 = 0;
        var active_writers: u64 = 0;
        var active_readers: u64 = 0;
        for (roles, 0..) |r, ri| {
            if (!participants_alive[ri]) continue;
            const app = catalog.findApplication(r.application_ref).?;
            const c = countAppEntities(app);
            active_parts = std.math.add(u64, active_parts, std.math.mul(u64, r.count, c.participants) catch {
                return failScenario(diag, scenario_input.source_name, decoded, error.ArithmeticOverflow, &.{ "states", sk });
            }) catch return failScenario(diag, scenario_input.source_name, decoded, error.ArithmeticOverflow, &.{ "states", sk });
            if (endpoints_alive[ri]) {
                active_writers = std.math.add(u64, active_writers, std.math.mul(u64, r.count, c.writers) catch {
                    return failScenario(diag, scenario_input.source_name, decoded, error.ArithmeticOverflow, &.{ "states", sk });
                }) catch return failScenario(diag, scenario_input.source_name, decoded, error.ArithmeticOverflow, &.{ "states", sk });
                active_readers = std.math.add(u64, active_readers, std.math.mul(u64, r.count, c.readers) catch {
                    return failScenario(diag, scenario_input.source_name, decoded, error.ArithmeticOverflow, &.{ "states", sk });
                }) catch return failScenario(diag, scenario_input.source_name, decoded, error.ArithmeticOverflow, &.{ "states", sk });
            }
        }

        var edges: std.ArrayList(RolePairEdge) = .empty;
        defer edges.deinit(alloc);
        var expected_pairs: u64 = 0;
        var expected_reliable_pairs: u64 = 0;
        var new_pairs: u64 = 0;
        var removed_pairs: u64 = 0;
        var persistent_pairs: u64 = 0;

        for (roles, 0..) |wr, wi| {
            const w_app = catalog.findApplication(wr.application_ref).?;
            for (roles, 0..) |rr, ri| {
                const r_app = catalog.findApplication(rr.application_ref).?;
                const now_both = endpoints_alive[wi] and endpoints_alive[ri];
                const prev_both = prev_endpoints_alive[wi] and prev_endpoints_alive[ri];
                if (!now_both and !prev_both) continue;

                const transition = computeAppPairTransition(
                    w_app,
                    prev_partitions[wi],
                    active_partitions[wi],
                    r_app,
                    prev_partitions[ri],
                    active_partitions[ri],
                    prev_both,
                    now_both,
                );
                if (transition.total_per_instance_pair == 0 and transition.removed_per_instance_pair == 0) continue;

                const inst_pairs = std.math.mul(u64, wr.count, rr.count) catch {
                    return failScenario(diag, scenario_input.source_name, decoded, error.ArithmeticOverflow, &.{ "states", sk });
                };
                const now_pair_total = std.math.mul(u64, inst_pairs, transition.total_per_instance_pair) catch {
                    return failScenario(diag, scenario_input.source_name, decoded, error.ArithmeticOverflow, &.{ "states", sk });
                };
                const rel_total = std.math.mul(u64, inst_pairs, transition.reliable_per_instance_pair) catch {
                    return failScenario(diag, scenario_input.source_name, decoded, error.ArithmeticOverflow, &.{ "states", sk });
                };
                const kept_total = std.math.mul(u64, inst_pairs, transition.persistent_per_instance_pair) catch {
                    return failScenario(diag, scenario_input.source_name, decoded, error.ArithmeticOverflow, &.{ "states", sk });
                };
                const added_total = std.math.mul(u64, inst_pairs, transition.added_per_instance_pair) catch {
                    return failScenario(diag, scenario_input.source_name, decoded, error.ArithmeticOverflow, &.{ "states", sk });
                };
                const removed_total = std.math.mul(u64, inst_pairs, transition.removed_per_instance_pair) catch {
                    return failScenario(diag, scenario_input.source_name, decoded, error.ArithmeticOverflow, &.{ "states", sk });
                };

                if (kept_total > 0) {
                    persistent_pairs = std.math.add(u64, persistent_pairs, kept_total) catch {
                        return failScenario(diag, scenario_input.source_name, decoded, error.ArithmeticOverflow, &.{ "states", sk });
                    };
                }
                if (added_total > 0) {
                    new_pairs = std.math.add(u64, new_pairs, added_total) catch {
                        return failScenario(diag, scenario_input.source_name, decoded, error.ArithmeticOverflow, &.{ "states", sk });
                    };
                }
                if (removed_total > 0) {
                    removed_pairs = std.math.add(u64, removed_pairs, removed_total) catch {
                        return failScenario(diag, scenario_input.source_name, decoded, error.ArithmeticOverflow, &.{ "states", sk });
                    };
                }

                if (now_pair_total > 0) {
                    expected_pairs = std.math.add(u64, expected_pairs, now_pair_total) catch {
                        return failScenario(diag, scenario_input.source_name, decoded, error.ArithmeticOverflow, &.{ "states", sk });
                    };
                    expected_reliable_pairs = std.math.add(u64, expected_reliable_pairs, rel_total) catch {
                        return failScenario(diag, scenario_input.source_name, decoded, error.ArithmeticOverflow, &.{ "states", sk });
                    };
                    // Aggregate compact edges per (writer_role, reader_role, domain_ref, topic_name, reliable).
                    // Only scan edges emitted for the current (wi, ri) pair so complexity stays
                    // O(topics_per_app) per role pair rather than scanning all prior role pairs.
                    const role_pair_edge_start = edges.items.len;
                    for (w_app.participants) |wdp| {
                        for (wdp.publishers) |wpub| {
                            const w_parts = active_partitions[wi] orelse wpub.partitions;
                            for (wpub.writers) |dw| {
                                for (r_app.participants) |rdp| {
                                    if (!std.mem.eql(u8, wdp.domain_ref, rdp.domain_ref)) continue;
                                    for (rdp.subscribers) |rsub| {
                                        const r_parts = active_partitions[ri] orelse rsub.partitions;
                                        if (!partitionsMatch(w_parts, r_parts)) continue;
                                        for (rsub.readers) |dr| {
                                            if (endpointsMatch(dw, dr)) {
                                                const rel = isReliablePair(dw.qos, dr.qos);
                                                var merged = false;
                                                for (edges.items[role_pair_edge_start..]) |*edge| {
                                                    if (edge.reliable == rel and
                                                        std.mem.eql(u8, edge.domain_ref, wdp.domain_ref) and
                                                        std.mem.eql(u8, edge.topic_name, dw.topic_name))
                                                    {
                                                        edge.pairs_per_instance_pair = std.math.add(u64, edge.pairs_per_instance_pair, 1) catch {
                                                            return failScenario(diag, scenario_input.source_name, decoded, error.ArithmeticOverflow, &.{ "states", sk });
                                                        };
                                                        edge.total_pairs = std.math.mul(u64, inst_pairs, edge.pairs_per_instance_pair) catch {
                                                            return failScenario(diag, scenario_input.source_name, decoded, error.ArithmeticOverflow, &.{ "states", sk });
                                                        };
                                                        merged = true;
                                                        break;
                                                    }
                                                }
                                                if (!merged) {
                                                    const next_edges = std.math.add(u64, total_graph_edges, 1) catch {
                                                        return failScenario(diag, scenario_input.source_name, decoded, error.BudgetExceeded, &.{"limits"});
                                                    };
                                                    const edge_bytes = std.math.mul(u64, next_edges, EDGE_ESTIMATE_BYTES) catch {
                                                        return failScenario(diag, scenario_input.source_name, decoded, error.BudgetExceeded, &.{"limits"});
                                                    };
                                                    const est_graph_plan = std.math.add(u64, base_state_overhead, edge_bytes) catch {
                                                        return failScenario(diag, scenario_input.source_name, decoded, error.BudgetExceeded, &.{"limits"});
                                                    };
                                                    if (est_graph_plan > limits.max_plan_bytes_per_node) {
                                                        return failScenario(diag, scenario_input.source_name, decoded, error.BudgetExceeded, &.{"limits"});
                                                    }
                                                    total_graph_edges = next_edges;
                                                    try edges.append(alloc, .{
                                                        .writer_role_index = @intCast(wi),
                                                        .reader_role_index = @intCast(ri),
                                                        .domain_ref = wdp.domain_ref,
                                                        .topic_name = dw.topic_name,
                                                        .pairs_per_instance_pair = 1,
                                                        .total_pairs = inst_pairs,
                                                        .reliable = rel,
                                                    });
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        if (st.completion == .expected_graph_remaining and !had_delete and removed_pairs == 0) {
            return failScenario(diag, scenario_input.source_name, decoded, error.InvalidStateCompletion, &.{ "states", sk, "completion" });
        }

        if (expected_pairs > peak_expected_pairs) peak_expected_pairs = expected_pairs;

        out_state.* = .{
            .state_id = @intCast(si + 1),
            .name = try a.dupe(u8, st.name),
            .member_role_indices = member_indices,
            .entry_ops = entry_ops,
            .service_ops = service_ops,
            .completion = st.completion,
            .timeout_ns = timeout_ns,
            .duration_ns = duration_ns,
            .measure_entry = st.measure_entry orelse false,
            .workload = workload_plan,
            .active_participants = active_parts,
            .active_writers = active_writers,
            .active_readers = active_readers,
            .expected_pairs = expected_pairs,
            .expected_reliable_pairs = expected_reliable_pairs,
            .new_pairs = new_pairs,
            .removed_pairs = removed_pairs,
            .persistent_pairs = persistent_pairs,
            .edges = try a.dupe(RolePairEdge, edges.items),
        };
    }

    // Budget estimation & enforcement (spec §4.4, A07).
    diag.phase = .plan;
    const budgets = computeAndCheckBudgets(
        alloc,
        a,
        roles,
        services,
        processes,
        states,
        total_processes,
        @intCast(total_participants),
        @intCast(total_writers),
        @intCast(total_readers),
        @intCast(total_entities_u64),
        peak_expected_pairs,
        s.measurement.event_buffer_bytes_per_worker,
        repetitions,
        scenario_input.bytes.len,
        catalog.inputs,
        limits,
    ) catch |err| {
        if (err == error.BudgetExceeded) {
            return failScenario(diag, scenario_input.source_name, decoded, err, &.{"limits"});
        }
        return err;
    };

    var scenario_sha256: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(scenario_input.bytes, &scenario_sha256, .{});

    const discovery_mode = computeDiscoveryMode(processes);

    const plan_hash = computePlanHash(
        s.name,
        run_timeout_ns,
        repetitions,
        seed,
        s.measurement.retain_event_timestamps,
        sample_period_ns,
        distributions,
        bindings,
        services,
        roles,
        processes,
        states,
        limits,
        budgets,
    );

    return .{
        .arena = arena,
        .catalog = catalog,
        .scenario_source = try a.dupe(u8, scenario_input.source_name),
        .scenario_sha256 = scenario_sha256,
        .plan_hash = plan_hash,
        .name = try a.dupe(u8, s.name),
        .run_timeout_ns = run_timeout_ns,
        .repetitions = repetitions,
        .seed = seed,
        .retain_event_timestamps = s.measurement.retain_event_timestamps,
        .event_buffer_bytes_per_worker = s.measurement.event_buffer_bytes_per_worker,
        .resource_sample_period_ns = sample_period_ns,
        .distributions = distributions,
        .domain_bindings = bindings,
        .services = services,
        .discovery_mode = discovery_mode,
        .roles = roles,
        .processes = processes,
        .states = states,
        .limits = limits,
        .budgets = budgets,
    };
}

fn computeAndCheckBudgets(
    scratch: std.mem.Allocator,
    a: std.mem.Allocator,
    roles: []const RolePlan,
    services: []const ServicePlan,
    processes: []const ProcessPlan,
    states: []const StatePlan,
    total_processes: u32,
    total_participants: u32,
    total_writers: u32,
    total_readers: u32,
    total_entities: u32,
    peak_expected_pairs: u64,
    event_buffer_bytes_per_worker: u64,
    repetitions: u32,
    scenario_bytes: usize,
    res_digests: []const resources.InputDigest,
    limits: EffectiveLimits,
) Error!BudgetReport {
    if (event_buffer_bytes_per_worker > limits.max_event_buffer_bytes_per_worker) {
        return error.BudgetExceeded;
    }
    if (peak_expected_pairs > limits.max_expected_pairs) {
        return error.BudgetExceeded;
    }

    // Collect distinct node labels in canonical order.
    var node_names: std.ArrayList([]const u8) = .empty;
    defer node_names.deinit(scratch);
    for (roles) |r| {
        var found = false;
        for (node_names.items) |n| {
            if (std.mem.eql(u8, n, r.node)) {
                found = true;
                break;
            }
        }
        if (!found) try node_names.append(scratch, r.node);
    }
    for (services) |svc| {
        var found = false;
        for (node_names.items) |n| {
            if (std.mem.eql(u8, n, svc.node)) {
                found = true;
                break;
            }
        }
        if (!found) try node_names.append(scratch, svc.node);
    }
    std.mem.sort([]const u8, node_names.items, {}, struct {
        fn lessThan(_: void, lhs: []const u8, rhs: []const u8) bool {
            return std.mem.order(u8, lhs, rhs) == .lt;
        }
    }.lessThan);

    const nodes = try a.alloc(NodeBudget, node_names.items.len);
    var max_node_plan_bytes: u64 = 0;
    var total_edge_bytes: u64 = 0;
    for (states) |st| {
        const st_edge_bytes = std.math.mul(u64, st.edges.len, EDGE_ESTIMATE_BYTES) catch return error.BudgetExceeded;
        total_edge_bytes = std.math.add(u64, total_edge_bytes, st_edge_bytes) catch return error.BudgetExceeded;
    }
    const base_state_plan_bytes = std.math.add(
        u64,
        4096 + @as(u64, states.len) * 256,
        total_edge_bytes,
    ) catch return error.BudgetExceeded;

    for (node_names.items, nodes) |n_name, *out_nb| {
        var n_procs: u32 = 0;
        var n_ents: u32 = 0;
        for (processes) |p| {
            if (std.mem.eql(u8, p.node, n_name)) {
                n_procs += 1;
                n_ents += @intCast(p.participant_ids.len + p.entities.len);
            }
        }
        const est_plan_bytes = std.math.add(
            u64,
            base_state_plan_bytes,
            std.math.add(
                u64,
                @as(u64, n_procs) * 256,
                @as(u64, n_ents) * 192,
            ) catch return error.BudgetExceeded,
        ) catch return error.BudgetExceeded;
        if (est_plan_bytes > limits.max_plan_bytes_per_node) return error.BudgetExceeded;
        if (est_plan_bytes > max_node_plan_bytes) max_node_plan_bytes = est_plan_bytes;

        out_nb.* = .{
            .node = n_name,
            .process_count = n_procs,
            .entity_count = n_ents,
            .estimated_plan_bytes = est_plan_bytes,
        };
    }

    // Per-worker artifact estimate: configured event buffer + 64 KiB fixed manifest/summary overhead.
    const worker_overhead: u64 = 64 * 1024;
    const est_worker_artifact = std.math.add(u64, event_buffer_bytes_per_worker, worker_overhead) catch return error.BudgetExceeded;
    if (est_worker_artifact > limits.max_artifact_bytes_per_worker) return error.BudgetExceeded;

    var input_total: u64 = scenario_bytes;
    for (res_digests) |d| {
        input_total = std.math.add(u64, input_total, d.byte_len) catch return error.BudgetExceeded;
    }
    const per_rep_workers = std.math.mul(u64, total_processes, est_worker_artifact) catch return error.BudgetExceeded;
    const all_reps = std.math.mul(u64, per_rep_workers, repetitions) catch return error.BudgetExceeded;
    const est_bundle = std.math.add(u64, input_total, std.math.add(u64, max_node_plan_bytes, all_reps) catch return error.BudgetExceeded) catch return error.BudgetExceeded;
    if (est_bundle > limits.max_bundle_bytes) return error.BudgetExceeded;

    return .{
        .total_processes = total_processes,
        .total_participants = total_participants,
        .total_writers = total_writers,
        .total_readers = total_readers,
        .total_entities = total_entities,
        .peak_expected_pairs = peak_expected_pairs,
        .max_estimated_plan_bytes_per_node = max_node_plan_bytes,
        .event_buffer_bytes_per_worker = event_buffer_bytes_per_worker,
        .estimated_artifact_bytes_per_worker = est_worker_artifact,
        .estimated_bundle_bytes = est_bundle,
        .nodes = nodes,
    };
}

/// DDS PartitionQosPolicy wildcard match (spec §2.2.3.13 / POSIX fnmatch `*` and `?`).
pub fn wildcardMatch(pattern: []const u8, text: []const u8) bool {
    var pi: usize = 0;
    var ti: usize = 0;
    var star_pi: ?usize = null;
    var star_ti: usize = 0;

    while (ti < text.len) {
        if (pi < pattern.len and (pattern[pi] == '?' or pattern[pi] == text[ti])) {
            pi += 1;
            ti += 1;
        } else if (pi < pattern.len and pattern[pi] == '*') {
            star_pi = pi;
            star_ti = ti;
            pi += 1;
        } else if (star_pi) |sp| {
            pi = sp + 1;
            star_ti += 1;
            ti = star_ti;
        } else {
            return false;
        }
    }
    while (pi < pattern.len and pattern[pi] == '*') : (pi += 1) {}
    return pi == pattern.len;
}

/// OMG DDS Partition QoS matching: an empty partition sequence is equivalent to `[""]`.
/// Two sets match iff at least one element from `a` matches at least one element from `b`
/// (with `*` / `?` wildcard matching permitted on either side).
pub fn partitionsMatch(a: []const []const u8, b: []const []const u8) bool {
    const default_part = [_][]const u8{""};
    const sa = if (a.len == 0) default_part[0..] else a;
    const sb = if (b.len == 0) default_part[0..] else b;
    for (sa) |pa| {
        for (sb) |pb| {
            if (wildcardMatch(pa, pb) or wildcardMatch(pb, pa)) return true;
        }
    }
    return false;
}

/// OMG DDS RxO endpoint matching rules supported in v1 (spec §4.4).
pub fn endpointsMatch(writer: resources.Endpoint, reader: resources.Endpoint) bool {
    if (!std.mem.eql(u8, writer.topic_name, reader.topic_name)) return false;
    if (!std.mem.eql(u8, writer.type_ref, reader.type_ref)) return false;
    // Reliability RxO: RELIABLE offered matches RELIABLE or BEST_EFFORT requested.
    if (writer.qos.reliability == .BEST_EFFORT_RELIABILITY_QOS and reader.qos.reliability == .RELIABLE_RELIABILITY_QOS) {
        return false;
    }
    // Durability RxO: TRANSIENT_LOCAL offered matches TRANSIENT_LOCAL or VOLATILE requested.
    if (writer.qos.durability == .VOLATILE_DURABILITY_QOS and reader.qos.durability == .TRANSIENT_LOCAL_DURABILITY_QOS) {
        return false;
    }
    // DataRepresentation exact match.
    if (writer.qos.data_representation != reader.qos.data_representation) return false;
    return true;
}

fn isReliablePair(w_qos: QP.EndpointQos, r_qos: QP.EndpointQos) bool {
    return w_qos.reliability == .RELIABLE_RELIABILITY_QOS and r_qos.reliability == .RELIABLE_RELIABILITY_QOS;
}

const AppPairTransition = struct {
    total_per_instance_pair: u64 = 0,
    reliable_per_instance_pair: u64 = 0,
    persistent_per_instance_pair: u64 = 0,
    added_per_instance_pair: u64 = 0,
    removed_per_instance_pair: u64 = 0,
};

fn computeAppPairTransition(
    w_app: *const resources.Application,
    w_prev_override: ?[]const []const u8,
    w_now_override: ?[]const []const u8,
    r_app: *const resources.Application,
    r_prev_override: ?[]const []const u8,
    r_now_override: ?[]const []const u8,
    prev_both: bool,
    now_both: bool,
) AppPairTransition {
    var out: AppPairTransition = .{};
    for (w_app.participants) |wdp| {
        for (wdp.publishers) |wpub| {
            const w_prev = w_prev_override orelse wpub.partitions;
            const w_now = w_now_override orelse wpub.partitions;
            for (wpub.writers) |dw| {
                for (r_app.participants) |rdp| {
                    if (!std.mem.eql(u8, wdp.domain_ref, rdp.domain_ref)) continue;
                    for (rdp.subscribers) |rsub| {
                        const r_prev = r_prev_override orelse rsub.partitions;
                        const r_now = r_now_override orelse rsub.partitions;
                        const was_part_match = prev_both and partitionsMatch(w_prev, r_prev);
                        const is_part_match = now_both and partitionsMatch(w_now, r_now);
                        if (!was_part_match and !is_part_match) continue;
                        for (rsub.readers) |dr| {
                            if (!endpointsMatch(dw, dr)) continue;
                            if (is_part_match) {
                                out.total_per_instance_pair += 1;
                                if (isReliablePair(dw.qos, dr.qos)) out.reliable_per_instance_pair += 1;
                            }
                            if (was_part_match and is_part_match) {
                                out.persistent_per_instance_pair += 1;
                            } else if (!was_part_match and is_part_match) {
                                out.added_per_instance_pair += 1;
                            } else if (was_part_match and !is_part_match) {
                                out.removed_per_instance_pair += 1;
                            }
                        }
                    }
                }
            }
        }
    }
    return out;
}

const AppEntityCounts = struct {
    participants: u64,
    writers: u64,
    readers: u64,
};

fn countAppEntities(app: *const resources.Application) AppEntityCounts {
    var w: u64 = 0;
    var r: u64 = 0;
    for (app.participants) |dp| {
        for (dp.publishers) |p| w += p.writers.len;
        for (dp.subscribers) |s| r += s.readers.len;
    }
    return .{ .participants = app.participants.len, .writers = w, .readers = r };
}

fn computePlanHash(
    name: []const u8,
    run_timeout_ns: u64,
    repetitions: u32,
    seed: u64,
    retain_event_timestamps: bool,
    resource_sample_period_ns: ?u64,
    distributions: []const schema.DistributionKind,
    bindings: []const DomainBindingPlan,
    services: []const ServicePlan,
    roles: []const RolePlan,
    processes: []const ProcessPlan,
    states: []const StatePlan,
    limits: EffectiveLimits,
    budgets: BudgetReport,
) [32]u8 {
    var h = std.crypto.hash.sha2.Sha256.init(.{});
    h.update("zzest.plan.v1\x00");
    hashStr(&h, name);
    hashInt(&h, run_timeout_ns);
    hashInt(&h, repetitions);
    hashInt(&h, seed);
    hashInt(&h, @as(u8, @intFromBool(retain_event_timestamps)));
    hashInt(&h, @as(u8, @intFromBool(resource_sample_period_ns != null)));
    hashInt(&h, resource_sample_period_ns orelse 0);

    hashInt(&h, @as(u64, distributions.len));
    for (distributions) |d| {
        hashInt(&h, @as(u32, @backingInt(d)));
    }

    hashInt(&h, @as(u64, bindings.len));
    for (bindings) |b| {
        hashStr(&h, b.domain_ref);
        hashInt(&h, @as(u32, @backingInt(b.allocation)));
        hashInt(&h, b.explicit_domain_id orelse 0xffff_ffff);
    }

    hashInt(&h, @as(u64, roles.len));
    for (roles) |r| {
        hashStr(&h, r.name);
        hashStr(&h, r.application_ref);
        hashInt(&h, r.count);
        hashStr(&h, r.node);
        hashInt(&h, r.first_process_id);
    }

    hashInt(&h, @as(u64, processes.len));
    for (processes) |p| {
        hashInt(&h, p.process_id);
        hashInt(&h, p.role_index);
        hashInt(&h, p.instance_index);
        hashInt(&h, @as(u64, p.participant_ids.len));
        for (p.participant_ids) |pid| hashInt(&h, pid);
        hashInt(&h, @as(u64, p.entities.len));
        hashInt(&h, @as(u8, @intCast(@backingInt(p.discovery.kind))));
        hashInt(&h, @as(u8, if (p.discovery.peer_discovery_enabled) |v| @as(u8, 1) + @intFromBool(v) else 0));
        hashInt(&h, @as(u8, if (p.discovery.multicast_enabled) |v| @as(u8, 1) + @intFromBool(v) else 0));
        hashInt(&h, @as(u8, if (p.discovery.broker_enabled) |v| @as(u8, 1) + @intFromBool(v) else 0));
        hashStr(&h, p.discovery.broker_address);
        hashInt(&h, @as(u8, @intCast(@backingInt(p.discovery.broker_view))));
        hashInt(&h, @as(u8, @intCast(@backingInt(p.discovery.broker_startup))));
        hashInt(&h, p.discovery.lease_duration_ms);
        hashInt(&h, p.discovery.announcement_period_ms);
        hashInt(&h, @as(u8, @intFromBool(p.discovery.initial_burst_extra_count != null)));
        hashInt(&h, p.discovery.initial_burst_extra_count orelse 0);
        hashInt(&h, p.discovery.initial_burst_period_ms);
        hashStr(&h, p.discovery.domain_tag);
        hashInt(&h, @as(u8, @intFromBool(p.discovery.shmem_enabled != null)));
        hashInt(&h, @as(u8, @intFromBool(p.discovery.shmem_enabled orelse false)));
        hashInt(&h, p.discovery.fragment_size);
        hashInt(&h, p.discovery.udp_recv_buffer_size);
        hashInt(&h, p.discovery.udp_send_buffer_size);
        hashInt(&h, @as(u8, @intFromBool(p.discovery.tcp_enabled != null)));
        hashInt(&h, @as(u8, @intFromBool(p.discovery.tcp_enabled orelse false)));
        hashStr(&h, p.discovery.tcp_bind_address);
        for (p.entities) |e| {
            hashInt(&h, e.entity_id);
            hashInt(&h, @as(u8, @backingInt(e.role)));
            hashInt(&h, e.participant_id);
            hashStr(&h, e.participant_name);
            hashStr(&h, e.container_name);
            hashStr(&h, e.endpoint_name);
            hashStr(&h, e.domain_ref);
            hashStr(&h, e.topic_name);
            hashStr(&h, e.type_ref);
            hashInt(&h, @as(u64, e.partitions.len));
            for (e.partitions) |part| hashStr(&h, part);
            hashInt(&h, @as(u8, @intCast(@backingInt(e.qos.reliability))));
            hashInt(&h, @as(u8, @intCast(@backingInt(e.qos.durability))));
            hashInt(&h, @as(u8, @intCast(@backingInt(e.qos.history_kind))));
            hashInt(&h, @as(u32, @bitCast(e.qos.history_depth)));
            hashInt(&h, @as(u32, @bitCast(e.qos.max_samples)));
            hashInt(&h, @as(u32, @bitCast(e.qos.max_instances)));
            hashInt(&h, @as(u32, @bitCast(e.qos.max_samples_per_instance)));
            hashInt(&h, @as(u8, @backingInt(e.qos.data_representation)));
        }
    }

    hashInt(&h, @as(u64, services.len));
    for (services) |svc| {
        hashStr(&h, svc.name);
        hashInt(&h, @as(u32, @backingInt(svc.kind)));
        hashStr(&h, svc.node);
        hashStr(&h, svc.listen);
        hashStr(&h, svc.domain_binding);
        hashStr(&h, svc.domain_tag);
        hashInt(&h, svc.max_clients);
    }

    hashInt(&h, @as(u64, states.len));
    for (states) |st| {
        hashInt(&h, st.state_id);
        hashStr(&h, st.name);
        hashInt(&h, @as(u64, st.member_role_indices.len));
        for (st.member_role_indices) |mi| hashInt(&h, mi);
        hashInt(&h, @as(u64, st.entry_ops.len));
        for (st.entry_ops) |op| {
            hashInt(&h, @as(u32, @backingInt(op.operation)));
            hashInt(&h, @as(u64, op.role_indices.len));
            for (op.role_indices) |ri| hashInt(&h, ri);
            hashInt(&h, @as(u64, op.partitions.len));
            for (op.partitions) |part| hashStr(&h, part);
        }
        hashInt(&h, @as(u64, st.service_ops.len));
        for (st.service_ops) |sop| {
            hashInt(&h, @as(u32, @backingInt(sop.operation)));
            hashInt(&h, @as(u64, sop.service_names.len));
            for (sop.service_names) |sn| hashStr(&h, sn);
        }
        hashInt(&h, @as(u32, @backingInt(st.completion)));
        hashInt(&h, st.timeout_ns);
        hashInt(&h, st.duration_ns orelse 0);
        hashInt(&h, @as(u8, @intFromBool(st.measure_entry)));
        hashInt(&h, @as(u32, @backingInt(st.workload.kind)));
        hashInt(&h, st.workload.payload_bytes);
        hashInt(&h, st.workload.rate_hz);
        hashInt(&h, st.workload.sample_count);
        hashStr(&h, st.workload.reply_topic);
        hashInt(&h, @as(u32, @backingInt(st.workload.sequence_tracking)));
        hashInt(&h, st.workload.instance_count);
        hashInt(&h, @as(u8, @intFromBool(st.workload.max_loss_ratio != null)));
        hashInt(&h, @as(u64, @bitCast(st.workload.max_loss_ratio orelse 0.0)));
        hashInt(&h, @as(u8, @intFromBool(st.workload.min_throughput_mbps != null)));
        hashInt(&h, @as(u64, @bitCast(st.workload.min_throughput_mbps orelse 0.0)));
        hashInt(&h, @as(u8, @intFromBool(st.workload.max_p99_rtt_ms != null)));
        hashInt(&h, st.workload.max_p99_rtt_ms orelse 0);
        hashInt(&h, @as(u8, @intFromBool(st.workload.max_catchup_ms != null)));
        hashInt(&h, st.workload.max_catchup_ms orelse 0);
        hashInt(&h, st.expected_pairs);
        hashInt(&h, st.expected_reliable_pairs);
    }

    hashInt(&h, limits.max_plan_bytes_per_node);
    hashInt(&h, limits.max_event_buffer_bytes_per_worker);
    hashInt(&h, limits.max_artifact_bytes_per_worker);
    hashInt(&h, limits.max_bundle_bytes);
    hashInt(&h, limits.max_processes);
    hashInt(&h, limits.max_entities);
    hashInt(&h, limits.max_expected_pairs);
    hashInt(&h, budgets.event_buffer_bytes_per_worker);
    var out: [32]u8 = undefined;
    h.final(&out);
    return out;
}

fn hashStr(h: *std.crypto.hash.sha2.Sha256, s: []const u8) void {
    hashInt(h, @as(u64, s.len));
    h.update(s);
}

fn hashInt(h: *std.crypto.hash.sha2.Sha256, v: anytype) void {
    var buf: [@sizeOf(@TypeOf(v))]u8 = undefined;
    std.mem.writeInt(@TypeOf(v), &buf, v, .little);
    h.update(&buf);
}

fn readFileAlloc(io: std.Io, alloc: std.mem.Allocator, path: []const u8) ![]u8 {
    const file = try std.Io.Dir.cwd().openFile(io, path, .{});
    defer file.close(io);
    const stat = try file.stat(io);
    if (stat.size > 4 * 1024 * 1024) return error.FileTooBig;
    const buf = try alloc.alloc(u8, @intCast(stat.size));
    errdefer alloc.free(buf);
    var total: usize = 0;
    while (total < buf.len) {
        const n = try file.readStreaming(io, &.{buf[total..]});
        if (n == 0) break;
        total += n;
    }
    if (total != buf.len) return alloc.realloc(buf, total);
    return buf;
}

fn findService(services: []const ServicePlan, name: []const u8) ?ServicePlan {
    for (services) |svc| {
        if (std.mem.eql(u8, svc.name, name)) return svc;
    }
    return null;
}

fn processDiscoveryMode(d: resources.ParticipantDiscovery) []const u8 {
    const is_tcp = std.mem.startsWith(u8, d.broker_address, "tcp://");
    const is_udp = std.mem.startsWith(u8, d.broker_address, "udp://");
    if (d.kind == .DISCOVERY_BROKER) {
        if (is_tcp) return "broker-tcp";
        if (is_udp) return "broker-udp";
        return "broker";
    }
    if (d.broker_enabled orelse false) {
        if (is_tcp) return "hybrid-tcp";
        if (is_udp) return "hybrid-udp";
        return "hybrid";
    }
    return "spdp";
}

fn computeDiscoveryMode(processes: []const ProcessPlan) []const u8 {
    if (processes.len == 0) return "spdp";
    const first = processDiscoveryMode(processes[0].discovery);
    for (processes[1..]) |p| {
        if (!std.mem.eql(u8, first, processDiscoveryMode(p.discovery))) return "mixed";
    }
    return first;
}

fn hasDomainBinding(bindings: []const DomainBindingPlan, domain_ref: []const u8) bool {
    for (bindings) |b| {
        if (std.mem.eql(u8, b.domain_ref, domain_ref)) return true;
    }
    return false;
}

fn findRoleIndex(roles: []const RolePlan, name: []const u8) ?u32 {
    for (roles, 0..) |r, i| {
        if (std.mem.eql(u8, r.name, name)) return @intCast(i);
    }
    return null;
}

const FoundState = struct {
    state: *const schema.StateDef,
    index: usize,
};

fn findRawState(states: []const schema.StateDef, name: []const u8) ?FoundState {
    for (states, 0..) |*s, i| {
        if (std.mem.eql(u8, s.name, name)) return .{ .state = s, .index = i };
    }
    return null;
}

fn containsU32(slice: []const u32, needle: u32) bool {
    for (slice) |v| {
        if (v == needle) return true;
    }
    return false;
}

fn elements(seq: anytype) []const rt.SeqElem(@TypeOf(seq)) {
    return if (seq._buffer) |buf| buf[0..seq._length] else &.{};
}

fn segment(a: std.mem.Allocator, decoded: anytype, prefix: []const []const u8, name: []const u8, idx: usize) ![]const u8 {
    return if (decoded.collectionIsNamed(prefix)) try a.dupe(u8, name) else try std.fmt.allocPrint(a, "{d}", .{idx});
}

fn failScenario(
    diag: *Diagnostic,
    source_file: []const u8,
    decoded: *const generic.Decoded(schema.ScenarioDocument),
    err: Error,
    path: []const []const u8,
) Error {
    if (diag.phase != .plan) diag.phase = .validate;
    diag.setSourceFile(source_file);
    diag.detail.code = err;
    diag.detail.path_len = 0;
    diag.detail.path_truncated = false;
    diag.detail.location = .{};
    var n = path.len;
    while (true) {
        if (decoded.source(path[0..n])) |loc| {
            diag.detail.location = loc;
            break;
        }
        if (n == 0) break;
        n -= 1;
    }
    for (path, 0..) |part, i| {
        if (i != 0) appendDiag(diag, ".");
        appendDiag(diag, part);
    }
    return err;
}

fn appendDiag(diag: *Diagnostic, text: []const u8) void {
    const d = &diag.detail;
    const n = @min(text.len, d.path.len - d.path_len);
    @memcpy(d.path[d.path_len..][0..n], text[0..n]);
    d.path_len += n;
    if (n != text.len) d.path_truncated = true;
}
