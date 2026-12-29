//! Layer 2 DDS resource catalog loader, multi-file merger, and QoS resolver
//! (spec §4.1–§4.3).
//!
//! Uses `zzdds.toml` + `zidl --zig-generate-authoring` (`zzest_resources_gen`)
//! and delegates single-base QoS profile inheritance, validation, and winner
//! tracking to `zzdds.qos_profiles.Library`.

const std = @import("std");
const zzdds = @import("zzdds");
const rt = @import("zidl_bindings");
const generic = rt.authoring;
pub const schema = @import("zzest_resources_gen");
const toml = zzdds.toml;
const QP = zzdds.qos_profiles;

pub const MAX_NAME_BYTES: usize = 128;
pub const MAX_PROFILES: usize = 1024;
pub const MAX_CHAIN_DEPTH: usize = 64;

pub const Diagnostic = struct {
    phase: enum { syntax, decode, resolve } = .syntax,
    source_file_buf: [512]u8 = undefined,
    source_file_len: usize = 0,
    detail: generic.Diagnostic = .{},

    pub fn setSourceFile(self: *Diagnostic, name: []const u8) void {
        const n = @min(name.len, self.source_file_buf.len);
        @memcpy(self.source_file_buf[0..n], name[0..n]);
        self.source_file_len = n;
    }

    pub fn sourceFile(self: *const Diagnostic) []const u8 {
        return self.source_file_buf[0..self.source_file_len];
    }
};

pub const RawInput = struct {
    source_name: []const u8,
    bytes: []const u8,
};

pub const InputDigest = struct {
    source_name: []const u8,
    sha256: [32]u8,
    byte_len: usize,
};

pub const QosOrigin = struct {
    application: []const u8,
    participant: []const u8,
    container: []const u8,
    endpoint: []const u8,
    role: QP.Role,
    field: []const u8,
    winner_kind: enum { default, profile, endpoint, cli_override },
    profile_name: ?[]const u8 = null,
    source_file: ?[]const u8 = null,
    location: ?generic.Location = null,
};

pub const RegisterType = struct {
    name: []const u8,
    type_ref: []const u8,
};

pub const Topic = struct {
    name: []const u8,
    register_type_ref: []const u8,
    type_ref: []const u8,
    topic_name: []const u8,
};

pub const Domain = struct {
    qualified_name: []const u8,
    library: []const u8,
    name: []const u8,
    default_domain_id: ?u32,
    register_types: []const RegisterType,
    topics: []const Topic,

    pub fn findTopic(self: *const Domain, name: []const u8) ?*const Topic {
        for (self.topics) |*t| {
            if (std.mem.eql(u8, t.name, name)) return t;
        }
        return null;
    }
};

pub const Endpoint = struct {
    name: []const u8,
    topic_ref: []const u8,
    topic_name: []const u8,
    type_ref: []const u8,
    profile_ref: ?[]const u8,
    qos: QP.EndpointQos,
};

pub const Publisher = struct {
    name: []const u8,
    partitions: []const []const u8 = &.{},
    writers: []const Endpoint,
};

pub const Subscriber = struct {
    name: []const u8,
    partitions: []const []const u8 = &.{},
    readers: []const Endpoint,
};

pub const ParticipantDiscovery = struct {
    kind: schema.DiscoveryKind = .DISCOVERY_SPDP,
    peer_discovery_enabled: ?bool = null,
    multicast_enabled: ?bool = null,
    broker_enabled: ?bool = null,
    broker_address: []const u8 = "",
    broker_view: schema.BrokerViewPolicy = .BROKER_VIEW_ALL,
    broker_startup: schema.BrokerStartupPolicy = .BROKER_ALLOW_DEGRADED,
    lease_duration_ms: u32 = 0,
    announcement_period_ms: u32 = 0,
    initial_burst_extra_count: ?u32 = null,
    initial_burst_period_ms: u32 = 0,
    domain_tag: []const u8 = "",
    shmem_enabled: ?bool = null,
    fragment_size: u16 = 0,
    udp_recv_buffer_size: u32 = 0,
    udp_send_buffer_size: u32 = 0,
    tcp_enabled: ?bool = null,
    tcp_bind_address: []const u8 = "",

    pub fn eql(a: ParticipantDiscovery, b: ParticipantDiscovery) bool {
        return a.kind == b.kind and
            a.peer_discovery_enabled == b.peer_discovery_enabled and
            a.multicast_enabled == b.multicast_enabled and
            a.broker_enabled == b.broker_enabled and
            std.mem.eql(u8, a.broker_address, b.broker_address) and
            a.broker_view == b.broker_view and
            a.broker_startup == b.broker_startup and
            a.lease_duration_ms == b.lease_duration_ms and
            a.announcement_period_ms == b.announcement_period_ms and
            a.initial_burst_extra_count == b.initial_burst_extra_count and
            a.initial_burst_period_ms == b.initial_burst_period_ms and
            std.mem.eql(u8, a.domain_tag, b.domain_tag) and
            a.shmem_enabled == b.shmem_enabled and
            a.fragment_size == b.fragment_size and
            a.udp_recv_buffer_size == b.udp_recv_buffer_size and
            a.udp_send_buffer_size == b.udp_send_buffer_size and
            a.tcp_enabled == b.tcp_enabled and
            std.mem.eql(u8, a.tcp_bind_address, b.tcp_bind_address);
    }

    pub fn isDefault(self: ParticipantDiscovery) bool {
        return self.eql(.{});
    }
};

pub const Participant = struct {
    name: []const u8,
    domain_ref: []const u8,
    discovery: ParticipantDiscovery = .{},
    publishers: []const Publisher,
    subscribers: []const Subscriber,
};

pub const Application = struct {
    qualified_name: []const u8,
    library: []const u8,
    name: []const u8,
    participants: []const Participant,
};

pub const ResolvedCatalog = struct {
    arena: std.heap.ArenaAllocator,
    inputs: []const InputDigest,
    profile_names: []const []const u8,
    domains: []const Domain,
    applications: []const Application,
    origins: []const QosOrigin,

    pub fn deinit(self: *ResolvedCatalog) void {
        self.arena.deinit();
        self.* = undefined;
    }

    pub fn findDomain(self: *const ResolvedCatalog, qualified_name: []const u8) ?*const Domain {
        for (self.domains) |*d| {
            if (std.mem.eql(u8, d.qualified_name, qualified_name)) return d;
        }
        return null;
    }

    pub fn findApplication(self: *const ResolvedCatalog, qualified_name: []const u8) ?*const Application {
        for (self.applications) |*a| {
            if (std.mem.eql(u8, a.qualified_name, qualified_name)) return a;
        }
        return null;
    }
};

pub const ResolveOptions = struct {
    cli_writer_override: ?QP.EndpointQosOverlay = null,
    cli_reader_override: ?QP.EndpointQosOverlay = null,
};

pub const ResolveError = std.mem.Allocator.Error || toml.Error || QP.InitError || QP.ResolveError || error{
    UnsupportedSchema,
    UnsupportedFeature,
    UnsupportedType,
    UnknownReference,
    EmptyCatalog,
    InvalidEnum,
    InvalidDiscoveryConfig,
};

const ParsedDoc = struct {
    source_name: []const u8,
    sha256: [32]u8,
    byte_len: usize,
    decoded: generic.Decoded(schema.ResourceCatalogDocument),

    fn deinit(self: *ParsedDoc) void {
        self.decoded.deinit();
    }
};

/// Parses and resolves one or more resource catalog TOML documents into a
/// single canonically ordered `ResolvedCatalog`. Duplicate qualified names
/// across files are rejected so file order never chooses a winner (spec §4.1).
pub fn resolveInputs(
    alloc: std.mem.Allocator,
    inputs: []const RawInput,
    options: ResolveOptions,
    diag: *Diagnostic,
) !ResolvedCatalog {
    diag.* = .{};
    if (inputs.len == 0) {
        diag.phase = .resolve;
        diag.detail.code = error.EmptyCatalog;
        return error.EmptyCatalog;
    }

    var parsed = try alloc.alloc(ParsedDoc, inputs.len);
    var parsed_count: usize = 0;
    defer {
        for (parsed[0..parsed_count]) |*p| p.deinit();
        alloc.free(parsed);
    }

    for (inputs, 0..) |inp, i| {
        diag.* = .{ .phase = .syntax };
        diag.setSourceFile(inp.source_name);
        var syntax_diag: toml.Diagnostic = .{};
        var doc = toml.parseOwned(alloc, inp.bytes, &syntax_diag, .{}) catch |err| {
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
        var decoded = schema.ResourceCatalogDocument.decodeToml(
            alloc,
            doc.table,
            .{ .named_field = "name" },
            &diag.detail,
        ) catch |err| {
            return err;
        };
        errdefer decoded.deinit();

        var hash: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(inp.bytes, &hash, .{});

        parsed[i] = .{
            .source_name = inp.source_name,
            .sha256 = hash,
            .byte_len = inp.bytes.len,
            .decoded = decoded,
        };
        parsed_count += 1;
    }

    var arena = std.heap.ArenaAllocator.init(alloc);
    errdefer arena.deinit();
    const a = arena.allocator();

    // Record input digests.
    const digests = try a.alloc(InputDigest, parsed.len);
    for (parsed, digests) |p, *d| {
        d.* = .{
            .source_name = try a.dupe(u8, p.source_name),
            .sha256 = p.sha256,
            .byte_len = p.byte_len,
        };
    }

    // Validate schema version across all resource files.
    for (parsed) |*p| {
        diag.phase = .resolve;
        diag.setSourceFile(p.source_name);
        const doc = p.decoded.value;
        if (doc.schema_version != 1) {
            return failDoc(diag, p, error.UnsupportedSchema, &.{"schema_version"});
        }
        if (doc.schema_minor) |minor| {
            if (minor != 0) return failDoc(diag, p, error.UnsupportedSchema, &.{"schema_minor"});
        }
    }

    // 1. Collect QoS profiles across all files (qualified Lib::Profile).
    const ProfileMeta = struct {
        doc_idx: usize,
        lib_key: []const u8,
        prof_key: []const u8,
        qualified: []const u8,
    };
    var qp_profiles: std.ArrayList(QP.Profile) = .empty;
    defer qp_profiles.deinit(alloc);
    var qp_meta: std.ArrayList(ProfileMeta) = .empty;
    defer qp_meta.deinit(alloc);

    for (parsed, 0..) |*p, doc_idx| {
        diag.phase = .resolve;
        diag.setSourceFile(p.source_name);
        for (elements(p.decoded.value.qos_library), 0..) |lib, li| {
            const lib_key = try segment(a, &p.decoded, &.{"qos_library"}, lib.name, li);
            if (!isValidSimpleName(lib.name)) {
                return failDoc(diag, p, error.InvalidName, &.{ "qos_library", lib_key });
            }
            for (elements(lib.qos_profile), 0..) |prof, pi| {
                const prof_key = try segment(a, &p.decoded, &.{ "qos_library", lib_key, "qos_profile" }, prof.name, pi);
                if (!isValidSimpleName(prof.name)) {
                    return failDoc(diag, p, error.InvalidName, &.{ "qos_library", lib_key, "qos_profile", prof_key });
                }
                const qualified = try qualify(a, lib.name, prof.name);
                if (prof.base_name) |base| {
                    try validateQualifiedRef(diag, p, base, &.{ "qos_library", lib_key, "qos_profile", prof_key, "base_name" });
                }
                // Reject nested base_name inside a profile's datawriter_qos/datareader_qos
                // to prevent ambiguous multiple-base inheritance (spec §4.3).
                if (prof.datawriter_qos.base_name != null) {
                    return failDoc(diag, p, error.UnsupportedFeature, &.{ "qos_library", lib_key, "qos_profile", prof_key, "datawriter_qos", "base_name" });
                }
                if (prof.datareader_qos.base_name != null) {
                    return failDoc(diag, p, error.UnsupportedFeature, &.{ "qos_library", lib_key, "qos_profile", prof_key, "datareader_qos", "base_name" });
                }

                const dw_overlay = try toOverlay(
                    a,
                    diag,
                    p,
                    prof.datawriter_qos,
                    &.{ "qos_library", lib_key, "qos_profile", prof_key, "datawriter_qos" },
                );
                const dr_overlay = try toOverlay(
                    a,
                    diag,
                    p,
                    prof.datareader_qos,
                    &.{ "qos_library", lib_key, "qos_profile", prof_key, "datareader_qos" },
                );

                try qp_profiles.append(alloc, .{
                    .name = qualified,
                    .base = if (prof.base_name) |b| try a.dupe(u8, b) else null,
                    .writer_qos = dw_overlay,
                    .reader_qos = dr_overlay,
                });
                try qp_meta.append(alloc, .{
                    .doc_idx = doc_idx,
                    .lib_key = lib_key,
                    .prof_key = prof_key,
                    .qualified = qualified,
                });
            }
        }
    }

    var qp_detail: QP.ErrorDetail = .{};
    var qos_lib = QP.Library.init(alloc, qp_profiles.items, .{
        .max_profiles = MAX_PROFILES,
        .max_name_bytes = MAX_NAME_BYTES * 2 + 2,
        .max_chain_depth = MAX_CHAIN_DEPTH,
    }, &qp_detail) catch |err| {
        if (err == error.OutOfMemory) return err;
        if (qp_detail.profile_index) |idx| {
            const m = qp_meta.items[idx];
            const p = &parsed[m.doc_idx];
            diag.setSourceFile(p.source_name);
            return switch (err) {
                error.UnknownProfile, error.ProfileCycle, error.ResourceLimit => failDoc(
                    diag,
                    p,
                    err,
                    &.{ "qos_library", m.lib_key, "qos_profile", m.prof_key, "base_name" },
                ),
                else => failDoc(
                    diag,
                    p,
                    err,
                    &.{ "qos_library", m.lib_key, "qos_profile", m.prof_key },
                ),
            };
        }
        diag.phase = .resolve;
        diag.detail.code = err;
        return err;
    };
    defer qos_lib.deinit(alloc);

    const profile_names = try a.alloc([]const u8, qp_meta.items.len);
    for (qp_meta.items, profile_names) |m, *out| out.* = m.qualified;
    std.mem.sort([]const u8, profile_names, {}, struct {
        fn lessThan(_: void, lhs: []const u8, rhs: []const u8) bool {
            return std.mem.order(u8, lhs, rhs) == .lt;
        }
    }.lessThan);

    // 2. Collect domains across all files (qualified Lib::Domain).
    var domains_list: std.ArrayList(Domain) = .empty;
    defer domains_list.deinit(alloc);

    for (parsed) |*p| {
        diag.phase = .resolve;
        diag.setSourceFile(p.source_name);
        for (elements(p.decoded.value.domain_library), 0..) |lib, li| {
            const lib_key = try segment(a, &p.decoded, &.{"domain_library"}, lib.name, li);
            if (!isValidSimpleName(lib.name)) {
                return failDoc(diag, p, error.InvalidName, &.{ "domain_library", lib_key });
            }
            for (elements(lib.domain), 0..) |dom, di| {
                const dom_key = try segment(a, &p.decoded, &.{ "domain_library", lib_key, "domain" }, dom.name, di);
                if (!isValidSimpleName(dom.name)) {
                    return failDoc(diag, p, error.InvalidName, &.{ "domain_library", lib_key, "domain", dom_key });
                }
                const qualified = try qualify(a, lib.name, dom.name);
                for (domains_list.items) |existing| {
                    if (std.mem.eql(u8, existing.qualified_name, qualified)) {
                        return failDoc(diag, p, error.DuplicateName, &.{ "domain_library", lib_key, "domain", dom_key });
                    }
                }

                // Register types
                const raw_types = elements(dom.register_type);
                const reg_types = try a.alloc(RegisterType, raw_types.len);
                for (raw_types, reg_types, 0..) |rt_def, *out, ti| {
                    const tk = try segment(a, &p.decoded, &.{ "domain_library", lib_key, "domain", dom_key, "register_type" }, rt_def.name, ti);
                    if (!isValidSimpleName(rt_def.name)) {
                        return failDoc(diag, p, error.InvalidName, &.{ "domain_library", lib_key, "domain", dom_key, "register_type", tk });
                    }
                    for (reg_types[0..ti]) |prev| {
                        if (std.mem.eql(u8, prev.name, rt_def.name)) {
                            return failDoc(diag, p, error.DuplicateName, &.{ "domain_library", lib_key, "domain", dom_key, "register_type", tk });
                        }
                    }
                    if (!isSupportedTypeRef(rt_def.type_ref)) {
                        return failDoc(diag, p, error.UnsupportedType, &.{ "domain_library", lib_key, "domain", dom_key, "register_type", tk, "type_ref" });
                    }
                    out.* = .{
                        .name = try a.dupe(u8, rt_def.name),
                        .type_ref = try a.dupe(u8, rt_def.type_ref),
                    };
                }
                sortByName(RegisterType, reg_types);

                // Topics
                const raw_topics = elements(dom.topic);
                const topics = try a.alloc(Topic, raw_topics.len);
                for (raw_topics, topics, 0..) |top_def, *out, ti| {
                    const tk = try segment(a, &p.decoded, &.{ "domain_library", lib_key, "domain", dom_key, "topic" }, top_def.name, ti);
                    if (!isValidSimpleName(top_def.name)) {
                        return failDoc(diag, p, error.InvalidName, &.{ "domain_library", lib_key, "domain", dom_key, "topic", tk });
                    }
                    for (topics[0..ti]) |prev| {
                        if (std.mem.eql(u8, prev.name, top_def.name)) {
                            return failDoc(diag, p, error.DuplicateName, &.{ "domain_library", lib_key, "domain", dom_key, "topic", tk });
                        }
                    }
                    const reg = findByName(RegisterType, reg_types, top_def.register_type_ref) orelse {
                        return failDoc(diag, p, error.UnknownReference, &.{ "domain_library", lib_key, "domain", dom_key, "topic", tk, "register_type_ref" });
                    };
                    const wire_name = top_def.topic_name orelse top_def.name;
                    if (wire_name.len == 0 or wire_name.len > MAX_NAME_BYTES or std.mem.indexOfScalar(u8, wire_name, 0) != null) {
                        return failDoc(diag, p, error.InvalidName, &.{ "domain_library", lib_key, "domain", dom_key, "topic", tk, "topic_name" });
                    }
                    out.* = .{
                        .name = try a.dupe(u8, top_def.name),
                        .register_type_ref = try a.dupe(u8, top_def.register_type_ref),
                        .type_ref = reg.type_ref,
                        .topic_name = try a.dupe(u8, wire_name),
                    };
                }
                sortByName(Topic, topics);

                try domains_list.append(alloc, .{
                    .qualified_name = qualified,
                    .library = try a.dupe(u8, lib.name),
                    .name = try a.dupe(u8, dom.name),
                    .default_domain_id = dom.domain_id,
                    .register_types = reg_types,
                    .topics = topics,
                });
            }
        }
    }

    const domains = try a.dupe(Domain, domains_list.items);
    sortByQualifiedName(Domain, domains);

    // 3. Collect and resolve applications across all files (qualified Lib::App).
    var apps_list: std.ArrayList(Application) = .empty;
    defer apps_list.deinit(alloc);
    var origins_list: std.ArrayList(QosOrigin) = .empty;
    defer origins_list.deinit(alloc);

    for (parsed) |*p| {
        diag.phase = .resolve;
        diag.setSourceFile(p.source_name);
        for (elements(p.decoded.value.application_library), 0..) |lib, li| {
            const lib_key = try segment(a, &p.decoded, &.{"application_library"}, lib.name, li);
            if (!isValidSimpleName(lib.name)) {
                return failDoc(diag, p, error.InvalidName, &.{ "application_library", lib_key });
            }
            for (elements(lib.application), 0..) |app, ai| {
                const app_key = try segment(a, &p.decoded, &.{ "application_library", lib_key, "application" }, app.name, ai);
                if (!isValidSimpleName(app.name)) {
                    return failDoc(diag, p, error.InvalidName, &.{ "application_library", lib_key, "application", app_key });
                }
                const qualified = try qualify(a, lib.name, app.name);
                for (apps_list.items) |existing| {
                    if (std.mem.eql(u8, existing.qualified_name, qualified)) {
                        return failDoc(diag, p, error.DuplicateName, &.{ "application_library", lib_key, "application", app_key });
                    }
                }

                const raw_dps = elements(app.domain_participant);
                const participants = try a.alloc(Participant, raw_dps.len);
                for (raw_dps, participants, 0..) |dp, *out_dp, dpi| {
                    const dp_key = try segment(a, &p.decoded, &.{ "application_library", lib_key, "application", app_key, "domain_participant" }, dp.name, dpi);
                    if (!isValidSimpleName(dp.name)) {
                        return failDoc(diag, p, error.InvalidName, &.{ "application_library", lib_key, "application", app_key, "domain_participant", dp_key });
                    }
                    for (participants[0..dpi]) |prev| {
                        if (std.mem.eql(u8, prev.name, dp.name)) {
                            return failDoc(diag, p, error.DuplicateName, &.{ "application_library", lib_key, "application", app_key, "domain_participant", dp_key });
                        }
                    }
                    try validateQualifiedRef(diag, p, dp.domain_ref, &.{ "application_library", lib_key, "application", app_key, "domain_participant", dp_key, "domain_ref" });
                    const domain = findDomainSlice(domains, dp.domain_ref) orelse {
                        return failDoc(diag, p, error.UnknownReference, &.{ "application_library", lib_key, "application", app_key, "domain_participant", dp_key, "domain_ref" });
                    };

                    // Publishers & DataWriters
                    const raw_pubs = elements(dp.publisher);
                    const pubs = try a.alloc(Publisher, raw_pubs.len);
                    for (raw_pubs, pubs, 0..) |pub_def, *out_pub, pubi| {
                        const pub_key = try segment(a, &p.decoded, &.{ "application_library", lib_key, "application", app_key, "domain_participant", dp_key, "publisher" }, pub_def.name, pubi);
                        if (!isValidSimpleName(pub_def.name)) {
                            return failDoc(diag, p, error.InvalidName, &.{ "application_library", lib_key, "application", app_key, "domain_participant", dp_key, "publisher", pub_key });
                        }
                        for (pubs[0..pubi]) |prev| {
                            if (std.mem.eql(u8, prev.name, pub_def.name)) {
                                return failDoc(diag, p, error.DuplicateName, &.{ "application_library", lib_key, "application", app_key, "domain_participant", dp_key, "publisher", pub_key });
                            }
                        }

                        const raw_dws = elements(pub_def.data_writer);
                        const writers = try a.alloc(Endpoint, raw_dws.len);
                        for (raw_dws, writers, 0..) |dw, *out_dw, dwi| {
                            const dw_key = try segment(a, &p.decoded, &.{ "application_library", lib_key, "application", app_key, "domain_participant", dp_key, "publisher", pub_key, "data_writer" }, dw.name, dwi);
                            if (!isValidSimpleName(dw.name)) {
                                return failDoc(diag, p, error.InvalidName, &.{ "application_library", lib_key, "application", app_key, "domain_participant", dp_key, "publisher", pub_key, "data_writer", dw_key });
                            }
                            for (writers[0..dwi]) |prev| {
                                if (std.mem.eql(u8, prev.name, dw.name)) {
                                    return failDoc(diag, p, error.DuplicateName, &.{ "application_library", lib_key, "application", app_key, "domain_participant", dp_key, "publisher", pub_key, "data_writer", dw_key });
                                }
                            }
                            const topic = domain.findTopic(dw.topic_ref) orelse {
                                return failDoc(diag, p, error.UnknownReference, &.{ "application_library", lib_key, "application", app_key, "domain_participant", dp_key, "publisher", pub_key, "data_writer", dw_key, "topic_ref" });
                            };
                            const qos_path = &[_][]const u8{ "application_library", lib_key, "application", app_key, "domain_participant", dp_key, "publisher", pub_key, "data_writer", dw_key, "datawriter_qos" };
                            out_dw.* = try resolveEndpoint(
                                alloc,
                                a,
                                diag,
                                p,
                                parsed,
                                &qos_lib,
                                qp_meta.items,
                                .writer,
                                qualified,
                                dp.name,
                                pub_def.name,
                                dw.name,
                                topic,
                                dw.datawriter_qos,
                                options.cli_writer_override,
                                qos_path,
                                &origins_list,
                            );
                        }
                        sortByName(Endpoint, writers);
                        const pub_parts = try resolvePartitions(
                            a,
                            diag,
                            p,
                            pub_def.publisher_qos.partition,
                            &.{ "application_library", lib_key, "application", app_key, "domain_participant", dp_key, "publisher", pub_key, "publisher_qos", "partition", "name" },
                        );
                        out_pub.* = .{ .name = try a.dupe(u8, pub_def.name), .partitions = pub_parts, .writers = writers };
                    }
                    sortByName(Publisher, pubs);

                    // Subscribers & DataReaders
                    const raw_subs = elements(dp.subscriber);
                    const subs = try a.alloc(Subscriber, raw_subs.len);
                    for (raw_subs, subs, 0..) |sub_def, *out_sub, subi| {
                        const sub_key = try segment(a, &p.decoded, &.{ "application_library", lib_key, "application", app_key, "domain_participant", dp_key, "subscriber" }, sub_def.name, subi);
                        if (!isValidSimpleName(sub_def.name)) {
                            return failDoc(diag, p, error.InvalidName, &.{ "application_library", lib_key, "application", app_key, "domain_participant", dp_key, "subscriber", sub_key });
                        }
                        for (subs[0..subi]) |prev| {
                            if (std.mem.eql(u8, prev.name, sub_def.name)) {
                                return failDoc(diag, p, error.DuplicateName, &.{ "application_library", lib_key, "application", app_key, "domain_participant", dp_key, "subscriber", sub_key });
                            }
                        }

                        const raw_drs = elements(sub_def.data_reader);
                        const readers = try a.alloc(Endpoint, raw_drs.len);
                        for (raw_drs, readers, 0..) |dr, *out_dr, dri| {
                            const dr_key = try segment(a, &p.decoded, &.{ "application_library", lib_key, "application", app_key, "domain_participant", dp_key, "subscriber", sub_key, "data_reader" }, dr.name, dri);
                            if (!isValidSimpleName(dr.name)) {
                                return failDoc(diag, p, error.InvalidName, &.{ "application_library", lib_key, "application", app_key, "domain_participant", dp_key, "subscriber", sub_key, "data_reader", dr_key });
                            }
                            for (readers[0..dri]) |prev| {
                                if (std.mem.eql(u8, prev.name, dr.name)) {
                                    return failDoc(diag, p, error.DuplicateName, &.{ "application_library", lib_key, "application", app_key, "domain_participant", dp_key, "subscriber", sub_key, "data_reader", dr_key });
                                }
                            }
                            const topic = domain.findTopic(dr.topic_ref) orelse {
                                return failDoc(diag, p, error.UnknownReference, &.{ "application_library", lib_key, "application", app_key, "domain_participant", dp_key, "subscriber", sub_key, "data_reader", dr_key, "topic_ref" });
                            };
                            const qos_path = &[_][]const u8{ "application_library", lib_key, "application", app_key, "domain_participant", dp_key, "subscriber", sub_key, "data_reader", dr_key, "datareader_qos" };
                            out_dr.* = try resolveEndpoint(
                                alloc,
                                a,
                                diag,
                                p,
                                parsed,
                                &qos_lib,
                                qp_meta.items,
                                .reader,
                                qualified,
                                dp.name,
                                sub_def.name,
                                dr.name,
                                topic,
                                dr.datareader_qos,
                                options.cli_reader_override,
                                qos_path,
                                &origins_list,
                            );
                        }
                        sortByName(Endpoint, readers);
                        const sub_parts = try resolvePartitions(
                            a,
                            diag,
                            p,
                            sub_def.subscriber_qos.partition,
                            &.{ "application_library", lib_key, "application", app_key, "domain_participant", dp_key, "subscriber", sub_key, "subscriber_qos", "partition", "name" },
                        );
                        out_sub.* = .{ .name = try a.dupe(u8, sub_def.name), .partitions = sub_parts, .readers = readers };
                    }
                    sortByName(Subscriber, subs);

                    // Participant discovery & tuning config (M5).
                    var disc = ParticipantDiscovery{};
                    if (dp.discovery.kind) |k| disc.kind = k;
                    disc.peer_discovery_enabled = dp.discovery.peer_discovery_enabled;
                    disc.multicast_enabled = dp.discovery.multicast_enabled;
                    disc.broker_enabled = dp.discovery.broker.enabled;
                    if (dp.discovery.broker.view) |v| disc.broker_view = v;
                    if (dp.discovery.broker.startup) |st| disc.broker_startup = st;
                    if (dp.discovery.broker.addresses) |raw_addrs| {
                        const addrs = elements(raw_addrs);
                        if (addrs.len > 1) {
                            return failDoc(diag, p, error.UnsupportedFeature, &.{ "application_library", lib_key, "application", app_key, "domain_participant", dp_key, "discovery", "broker", "addresses" });
                        }
                        if (addrs.len == 1) {
                            const addr = std.mem.span(addrs[0]);
                            if (addr.len == 0 or addr.len > 256 or
                                (!std.mem.startsWith(u8, addr, "tcp://") and
                                    !std.mem.startsWith(u8, addr, "udp://") and
                                    !std.mem.startsWith(u8, addr, "service://")))
                            {
                                return failDoc(diag, p, error.InvalidDiscoveryConfig, &.{ "application_library", lib_key, "application", app_key, "domain_participant", dp_key, "discovery", "broker", "addresses" });
                            }
                            disc.broker_address = try a.dupe(u8, addr);
                        }
                    }
                    if (dp.participant.lease_duration_ms) |v| {
                        if (v == 0) return failDoc(diag, p, error.InvalidDiscoveryConfig, &.{ "application_library", lib_key, "application", app_key, "domain_participant", dp_key, "participant", "lease_duration_ms" });
                        disc.lease_duration_ms = v;
                    }
                    if (dp.participant.announcement_period_ms) |v| {
                        if (v == 0) return failDoc(diag, p, error.InvalidDiscoveryConfig, &.{ "application_library", lib_key, "application", app_key, "domain_participant", dp_key, "participant", "announcement_period_ms" });
                        disc.announcement_period_ms = v;
                    }
                    disc.initial_burst_extra_count = dp.participant.initial_burst_extra_count;
                    if (dp.participant.initial_burst_period_ms) |v| {
                        if (v == 0) return failDoc(diag, p, error.InvalidDiscoveryConfig, &.{ "application_library", lib_key, "application", app_key, "domain_participant", dp_key, "participant", "initial_burst_period_ms" });
                        disc.initial_burst_period_ms = v;
                    }
                    if (dp.participant.domain_tag) |tag| {
                        if (tag.len > 128) return failDoc(diag, p, error.InvalidDiscoveryConfig, &.{ "application_library", lib_key, "application", app_key, "domain_participant", dp_key, "participant", "domain_tag" });
                        disc.domain_tag = try a.dupe(u8, tag);
                    }
                    disc.shmem_enabled = dp.participant.shmem_enabled;
                    if (dp.participant.fragment_size) |fs| {
                        if (fs == 0) {
                            return failDoc(diag, p, error.InvalidDiscoveryConfig, &.{ "application_library", lib_key, "application", app_key, "domain_participant", dp_key, "participant", "fragment_size" });
                        }
                        disc.fragment_size = fs;
                    }
                    if (dp.participant.udp_recv_buffer_size) |rb| disc.udp_recv_buffer_size = rb;
                    if (dp.participant.udp_send_buffer_size) |sb| disc.udp_send_buffer_size = sb;
                    disc.tcp_enabled = dp.participant.tcp_enabled;
                    if (dp.participant.tcp_bind_address) |taddr| {
                        if (taddr.len > 128 or std.mem.indexOfAny(u8, taddr, " \t\r\n\x00") != null) {
                            return failDoc(diag, p, error.InvalidDiscoveryConfig, &.{ "application_library", lib_key, "application", app_key, "domain_participant", dp_key, "participant", "tcp_bind_address" });
                        }
                        disc.tcp_bind_address = try a.dupe(u8, taddr);
                    }
                    if ((disc.tcp_enabled orelse false) and disc.tcp_bind_address.len == 0) {
                        return failDoc(diag, p, error.InvalidDiscoveryConfig, &.{ "application_library", lib_key, "application", app_key, "domain_participant", dp_key, "participant", "tcp_bind_address" });
                    }
                    if (disc.kind == .DISCOVERY_BROKER or (disc.broker_enabled orelse false)) {
                        if (disc.broker_address.len == 0) {
                            return failDoc(diag, p, error.InvalidDiscoveryConfig, &.{ "application_library", lib_key, "application", app_key, "domain_participant", dp_key, "discovery", "broker", "addresses" });
                        }
                    }

                    out_dp.* = .{
                        .name = try a.dupe(u8, dp.name),
                        .domain_ref = try a.dupe(u8, dp.domain_ref),
                        .discovery = disc,
                        .publishers = pubs,
                        .subscribers = subs,
                    };
                }
                sortByName(Participant, participants);

                try apps_list.append(alloc, .{
                    .qualified_name = qualified,
                    .library = try a.dupe(u8, lib.name),
                    .name = try a.dupe(u8, app.name),
                    .participants = participants,
                });
            }
        }
    }

    const applications = try a.dupe(Application, apps_list.items);
    sortByQualifiedName(Application, applications);

    const origins = try a.dupe(QosOrigin, origins_list.items);
    std.mem.sort(QosOrigin, origins, {}, struct {
        fn lessThan(_: void, lhs: QosOrigin, rhs: QosOrigin) bool {
            const c1 = std.mem.order(u8, lhs.application, rhs.application);
            if (c1 != .eq) return c1 == .lt;
            const c2 = std.mem.order(u8, lhs.participant, rhs.participant);
            if (c2 != .eq) return c2 == .lt;
            const c3 = std.mem.order(u8, lhs.container, rhs.container);
            if (c3 != .eq) return c3 == .lt;
            const c4 = std.mem.order(u8, lhs.endpoint, rhs.endpoint);
            if (c4 != .eq) return c4 == .lt;
            if (lhs.role != rhs.role) return @backingInt(lhs.role) < @backingInt(rhs.role);
            return std.mem.order(u8, lhs.field, rhs.field) == .lt;
        }
    }.lessThan);

    return .{
        .arena = arena,
        .inputs = digests,
        .profile_names = profile_names,
        .domains = domains,
        .applications = applications,
        .origins = origins,
    };
}

fn resolvePartitions(
    a: std.mem.Allocator,
    diag: *Diagnostic,
    p: *const ParsedDoc,
    part_qos: schema.PartitionQos,
    path: []const []const u8,
) ResolveError![]const []const u8 {
    const raw = part_qos.name orelse return &.{};
    const items = elements(raw);
    if (items.len == 0) return &.{};
    if (items.len > 16) return failDoc(diag, p, error.InvalidQos, path);
    const out = try a.alloc([]const u8, items.len);
    var total_bytes: usize = 0;
    for (items, out, 0..) |item_raw, *dst, i| {
        const s = std.mem.span(item_raw);
        if (s.len > 64) return failDoc(diag, p, error.InvalidQos, path);
        for (s) |ch| {
            if (ch == '\n' or ch == '\r' or ch == 0) return failDoc(diag, p, error.InvalidQos, path);
        }
        total_bytes += s.len + @as(usize, if (i > 0) 1 else 0);
        if (total_bytes > 256) return failDoc(diag, p, error.InvalidQos, path);
        dst.* = try a.dupe(u8, s);
    }
    return out;
}

fn resolveEndpoint(
    scratch: std.mem.Allocator,
    a: std.mem.Allocator,
    diag: *Diagnostic,
    p: *const ParsedDoc,
    all_docs: []const ParsedDoc,
    qos_lib: *const QP.Library,
    qp_meta: anytype,
    role: QP.Role,
    app_qualified: []const u8,
    dp_name: []const u8,
    container_name: []const u8,
    endpoint_name: []const u8,
    topic: *const Topic,
    qos_cfg: schema.EndpointQosConfig,
    cli_override: ?QP.EndpointQosOverlay,
    qos_path: []const []const u8,
    origins: *std.ArrayList(QosOrigin),
) ResolveError!Endpoint {
    if (qos_cfg.base_name) |base| {
        const base_path = try appendPath(a, qos_path, &.{"base_name"});
        try validateQualifiedRef(diag, p, base, base_path);
    }
    const overlay = try toOverlay(a, diag, p, qos_cfg, qos_path);
    var detail: QP.ErrorDetail = .{};
    const resolved = qos_lib.resolveEndpoint(role, qos_cfg.base_name, overlay, cli_override, &detail) catch |err| switch (err) {
        error.UnknownProfile => {
            const base_path = try appendPath(a, qos_path, &.{"base_name"});
            return failDoc(diag, p, error.UnknownProfile, base_path);
        },
        error.InvalidQos => {
            if (detail.field) |field| {
                const field_sub = fieldSubPath(field);
                const full_path = try appendPath(a, qos_path, field_sub);
                const failure = failDoc(diag, p, error.InvalidQos, full_path);
                if (winnerLocation(a, detail.winner, field, p, all_docs, qp_meta, qos_path, role)) |win_loc| {
                    diag.setSourceFile(win_loc.source_file);
                    diag.detail.location = win_loc.location orelse .{};
                }
                return failure;
            }
            return failDoc(diag, p, error.InvalidQos, qos_path);
        },
    };

    for (QP.fields, resolved.winners) |field, winner| {
        var origin: QosOrigin = .{
            .application = app_qualified,
            .participant = try a.dupe(u8, dp_name),
            .container = try a.dupe(u8, container_name),
            .endpoint = try a.dupe(u8, endpoint_name),
            .role = role,
            .field = field.name(),
            .winner_kind = switch (winner.source) {
                .default => .default,
                .profile => .profile,
                .endpoint => .endpoint,
                .override => .cli_override,
            },
        };
        if (winner.source == .profile) {
            origin.profile_name = qp_meta[winner.source.profile].qualified;
        }
        if (winnerLocation(a, winner.source, field, p, all_docs, qp_meta, qos_path, role)) |win_loc| {
            origin.source_file = try a.dupe(u8, win_loc.source_file);
            origin.location = win_loc.location;
        }
        try origins.append(scratch, origin);
    }

    return .{
        .name = try a.dupe(u8, endpoint_name),
        .topic_ref = try a.dupe(u8, topic.name),
        .topic_name = topic.topic_name,
        .type_ref = topic.type_ref,
        .profile_ref = if (qos_cfg.base_name) |b| try a.dupe(u8, b) else null,
        .qos = resolved.qos,
    };
}

const WinLoc = struct {
    source_file: []const u8,
    location: ?generic.Location,
};

fn winnerLocation(
    a: std.mem.Allocator,
    source: QP.Winner.Source,
    field: QP.Field,
    ep_doc: *const ParsedDoc,
    all_docs: []const ParsedDoc,
    qp_meta: anytype,
    ep_qos_path: []const []const u8,
    role: QP.Role,
) ?WinLoc {
    const sub = fieldSubPath(field);
    return switch (source) {
        .default, .override => null,
        .endpoint => blk: {
            const full = appendPath(a, ep_qos_path, sub) catch return null;
            break :blk .{ .source_file = ep_doc.source_name, .location = ep_doc.decoded.source(full) };
        },
        .profile => |p_idx| blk: {
            const m = qp_meta[p_idx];
            const p_doc = &all_docs[m.doc_idx];
            const qos_key = if (role == .reader) "datareader_qos" else "datawriter_qos";
            const base = &[_][]const u8{ "qos_library", m.lib_key, "qos_profile", m.prof_key, qos_key };
            const full = appendPath(a, base, sub) catch return null;
            break :blk .{ .source_file = p_doc.source_name, .location = p_doc.decoded.source(full) };
        },
    };
}

fn fieldSubPath(field: QP.Field) []const []const u8 {
    return switch (field) {
        .reliability => &.{ "reliability", "kind" },
        .durability => &.{ "durability", "kind" },
        .history_kind => &.{ "history", "kind" },
        .history_depth => &.{ "history", "depth" },
        .max_samples => &.{ "resource_limits", "max_samples" },
        .max_instances => &.{ "resource_limits", "max_instances" },
        .max_samples_per_instance => &.{ "resource_limits", "max_samples_per_instance" },
        .data_representation => &.{ "representation", "value" },
    };
}

fn toOverlay(
    a: std.mem.Allocator,
    diag: *Diagnostic,
    p: *const ParsedDoc,
    cfg: schema.EndpointQosConfig,
    prefix: []const []const u8,
) ResolveError!QP.EndpointQosOverlay {
    var out: QP.EndpointQosOverlay = .{};
    if (cfg.reliability.kind) |k| {
        out.reliability = switch (k) {
            .BEST_EFFORT_RELIABILITY_QOS => .BEST_EFFORT_RELIABILITY_QOS,
            .RELIABLE_RELIABILITY_QOS => .RELIABLE_RELIABILITY_QOS,
            else => return failDoc(diag, p, error.InvalidEnum, try appendPath(a, prefix, &.{ "reliability", "kind" })),
        };
    }
    if (cfg.durability.kind) |k| {
        out.durability = switch (k) {
            .VOLATILE_DURABILITY_QOS => .VOLATILE_DURABILITY_QOS,
            .TRANSIENT_LOCAL_DURABILITY_QOS => .TRANSIENT_LOCAL_DURABILITY_QOS,
            else => return failDoc(diag, p, error.InvalidEnum, try appendPath(a, prefix, &.{ "durability", "kind" })),
        };
    }
    if (cfg.history.kind) |k| {
        out.history_kind = switch (k) {
            .KEEP_LAST_HISTORY_QOS => .KEEP_LAST_HISTORY_QOS,
            .KEEP_ALL_HISTORY_QOS => .KEEP_ALL_HISTORY_QOS,
            else => return failDoc(diag, p, error.InvalidEnum, try appendPath(a, prefix, &.{ "history", "kind" })),
        };
    }
    out.history_depth = cfg.history.depth;
    out.max_samples = cfg.resource_limits.max_samples;
    out.max_instances = cfg.resource_limits.max_instances;
    out.max_samples_per_instance = cfg.resource_limits.max_samples_per_instance;

    if (cfg.representation.value) |seq| {
        const rep_path = try appendPath(a, prefix, &.{ "representation", "value" });
        const vals = elements(seq);
        if (vals.len == 0) {
            return failDoc(diag, p, error.InvalidQos, rep_path);
        }
        if (vals.len > 1) {
            return failDoc(diag, p, error.UnsupportedFeature, rep_path);
        }
        out.data_representation = switch (vals[0]) {
            .XCDR1, .XCDR_DATA_REPRESENTATION => .XCDR1,
            .XCDR2, .XCDR2_DATA_REPRESENTATION => .XCDR2,
            else => return failDoc(diag, p, error.InvalidEnum, rep_path),
        };
    }
    return out;
}

pub fn isSupportedTypeRef(type_ref: []const u8) bool {
    return std.mem.eql(u8, type_ref, "zzest_types::Probe") or
        std.mem.eql(u8, type_ref, "zzest::Probe") or
        std.mem.eql(u8, type_ref, "zzest_types::WorkloadSample") or
        std.mem.eql(u8, type_ref, "zzest::WorkloadSample") or
        std.mem.eql(u8, type_ref, "zzest_types::KeyedWorkloadSample") or
        std.mem.eql(u8, type_ref, "zzest::KeyedWorkloadSample");
}

pub fn isValidSimpleName(name: []const u8) bool {
    if (name.len == 0 or name.len > MAX_NAME_BYTES) return false;
    if (std.mem.indexOfScalar(u8, name, 0) != null) return false;
    if (std.mem.indexOfAny(u8, name, ",; \t\r\n") != null) return false;
    if (std.mem.indexOf(u8, name, "::") != null) return false;
    return true;
}

fn validateQualifiedRef(diag: *Diagnostic, p: *const ParsedDoc, ref: []const u8, path: []const []const u8) ResolveError!void {
    // Reject multiple-base syntax (commas, semicolons, whitespace) explicitly (spec §4.3).
    if (std.mem.indexOfAny(u8, ref, ",; \t\r\n") != null) {
        return failDoc(diag, p, error.UnsupportedFeature, path);
    }
    const sep = std.mem.indexOf(u8, ref, "::") orelse {
        return failDoc(diag, p, error.InvalidName, path);
    };
    const lib = ref[0..sep];
    const item = ref[sep + 2 ..];
    if (!isValidSimpleName(lib) or !isValidSimpleName(item)) {
        return failDoc(diag, p, error.InvalidName, path);
    }
}

fn qualify(a: std.mem.Allocator, lib: []const u8, item: []const u8) ![]const u8 {
    return std.fmt.allocPrint(a, "{s}::{s}", .{ lib, item });
}

fn elements(seq: anytype) []const rt.SeqElem(@TypeOf(seq)) {
    return if (seq._buffer) |buf| buf[0..seq._length] else &.{};
}

fn segment(a: std.mem.Allocator, decoded: anytype, prefix: []const []const u8, name: []const u8, idx: usize) ![]const u8 {
    return if (decoded.collectionIsNamed(prefix)) try a.dupe(u8, name) else try std.fmt.allocPrint(a, "{d}", .{idx});
}

fn appendPath(a: std.mem.Allocator, base: []const []const u8, extra: []const []const u8) ![]const []const u8 {
    const out = try a.alloc([]const u8, base.len + extra.len);
    @memcpy(out[0..base.len], base);
    @memcpy(out[base.len..], extra);
    return out;
}

fn failDoc(diag: *Diagnostic, p: *const ParsedDoc, err: ResolveError, path: []const []const u8) ResolveError {
    diag.phase = .resolve;
    diag.setSourceFile(p.source_name);
    diag.detail.code = err;
    diag.detail.path_len = 0;
    diag.detail.path_truncated = false;
    diag.detail.location = .{};
    var n = path.len;
    while (true) {
        if (p.decoded.source(path[0..n])) |loc| {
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

fn findByName(comptime T: type, items: []const T, name: []const u8) ?*const T {
    for (items) |*item| {
        if (std.mem.eql(u8, item.name, name)) return item;
    }
    return null;
}

fn findDomainSlice(domains: []const Domain, qualified: []const u8) ?*const Domain {
    for (domains) |*d| {
        if (std.mem.eql(u8, d.qualified_name, qualified)) return d;
    }
    return null;
}

fn sortByName(comptime T: type, items: []T) void {
    std.mem.sort(T, items, {}, struct {
        fn lessThan(_: void, lhs: T, rhs: T) bool {
            return std.mem.order(u8, lhs.name, rhs.name) == .lt;
        }
    }.lessThan);
}

fn sortByQualifiedName(comptime T: type, items: []T) void {
    std.mem.sort(T, items, {}, struct {
        fn lessThan(_: void, lhs: T, rhs: T) bool {
            return std.mem.order(u8, lhs.qualified_name, rhs.qualified_name) == .lt;
        }
    }.lessThan);
}
