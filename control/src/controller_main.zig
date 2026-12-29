//! `zzest` controller CLI (build root #1, pinned to stable zzdds v0.4.3-zig.0.17.1).

const std = @import("std");
const zzdds = @import("zzdds");
const control_options = @import("control_options");
const common = @import("zzest_common");
const node_runner = @import("node_runner.zig");
const controller_run = @import("controller_run.zig");
const mgmt_dds = @import("mgmt_dds.zig");
const report = @import("report.zig");
const run_report = @import("run_report.zig");
const compare = @import("compare.zig");
const codec = @import("ipc_codec.zig");
const planner = @import("planner.zig");
const ipc = codec.types;

pub fn main(init: std.process.Init) !u8 {
    const io = init.io;
    var gpa = std.heap.DebugAllocator(.{}){};
    defer _ = gpa.deinit();
    const alloc = gpa.allocator();

    var args = try std.process.Args.Iterator.initAllocator(init.minimal.args, init.arena.allocator());
    defer args.deinit();
    _ = args.skip();

    // Link-anchor stable zzdds across all optimization modes so A01 verifies
    // full stable-control-plane binary identity.
    const default_dw_qos = zzdds.qos_profiles.defaultDataWriterQos();
    std.mem.doNotOptimizeAway(&default_dw_qos);

    const subcmd = args.next() orelse "--version";
    if (std.mem.eql(u8, subcmd, "--version") or std.mem.eql(u8, subcmd, "version")) {
        const line = try std.fmt.allocPrint(alloc, "zzest {s} (stable zzdds={s}, zidl={s}, ipc=v{d}.{d})\n", .{
            control_options.zzest_version,
            control_options.control_zzdds_pin,
            control_options.control_zidl_pin,
            common.frame.PROTOCOL_MAJOR,
            common.frame.PROTOCOL_MINOR,
        });
        defer alloc.free(line);
        try writeStdout(io, line);
        return 0;
    }

    if (std.mem.eql(u8, subcmd, "run")) {
        var scenario_path: ?[]const u8 = null;
        var mgmt_domain: u32 = mgmt_dds.DEFAULT_MGMT_DOMAIN_ID;
        var candidate_domain: u32 = common.fixture.DEFAULT_DOMAIN_ID;
        var artifact_dir: ?[]const u8 = null;
        var dry_run = false;
        var enable_probe = false;
        var discovery_timeout_ms: u64 = 10_000;
        var command_timeout_ms: u64 = 15_000;
        var rep_override: ?u32 = null;
        var node_bindings: std.ArrayList(controller_run.NodeBinding) = .empty;
        defer node_bindings.deinit(alloc);
        var role_overrides: std.ArrayList(planner.RoleCountOverride) = .empty;
        defer role_overrides.deinit(alloc);

        while (args.next()) |arg| {
            if (std.mem.eql(u8, arg, "--mgmt-domain")) {
                const v = args.next() orelse return error.MissingArgument;
                mgmt_domain = try std.fmt.parseInt(u32, v, 10);
            } else if (std.mem.eql(u8, arg, "--domain")) {
                const v = args.next() orelse return error.MissingArgument;
                candidate_domain = try std.fmt.parseInt(u32, v, 10);
            } else if (std.mem.eql(u8, arg, "--artifact-dir")) {
                artifact_dir = args.next() orelse return error.MissingArgument;
            } else if (std.mem.eql(u8, arg, "--dry-run")) {
                dry_run = true;
            } else if (std.mem.eql(u8, arg, "--probe")) {
                enable_probe = true;
            } else if (std.mem.eql(u8, arg, "--discovery-timeout-ms")) {
                const v = args.next() orelse return error.MissingArgument;
                discovery_timeout_ms = try std.fmt.parseInt(u64, v, 10);
            } else if (std.mem.eql(u8, arg, "--command-timeout-ms")) {
                const v = args.next() orelse return error.MissingArgument;
                command_timeout_ms = try std.fmt.parseInt(u64, v, 10);
            } else if (std.mem.eql(u8, arg, "--node")) {
                const kv = args.next() orelse return error.MissingArgument;
                const eq = std.mem.indexOfScalar(u8, kv, '=') orelse {
                    std.debug.print("zzest run: invalid --node '{s}' (expected plan_label=node_label)\n", .{kv});
                    return 2;
                };
                try node_bindings.append(alloc, .{ .plan_label = kv[0..eq], .target_label = kv[eq + 1 ..] });
            } else if (std.mem.eql(u8, arg, "--set")) {
                const kv = args.next() orelse return error.MissingArgument;
                const eq = std.mem.indexOfScalar(u8, kv, '=') orelse return error.InvalidArgument;
                const key = kv[0..eq];
                const val = kv[eq + 1 ..];
                if (std.mem.eql(u8, key, "run.repetitions")) {
                    rep_override = try std.fmt.parseInt(u32, val, 10);
                } else if (std.mem.startsWith(u8, key, "role.") and std.mem.endsWith(u8, key, ".count") and key.len > "role.".len + ".count".len) {
                    const rn = key["role.".len .. key.len - ".count".len];
                    const cnt = try std.fmt.parseInt(u32, val, 10);
                    try role_overrides.append(alloc, .{ .role_name = rn, .count = cnt });
                } else {
                    std.debug.print("zzest run: unsupported --set '{s}'\n", .{key});
                    return 2;
                }
            } else if (std.mem.startsWith(u8, arg, "-")) {
                std.debug.print("zzest run: unknown flag '{s}'\n", .{arg});
                return 2;
            } else if (scenario_path == null) {
                scenario_path = arg;
            } else {
                std.debug.print("zzest run: unexpected argument '{s}'\n", .{arg});
                return 2;
            }
        }

        const path = scenario_path orelse {
            std.debug.print("usage: zzest run <scenario.toml> [--mgmt-domain <id>] [--domain <id>] [--node <plan>=<target>] [--discovery-timeout-ms <ms>] [--command-timeout-ms <ms>] [--artifact-dir <dir>]\n", .{});
            return 2;
        };

        var diag: planner.Diagnostic = .{};
        var plan = planner.planFromFile(io, alloc, path, .{
            .role_counts = role_overrides.items,
            .repetitions = rep_override,
        }, &diag) catch |err| {
            std.debug.print("zzest run: {s} at {s}:{d}:{d} ({s}): {s}\n", .{
                @tagName(diag.phase),
                diag.sourceFile(),
                diag.detail.location.line,
                diag.detail.location.column,
                diag.detail.fieldPath(),
                @errorName(err),
            });
            return 1;
        };
        defer plan.deinit();

        const res = try controller_run.executeOverDds(io, alloc, &plan, .{
            .mgmt_domain_id = mgmt_domain,
            .candidate_domain_id = candidate_domain,
            .node_bindings = node_bindings.items,
            .artifact_dir = artifact_dir,
            .dry_run = dry_run,
            .enable_probe = enable_probe,
            .discovery_timeout_ms = discovery_timeout_ms,
            .command_timeout_ms = command_timeout_ms,
        });
        const run_hex = common.guid.formatHex(res.run_id);
        const prefix = if (dry_run)
            "DRY-RUN OK (management plane only)"
        else if (res.ok)
            "RUN OK"
        else
            "RUN FAILED";
        const line = try std.fmt.allocPrint(alloc, "{s}: {s} run_id={s} reps={d} states={d} artifacts={d} exec_ok={} topo_ok={} meas_valid={} fail={s} probe={d}/{d} cmds={d} events={d} chunks={d}\n", .{
            prefix,
            plan.name,
            run_hex,
            res.repetitions_completed,
            res.states_completed,
            res.artifacts_collected,
            res.execution_ok,
            res.topology_ok,
            res.measurement_valid,
            @tagName(res.failure_class),
            res.total_probe_sent,
            res.total_probe_received,
            res.stats.commands_sent,
            res.stats.events_received,
            res.stats.chunks_received,
        });
        defer alloc.free(line);
        try writeStdout(io, line);
        return if (res.ok) 0 else 1;
    }

    if (std.mem.eql(u8, subcmd, "nodes")) {
        var mgmt_domain: u32 = mgmt_dds.DEFAULT_MGMT_DOMAIN_ID;
        var wait_ms: u64 = 2_000;

        while (args.next()) |arg| {
            if (std.mem.eql(u8, arg, "--mgmt-domain")) {
                const v = args.next() orelse return error.MissingArgument;
                mgmt_domain = try std.fmt.parseInt(u32, v, 10);
            } else if (std.mem.eql(u8, arg, "--wait-ms")) {
                const v = args.next() orelse return error.MissingArgument;
                wait_ms = try std.fmt.parseInt(u64, v, 10);
            } else {
                std.debug.print("zzest nodes: unknown flag '{s}'\n", .{arg});
                return 2;
            }
        }

        const nodes = try controller_run.discoverNodes(io, alloc, mgmt_domain, wait_ms);
        defer controller_run.freeDiscoveredNodes(alloc, nodes);

        var out: std.Io.Writer.Allocating = .init(alloc);
        defer out.deinit();
        const w = &out.writer;
        try w.print("Discovered {d} node(s) on mgmt_domain={d} (waited {d}ms):\n", .{ nodes.len, mgmt_domain, wait_ms });
        for (nodes) |n| {
            const inc_hex = common.guid.formatHex(n.node_incarnation);
            try w.print("  {s}  state={s}  arch={s}  worker={s}  caps=0x{x}  proto=v{d}.{d}  inc={s}\n", .{
                n.node_label,
                @tagName(n.availability),
                n.os_arch,
                n.worker_version,
                n.capabilities_mask,
                n.protocol_major,
                n.protocol_minor,
                inc_hex[0..12],
            });
        }
        const text = try out.toOwnedSlice();
        defer alloc.free(text);
        try writeStdout(io, text);
        return 0;
    }

    if (std.mem.eql(u8, subcmd, "validate") or std.mem.eql(u8, subcmd, "plan")) {
        const is_plan = std.mem.eql(u8, subcmd, "plan");
        var scenario_path: ?[]const u8 = null;
        var role_overrides: std.ArrayList(planner.RoleCountOverride) = .empty;
        defer role_overrides.deinit(alloc);
        var rep_override: ?u32 = null;
        var seed_override: ?u64 = null;

        while (args.next()) |arg| {
            if (std.mem.eql(u8, arg, "--set")) {
                const kv = args.next() orelse {
                    std.debug.print("zzest {s}: --set requires key=value\n", .{subcmd});
                    return 2;
                };
                const eq = std.mem.indexOfScalar(u8, kv, '=') orelse {
                    std.debug.print("zzest {s}: invalid --set '{s}' (expected key=value)\n", .{ subcmd, kv });
                    return 2;
                };
                const key = kv[0..eq];
                const val = kv[eq + 1 ..];
                if (std.mem.eql(u8, key, "run.repetitions")) {
                    rep_override = std.fmt.parseInt(u32, val, 10) catch {
                        std.debug.print("zzest {s}: invalid integer for '{s}'\n", .{ subcmd, key });
                        return 2;
                    };
                } else if (std.mem.eql(u8, key, "run.seed")) {
                    seed_override = std.fmt.parseInt(u64, val, 10) catch {
                        std.debug.print("zzest {s}: invalid integer for '{s}'\n", .{ subcmd, key });
                        return 2;
                    };
                } else if (std.mem.startsWith(u8, key, "role.") and std.mem.endsWith(u8, key, ".count") and key.len > "role.".len + ".count".len) {
                    const role_name = key["role.".len .. key.len - ".count".len];
                    const cnt = std.fmt.parseInt(u32, val, 10) catch {
                        std.debug.print("zzest {s}: invalid integer for '{s}'\n", .{ subcmd, key });
                        return 2;
                    };
                    try role_overrides.append(alloc, .{ .role_name = role_name, .count = cnt });
                } else {
                    std.debug.print("zzest {s}: unsupported override key '{s}'\n", .{ subcmd, key });
                    return 2;
                }
            } else if (std.mem.startsWith(u8, arg, "-")) {
                std.debug.print("zzest {s}: unknown flag '{s}'\n", .{ subcmd, arg });
                return 2;
            } else if (scenario_path == null) {
                scenario_path = arg;
            } else {
                std.debug.print("zzest {s}: unexpected positional argument '{s}'\n", .{ subcmd, arg });
                return 2;
            }
        }

        const path = scenario_path orelse {
            std.debug.print("usage: zzest {s} <scenario.toml> [--set role.<name>.count=<N>] [--set run.repetitions=<R>] [--set run.seed=<S>]\n", .{subcmd});
            return 2;
        };

        var diag: planner.Diagnostic = .{};
        var plan = planner.planFromFile(io, alloc, path, .{
            .role_counts = role_overrides.items,
            .repetitions = rep_override,
            .seed = seed_override,
        }, &diag) catch |err| {
            const loc = diag.detail.location;
            std.debug.print("zzest {s}: {s} at {s}:{d}:{d} ({s}): {s}\n", .{
                subcmd,
                @tagName(diag.phase),
                diag.sourceFile(),
                loc.line,
                loc.column,
                diag.detail.fieldPath(),
                @errorName(err),
            });
            return 1;
        };
        defer plan.deinit();

        if (is_plan) {
            const summary = try plan.formatSummary(alloc);
            defer alloc.free(summary);
            try writeStdout(io, summary);
        } else {
            const ok = try std.fmt.allocPrint(alloc, "OK: {s} ({d} roles, {d} processes, {d} states, peak_pairs={d})\n", .{
                plan.name,
                plan.roles.len,
                plan.budgets.total_processes,
                plan.states.len,
                plan.budgets.peak_expected_pairs,
            });
            defer alloc.free(ok);
            try writeStdout(io, ok);
        }
        return 0;
    }

    if (std.mem.eql(u8, subcmd, "report")) {
        var bundle_dir: ?[]const u8 = null;
        var json_mode = false;
        var out_path: ?[]const u8 = null;

        while (args.next()) |arg| {
            if (std.mem.eql(u8, arg, "--json")) {
                json_mode = true;
            } else if (std.mem.eql(u8, arg, "--text")) {
                json_mode = false;
            } else if (std.mem.eql(u8, arg, "--out")) {
                out_path = args.next() orelse return error.MissingArgument;
            } else if (std.mem.startsWith(u8, arg, "-")) {
                std.debug.print("zzest report: unknown flag '{s}'\n", .{arg});
                return 2;
            } else if (bundle_dir == null) {
                bundle_dir = arg;
            } else {
                std.debug.print("zzest report: unexpected argument '{s}'\n", .{arg});
                return 2;
            }
        }

        const dir = bundle_dir orelse {
            std.debug.print("usage: zzest report <bundle-dir> [--text | --json] [--out <path>]\n", .{});
            return 2;
        };

        var loaded = run_report.loadBundleReport(io, alloc, dir) catch |err| {
            std.debug.print("zzest report: failed to load '{s}/report.cdr1': {s}\n", .{ dir, @errorName(err) });
            return 1;
        };
        defer loaded.deinit();

        const rendered = if (json_mode)
            try run_report.formatJson(alloc, loaded.report, loaded.is_complete)
        else
            try run_report.formatText(alloc, loaded.report, loaded.is_complete);
        defer alloc.free(rendered);

        if (out_path) |p| {
            try writeFileBytes(io, p, rendered);
        } else {
            try writeStdout(io, rendered);
        }
        return if (loaded.is_complete and loaded.report.overall_pass) 0 else 1;
    }

    if (std.mem.eql(u8, subcmd, "compare")) {
        var base_dir: ?[]const u8 = null;
        var cand_dir: ?[]const u8 = null;
        var json_mode = false;
        var strict_compat = false;
        var out_path: ?[]const u8 = null;

        while (args.next()) |arg| {
            if (std.mem.eql(u8, arg, "--json")) {
                json_mode = true;
            } else if (std.mem.eql(u8, arg, "--text")) {
                json_mode = false;
            } else if (std.mem.eql(u8, arg, "--strict-compat")) {
                strict_compat = true;
            } else if (std.mem.eql(u8, arg, "--out")) {
                out_path = args.next() orelse return error.MissingArgument;
            } else if (std.mem.startsWith(u8, arg, "-")) {
                std.debug.print("zzest compare: unknown flag '{s}'\n", .{arg});
                return 2;
            } else if (base_dir == null) {
                base_dir = arg;
            } else if (cand_dir == null) {
                cand_dir = arg;
            } else {
                std.debug.print("zzest compare: unexpected argument '{s}'\n", .{arg});
                return 2;
            }
        }

        const bdir = base_dir orelse {
            std.debug.print("usage: zzest compare <baseline-bundle> <candidate-bundle> [--text | --json] [--strict-compat] [--out <path>]\n", .{});
            return 2;
        };
        const cdir = cand_dir orelse {
            std.debug.print("usage: zzest compare <baseline-bundle> <candidate-bundle> [--text | --json] [--strict-compat] [--out <path>]\n", .{});
            return 2;
        };

        var base_loaded = run_report.loadBundleReport(io, alloc, bdir) catch |err| {
            std.debug.print("zzest compare: failed to load baseline '{s}/report.cdr1': {s}\n", .{ bdir, @errorName(err) });
            return 1;
        };
        defer base_loaded.deinit();

        var cand_loaded = run_report.loadBundleReport(io, alloc, cdir) catch |err| {
            std.debug.print("zzest compare: failed to load candidate '{s}/report.cdr1': {s}\n", .{ cdir, @errorName(err) });
            return 1;
        };
        defer cand_loaded.deinit();

        var cmp = try compare.compareReports(
            alloc,
            base_loaded.report,
            base_loaded.is_complete,
            cand_loaded.report,
            cand_loaded.is_complete,
        );
        defer cmp.deinit();

        const rendered = if (json_mode)
            try cmp.formatJson(alloc)
        else
            try cmp.formatText(alloc);
        defer alloc.free(rendered);

        if (out_path) |p| {
            try writeFileBytes(io, p, rendered);
        } else {
            try writeStdout(io, rendered);
        }
        if (strict_compat and !cmp.compatible) return 1;
        return 0;
    }

    if (std.mem.eql(u8, subcmd, "m0-run")) {
        var worker_bin: ?[]const u8 = null;
        var domain_id: u32 = common.fixture.DEFAULT_DOMAIN_ID;
        var report_path: ?[]const u8 = null;
        var artifact_dir: ?[]const u8 = null;

        while (args.next()) |arg| {
            if (std.mem.eql(u8, arg, "--worker")) {
                worker_bin = args.next() orelse return error.MissingArgument;
            } else if (std.mem.eql(u8, arg, "--domain")) {
                const v = args.next() orelse return error.MissingArgument;
                domain_id = try std.fmt.parseInt(u32, v, 10);
            } else if (std.mem.eql(u8, arg, "--report")) {
                report_path = args.next() orelse return error.MissingArgument;
            } else if (std.mem.eql(u8, arg, "--artifact-dir")) {
                artifact_dir = args.next() orelse return error.MissingArgument;
            } else {
                std.debug.print("zzest: unknown flag '{s}'\n", .{arg});
                return 2;
            }
        }

        const bin = worker_bin orelse {
            std.debug.print("usage: zzest m0-run --worker <path> [--domain <id>] [--report <path>] [--artifact-dir <dir>]\n", .{});
            return 2;
        };

        // Clear any stale COMPLETE marker before starting execution (spec §10).
        if (artifact_dir) |dir_path| {
            try std.Io.Dir.cwd().createDirPath(io, dir_path);
            const p_done = try std.fs.path.join(alloc, &.{ dir_path, "COMPLETE" });
            defer alloc.free(p_done);
            std.Io.Dir.cwd().deleteFile(io, p_done) catch {};
        }

        var outcome = try node_runner.executeM0(io, alloc, .{
            .worker_bin = bin,
            .domain_id = domain_id,
        });
        defer outcome.deinit(alloc);

        var audit = try report.auditM0(alloc, outcome.writer_report, outcome.reader_report);
        defer audit.deinit(alloc);

        const text = try report.formatTextReport(alloc, .{
            .run_id = outcome.run_id,
            .plan_hash = outcome.plan_hash,
            .domain_id = outcome.domain_id,
            .control_zzdds_pin = control_options.control_zzdds_pin,
            .writer_candidate_version = codec.boundedStrSlice(&outcome.writer_report.candidate_version),
            .reader_candidate_version = codec.boundedStrSlice(&outcome.reader_report.candidate_version),
            .writer_clock_source = codec.boundedStrSlice(&outcome.writer_report.clock_source),
            .reader_clock_source = codec.boundedStrSlice(&outcome.reader_report.clock_source),
        }, &audit);
        defer alloc.free(text);

        try writeStdout(io, text);

        if (report_path) |p| {
            try writeFileBytes(io, p, text);
        }

        if (artifact_dir) |dir_path| {
            const p_done = try std.fs.path.join(alloc, &.{ dir_path, "COMPLETE" });
            defer alloc.free(p_done);

            const cdr_buf = try alloc.alloc(u8, common.frame.MAX_PAYLOAD_LEN);
            defer alloc.free(cdr_buf);

            const p_rep = try std.fs.path.join(alloc, &.{ dir_path, "report.txt" });
            defer alloc.free(p_rep);
            const p_w = try std.fs.path.join(alloc, &.{ dir_path, "writer_report.cdr1" });
            defer alloc.free(p_w);
            const p_r = try std.fs.path.join(alloc, &.{ dir_path, "reader_report.cdr1" });
            defer alloc.free(p_r);

            try writeFileBytes(io, p_rep, text);
            const w_cdr = try codec.encode(ipc.WorkerReport, outcome.writer_report, cdr_buf);
            try writeFileBytes(io, p_w, w_cdr);
            const r_cdr = try codec.encode(ipc.WorkerReport, outcome.reader_report, cdr_buf);
            try writeFileBytes(io, p_r, r_cdr);
            // Marker denotes artifact-bundle completeness (spec §10), independent of pass/fail outcome.
            try writeFileBytes(io, p_done, "complete\n");
        }

        return if (audit.overallPass()) 0 else 1;
    }

    std.debug.print("zzest: unknown command '{s}' (try --version, nodes, validate, plan, run, report, compare, or m0-run)\n", .{subcmd});
    return 2;
}

fn writeStdout(io: std.Io, bytes: []const u8) !void {
    try std.Io.File.stdout().writeStreamingAll(io, bytes);
}

fn writeFileBytes(io: std.Io, path: []const u8, bytes: []const u8) !void {
    const file = try std.Io.Dir.cwd().createFile(io, path, .{ .truncate = true });
    defer file.close(io);
    try file.writeStreamingAll(io, bytes);
}
