//! `zzest-node` binary (build root #1, pinned to stable zzdds v0.4.3-zig.0.17.1).
//!
//! In M0, exposes node identity/version and local M0 execution; M2 adds the
//! stable DDS management transport (`zzest.control.v1` topics).

const std = @import("std");
const zzdds = @import("zzdds");
const control_options = @import("control_options");
const common = @import("zzest_common");
const node_runner = @import("node_runner.zig");
const node_daemon = @import("node_daemon.zig");
const mgmt_dds = @import("mgmt_dds.zig");
const report = @import("report.zig");
const codec = @import("ipc_codec.zig");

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
    if (std.mem.eql(u8, subcmd, "--version") or std.mem.eql(u8, subcmd, "info")) {
        const line = try std.fmt.allocPrint(alloc, "zzest-node {s} (stable zzdds={s}, zidl={s}, ipc=v{d}.{d})\n", .{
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

    if (std.mem.eql(u8, subcmd, "serve")) {
        var label: ?[]const u8 = null;
        var worker_bin: ?[]const u8 = null;
        var broker_bin: ?[]const u8 = null;
        var worker_version: []const u8 = "zzdds-candidate";
        var mgmt_domain: u32 = mgmt_dds.DEFAULT_MGMT_DOMAIN_ID;
        var dry_run = false;
        var once = false;
        var max_lifetime_ms: u64 = 0;
        var capture_logs = false;
        var exit_grace_ms: ?u64 = null;
        var broker_ready_timeout_ms: u64 = 5_000;

        while (args.next()) |arg| {
            if (std.mem.eql(u8, arg, "--label")) {
                label = args.next() orelse return error.MissingArgument;
            } else if (std.mem.eql(u8, arg, "--worker")) {
                worker_bin = args.next() orelse return error.MissingArgument;
            } else if (std.mem.eql(u8, arg, "--broker")) {
                broker_bin = args.next() orelse return error.MissingArgument;
            } else if (std.mem.eql(u8, arg, "--worker-version")) {
                worker_version = args.next() orelse return error.MissingArgument;
            } else if (std.mem.eql(u8, arg, "--mgmt-domain")) {
                const v = args.next() orelse return error.MissingArgument;
                mgmt_domain = try std.fmt.parseInt(u32, v, 10);
            } else if (std.mem.eql(u8, arg, "--dry-run")) {
                dry_run = true;
            } else if (std.mem.eql(u8, arg, "--once")) {
                once = true;
            } else if (std.mem.eql(u8, arg, "--max-lifetime-ms")) {
                const v = args.next() orelse return error.MissingArgument;
                max_lifetime_ms = try std.fmt.parseInt(u64, v, 10);
            } else if (std.mem.eql(u8, arg, "--capture-logs")) {
                capture_logs = true;
            } else if (std.mem.eql(u8, arg, "--exit-grace-ms")) {
                const v = args.next() orelse return error.MissingArgument;
                exit_grace_ms = try std.fmt.parseInt(u64, v, 10);
            } else if (std.mem.eql(u8, arg, "--broker-ready-timeout-ms")) {
                const v = args.next() orelse return error.MissingArgument;
                broker_ready_timeout_ms = try std.fmt.parseInt(u64, v, 10);
            } else {
                std.debug.print("zzest-node serve: unknown flag '{s}'\n", .{arg});
                return 2;
            }
        }

        const lbl = label orelse {
            std.debug.print("usage: zzest-node serve --label <name> --worker <path> [--broker <path>] [--mgmt-domain <id>] [--capture-logs] [--exit-grace-ms <ms>] [--broker-ready-timeout-ms <ms>] [--once]\n", .{});
            return 2;
        };
        const bin = worker_bin orelse {
            std.debug.print("usage: zzest-node serve --label <name> --worker <path> [--broker <path>] [--mgmt-domain <id>] [--capture-logs] [--exit-grace-ms <ms>] [--broker-ready-timeout-ms <ms>] [--once]\n", .{});
            return 2;
        };

        try node_daemon.serve(io, alloc, .{
            .node_label = lbl,
            .worker_bin = bin,
            .broker_bin = broker_bin,
            .worker_version = worker_version,
            .mgmt_domain_id = mgmt_domain,
            .dry_run = dry_run,
            .once = once,
            .max_lifetime_ms = max_lifetime_ms,
            .capture_logs = capture_logs,
            .exit_grace_ms = exit_grace_ms,
            .broker_ready_timeout_ms = broker_ready_timeout_ms,
        });
        return 0;
    }

    if (std.mem.eql(u8, subcmd, "m0-run")) {
        var worker_bin: ?[]const u8 = null;
        var domain_id: u32 = common.fixture.DEFAULT_DOMAIN_ID;
        while (args.next()) |arg| {
            if (std.mem.eql(u8, arg, "--worker")) {
                worker_bin = args.next() orelse return error.MissingArgument;
            } else if (std.mem.eql(u8, arg, "--domain")) {
                const v = args.next() orelse return error.MissingArgument;
                domain_id = try std.fmt.parseInt(u32, v, 10);
            } else {
                std.debug.print("zzest-node: unknown flag: {s}\n", .{arg});
                return 2;
            }
        }
        const bin = worker_bin orelse {
            std.debug.print("usage: zzest-node m0-run --worker <path> [--domain <id>]\n", .{});
            return 2;
        };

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
        return if (audit.overallPass()) 0 else 1;
    }

    std.debug.print("zzest-node: unknown command '{s}' (try --version, serve, or m0-run)\n", .{subcmd});
    return 2;
}

fn writeStdout(io: std.Io, bytes: []const u8) !void {
    try std.Io.File.stdout().writeStreamingAll(io, bytes);
}
