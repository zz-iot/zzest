//! `zzest` controller CLI (build root #1, pinned to stable zzdds v0.4.1-zig.0.17.1).

const std = @import("std");
const zzdds = @import("zzdds");
const control_options = @import("control_options");
const common = @import("zzest_common");
const node_runner = @import("node_runner.zig");
const report = @import("report.zig");
const codec = @import("ipc_codec.zig");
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
        const line = try std.fmt.allocPrint(alloc, "zzest 0.1.0-m0 (stable zzdds={s}, ipc=v{d}.{d})\n", .{
            control_options.control_zzdds_pin,
            common.frame.PROTOCOL_MAJOR,
            common.frame.PROTOCOL_MINOR,
        });
        defer alloc.free(line);
        try writeStdout(io, line);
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

    std.debug.print("zzest: unknown command '{s}' (try --version or m0-run)\n", .{subcmd});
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
