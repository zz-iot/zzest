const std = @import("std");
const common = @import("zzest_common");
const ctrl_lib = @import("zzest_control_lib");
const node_plan = ctrl_lib.node_plan;
const node_daemon = ctrl_lib.node_daemon;
const bundle = ctrl_lib.bundle;
const controller_run = ctrl_lib.controller_run;

test "M7: LogBuffer tail-preserving truncation and bounds" {
    const alloc = std.testing.allocator;
    var lb = node_daemon.LogBuffer{ .max_bytes = 10 };
    defer lb.deinit(alloc);

    // Empty append is a no-op.
    lb.append(alloc, "");
    try std.testing.expectEqualStrings("", lb.slice());
    try std.testing.expect(!lb.truncated);

    // Fits within cap.
    lb.append(alloc, "hello");
    lb.append(alloc, "world");
    try std.testing.expectEqualStrings("helloworld", lb.slice());
    try std.testing.expect(!lb.truncated);

    // Incremental overflow keeps the tail and marks truncated.
    lb.append(alloc, "123");
    try std.testing.expectEqualStrings("loworld123", lb.slice());
    try std.testing.expect(lb.truncated);

    // Single chunk >= max_bytes replaces buffer with last max_bytes.
    lb.append(alloc, "abcdefghijklmnop");
    try std.testing.expectEqualStrings("ghijklmnop", lb.slice());
    try std.testing.expect(lb.truncated);
}

test "M7: NodeArtifact v5 ProcessLog roundtrip and v4 backward compatibility" {
    const alloc = std.testing.allocator;

    const logs = [_]node_plan.ProcessLog{
        .{ .name = "worker_1_stderr", .truncated = false, .data = "tsan ok\n" },
        .{ .name = "svc_broker_stderr", .truncated = true, .data = "tail-summary\n" },
    };

    const na = node_plan.NodeArtifact{
        .arena = std.heap.ArenaAllocator.init(alloc),
        .node_label = "node_a",
        .node_incarnation = @splat(0x11),
        .os_arch = "linux-x86_64",
        .worker_version = "zzdds-tsan",
        .worker_binary_sha256 = @splat(0x22),
        .run_id = @splat(0x33),
        .plan_hash = @splat(0x44),
        .candidate_domain_id = 42,
        .states_executed = 1,
        .workers = &.{},
        .logs = &logs,
    };

    const encoded = try na.encode(alloc);
    defer alloc.free(encoded);

    var decoded = try node_plan.NodeArtifact.decode(alloc, encoded);
    defer decoded.deinit();
    try std.testing.expectEqual(@as(usize, 2), decoded.logs.len);
    try std.testing.expectEqualStrings("worker_1_stderr", decoded.logs[0].name);
    try std.testing.expect(!decoded.logs[0].truncated);
    try std.testing.expectEqualStrings("tsan ok\n", decoded.logs[0].data);
    try std.testing.expectEqualStrings("svc_broker_stderr", decoded.logs[1].name);
    try std.testing.expect(decoded.logs[1].truncated);
    try std.testing.expectEqualStrings("tail-summary\n", decoded.logs[1].data);

    // Verify v4 backward compatibility: encode with empty logs, strip trailing u32 log count
    // and set format version header (bytes 4..6) to 4.
    const na_empty = node_plan.NodeArtifact{
        .arena = std.heap.ArenaAllocator.init(alloc),
        .node_label = "node_a",
        .node_incarnation = @splat(0x11),
        .os_arch = "linux-x86_64",
        .worker_version = "zzdds-v0.4.3",
        .worker_binary_sha256 = @splat(0x22),
        .run_id = @splat(0x33),
        .plan_hash = @splat(0x44),
        .candidate_domain_id = 42,
        .states_executed = 1,
        .workers = &.{},
    };
    const v6_empty = try na_empty.encode(alloc);
    defer alloc.free(v6_empty);
    // Strip trailing v6 net_* null tags (5 bytes) and v5 logs.len (4 bytes) to construct a v4 artifact.
    const v4_bytes = try alloc.dupe(u8, v6_empty[0 .. v6_empty.len - 9]);
    defer alloc.free(v4_bytes);
    std.mem.writeInt(u16, v4_bytes[4..6], 4, .little);

    var dec_v4 = try node_plan.NodeArtifact.decode(alloc, v4_bytes);
    defer dec_v4.deinit();
    try std.testing.expectEqual(@as(usize, 0), dec_v4.logs.len);
    try std.testing.expectEqualStrings("node_a", dec_v4.node_label);

    // More than 256 log streams (e.g. 260 streams for 130 workers) roundtrip cleanly.
    const many_logs = try alloc.alloc(node_plan.ProcessLog, 260);
    defer alloc.free(many_logs);
    for (many_logs, 0..) |*lg, i| {
        lg.* = .{
            .name = if (i % 2 == 0) "w_out" else "w_err",
            .truncated = false,
            .data = "x",
        };
    }
    const na_many = node_plan.NodeArtifact{
        .arena = std.heap.ArenaAllocator.init(alloc),
        .node_label = "node_many",
        .node_incarnation = @splat(0x11),
        .os_arch = "linux-x86_64",
        .worker_version = "zzdds-v0.4.3",
        .worker_binary_sha256 = @splat(0x22),
        .run_id = @splat(0x33),
        .plan_hash = @splat(0x44),
        .candidate_domain_id = 42,
        .states_executed = 1,
        .workers = &.{},
        .logs = many_logs,
    };
    const enc_many = try na_many.encode(alloc);
    defer alloc.free(enc_many);
    var dec_many = try node_plan.NodeArtifact.decode(alloc, enc_many);
    defer dec_many.deinit();
    try std.testing.expectEqual(@as(usize, 260), dec_many.logs.len);
}

test "M7: writeCapturedLogsToBundle writes flat manifest-hashed log files" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const out_dir = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/bundle_m7", .{tmp.sub_path});
    defer alloc.free(out_dir);

    var bw = try bundle.BundleWriter.init(io, alloc, out_dir, 4 * 1024 * 1024);
    defer bw.deinit();

    const node_inc: [16]u8 = .{ 0xde, 0xad, 0xbe, 0xef, 0x01, 0x02, 0x03, 0x04, 0, 0, 0, 0, 0, 0, 0, 0 };
    const logs = [_]node_plan.ProcessLog{
        .{ .name = "worker_1_stderr", .truncated = false, .data = "memcheck clean\n" },
        .{ .name = "svc/bad:name", .truncated = true, .data = "final summary\n" },
        .{ .name = "", .truncated = false, .data = "unnamed\n" },
    };

    try controller_run.writeCapturedLogsToBundle(io, alloc, &bw, node_inc, &logs);
    try bw.publishComplete(io);

    const f1_path = try std.fmt.allocPrint(alloc, "{s}/log_deadbeef_worker_1_stderr.log", .{out_dir});
    defer alloc.free(f1_path);
    const f1 = try std.Io.Dir.cwd().readFileAlloc(io, f1_path, alloc, .limited(64 * 1024));
    defer alloc.free(f1);
    try std.testing.expectEqualStrings("memcheck clean\n", f1);

    const f2_path = try std.fmt.allocPrint(alloc, "{s}/log_deadbeef_svc_bad_name.log", .{out_dir});
    defer alloc.free(f2_path);
    const f2 = try std.Io.Dir.cwd().readFileAlloc(io, f2_path, alloc, .limited(64 * 1024));
    defer alloc.free(f2);
    try std.testing.expect(std.mem.startsWith(u8, f2, "[zzest: log truncated to last 262144 bytes]\n"));
    try std.testing.expect(std.mem.endsWith(u8, f2, "final summary\n"));

    const f3_path = try std.fmt.allocPrint(alloc, "{s}/log_deadbeef_proc_2.log", .{out_dir});
    defer alloc.free(f3_path);
    const f3 = try std.Io.Dir.cwd().readFileAlloc(io, f3_path, alloc, .limited(64 * 1024));
    defer alloc.free(f3);
    try std.testing.expectEqualStrings("unnamed\n", f3);

    const status = try bundle.inspectStatus(io, alloc, out_dir);
    try std.testing.expectEqual(bundle.BundleStatus.complete, status);
}
