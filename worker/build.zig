const std = @import("std");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});
    const candidate_label = b.option(
        []const u8,
        "candidate-label",
        "Human-readable candidate zzdds build identifier recorded in HELLO/WorkerReport",
    ) orelse "zzdds-v0.4.3-zig.0.17.1";
    const sanitize_thread = b.option(
        bool,
        "sanitize-thread",
        "Enable ThreadSanitizer for zzest-worker and candidate zzdds",
    ) orelse false;

    // Worker obtains all DDS and zidl runtime modules strictly from its own
    // candidate zzdds dependency (spec §3).
    const zzdds_dep = b.dependency("zzdds", .{
        .target = target,
        .optimize = optimize,
        .@"sanitize-thread" = sanitize_thread,
    });
    const zzdds_mod = zzdds_dep.module("zzdds");
    const zzdds_gen = zzdds_dep.module("zzdds_generated");
    const zzdds_ext_gen = zzdds_dep.module("zzdds_ext_generated");
    const zidl_cdr_mod = zzdds_dep.module("zidl_cdr");
    const zidl_bindings_mod = zzdds_dep.module("zidl_bindings");
    const zidl_exe = zzdds_dep.artifact("zidl");
    const zidl_plugin_exe = zzdds_dep.artifact("zidl-gen-zzdds");

    const common_dep = b.dependency("zzest_common", .{
        .target = target,
        .optimize = optimize,
    });
    const common_mod = common_dep.module("zzest_common");

    const platform_dep = b.dependency("zzest_platform", .{
        .target = target,
        .optimize = optimize,
    });
    const platform_mod = platform_dep.module("zzest_platform");

    const idl_dep = b.dependency("zzest_idl", .{});

    // 1. Generate local IPC wire types independently with candidate's zidl.
    const gen_ipc = b.addRunArtifact(zidl_exe);
    gen_ipc.addArgs(&.{ "-b", "zig", "--single-file", "--no-typeobject-support", "-o" });
    const ipc_gen_dir = gen_ipc.addOutputDirectoryArg("worker-ipc-generated");
    gen_ipc.addFileArg(idl_dep.path("zzest_ipc.idl"));

    const ipc_gen_mod = b.createModule(.{
        .root_source_file = ipc_gen_dir.path(b, "zzest_ipc.zig"),
        .target = target,
        .optimize = optimize,
        .sanitize_thread = sanitize_thread,
        .imports = &.{
            .{ .name = "zidl_cdr", .module = zidl_cdr_mod },
            .{ .name = "zidl_bindings", .module = zidl_bindings_mod },
        },
    });

    // 2. Generate zzest::Probe DDS topic wrappers using the candidate's
    //    zidl + zidl-gen-zzdds subprocess plugin (zidl >= 0.6.0 / zzdds >= 0.4.0).
    const gen_probe = b.addRunArtifact(zidl_exe);
    gen_probe.addArgs(&.{ "-b", "zig", "--single-file", "--no-typeobject-support", "--plugin", "zzdds", "--plugin-path" });
    gen_probe.addPrefixedFileArg("zzdds=", zidl_plugin_exe.getEmittedBin());
    gen_probe.addArg("-o");
    const probe_gen_dir = gen_probe.addOutputDirectoryArg("worker-probe-generated");
    gen_probe.addFileArg(idl_dep.path("zzest_probe.idl"));

    const probe_gen_mod = b.createModule(.{
        .root_source_file = probe_gen_dir.path(b, "zzest_probe_zzdds.zig"),
        .target = target,
        .optimize = optimize,
        .sanitize_thread = sanitize_thread,
        .imports = &.{
            .{ .name = "zzdds", .module = zzdds_mod },
            .{ .name = "zidl_cdr", .module = zidl_cdr_mod },
            .{ .name = "zidl_bindings", .module = zidl_bindings_mod },
        },
    });

    const worker_opts = b.addOptions();
    worker_opts.addOption([]const u8, "candidate_label", candidate_label);
    const worker_opts_mod = worker_opts.createModule();

    const worker_imports = &[_]std.Build.Module.Import{
        .{ .name = "zzdds", .module = zzdds_mod },
        .{ .name = "zzdds_generated", .module = zzdds_gen },
        .{ .name = "zzdds_ext_generated", .module = zzdds_ext_gen },
        .{ .name = "zidl_cdr", .module = zidl_cdr_mod },
        .{ .name = "zzest_common", .module = common_mod },
        .{ .name = "zzest_platform", .module = platform_mod },
        .{ .name = "zzest_ipc_gen", .module = ipc_gen_mod },
        .{ .name = "zzest_probe_gen", .module = probe_gen_mod },
        .{ .name = "worker_options", .module = worker_opts_mod },
    };

    const worker_exe = b.addExecutable(.{
        .name = "zzest-worker",
        .use_llvm = if (sanitize_thread) true else null,
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/main.zig"),
            .target = target,
            .optimize = optimize,
            .sanitize_thread = sanitize_thread,
            .link_libc = true,
            .imports = worker_imports,
        }),
    });
    b.installArtifact(worker_exe);

    // Testing src/main.zig pulls in event_log.zig, ipc_codec.zig, and CLI parsing tests.
    const worker_tests = b.addTest(.{
        .use_llvm = if (sanitize_thread) true else null,
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/main.zig"),
            .target = target,
            .optimize = optimize,
            .sanitize_thread = sanitize_thread,
            .link_libc = true,
            .imports = worker_imports,
        }),
    });
    const test_step = b.step("test", "Run zzest-worker unit and golden wire tests");
    test_step.dependOn(&b.addRunArtifact(worker_tests).step);

    const worker_tests_llvm = b.addTest(.{
        .name = "zzest-worker-tests",
        .use_llvm = true,
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/main.zig"),
            .target = target,
            .optimize = optimize,
            .sanitize_thread = sanitize_thread,
            .link_libc = true,
            .imports = worker_imports,
        }),
    });
    const emit_llvm_step = b.step("emit-tests-llvm", "Install LLVM-compiled test binaries for coverage");
    emit_llvm_step.dependOn(&b.addInstallArtifact(worker_tests_llvm, .{
        .dest_dir = .{ .override = .{ .custom = "tests-llvm" } },
    }).step);
}
