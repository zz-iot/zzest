const std = @import("std");
const manifest = @import("build.zig.zon");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});
    const strip = b.option(bool, "strip", "Strip debug symbols from control binaries");

    // Control plane builds strictly against the pinned stable zzdds release
    // declared in control/build.zig.zon (spec §3, A01).
    const zzdds_dep = b.dependency("zzdds", .{
        .target = target,
        .optimize = optimize,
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

    // Generate local IPC wire types from idl/zzest_ipc.idl using the stable
    // control plane's own zidl generator (no DDS topic wrappers needed for IPC).
    const gen_ipc = b.addRunArtifact(zidl_exe);
    gen_ipc.addArgs(&.{ "-b", "zig", "--single-file", "--no-typeobject-support", "-o" });
    const ipc_gen_dir = gen_ipc.addOutputDirectoryArg("zzest-ipc-generated");
    gen_ipc.addFileArg(idl_dep.path("zzest_ipc.idl"));

    const ipc_gen_mod = b.createModule(.{
        .root_source_file = ipc_gen_dir.path(b, "zzest_ipc.zig"),
        .target = target,
        .optimize = optimize,
        .imports = &.{
            .{ .name = "zidl_cdr", .module = zidl_cdr_mod },
            .{ .name = "zidl_bindings", .module = zidl_bindings_mod },
        },
    });

    // Generate DDS management plane topic wrappers from idl/zzest_control.idl
    // using the stable control plane's own zidl + zidl-gen-zzdds plugin (spec §7.2).
    const gen_ctrl = b.addRunArtifact(zidl_exe);
    gen_ctrl.addArgs(&.{ "-b", "zig", "--single-file", "--no-typeobject-support", "--plugin", "zzdds", "--plugin-path" });
    gen_ctrl.addPrefixedFileArg("zzdds=", zidl_plugin_exe.getEmittedBin());
    gen_ctrl.addArg("-o");
    const ctrl_gen_dir = gen_ctrl.addOutputDirectoryArg("zzest-control-generated");
    gen_ctrl.addFileArg(idl_dep.path("zzest_control.idl"));

    const ctrl_gen_mod = b.createModule(.{
        .root_source_file = ctrl_gen_dir.path(b, "zzest_control_zzdds.zig"),
        .target = target,
        .optimize = optimize,
        .imports = &.{
            .{ .name = "zzdds", .module = zzdds_mod },
            .{ .name = "zidl_cdr", .module = zidl_cdr_mod },
            .{ .name = "zidl_bindings", .module = zidl_bindings_mod },
        },
    });

    // Generate typed TOML authoring decoders from idl/zzest_resources.idl and
    // idl/zzest_scenario.idl using zidl --zig-generate-authoring (spec §4.1).
    const gen_resources = b.addRunArtifact(zidl_exe);
    gen_resources.addArgs(&.{ "-b", "zig", "--single-file", "--zig-generate-authoring", "--no-typesupport", "--no-typeobject-support", "-o" });
    const resources_gen_dir = gen_resources.addOutputDirectoryArg("zzest-resources-generated");
    gen_resources.addFileArg(idl_dep.path("zzest_resources.idl"));

    const resources_gen_mod = b.createModule(.{
        .root_source_file = resources_gen_dir.path(b, "zzest_resources.zig"),
        .target = target,
        .optimize = optimize,
        .imports = &.{
            .{ .name = "zidl_cdr", .module = zidl_cdr_mod },
            .{ .name = "zidl_bindings", .module = zidl_bindings_mod },
        },
    });

    const gen_scenario = b.addRunArtifact(zidl_exe);
    gen_scenario.addArgs(&.{ "-b", "zig", "--single-file", "--zig-generate-authoring", "--no-typesupport", "--no-typeobject-support", "-o" });
    const scenario_gen_dir = gen_scenario.addOutputDirectoryArg("zzest-scenario-generated");
    gen_scenario.addFileArg(idl_dep.path("zzest_scenario.idl"));

    const scenario_gen_mod = b.createModule(.{
        .root_source_file = scenario_gen_dir.path(b, "zzest_scenario.zig"),
        .target = target,
        .optimize = optimize,
        .imports = &.{
            .{ .name = "zidl_cdr", .module = zidl_cdr_mod },
            .{ .name = "zidl_bindings", .module = zidl_bindings_mod },
        },
    });

    // Generate canonical run report CDR1 record from idl/zzest_report.idl (spec §10).
    const gen_report = b.addRunArtifact(zidl_exe);
    gen_report.addArgs(&.{ "-b", "zig", "--single-file", "--no-typeobject-support", "-o" });
    const report_gen_dir = gen_report.addOutputDirectoryArg("zzest-report-generated");
    gen_report.addFileArg(idl_dep.path("zzest_report.idl"));

    const report_gen_mod = b.createModule(.{
        .root_source_file = report_gen_dir.path(b, "zzest_report.zig"),
        .target = target,
        .optimize = optimize,
        .imports = &.{
            .{ .name = "zidl_cdr", .module = zidl_cdr_mod },
            .{ .name = "zidl_bindings", .module = zidl_bindings_mod },
        },
    });

    const build_opts = b.addOptions();
    build_opts.addOption([]const u8, "zzest_version", manifest.version);
    build_opts.addOption([]const u8, "control_zzdds_pin", "v0.4.3-zig.0.17.1");
    build_opts.addOption([]const u8, "control_zidl_pin", "v0.6.4-zig.0.17.1");
    const build_opts_mod = build_opts.createModule();

    const shared_imports = &[_]std.Build.Module.Import{
        .{ .name = "zzdds", .module = zzdds_mod },
        .{ .name = "zzdds_generated", .module = zzdds_gen },
        .{ .name = "zzdds_ext_generated", .module = zzdds_ext_gen },
        .{ .name = "zidl_cdr", .module = zidl_cdr_mod },
        .{ .name = "zidl_bindings", .module = zidl_bindings_mod },
        .{ .name = "zzest_common", .module = common_mod },
        .{ .name = "zzest_platform", .module = platform_mod },
        .{ .name = "zzest_ipc_gen", .module = ipc_gen_mod },
        .{ .name = "zzest_control_gen", .module = ctrl_gen_mod },
        .{ .name = "zzest_resources_gen", .module = resources_gen_mod },
        .{ .name = "zzest_scenario_gen", .module = scenario_gen_mod },
        .{ .name = "zzest_report_gen", .module = report_gen_mod },
        .{ .name = "control_options", .module = build_opts_mod },
    };

    const node_exe = b.addExecutable(.{
        .name = "zzest-node",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/node_main.zig"),
            .target = target,
            .optimize = optimize,
            .strip = strip,
            .link_libc = true,
            .imports = shared_imports,
        }),
    });
    b.installArtifact(node_exe);

    const controller_exe = b.addExecutable(.{
        .name = "zzest",
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/controller_main.zig"),
            .target = target,
            .optimize = optimize,
            .strip = strip,
            .link_libc = true,
            .imports = shared_imports,
        }),
    });
    b.installArtifact(controller_exe);

    const control_lib_mod = b.createModule(.{
        .root_source_file = b.path("src/lib.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
        .imports = shared_imports,
    });

    const m0_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("test/m0_test.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
            .imports = &.{
                .{ .name = "zzest_common", .module = common_mod },
                .{ .name = "zzest_control_lib", .module = control_lib_mod },
            },
        }),
    });
    const m1_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("test/m1_test.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
            .imports = &.{
                .{ .name = "zzdds", .module = zzdds_mod },
                .{ .name = "zzest_control_lib", .module = control_lib_mod },
            },
        }),
    });
    const m2_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("test/m2_protocol_test.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
            .imports = &.{
                .{ .name = "zzest_common", .module = common_mod },
                .{ .name = "zzest_control_lib", .module = control_lib_mod },
            },
        }),
    });
    const m2_mgmt_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("test/m2_mgmt_test.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
            .imports = &.{
                .{ .name = "zzest_common", .module = common_mod },
                .{ .name = "zzest_control_lib", .module = control_lib_mod },
            },
        }),
    });
    const m3_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("test/m3_discovery_test.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
            .imports = &.{
                .{ .name = "zzest_common", .module = common_mod },
                .{ .name = "zzest_control_lib", .module = control_lib_mod },
            },
        }),
    });
    const m4_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("test/m4_report_test.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
            .imports = &.{
                .{ .name = "zzest_common", .module = common_mod },
                .{ .name = "zzest_control_lib", .module = control_lib_mod },
            },
        }),
    });
    const m5_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("test/m5_broker_test.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
            .imports = &.{
                .{ .name = "zzest_common", .module = common_mod },
                .{ .name = "zzest_control_lib", .module = control_lib_mod },
            },
        }),
    });
    const m6_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("test/m6_workload_test.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
            .imports = &.{
                .{ .name = "zzest_common", .module = common_mod },
                .{ .name = "zzest_control_lib", .module = control_lib_mod },
            },
        }),
    });
    const m7_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("test/m7_logs_test.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
            .imports = &.{
                .{ .name = "zzest_common", .module = common_mod },
                .{ .name = "zzest_control_lib", .module = control_lib_mod },
            },
        }),
    });
    const m8_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("test/m8_fault_test.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
            .imports = &.{
                .{ .name = "zzest_common", .module = common_mod },
                .{ .name = "zzest_control_lib", .module = control_lib_mod },
            },
        }),
    });
    const m9_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("test/m9_features_test.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
            .imports = &.{
                .{ .name = "zzest_common", .module = common_mod },
                .{ .name = "zzest_control_lib", .module = control_lib_mod },
            },
        }),
    });
    const m10_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("test/m10_gates_transport_test.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
            .imports = &.{
                .{ .name = "zzest_common", .module = common_mod },
                .{ .name = "zzest_control_lib", .module = control_lib_mod },
            },
        }),
    });
    const m11_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("test/m11_dynamic_mutations_test.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
            .imports = &.{
                .{ .name = "zzest_common", .module = common_mod },
                .{ .name = "zzest_control_lib", .module = control_lib_mod },
            },
        }),
    });
    const m12_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("test/m12_net_stats_test.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
            .imports = &.{
                .{ .name = "zzest_common", .module = common_mod },
                .{ .name = "zzest_control_lib", .module = control_lib_mod },
            },
        }),
    });
    const node_daemon_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/node_daemon.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
            .imports = shared_imports,
        }),
    });
    const test_step = b.step("test", "Run zzest control plane unit, golden wire, M1-M12 tests");
    test_step.dependOn(&b.addRunArtifact(m0_tests).step);
    test_step.dependOn(&b.addRunArtifact(m1_tests).step);
    test_step.dependOn(&b.addRunArtifact(m2_tests).step);
    test_step.dependOn(&b.addRunArtifact(m4_tests).step);
    test_step.dependOn(&b.addRunArtifact(m5_tests).step);
    test_step.dependOn(&b.addRunArtifact(m6_tests).step);
    test_step.dependOn(&b.addRunArtifact(m7_tests).step);
    test_step.dependOn(&b.addRunArtifact(m12_tests).step);
    test_step.dependOn(&b.addRunArtifact(node_daemon_tests).step);

    // Serialize live multi-process DDS test suites AFTER all test compilations
    // finish so compilation still runs 100% in parallel while SPDP/SEDP
    // discovery never fights parallel Zig compiler invocations on cold-cache CI.
    const compile_all_tests = b.step("compile-control-tests", "Compile all control test binaries");
    compile_all_tests.dependOn(&m0_tests.step);
    compile_all_tests.dependOn(&m1_tests.step);
    compile_all_tests.dependOn(&m2_tests.step);
    compile_all_tests.dependOn(&m2_mgmt_tests.step);
    compile_all_tests.dependOn(&m3_tests.step);
    compile_all_tests.dependOn(&m4_tests.step);
    compile_all_tests.dependOn(&m5_tests.step);
    compile_all_tests.dependOn(&m6_tests.step);
    compile_all_tests.dependOn(&m7_tests.step);
    compile_all_tests.dependOn(&m8_tests.step);
    compile_all_tests.dependOn(&m9_tests.step);
    compile_all_tests.dependOn(&m10_tests.step);
    compile_all_tests.dependOn(&m11_tests.step);
    compile_all_tests.dependOn(&m12_tests.step);
    compile_all_tests.dependOn(&node_daemon_tests.step);

    const run_m2_mgmt = b.addRunArtifact(m2_mgmt_tests);
    const run_m3 = b.addRunArtifact(m3_tests);
    const run_m8 = b.addRunArtifact(m8_tests);
    const run_m9 = b.addRunArtifact(m9_tests);
    const run_m10 = b.addRunArtifact(m10_tests);
    const run_m11 = b.addRunArtifact(m11_tests);
    run_m2_mgmt.step.dependOn(compile_all_tests);
    run_m3.step.dependOn(&run_m2_mgmt.step);
    run_m8.step.dependOn(&run_m3.step);
    run_m9.step.dependOn(&run_m8.step);
    run_m10.step.dependOn(&run_m9.step);
    run_m11.step.dependOn(&run_m10.step);
    test_step.dependOn(&run_m11.step);

    const m0_tests_llvm = b.addTest(.{
        .name = "zzest-control-m0-tests",
        .use_llvm = true,
        .root_module = b.createModule(.{
            .root_source_file = b.path("test/m0_test.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
            .imports = &.{
                .{ .name = "zzest_common", .module = common_mod },
                .{ .name = "zzest_control_lib", .module = control_lib_mod },
            },
        }),
    });
    const m1_tests_llvm = b.addTest(.{
        .name = "zzest-control-m1-tests",
        .use_llvm = true,
        .root_module = b.createModule(.{
            .root_source_file = b.path("test/m1_test.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
            .imports = &.{
                .{ .name = "zzdds", .module = zzdds_mod },
                .{ .name = "zzest_control_lib", .module = control_lib_mod },
            },
        }),
    });
    const m2_tests_llvm = b.addTest(.{
        .name = "zzest-control-m2-tests",
        .use_llvm = true,
        .root_module = b.createModule(.{
            .root_source_file = b.path("test/m2_protocol_test.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
            .imports = &.{
                .{ .name = "zzest_common", .module = common_mod },
                .{ .name = "zzest_control_lib", .module = control_lib_mod },
            },
        }),
    });
    const m2_mgmt_tests_llvm = b.addTest(.{
        .name = "zzest-control-m2-mgmt-tests",
        .use_llvm = true,
        .root_module = b.createModule(.{
            .root_source_file = b.path("test/m2_mgmt_test.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
            .imports = &.{
                .{ .name = "zzest_common", .module = common_mod },
                .{ .name = "zzest_control_lib", .module = control_lib_mod },
            },
        }),
    });
    const m3_tests_llvm = b.addTest(.{
        .name = "zzest-control-m3-tests",
        .use_llvm = true,
        .root_module = b.createModule(.{
            .root_source_file = b.path("test/m3_discovery_test.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
            .imports = &.{
                .{ .name = "zzest_common", .module = common_mod },
                .{ .name = "zzest_control_lib", .module = control_lib_mod },
            },
        }),
    });
    const m4_tests_llvm = b.addTest(.{
        .name = "zzest-control-m4-tests",
        .use_llvm = true,
        .root_module = b.createModule(.{
            .root_source_file = b.path("test/m4_report_test.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
            .imports = &.{
                .{ .name = "zzest_common", .module = common_mod },
                .{ .name = "zzest_control_lib", .module = control_lib_mod },
            },
        }),
    });
    const m5_tests_llvm = b.addTest(.{
        .name = "zzest-control-m5-tests",
        .use_llvm = true,
        .root_module = b.createModule(.{
            .root_source_file = b.path("test/m5_broker_test.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
            .imports = &.{
                .{ .name = "zzest_common", .module = common_mod },
                .{ .name = "zzest_control_lib", .module = control_lib_mod },
            },
        }),
    });
    const m6_tests_llvm = b.addTest(.{
        .name = "zzest-control-m6-tests",
        .use_llvm = true,
        .root_module = b.createModule(.{
            .root_source_file = b.path("test/m6_workload_test.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
            .imports = &.{
                .{ .name = "zzest_common", .module = common_mod },
                .{ .name = "zzest_control_lib", .module = control_lib_mod },
            },
        }),
    });
    const m7_tests_llvm = b.addTest(.{
        .name = "zzest-control-m7-tests",
        .use_llvm = true,
        .root_module = b.createModule(.{
            .root_source_file = b.path("test/m7_logs_test.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
            .imports = &.{
                .{ .name = "zzest_common", .module = common_mod },
                .{ .name = "zzest_control_lib", .module = control_lib_mod },
            },
        }),
    });
    const m8_tests_llvm = b.addTest(.{
        .name = "zzest-control-m8-tests",
        .use_llvm = true,
        .root_module = b.createModule(.{
            .root_source_file = b.path("test/m8_fault_test.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
            .imports = &.{
                .{ .name = "zzest_common", .module = common_mod },
                .{ .name = "zzest_control_lib", .module = control_lib_mod },
            },
        }),
    });
    const m9_tests_llvm = b.addTest(.{
        .name = "zzest-control-m9-tests",
        .use_llvm = true,
        .root_module = b.createModule(.{
            .root_source_file = b.path("test/m9_features_test.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
            .imports = &.{
                .{ .name = "zzest_common", .module = common_mod },
                .{ .name = "zzest_control_lib", .module = control_lib_mod },
            },
        }),
    });
    const m10_tests_llvm = b.addTest(.{
        .name = "zzest-control-m10-tests",
        .use_llvm = true,
        .root_module = b.createModule(.{
            .root_source_file = b.path("test/m10_gates_transport_test.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
            .imports = &.{
                .{ .name = "zzest_common", .module = common_mod },
                .{ .name = "zzest_control_lib", .module = control_lib_mod },
            },
        }),
    });
    const m11_tests_llvm = b.addTest(.{
        .name = "zzest-control-m11-tests",
        .use_llvm = true,
        .root_module = b.createModule(.{
            .root_source_file = b.path("test/m11_dynamic_mutations_test.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
            .imports = &.{
                .{ .name = "zzest_common", .module = common_mod },
                .{ .name = "zzest_control_lib", .module = control_lib_mod },
            },
        }),
    });
    const m12_tests_llvm = b.addTest(.{
        .name = "zzest-control-m12-tests",
        .use_llvm = true,
        .root_module = b.createModule(.{
            .root_source_file = b.path("test/m12_net_stats_test.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
            .imports = &.{
                .{ .name = "zzest_common", .module = common_mod },
                .{ .name = "zzest_control_lib", .module = control_lib_mod },
            },
        }),
    });
    const node_daemon_tests_llvm = b.addTest(.{
        .name = "zzest-control-node-daemon-tests",
        .use_llvm = true,
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/node_daemon.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
            .imports = shared_imports,
        }),
    });
    const emit_llvm_step = b.step("emit-tests-llvm", "Install LLVM-compiled test binaries for coverage");
    emit_llvm_step.dependOn(&b.addInstallArtifact(m0_tests_llvm, .{
        .dest_dir = .{ .override = .{ .custom = "tests-llvm" } },
    }).step);
    emit_llvm_step.dependOn(&b.addInstallArtifact(m1_tests_llvm, .{
        .dest_dir = .{ .override = .{ .custom = "tests-llvm" } },
    }).step);
    emit_llvm_step.dependOn(&b.addInstallArtifact(m2_tests_llvm, .{
        .dest_dir = .{ .override = .{ .custom = "tests-llvm" } },
    }).step);
    emit_llvm_step.dependOn(&b.addInstallArtifact(m2_mgmt_tests_llvm, .{
        .dest_dir = .{ .override = .{ .custom = "tests-llvm" } },
    }).step);
    emit_llvm_step.dependOn(&b.addInstallArtifact(m3_tests_llvm, .{
        .dest_dir = .{ .override = .{ .custom = "tests-llvm" } },
    }).step);
    emit_llvm_step.dependOn(&b.addInstallArtifact(m4_tests_llvm, .{
        .dest_dir = .{ .override = .{ .custom = "tests-llvm" } },
    }).step);
    emit_llvm_step.dependOn(&b.addInstallArtifact(m5_tests_llvm, .{
        .dest_dir = .{ .override = .{ .custom = "tests-llvm" } },
    }).step);
    emit_llvm_step.dependOn(&b.addInstallArtifact(m6_tests_llvm, .{
        .dest_dir = .{ .override = .{ .custom = "tests-llvm" } },
    }).step);
    emit_llvm_step.dependOn(&b.addInstallArtifact(m7_tests_llvm, .{
        .dest_dir = .{ .override = .{ .custom = "tests-llvm" } },
    }).step);
    emit_llvm_step.dependOn(&b.addInstallArtifact(m8_tests_llvm, .{
        .dest_dir = .{ .override = .{ .custom = "tests-llvm" } },
    }).step);
    emit_llvm_step.dependOn(&b.addInstallArtifact(m9_tests_llvm, .{
        .dest_dir = .{ .override = .{ .custom = "tests-llvm" } },
    }).step);
    emit_llvm_step.dependOn(&b.addInstallArtifact(m10_tests_llvm, .{
        .dest_dir = .{ .override = .{ .custom = "tests-llvm" } },
    }).step);
    emit_llvm_step.dependOn(&b.addInstallArtifact(m11_tests_llvm, .{
        .dest_dir = .{ .override = .{ .custom = "tests-llvm" } },
    }).step);
    emit_llvm_step.dependOn(&b.addInstallArtifact(m12_tests_llvm, .{
        .dest_dir = .{ .override = .{ .custom = "tests-llvm" } },
    }).step);
    emit_llvm_step.dependOn(&b.addInstallArtifact(node_daemon_tests_llvm, .{
        .dest_dir = .{ .override = .{ .custom = "tests-llvm" } },
    }).step);
}
