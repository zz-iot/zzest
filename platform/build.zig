const std = @import("std");

pub fn build(b: *std.Build) void {
    const target = b.standardTargetOptions(.{});
    const optimize = b.standardOptimizeOption(.{});

    const mod = b.addModule("zzest_platform", .{
        .root_source_file = b.path("src/root.zig"),
        .target = target,
        .optimize = optimize,
        .link_libc = true,
    });
    _ = mod;

    const unit_tests = b.addTest(.{
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/root.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
        }),
    });
    const test_step = b.step("test", "Run zzest_platform unit tests");
    test_step.dependOn(&b.addRunArtifact(unit_tests).step);

    const llvm_tests = b.addTest(.{
        .name = "zzest-platform-tests",
        .use_llvm = true,
        .root_module = b.createModule(.{
            .root_source_file = b.path("src/root.zig"),
            .target = target,
            .optimize = optimize,
            .link_libc = true,
        }),
    });
    const emit_llvm_step = b.step("emit-tests-llvm", "Install LLVM-compiled test binaries for coverage");
    emit_llvm_step.dependOn(&b.addInstallArtifact(llvm_tests, .{
        .dest_dir = .{ .override = .{ .custom = "tests-llvm" } },
    }).step);
}
