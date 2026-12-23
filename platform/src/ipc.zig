//! Portable byte-stream local IPC (spec §7.3):
//!   - Linux / macOS: Unix-domain stream sockets (`AF_UNIX`, `SOCK_STREAM`)
//!   - Windows: Overlapped Named Pipes (`\\.\pipe\...`)
//!
//! Every blocking accept, read, and write computes a single absolute monotonic
//! deadline so partial transfers, EINTR, and stalled peers never extend waits.

const std = @import("std");
const builtin = @import("builtin");

const is_windows = builtin.os.tag == .windows;

pub const IpcError = error{
    NameTooLong,
    BindFailed,
    ListenFailed,
    AcceptFailed,
    ConnectFailed,
    ReadFailed,
    WriteFailed,
    Timeout,
    EndOfStream,
    OutOfMemory,
};

/// Formats a platform-appropriate local IPC endpoint path for a given run tag.
pub fn formatEndpoint(buf: []u8, tag: []const u8) error{NoSpaceLeft}![]const u8 {
    if (comptime is_windows) {
        return std.fmt.bufPrint(buf, "\\\\.\\pipe\\zzest-{s}", .{tag});
    } else {
        return std.fmt.bufPrint(buf, "/tmp/zzest-{s}.sock", .{tag});
    }
}

pub const Server = if (is_windows) WindowsServer else PosixServer;
pub const Conn = if (is_windows) WindowsConn else PosixConn;

pub fn connect(endpoint: []const u8) IpcError!Conn {
    if (comptime is_windows) {
        return WindowsConn.connect(endpoint);
    } else {
        return PosixConn.connect(endpoint);
    }
}

fn monoNs(io: std.Io) u64 {
    const raw = std.Io.Clock.awake.now(io).nanoseconds;
    if (raw <= 0) return 0;
    return @intCast(raw);
}

fn deadlineFromMs(io: std.Io, timeout_ms: i32) u64 {
    const now = monoNs(io);
    if (timeout_ms <= 0) return now;
    const add_ns = @as(u64, @intCast(timeout_ms)) * std.time.ns_per_ms;
    return std.math.add(u64, now, add_ns) catch std.math.maxInt(u64);
}

fn remainingMs(io: std.Io, deadline_ns: u64) i32 {
    const now = monoNs(io);
    if (now >= deadline_ns) return 0;
    const rem_ns = deadline_ns - now;
    const rem_ms = (rem_ns - 1) / std.time.ns_per_ms + 1;
    return @intCast(@min(rem_ms, @as(u64, std.math.maxInt(i32))));
}

// ── POSIX implementation (Linux / macOS) ─────────────────────────────────────

const UNIX_PATH_MAX: usize = if (is_windows) 108 else @typeInfo(@FieldType(std.posix.sockaddr.un, "path")).array.len;

const PosixServer = struct {
    fd: std.posix.fd_t,
    path_buf: [UNIX_PATH_MAX]u8 = undefined,
    path_len: usize = 0,

    pub fn listen(endpoint: []const u8) IpcError!PosixServer {
        if (endpoint.len == 0 or endpoint.len >= UNIX_PATH_MAX) return error.NameTooLong;
        var addr: std.posix.sockaddr.un = .{
            .family = std.posix.AF.UNIX,
            .path = @splat(0),
        };
        @memcpy(addr.path[0..endpoint.len], endpoint);

        // Remove any stale socket file left by an earlier crashed run.
        var path_z: [UNIX_PATH_MAX:0]u8 = @splat(0);
        @memcpy(path_z[0..endpoint.len], endpoint);
        _ = std.c.unlink(@ptrCast(&path_z));

        const fd = std.c.socket(std.posix.AF.UNIX, std.posix.SOCK.STREAM, 0);
        if (fd < 0) return error.BindFailed;
        errdefer _ = std.c.close(fd);

        setCloexec(fd);
        setNoSigpipe(fd);
        setNonblocking(fd) catch return error.BindFailed;

        const rc_bind = std.c.bind(fd, @ptrCast(&addr), @sizeOf(std.posix.sockaddr.un));
        if (rc_bind != 0) return error.BindFailed;

        const rc_listen = std.c.listen(fd, 16);
        if (rc_listen != 0) {
            _ = std.c.unlink(@ptrCast(&path_z));
            return error.ListenFailed;
        }

        var self = PosixServer{
            .fd = fd,
            .path_len = endpoint.len,
        };
        @memcpy(self.path_buf[0..endpoint.len], endpoint);
        self.path_buf[endpoint.len] = 0;
        return self;
    }

    pub fn accept(self: *PosixServer, io: std.Io, timeout_ms: i32) IpcError!PosixConn {
        const deadline_ns = deadlineFromMs(io, timeout_ms);
        while (true) {
            const client_fd = std.c.accept(self.fd, null, null);
            if (client_fd >= 0) {
                setCloexec(client_fd);
                setNoSigpipe(client_fd);
                setNonblocking(client_fd) catch {
                    _ = std.c.close(client_fd);
                    return error.AcceptFailed;
                };
                return .{ .fd = client_fd };
            }
            const err = std.posix.errno(client_fd);
            if (err == .INTR or err == .CONNABORTED) continue;
            if (err == .AGAIN) {
                if (!(pollEvents(self.fd, std.posix.POLL.IN, io, deadline_ns) catch return error.AcceptFailed)) return error.Timeout;
                continue;
            }
            return error.AcceptFailed;
        }
    }

    pub fn deinit(self: *PosixServer) void {
        if (self.fd >= 0) {
            _ = std.c.close(self.fd);
            self.fd = -1;
        }
        if (self.path_len > 0) {
            _ = std.c.unlink(@ptrCast(&self.path_buf));
            self.path_len = 0;
        }
    }
};

const PosixConn = struct {
    fd: std.posix.fd_t,

    pub fn connect(endpoint: []const u8) IpcError!PosixConn {
        if (endpoint.len == 0 or endpoint.len >= UNIX_PATH_MAX) return error.NameTooLong;
        var addr: std.posix.sockaddr.un = .{
            .family = std.posix.AF.UNIX,
            .path = @splat(0),
        };
        @memcpy(addr.path[0..endpoint.len], endpoint);

        const fd = std.c.socket(std.posix.AF.UNIX, std.posix.SOCK.STREAM, 0);
        if (fd < 0) return error.ConnectFailed;
        errdefer _ = std.c.close(fd);

        setCloexec(fd);
        setNoSigpipe(fd);

        while (true) {
            const rc = std.c.connect(fd, @ptrCast(&addr), @sizeOf(std.posix.sockaddr.un));
            if (rc == 0) {
                setNonblocking(fd) catch return error.ConnectFailed;
                return .{ .fd = fd };
            }
            if (std.posix.errno(rc) == .INTR) continue;
            return error.ConnectFailed;
        }
    }

    pub fn writeAll(self: *PosixConn, io: std.Io, data: []const u8, timeout_ms: i32) IpcError!void {
        const deadline_ns = deadlineFromMs(io, timeout_ms);
        var offset: usize = 0;
        const flags: u32 = if (builtin.os.tag == .linux) std.posix.MSG.NOSIGNAL else 0;
        while (offset < data.len) {
            const chunk = data[offset..];
            const n = std.c.send(self.fd, chunk.ptr, chunk.len, flags);
            if (n > 0) {
                offset += @intCast(n);
                continue;
            }
            if (n == 0) return error.WriteFailed;
            const err = std.posix.errno(n);
            if (err == .INTR) continue;
            if (err == .AGAIN) {
                if (!(pollEvents(self.fd, std.posix.POLL.OUT, io, deadline_ns) catch return error.WriteFailed)) return error.Timeout;
                continue;
            }
            return error.WriteFailed;
        }
    }

    pub fn readExact(self: *PosixConn, io: std.Io, buf: []u8, timeout_ms: i32) IpcError!void {
        const deadline_ns = deadlineFromMs(io, timeout_ms);
        var offset: usize = 0;
        while (offset < buf.len) {
            const n = std.c.read(self.fd, buf.ptr + offset, buf.len - offset);
            if (n > 0) {
                offset += @intCast(n);
                continue;
            }
            if (n == 0) return error.EndOfStream;
            const err = std.posix.errno(n);
            if (err == .INTR) continue;
            if (err == .AGAIN) {
                if (!try pollEvents(self.fd, std.posix.POLL.IN, io, deadline_ns)) return error.Timeout;
                continue;
            }
            return error.ReadFailed;
        }
    }

    pub fn waitReadable(self: *PosixConn, io: std.Io, timeout_ms: i32) IpcError!bool {
        return pollEvents(self.fd, std.posix.POLL.IN, io, deadlineFromMs(io, timeout_ms));
    }

    pub fn close(self: *PosixConn) void {
        if (self.fd >= 0) {
            _ = std.c.close(self.fd);
            self.fd = -1;
        }
    }
};

fn setCloexec(fd: std.posix.fd_t) void {
    const fl = std.c.fcntl(fd, std.c.F.GETFD);
    if (fl >= 0) {
        _ = std.c.fcntl(fd, std.c.F.SETFD, fl | std.c.FD_CLOEXEC);
    }
}

fn setNonblocking(fd: std.posix.fd_t) error{SetupFailed}!void {
    const fl = std.c.fcntl(fd, std.c.F.GETFL);
    const nonblock: c_int = @bitCast(@as(u32, @bitCast(std.c.O{ .NONBLOCK = true })));
    if (fl < 0 or std.c.fcntl(fd, std.c.F.SETFL, fl | nonblock) < 0) return error.SetupFailed;
}

fn setNoSigpipe(fd: std.posix.fd_t) void {
    if (builtin.os.tag == .macos) {
        var on: c_int = 1;
        _ = std.c.setsockopt(fd, std.posix.SOL.SOCKET, std.posix.SO.NOSIGPIPE, &on, @sizeOf(c_int));
    }
}

fn pollEvents(fd: std.posix.fd_t, events: i16, io: std.Io, deadline_ns: u64) IpcError!bool {
    while (true) {
        const rem = remainingMs(io, deadline_ns);
        if (rem <= 0) return false;
        var pfd = [_]std.posix.pollfd{.{
            .fd = fd,
            .events = events,
            .revents = 0,
        }};
        const rc = std.c.poll(&pfd, 1, rem);
        if (rc > 0) return true;
        if (rc == 0) return false;
        if (std.posix.errno(rc) == .INTR) continue;
        return error.ReadFailed;
    }
}

// ── Windows implementation (Overlapped Named Pipes) ──────────────────────────

const win = if (is_windows) struct {
    const HANDLE = std.os.windows.HANDLE;
    const BOOL = std.os.windows.BOOL;
    const DWORD = std.os.windows.DWORD;
    const LPCWSTR = [*:0]const u16;
    const INVALID_HANDLE_VALUE = std.os.windows.INVALID_HANDLE_VALUE;
    const PIPE_ACCESS_DUPLEX: DWORD = 0x00000003;
    const FILE_FLAG_OVERLAPPED: DWORD = 0x40000000;
    const PIPE_TYPE_BYTE: DWORD = 0x00000000;
    const PIPE_READMODE_BYTE: DWORD = 0x00000000;
    const PIPE_WAIT: DWORD = 0x00000000;
    const PIPE_REJECT_REMOTE_CLIENTS: DWORD = 0x00000008;
    const PIPE_UNLIMITED_INSTANCES: DWORD = 255;
    const GENERIC_READ: DWORD = 0x80000000;
    const GENERIC_WRITE: DWORD = 0x40000000;
    const OPEN_EXISTING: DWORD = 3;
    const ERROR_IO_PENDING: DWORD = 997;
    const ERROR_OPERATION_ABORTED: DWORD = 995;
    const ERROR_PIPE_CONNECTED: DWORD = 535;
    const ERROR_BROKEN_PIPE: DWORD = 109;
    const ERROR_PIPE_BUSY: DWORD = 231;
    const WAIT_OBJECT_0: DWORD = 0x00000000;
    const WAIT_TIMEOUT: DWORD = 0x00000102;

    const OVERLAPPED = extern struct {
        Internal: usize = 0,
        InternalHigh: usize = 0,
        Offset: DWORD = 0,
        OffsetHigh: DWORD = 0,
        hEvent: ?HANDLE = null,
    };

    extern "kernel32" fn CreateNamedPipeW(
        lpName: LPCWSTR,
        dwOpenMode: DWORD,
        dwPipeMode: DWORD,
        nMaxInstances: DWORD,
        nOutBufferSize: DWORD,
        nInBufferSize: DWORD,
        nDefaultTimeOut: DWORD,
        lpSecurityAttributes: ?*anyopaque,
    ) callconv(.winapi) HANDLE;

    extern "kernel32" fn ConnectNamedPipe(
        hNamedPipe: HANDLE,
        lpOverlapped: ?*OVERLAPPED,
    ) callconv(.winapi) BOOL;

    extern "kernel32" fn WaitNamedPipeW(
        lpNamedPipeName: LPCWSTR,
        nTimeOut: DWORD,
    ) callconv(.winapi) BOOL;

    extern "kernel32" fn CreateFileW(
        lpFileName: LPCWSTR,
        dwDesiredAccess: DWORD,
        dwShareMode: DWORD,
        lpSecurityAttributes: ?*anyopaque,
        dwCreationDisposition: DWORD,
        dwFlagsAndAttributes: DWORD,
        hTemplateFile: ?HANDLE,
    ) callconv(.winapi) HANDLE;

    extern "kernel32" fn ReadFile(
        hFile: HANDLE,
        lpBuffer: [*]u8,
        nNumberOfBytesToRead: DWORD,
        lpNumberOfBytesRead: ?*DWORD,
        lpOverlapped: ?*OVERLAPPED,
    ) callconv(.winapi) BOOL;

    extern "kernel32" fn WriteFile(
        hFile: HANDLE,
        lpBuffer: [*]const u8,
        nNumberOfBytesToWrite: DWORD,
        lpNumberOfBytesWritten: ?*DWORD,
        lpOverlapped: ?*OVERLAPPED,
    ) callconv(.winapi) BOOL;

    extern "kernel32" fn CreateEventW(
        lpEventAttributes: ?*anyopaque,
        bManualReset: BOOL,
        bInitialState: BOOL,
        lpName: ?LPCWSTR,
    ) callconv(.winapi) ?HANDLE;

    extern "kernel32" fn WaitForSingleObject(
        hHandle: HANDLE,
        dwMilliseconds: DWORD,
    ) callconv(.winapi) DWORD;

    extern "kernel32" fn CancelIoEx(
        hFile: HANDLE,
        lpOverlapped: ?*OVERLAPPED,
    ) callconv(.winapi) BOOL;

    extern "kernel32" fn PeekNamedPipe(
        hNamedPipe: HANDLE,
        lpBuffer: ?*anyopaque,
        nBufferSize: DWORD,
        lpBytesRead: ?*DWORD,
        lpTotalBytesAvail: ?*DWORD,
        lpBytesLeftThisMessage: ?*DWORD,
    ) callconv(.winapi) BOOL;

    extern "kernel32" fn GetOverlappedResult(
        hFile: HANDLE,
        lpOverlapped: *OVERLAPPED,
        lpNumberOfBytesTransferred: *DWORD,
        bWait: BOOL,
    ) callconv(.winapi) BOOL;

    extern "kernel32" fn CloseHandle(hObject: HANDLE) callconv(.winapi) BOOL;
    extern "kernel32" fn GetLastError() callconv(.winapi) DWORD;
} else struct {};

const WindowsServer = struct {
    name_buf: [260]u16 = undefined,
    name_len: usize = 0,
    pending_pipe: win.HANDLE = win.INVALID_HANDLE_VALUE,

    fn createPipeInstance(name: win.LPCWSTR) IpcError!win.HANDLE {
        const h = win.CreateNamedPipeW(
            name,
            win.PIPE_ACCESS_DUPLEX | win.FILE_FLAG_OVERLAPPED,
            win.PIPE_TYPE_BYTE | win.PIPE_READMODE_BYTE | win.PIPE_WAIT | win.PIPE_REJECT_REMOTE_CLIENTS,
            win.PIPE_UNLIMITED_INSTANCES,
            65536,
            65536,
            0,
            null,
        );
        if (h == win.INVALID_HANDLE_VALUE) return error.ListenFailed;
        return h;
    }

    pub fn listen(endpoint: []const u8) IpcError!WindowsServer {
        if (endpoint.len == 0 or endpoint.len >= 256) return error.NameTooLong;
        var self = WindowsServer{};
        const n = std.unicode.utf8ToUtf16Le(&self.name_buf, endpoint) catch return error.NameTooLong;
        if (n >= self.name_buf.len) return error.NameTooLong;
        self.name_buf[n] = 0;
        self.name_len = n;
        // Pre-create the first listening instance immediately so clients can
        // connect as soon as `listen()` returns.
        self.pending_pipe = try createPipeInstance(@ptrCast(&self.name_buf));
        return self;
    }

    pub fn accept(self: *WindowsServer, io: std.Io, timeout_ms: i32) IpcError!WindowsConn {
        const deadline_ns = deadlineFromMs(io, timeout_ms);
        if (self.pending_pipe == win.INVALID_HANDLE_VALUE) {
            self.pending_pipe = try createPipeInstance(@ptrCast(&self.name_buf));
        }
        const h = self.pending_pipe;

        const ev = win.CreateEventW(null, .TRUE, .FALSE, null) orelse return error.AcceptFailed;
        defer _ = win.CloseHandle(ev);

        var ov = win.OVERLAPPED{ .hEvent = ev };
        const ok = win.ConnectNamedPipe(h, &ov);
        if (ok == .FALSE) {
            const err = win.GetLastError();
            if (err == win.ERROR_IO_PENDING) {
                const rem = remainingMs(io, deadline_ns);
                const wait_rc = win.WaitForSingleObject(ev, @intCast(@max(rem, 0)));
                if (wait_rc != win.WAIT_OBJECT_0) {
                    // Always cancel and wait for kernel completion before popping
                    // stack-local `ov` to avoid stack UAF on timeout or WAIT_FAILED.
                    _ = win.CancelIoEx(h, &ov);
                    var unused: win.DWORD = 0;
                    const completed = win.GetOverlappedResult(h, &ov, &unused, .TRUE);
                    if (completed != .FALSE) {
                        // Client connected in the race window between timeout and cancel;
                        // return the connected handle rather than discarding it.
                        self.pending_pipe = createPipeInstance(@ptrCast(&self.name_buf)) catch win.INVALID_HANDLE_VALUE;
                        return .{ .handle = h };
                    }
                    if (wait_rc == win.WAIT_TIMEOUT) {
                        if (win.GetLastError() != win.ERROR_OPERATION_ABORTED) {
                            _ = win.CloseHandle(h);
                            self.pending_pipe = win.INVALID_HANDLE_VALUE;
                        }
                        return error.Timeout;
                    }
                    _ = win.CloseHandle(h);
                    self.pending_pipe = win.INVALID_HANDLE_VALUE;
                    return error.AcceptFailed;
                }
                var unused: win.DWORD = 0;
                if (win.GetOverlappedResult(h, &ov, &unused, .FALSE) == .FALSE) {
                    _ = win.CloseHandle(h);
                    self.pending_pipe = win.INVALID_HANDLE_VALUE;
                    return error.AcceptFailed;
                }
            } else if (err != win.ERROR_PIPE_CONNECTED) {
                _ = win.CloseHandle(h);
                self.pending_pipe = win.INVALID_HANDLE_VALUE;
                return error.AcceptFailed;
            }
        }

        // Pre-create the next pipe instance immediately so subsequent workers
        // can connect without encountering ERROR_FILE_NOT_FOUND.
        self.pending_pipe = createPipeInstance(@ptrCast(&self.name_buf)) catch win.INVALID_HANDLE_VALUE;
        return .{ .handle = h };
    }

    pub fn deinit(self: *WindowsServer) void {
        if (self.pending_pipe != win.INVALID_HANDLE_VALUE) {
            _ = win.CloseHandle(self.pending_pipe);
            self.pending_pipe = win.INVALID_HANDLE_VALUE;
        }
        self.name_len = 0;
    }
};

const WindowsConn = struct {
    handle: win.HANDLE,

    pub fn connect(endpoint: []const u8) IpcError!WindowsConn {
        if (endpoint.len == 0 or endpoint.len >= 256) return error.NameTooLong;
        var wbuf: [260]u16 = undefined;
        const n = std.unicode.utf8ToUtf16Le(&wbuf, endpoint) catch return error.NameTooLong;
        if (n >= wbuf.len) return error.NameTooLong;
        wbuf[n] = 0;
        const wname: win.LPCWSTR = @ptrCast(&wbuf);

        var attempts: usize = 0;
        while (attempts < 4) : (attempts += 1) {
            const h = win.CreateFileW(
                wname,
                win.GENERIC_READ | win.GENERIC_WRITE,
                0,
                null,
                win.OPEN_EXISTING,
                win.FILE_FLAG_OVERLAPPED,
                null,
            );
            if (h != win.INVALID_HANDLE_VALUE) return .{ .handle = h };
            if (win.GetLastError() == win.ERROR_PIPE_BUSY) {
                _ = win.WaitNamedPipeW(wname, 500);
                continue;
            }
            return error.ConnectFailed;
        }
        return error.ConnectFailed;
    }

    pub fn writeAll(self: *WindowsConn, io: std.Io, data: []const u8, timeout_ms: i32) IpcError!void {
        const deadline_ns = deadlineFromMs(io, timeout_ms);
        const ev = win.CreateEventW(null, .TRUE, .FALSE, null) orelse return error.WriteFailed;
        defer _ = win.CloseHandle(ev);

        var offset: usize = 0;
        while (offset < data.len) {
            var ov = win.OVERLAPPED{ .hEvent = ev };
            var written: win.DWORD = 0;
            const rem_bytes: win.DWORD = @intCast(@min(data.len - offset, @as(usize, std.math.maxInt(win.DWORD))));
            // Pass null for lpNumberOfBytesWritten per Win32 FILE_FLAG_OVERLAPPED contract.
            const ok = win.WriteFile(self.handle, data.ptr + offset, rem_bytes, null, &ov);
            if (ok == .FALSE) {
                if (win.GetLastError() != win.ERROR_IO_PENDING) return error.WriteFailed;
                const rem = remainingMs(io, deadline_ns);
                const wait_rc: win.DWORD = if (rem <= 0) win.WAIT_TIMEOUT else win.WaitForSingleObject(ev, @intCast(rem));
                if (wait_rc != win.WAIT_OBJECT_0) {
                    _ = win.CancelIoEx(self.handle, &ov);
                    const completed = win.GetOverlappedResult(self.handle, &ov, &written, .TRUE);
                    if (completed != .FALSE and written > 0) {
                        offset += written;
                        if (offset == data.len) return;
                    }
                    return if (wait_rc == win.WAIT_TIMEOUT) error.Timeout else error.WriteFailed;
                }
            }
            if (win.GetOverlappedResult(self.handle, &ov, &written, .FALSE) == .FALSE) return error.WriteFailed;
            if (written == 0) return error.WriteFailed;
            offset += written;
        }
    }

    pub fn readExact(self: *WindowsConn, io: std.Io, buf: []u8, timeout_ms: i32) IpcError!void {
        const deadline_ns = deadlineFromMs(io, timeout_ms);
        const ev = win.CreateEventW(null, .TRUE, .FALSE, null) orelse return error.ReadFailed;
        defer _ = win.CloseHandle(ev);

        var offset: usize = 0;
        while (offset < buf.len) {
            var ov = win.OVERLAPPED{ .hEvent = ev };
            var got: win.DWORD = 0;
            const rem_bytes: win.DWORD = @intCast(@min(buf.len - offset, @as(usize, std.math.maxInt(win.DWORD))));
            // Pass null for lpNumberOfBytesRead per Win32 FILE_FLAG_OVERLAPPED contract.
            const ok = win.ReadFile(self.handle, buf.ptr + offset, rem_bytes, null, &ov);
            if (ok == .FALSE) {
                const err = win.GetLastError();
                if (err == win.ERROR_BROKEN_PIPE) return error.EndOfStream;
                if (err != win.ERROR_IO_PENDING) return error.ReadFailed;
                const rem = remainingMs(io, deadline_ns);
                const wait_rc: win.DWORD = if (rem <= 0) win.WAIT_TIMEOUT else win.WaitForSingleObject(ev, @intCast(rem));
                if (wait_rc != win.WAIT_OBJECT_0) {
                    _ = win.CancelIoEx(self.handle, &ov);
                    const completed = win.GetOverlappedResult(self.handle, &ov, &got, .TRUE);
                    if (completed != .FALSE) {
                        if (got == 0) return error.EndOfStream;
                        offset += got;
                        if (offset == buf.len) return;
                    } else if (win.GetLastError() == win.ERROR_BROKEN_PIPE) {
                        return error.EndOfStream;
                    }
                    return if (wait_rc == win.WAIT_TIMEOUT) error.Timeout else error.ReadFailed;
                }
            }
            if (win.GetOverlappedResult(self.handle, &ov, &got, .FALSE) == .FALSE) {
                if (win.GetLastError() == win.ERROR_BROKEN_PIPE) return error.EndOfStream;
                return error.ReadFailed;
            }
            if (got == 0) return error.EndOfStream;
            offset += got;
        }
    }

    pub fn waitReadable(self: *WindowsConn, io: std.Io, timeout_ms: i32) IpcError!bool {
        const deadline_ns = deadlineFromMs(io, timeout_ms);
        while (true) {
            var avail: win.DWORD = 0;
            if (win.PeekNamedPipe(self.handle, null, 0, null, &avail, null) == .FALSE) {
                if (win.GetLastError() == win.ERROR_BROKEN_PIPE) return true;
                return error.ReadFailed;
            }
            if (avail > 0) return true;
            if (remainingMs(io, deadline_ns) <= 0) return false;
            const sleep_dur = std.Io.Clock.Duration{
                .raw = .{ .nanoseconds = 5 * std.time.ns_per_ms },
                .clock = .awake,
            };
            sleep_dur.sleep(io) catch {};
        }
    }

    pub fn close(self: *WindowsConn) void {
        if (self.handle != win.INVALID_HANDLE_VALUE) {
            _ = win.CloseHandle(self.handle);
            self.handle = win.INVALID_HANDLE_VALUE;
        }
    }
};

test "local IPC server/client byte stream roundtrip, EOF, and timeout" {
    const io = std.testing.io;
    var rnd: [8]u8 = undefined;
    io.random(&rnd);
    const tag = std.fmt.bytesToHex(rnd, .lower);
    var ep_buf: [108]u8 = undefined;
    const ep = try formatEndpoint(&ep_buf, &tag);

    var srv = try Server.listen(ep);
    defer srv.deinit();

    // Timeout on accept when no client connects (works on POSIX and Windows).
    try std.testing.expectError(error.Timeout, srv.accept(io, 25));

    const ClientArgs = struct {
        endpoint: []const u8,
        io: std.Io,
    };
    const ClientThread = struct {
        fn run(a: ClientArgs) void {
            var c = connect(a.endpoint) catch return;
            defer c.close();
            // Send in two separate chunks to exercise partial-read reassembly.
            c.writeAll(a.io, "ZZST", 2000) catch return;
            c.writeAll(a.io, "hello-world", 2000) catch return;
            var reply: [2]u8 = undefined;
            c.readExact(a.io, &reply, 2000) catch return;
            // Stay connected until server signals close so server can test readExact timeout.
            var fin: [1]u8 = undefined;
            c.readExact(a.io, &fin, 2000) catch return;
        }
    };

    const th = try std.Thread.spawn(.{}, ClientThread.run, .{ClientArgs{ .endpoint = ep, .io = io }});
    defer th.join();

    var conn = try srv.accept(io, 2000);
    defer conn.close();

    var buf: [15]u8 = undefined;
    try conn.readExact(io, &buf, 2000);
    try std.testing.expectEqualStrings("ZZSThello-world", &buf);

    try conn.writeAll(io, "OK", 2000);

    // Timeout on readExact while peer is connected and idle.
    var idle_byte: [1]u8 = undefined;
    try std.testing.expectError(error.Timeout, conn.readExact(io, &idle_byte, 25));

    // Signal client to close, then verify readExact observes EndOfStream.
    try conn.writeAll(io, "!", 2000);
    var trailing: [1]u8 = undefined;
    try std.testing.expectError(error.EndOfStream, conn.readExact(io, &trailing, 2000));
}
