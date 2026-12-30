//! @keyv/beat embedded engine: a sharded in-process KV store with
//! absolute-expiry TTL, exposed to Node/Bun through Node-API.
//!
//! Why native: Keyv core serializes values to strings; the hot path
//! (hash, TTL check, batch gather, namespace scan, eviction) runs
//! here in one JS->native crossing per operation — and one crossing
//! per *batch* for getMany/setMany/hasMany/deleteMany. No server,
//! no network hop, no Zig install for users (prebuilt .node).
//!
//! Concurrency model, honestly: Node-API calls are synchronous, so
//! one JS thread runs one op at a time. Shards (default 64, each
//! with its own mutex) keep the store correct and contention-free
//! when several worker threads share one engine handle, and batch
//! ops amortize the crossing. Memory: one allocation per key and
//! value, no per-entry JS objects; `maxEntries` bounds growth with
//! shard-local eviction.

const std = @import("std");

const alloc = std.heap.c_allocator;
const builtin = @import("builtin");

/// Spin mutex with OS yield. Zig 0.17 has no Mutex and
/// std.Io.Mutex needs an Io instance. Critical sections here are
/// short (one map probe or one shard scan), so spin-then-yield is
/// correct and portable.
const Mutex = struct {
    state: std.atomic.Value(u32) = .init(0),
    fn lock(self: *Mutex) void {
        var spins: usize = 0;
        while (self.state.cmpxchgWeak(0, 1, .acquire, .monotonic) != null) {
            spins += 1;
            if (spins < 64) {
                std.atomic.spinLoopHint();
            } else {
                yieldThread();
                spins = 0;
            }
        }
    }
    fn tryLock(self: *Mutex) bool {
        return self.state.cmpxchgStrong(0, 1, .acquire, .monotonic) == null;
    }
    fn unlock(self: *Mutex) void {
        self.state.store(0, .release);
    }
};

extern "c" fn sched_yield() c_int;
extern "kernel32" fn SwitchToThread() i32;
fn yieldThread() void {
    if (builtin.os.tag == .windows) {
        _ = SwitchToThread();
    } else {
        _ = sched_yield();
    }
}

const Timespec = extern struct { sec: i64, nsec: i64 };
extern "c" fn clock_gettime(clk: c_int, ts: *Timespec) c_int;
extern "kernel32" fn GetSystemTimeAsFileTime(ft: *u64) void;
fn wallNowMs() i64 {
    if (builtin.os.tag == .windows) {
        var ft: u64 = 0;
        GetSystemTimeAsFileTime(&ft);
        // FILETIME: 100ns ticks since 1601-01-01.
        return @intCast(ft / 10_000 - 11_644_473_600_000);
    }
    var ts: Timespec = undefined;
    const realtime: c_int = if (builtin.os.tag == .macos) 0 else 0; // CLOCK_REALTIME
    _ = clock_gettime(realtime, &ts);
    return ts.sec * 1000 + @divTrunc(ts.nsec, 1_000_000);
}

/// Stored value kind. 0 is a serialized string from Keyv core.
/// 1-4 are primitive envelope values stored without serialization.
const Kind = enum(u8) { serialized = 0, string = 1, number = 2, boolean = 3, null_value = 4 };

/// One table slot, 32 bytes. Key and value share one allocation:
/// key bytes first, value bytes after. `capacity` is its length.
const Slot = struct {
    base: ?[*]u8 = null,
    expires: i64 = 0, // unix ms, 0 = never
    hash: u32 = 0,
    key_len: u32 = 0,
    value_len: u32 = 0,
    capacity: u32 = 0,
    kind: Kind = .serialized,
    state: enum(u8) { empty, used, tomb } = .empty,
    own: bool = false,

    fn key(self: Slot) []const u8 {
        const base = self.base orelse return &.{};
        return base[0..self.key_len];
    }
    fn value(self: Slot) []const u8 {
        const base = self.base orelse return &.{};
        return base[self.key_len..][0..self.value_len];
    }
    fn freeAlloc(self: Slot) void {
        if (self.own) {
            if (self.base) |base| alloc.free(base[0..self.capacity]);
        }
    }
};

/// Open-addressing shard table. The caller computes the hash once;
/// shard selection and probing share it. No second hash, no
/// per-entry map node.
const Chunk = struct {
    next: ?*Chunk = null,
    cap: usize = 0,
    used: usize = 0,
    // The full allocation. The header sits at its start.
    // Entry bytes follow the header.
    raw: []align(8) u8 = &.{},

    fn data(self: *Chunk) [*]u8 {
        return self.raw.ptr + @sizeOf(Chunk);
    }
};
const FreeNode = struct {
    next: ?*FreeNode = null,
    cap: u32 = 0,
    own: bool = false,
};

const Shard = struct {
    mutex: Mutex = .{},
    slots: []Slot = &.{},
    used: usize = 0,
    tombs: usize = 0,
    bytes: usize = 0,
    hits: u64 = 0,
    misses: u64 = 0,
    evictions: u64 = 0,
    chunk: ?*Chunk = null,
    free_head: ?*FreeNode = null,
    free_bytes: usize = 0,
    evict_cursor: usize = 0,

    /// Probe start from the stored 32-bit hash. Shard selection uses
    /// the high hash bits, so probe starts do not cluster by shard.
    fn startIndex(hash32: u32, len: usize) usize {
        return @intCast((@as(u64, hash32) * @as(u64, @intCast(len))) >> 32);
    }

    fn find(self: *Shard, hash: u64, key: []const u8) ?*Slot {
        if (self.slots.len == 0) return null;
        const hash32: u32 = @truncate(hash);
        var i = startIndex(hash32, self.slots.len);
        while (true) {
            const slot = &self.slots[i];
            switch (slot.state) {
                .empty => return null,
                .used => if (slot.hash == hash32 and std.mem.eql(u8, slot.key(), key)) return slot,
                .tomb => {},
            }
            i += 1;
            if (i == self.slots.len) i = 0;
        }
    }

    /// Slot for a new key. Caller grows first and holds the mutex.
    fn insertSlot(self: *Shard, hash32: u32) *Slot {
        var i = startIndex(hash32, self.slots.len);
        var first_tomb: ?*Slot = null;
        while (true) {
            const slot = &self.slots[i];
            switch (slot.state) {
                .empty => return first_tomb orelse slot,
                .tomb => if (first_tomb == null) {
                    first_tomb = slot;
                },
                .used => {},
            }
            i += 1;
            if (i == self.slots.len) i = 0;
        }
    }

    fn growIfNeeded(self: *Shard) bool {
        // Load factor 0.8 and 1.25x growth keep the table small:
        // at 1M keys it is about 35% smaller than a power-of-two table.
        if (self.slots.len != 0 and (self.used + self.tombs + 1) * 5 < self.slots.len * 4)
            return true;
        var new_len: usize = if (self.slots.len == 0) 64 else self.slots.len + self.slots.len / 4;
        // Many tombs, few live: rehash at the same size.
        if (self.slots.len != 0 and (self.used + 1) * 5 < self.slots.len * 4)
            new_len = self.slots.len;
        const fresh = alloc.alloc(Slot, new_len) catch return false;
        for (fresh) |*s| s.* = .{};
        const old = self.slots;
        self.slots = fresh;
        self.tombs = 0;
        for (old) |slot| {
            if (slot.state != .used) continue;
            const target = self.insertSlot(slot.hash);
            target.* = slot;
        }
        if (old.len > 0) alloc.free(old);
        return true;
    }

    const EntryAlloc = struct { ptr: [*]u8, cap: u32, own: bool };

    /// Entry storage from a per-shard slab. One bump allocation in a
    /// 64KiB chunk replaces one malloc per entry, and entries pack
    /// with no malloc header or size rounding. Large entries and
    /// reused free blocks keep their own allocation.
    fn allocEntry(self: *Shard, size: usize) ?EntryAlloc {
        if (size > 64 * 1024) {
            const buf = alloc.alignedAlloc(u8, .@"8", size) catch return null;
            return .{ .ptr = buf.ptr, .cap = @intCast(size), .own = true };
        }
        // The minimum size holds a free-list node. A smaller
        // entry cannot join the free list. Its bytes then stay
        // dead in the chunk, and churn grows chunks with no bound.
        const aligned = @max(@sizeOf(FreeNode), (size + 7) & ~@as(usize, 7));
        var prev: ?*FreeNode = null;
        var node = self.free_head;
        var checked: usize = 0;
        while (node) |n| : (checked += 1) {
            if (checked >= 32) break;
            if (n.cap >= size and n.cap <= size + 64) {
                if (prev) |pr| pr.next = n.next else self.free_head = n.next;
                self.free_bytes -= n.cap;
                return .{ .ptr = @ptrCast(n), .cap = n.cap, .own = n.own };
            }
            // Split a large slab block. The rest stays on the
            // free list. An own block does not split. Only its
            // base address can free it.
            if (!n.own and n.cap >= aligned + @sizeOf(FreeNode)) {
                const ptr: [*]u8 = @ptrCast(n);
                const rest: *FreeNode = @ptrCast(@alignCast(ptr + aligned));
                rest.* = .{
                    .next = n.next,
                    .cap = @intCast(n.cap - aligned),
                    .own = false,
                };
                if (prev) |pr| pr.next = rest else self.free_head = rest;
                self.free_bytes -= aligned;
                return .{ .ptr = ptr, .cap = @intCast(aligned), .own = false };
            }
            prev = n;
            node = n.next;
        }
        if (self.chunk) |chunk| {
            if (chunk.used + aligned <= chunk.cap) {
                const ptr = chunk.data() + chunk.used;
                chunk.used += aligned;
                return .{ .ptr = ptr, .cap = @intCast(aligned), .own = false };
            }
            // Keep the chunk tail for a later small entry.
            const tail = chunk.cap - chunk.used;
            if (tail >= @sizeOf(FreeNode)) {
                const rest: *FreeNode = @ptrCast(@alignCast(chunk.data() + chunk.used));
                rest.* = .{ .next = self.free_head, .cap = @intCast(tail), .own = false };
                self.free_head = rest;
                self.free_bytes += tail;
            }
            chunk.used = chunk.cap;
        }
        const cap: usize = 64 * 1024;
        const raw = alloc.alignedAlloc(u8, .@"8", @sizeOf(Chunk) + cap) catch return null;
        const chunk: *Chunk = @ptrCast(@alignCast(raw.ptr));
        chunk.* = .{ .next = self.chunk, .cap = cap, .used = aligned, .raw = raw };
        self.chunk = chunk;
        return .{ .ptr = chunk.data(), .cap = @intCast(aligned), .own = false };
    }

    fn freeEntry(self: *Shard, ptr: [*]u8, cap: u32, own: bool) void {
        // A large own block never fits the slab reuse rule. Free it
        // at once, or the free list retains it for the engine life.
        // The same cap bounds retained own blocks per shard.
        if (own and (cap > 64 * 1024 or self.free_bytes > 256 * 1024)) {
            alloc.free(ptr[0..cap]);
            return;
        }
        if (cap < @sizeOf(FreeNode)) {
            if (own) alloc.free(ptr[0..cap]);
            return;
        }
        const node: *FreeNode = @ptrCast(@alignCast(ptr));
        node.* = .{ .next = self.free_head, .cap = cap, .own = own };
        self.free_head = node;
        self.free_bytes += cap;
    }

    /// Free slab chunks and free-list blocks. Caller holds the mutex
    /// and no live slot points into the slab.
    fn resetSlab(self: *Shard) void {
        var node = self.free_head;
        while (node) |n| {
            const next = n.next;
            if (n.own) alloc.free(@as([*]u8, @ptrCast(n))[0..n.cap]);
            node = next;
        }
        self.free_head = null;
        self.free_bytes = 0;
        var chunk = self.chunk;
        while (chunk) |c| {
            const next = c.next;
            const raw = c.raw;
            alloc.free(raw);
            chunk = next;
        }
        self.chunk = null;
    }

    /// Caller holds the mutex. Frees the slot allocation.
    fn removeSlot(self: *Shard, slot: *Slot) void {
        self.bytes -= slot.key_len + slot.value_len;
        if (slot.base) |base| self.freeEntry(base, slot.capacity, slot.own);
        slot.* = .{ .state = .tomb };
        self.used -= 1;
        self.tombs += 1;
    }

    /// Give back table and slab memory after a large removal.
    /// The caller holds the mutex and does not iterate `slots`.
    fn maybeCompact(self: *Shard) void {
        if (self.used == 0) {
            if (self.slots.len > 0) alloc.free(self.slots);
            self.slots = &.{};
            self.tombs = 0;
            self.evict_cursor = 0;
            self.resetSlab();
            return;
        }
        if (self.slots.len <= 1024 or self.used * 8 >= self.slots.len) return;
        const new_len = @max(64, self.used * 2);
        const fresh = alloc.alloc(Slot, new_len) catch return;
        for (fresh) |*s| s.* = .{};
        const old = self.slots;
        self.slots = fresh;
        self.tombs = 0;
        self.evict_cursor = 0;
        for (old) |slot| {
            if (slot.state != .used) continue;
            const target = self.insertSlot(slot.hash);
            target.* = slot;
        }
        alloc.free(old);
    }

    /// Table and slab bytes that this shard retains.
    /// The caller holds the mutex.
    fn retainedBytes(self: *Shard) usize {
        var total = self.slots.len * @sizeOf(Slot);
        var chunk = self.chunk;
        while (chunk) |c| {
            total += c.raw.len;
            chunk = c.next;
        }
        return total;
    }

    /// Evict one entry with a clock hand. The hand gives an
    /// amortized constant scan. It prefers an expired entry in
    /// the next 32 live entries. The caller holds the mutex.
    fn evictOne(self: *Shard, now: i64) bool {
        if (self.used == 0 or self.slots.len == 0) return false;
        self.maybeCompact();
        var i = self.evict_cursor % self.slots.len;
        var first_live: ?usize = null;
        var live_seen: usize = 0;
        var victim: ?usize = null;
        var steps: usize = 0;
        while (steps < self.slots.len) : (steps += 1) {
            const slot = &self.slots[i];
            if (slot.state == .used) {
                if (slot.expires != 0 and slot.expires <= now) {
                    victim = i;
                    break;
                }
                if (first_live == null) first_live = i;
                live_seen += 1;
                if (live_seen >= 32) {
                    victim = first_live;
                    break;
                }
            }
            i += 1;
            if (i == self.slots.len) i = 0;
        }
        const index = victim orelse first_live orelse return false;
        self.evict_cursor = index + 1;
        self.removeSlot(&self.slots[index]);
        self.evictions += 1;
        return true;
    }
};

const Engine = struct {
    shards: []Shard = &.{},
    max_entries: usize = 0, // 0 = unlimited
    count: std.atomic.Value(usize) = .init(0),
    shard_bits: u7 = 0,
    seed: u64 = 0,
    // Lifetime word: bits 0-31 refs, 32-33 state, 34+ generation.
    // State: 0 open, 1 closed, 2 finalizing, 3 pooled. A handle is
    // generation<<32 | id, so a stale handle never matches a
    // reused engine. Destroy only closes the engine. The last
    // release frees the data and pools the struct.
    life: std.atomic.Value(u64) = .init(3 << 32),
    id: u32 = 0,
    pool_next: ?*Engine = null,

    fn shardForHash(self: *Engine, hash: u64) *Shard {
        if (self.shards.len == 1) return &self.shards[0];
        if (self.shard_bits > 0) {
            const shift: u6 = @intCast(64 - self.shard_bits);
            return &self.shards[@intCast(hash >> shift)];
        }
        return &self.shards[(hash >> 32) % self.shards.len];
    }

    fn nowMs() i64 {
        return wallNowMs();
    }

    /// Short keys take a folded multiply hash. It reads the key in
    /// two overlapping words and mixes with the engine seed, so
    /// shard and probe bits stay well spread for sequential keys.
    /// Long keys keep Wyhash.
    fn hashKey(self: *Engine, key: []const u8) u64 {
        if (key.len > 16) return std.hash.Wyhash.hash(self.seed, key);
        var lo: u64 = 0;
        var hi: u64 = 0;
        if (key.len >= 8) {
            lo = std.mem.readInt(u64, key[0..8], .little);
            hi = std.mem.readInt(u64, key[key.len - 8 ..][0..8], .little);
        } else {
            for (key, 0..) |byte, i| {
                lo |= @as(u64, byte) << @intCast(i * 8);
                hi = (hi << 8) | byte;
            }
        }
        var x = (lo ^ self.seed) *% 0x9E3779B97F4A7C15;
        x ^= (hi +% @as(u64, key.len)) *% 0xC2B2AE3D27D4EB4F;
        x ^= x >> 29;
        x *%= 0xBF58476D1CE4E5B9;
        x ^= x >> 32;
        return x;
    }

    fn expired(slot: *Slot) bool {
        return slot.expires != 0 and slot.expires <= nowMs();
    }

    fn set(self: *Engine, key: []const u8, value: []const u8, expires: i64) bool {
        return self.setKind(key, value, expires, .serialized);
    }

    fn setKind(self: *Engine, key: []const u8, value: []const u8, expires: i64, kind: Kind) bool {
        // Slot lengths are u32. Reject an entry that cannot fit.
        if (key.len > std.math.maxInt(u32) or value.len > std.math.maxInt(u32) or
            key.len + value.len > std.math.maxInt(u32)) return false;
        const hash = self.hashKey(key);
        const shard = self.shardForHash(hash);
        shard.mutex.lock();
        defer shard.mutex.unlock();
        if (expires != 0 and expires <= nowMs()) {
            if (shard.find(hash, key)) |slot| {
                shard.removeSlot(slot);
                _ = self.count.fetchSub(1, .monotonic);
                shard.maybeCompact();
            }
            return true;
        }
        if (shard.find(hash, key)) |slot| {
            if (slot.kind == kind and slot.expires == expires and
                std.mem.eql(u8, slot.value(), value))
            {
                return true;
            }
            // A large retained capacity with a small new value
            // takes a fresh small entry. The old block frees.
            const shrink = slot.capacity > 64 * 1024 and
                (key.len + value.len) * 4 < slot.capacity;
            if (!shrink and slot.capacity - slot.key_len >= value.len) {
                @memcpy(slot.base.?[slot.key_len..][0..value.len], value);
                shard.bytes = shard.bytes - slot.value_len + value.len;
                slot.value_len = @intCast(value.len);
            } else {
                const entry = shard.allocEntry(key.len + value.len) orelse return false;
                @memcpy(entry.ptr[0..key.len], key);
                @memcpy(entry.ptr[key.len..][0..value.len], value);
                shard.bytes = shard.bytes - slot.value_len + value.len;
                if (slot.base) |base| shard.freeEntry(base, slot.capacity, slot.own);
                slot.base = entry.ptr;
                slot.key_len = @intCast(key.len);
                slot.value_len = @intCast(value.len);
                slot.capacity = entry.cap;
                slot.own = entry.own;
            }
            slot.expires = expires;
            slot.kind = kind;
            return true;
        }
        // Reserve the count slot with a CAS. Concurrent inserts
        // in other shards cannot pass the limit together.
        var reserved = false;
        if (self.max_entries != 0) {
            var waits: usize = 0;
            while (true) {
                const current = self.count.load(.monotonic);
                if (current >= self.max_entries) {
                    if (self.evictOneLocked(shard)) continue;
                    // Each other shard is locked or empty. Wait
                    // for a lock, then try again. The limit holds:
                    // no reservation means no insert.
                    waits += 1;
                    if (waits > 64) return false;
                    yieldThread();
                    continue;
                }
                if (self.count.cmpxchgWeak(current, current + 1, .monotonic, .monotonic) == null) {
                    reserved = true;
                    break;
                }
            }
        }
        if (!shard.growIfNeeded()) {
            if (reserved) _ = self.count.fetchSub(1, .monotonic);
            return false;
        }
        const entry = shard.allocEntry(key.len + value.len) orelse {
            if (reserved) _ = self.count.fetchSub(1, .monotonic);
            return false;
        };
        @memcpy(entry.ptr[0..key.len], key);
        @memcpy(entry.ptr[key.len..][0..value.len], value);
        const slot = shard.insertSlot(@truncate(hash));
        if (slot.state == .tomb) shard.tombs -= 1;
        slot.* = .{
            .base = entry.ptr,
            .hash = @truncate(hash),
            .key_len = @intCast(key.len),
            .value_len = @intCast(value.len),
            .capacity = entry.cap,
            .expires = expires,
            .kind = kind,
            .state = .used,
            .own = entry.own,
        };
        shard.used += 1;
        shard.bytes += key.len + value.len;
        if (!reserved) _ = self.count.fetchAdd(1, .monotonic);
        return true;
    }

    /// Evict one entry from this shard, or from a shard that
    /// locks without a wait. Caller holds `shard.mutex`.
    fn evictOneLocked(self: *Engine, shard: *Shard) bool {
        const now = nowMs();
        if (shard.evictOne(now)) {
            _ = self.count.fetchSub(1, .monotonic);
            return true;
        }
        for (self.shards) |*other| {
            if (other == shard) continue;
            if (!other.mutex.tryLock()) continue;
            const done = other.evictOne(now);
            other.mutex.unlock();
            if (done) {
                _ = self.count.fetchSub(1, .monotonic);
                return true;
            }
        }
        return false;
    }

    fn delete(self: *Engine, key: []const u8) bool {
        const hash = self.hashKey(key);
        const shard = self.shardForHash(hash);
        shard.mutex.lock();
        defer shard.mutex.unlock();
        const slot = shard.find(hash, key) orelse return false;
        const live = !expired(slot);
        shard.removeSlot(slot);
        _ = self.count.fetchSub(1, .monotonic);
        shard.maybeCompact();
        return live;
    }

    fn has(self: *Engine, key: []const u8) bool {
        const hash = self.hashKey(key);
        const shard = self.shardForHash(hash);
        shard.mutex.lock();
        defer shard.mutex.unlock();
        const slot = shard.find(hash, key) orelse return false;
        if (expired(slot)) {
            shard.removeSlot(slot);
            _ = self.count.fetchSub(1, .monotonic);
            shard.maybeCompact();
            return false;
        }
        return true;
    }

    fn inScope(key: []const u8, prefix: []const u8, separator: []const u8, all: bool) bool {
        if (prefix.len > 0) return std.mem.startsWith(u8, key, prefix);
        if (all) return true;
        return std.mem.indexOf(u8, key, separator) == null;
    }

    fn clear(self: *Engine, prefix: []const u8, separator: []const u8, all: bool) void {
        const now = nowMs();
        for (self.shards) |*shard| {
            shard.mutex.lock();
            defer shard.mutex.unlock();
            for (shard.slots) |*slot| {
                if (slot.state != .used) continue;
                const is_expired = slot.expires != 0 and slot.expires <= now;
                if (is_expired or inScope(slot.key(), prefix, separator, all)) {
                    shard.removeSlot(slot);
                    _ = self.count.fetchSub(1, .monotonic);
                }
            }
            shard.maybeCompact();
        }
    }

    fn clearExpired(self: *Engine) void {
        const now = nowMs();
        for (self.shards) |*shard| {
            shard.mutex.lock();
            defer shard.mutex.unlock();
            for (shard.slots) |*slot| {
                if (slot.state != .used) continue;
                if (slot.expires != 0 and slot.expires <= now) {
                    shard.removeSlot(slot);
                    _ = self.count.fetchSub(1, .monotonic);
                }
            }
            shard.maybeCompact();
        }
    }

    const Pair = struct { key: []u8, value: []u8, expires: i64, kind: Kind };

    fn freePairs(pairs: []Pair) void {
        for (pairs) |p| {
            alloc.free(p.key);
            alloc.free(p.value);
        }
        alloc.free(pairs);
    }

    /// Add one shard to a snapshot. False means out of memory.
    /// The caller frees the pairs that the list holds.
    fn scanShardInto(
        self: *Engine,
        shard: *Shard,
        prefix: []const u8,
        separator: []const u8,
        all: bool,
        now: i64,
        out: *std.ArrayList(Pair),
    ) bool {
        _ = self;
        shard.mutex.lock();
        defer shard.mutex.unlock();
        for (shard.slots) |*slot| {
            if (slot.state != .used) continue;
            if (slot.expires != 0 and slot.expires <= now) continue;
            if (!inScope(slot.key(), prefix, separator, all)) continue;
            const k = alloc.dupe(u8, slot.key()) catch return false;
            const v = alloc.dupe(u8, slot.value()) catch {
                alloc.free(k);
                return false;
            };
            out.append(alloc, .{ .key = k, .value = v, .expires = slot.expires, .kind = slot.kind }) catch {
                alloc.free(k);
                alloc.free(v);
                return false;
            };
        }
        return true;
    }

    fn finishScan(out: *std.ArrayList(Pair)) ?[]Pair {
        return out.toOwnedSlice(alloc) catch {
            for (out.items) |p| {
                alloc.free(p.key);
                alloc.free(p.value);
            }
            out.deinit(alloc);
            return null;
        };
    }

    /// Snapshot of in-scope live entries in one shard.
    /// Null means out of memory. The caller frees pairs.
    /// A shard snapshot bounds iterator memory at scale.
    fn scanShard(
        self: *Engine,
        index: usize,
        prefix: []const u8,
        separator: []const u8,
        all: bool,
    ) ?[]Pair {
        var out: std.ArrayList(Pair) = .empty;
        if (index < self.shards.len and
            !self.scanShardInto(&self.shards[index], prefix, separator, all, nowMs(), &out))
        {
            for (out.items) |p| {
                alloc.free(p.key);
                alloc.free(p.value);
            }
            out.deinit(alloc);
            return null;
        }
        return finishScan(&out);
    }

    /// Snapshot of in-scope live entries. Null means out of
    /// memory. The caller frees pairs.
    fn scan(self: *Engine, prefix: []const u8, separator: []const u8, all: bool) ?[]Pair {
        var out: std.ArrayList(Pair) = .empty;
        const now = nowMs();
        for (self.shards) |*shard| {
            if (!self.scanShardInto(shard, prefix, separator, all, now, &out)) {
                for (out.items) |p| {
                    alloc.free(p.key);
                    alloc.free(p.value);
                }
                out.deinit(alloc);
                return null;
            }
        }
        return finishScan(&out);
    }

    /// Free all entry data. The struct stays for the pool.
    /// No operation holds a reference at this point.
    fn freeData(self: *Engine) void {
        for (self.shards) |*shard| {
            for (shard.slots) |slot| {
                if (slot.state == .used) slot.freeAlloc();
            }
            shard.resetSlab();
            if (shard.slots.len > 0) alloc.free(shard.slots);
        }
        if (self.shards.len > 0) alloc.free(self.shards);
        self.shards = &.{};
        self.max_entries = 0;
        self.count.store(0, .monotonic);
    }
};

// ---------------------------------------------------------------------------
// Engine registry: JS holds a numeric handle.
// ---------------------------------------------------------------------------

var registry_mutex: Mutex = .{};
var registry: std.AutoHashMapUnmanaged(u64, *Engine) = .empty;
var next_id: u32 = 1;
var pool_head: ?*Engine = null;
var seed_counter: std.atomic.Value(u64) = .init(0);

threadlocal var cached_handle: u64 = 0;
threadlocal var cached_engine: ?*Engine = null;

const life_open: u64 = 0;
const life_closed: u64 = 1;
const life_finalizing: u64 = 2;
const life_pooled: u64 = 3;

fn lifeWord(gen: u64, state: u64, refs: u64) u64 {
    return (gen << 34) | (state << 32) | refs;
}

/// Take a reference if the engine is open for this handle.
/// The generation in the word stops a stale cached pointer
/// from a match with a reused engine.
fn tryAcquire(engine: *Engine, handle: u64) bool {
    const gen = handle >> 32;
    if (@as(u64, engine.id) != (handle & 0xffff_ffff)) return false;
    var word = engine.life.load(.acquire);
    while (true) {
        if ((word >> 34) != gen or ((word >> 32) & 3) != life_open) return false;
        if ((word & 0xffff_ffff) == 0xffff_ffff) return false;
        word = engine.life.cmpxchgWeak(word, word + 1, .acq_rel, .acquire) orelse return true;
    }
}

fn releaseEngine(engine: *Engine) void {
    var word = engine.life.load(.acquire);
    while (true) {
        const refs = word & 0xffff_ffff;
        const state = (word >> 32) & 3;
        var next = word - 1;
        // The last release of a closed engine finalizes it.
        if (refs == 1 and state == life_closed) {
            next = lifeWord(word >> 34, life_finalizing, 0);
        }
        if (engine.life.cmpxchgWeak(word, next, .acq_rel, .acquire)) |seen| {
            word = seen;
            continue;
        }
        if (refs == 1 and state == life_closed) {
            const gen = word >> 34;
            engine.freeData();
            // A generation cap keeps handles exact in a JS number.
            // At the cap, retire the struct. Do not free it and
            // do not pool it. A stale thread cache still points
            // at it, and the pooled state makes each old handle
            // fail. One struct stays per million reuses.
            engine.life.store(lifeWord(gen, life_pooled, 0), .release);
            if (gen >= (1 << 20)) return;
            registry_mutex.lock();
            engine.pool_next = pool_head;
            pool_head = engine;
            registry_mutex.unlock();
        }
        return;
    }
}

/// Acquire an engine for one call. The caller releases it.
/// A destroy in a different thread cannot free data in use.
fn acquireEngine(handle: u64) ?*Engine {
    if (handle == cached_handle) {
        if (cached_engine) |engine| {
            if (tryAcquire(engine, handle)) return engine;
            cached_handle = 0;
            cached_engine = null;
        }
    }
    registry_mutex.lock();
    const engine = registry.get(handle);
    registry_mutex.unlock();
    const found = engine orelse return null;
    if (!tryAcquire(found, handle)) return null;
    cached_handle = handle;
    cached_engine = found;
    return found;
}

// ---------------------------------------------------------------------------
// Node-API surface (declared directly; no node headers needed to build).
// ---------------------------------------------------------------------------

const napi_env = ?*opaque {};
const napi_value = ?*opaque {};
const napi_callback_info = ?*opaque {};
const napi_callback = *const fn (napi_env, napi_callback_info) callconv(.c) napi_value;

extern "c" fn napi_create_function(env: napi_env, name: ?[*:0]const u8, len: usize, cb: napi_callback, data: ?*anyopaque, result: *napi_value) c_int;
extern "c" fn napi_set_named_property(env: napi_env, object: napi_value, name: [*:0]const u8, value: napi_value) c_int;
extern "c" fn napi_get_cb_info(env: napi_env, info: napi_callback_info, argc: *usize, argv: ?[*]napi_value, this_arg: ?*napi_value, data: ?*?*anyopaque) c_int;
extern "c" fn napi_get_value_string_utf8(env: napi_env, value: napi_value, buf: ?[*]u8, bufsize: usize, result: *usize) c_int;
extern "c" fn napi_create_string_utf8(env: napi_env, str: [*]const u8, len: usize, result: *napi_value) c_int;
extern "c" fn napi_get_undefined(env: napi_env, result: *napi_value) c_int;
extern "c" fn napi_get_null(env: napi_env, result: *napi_value) c_int;
extern "c" fn napi_get_boolean(env: napi_env, value: bool, result: *napi_value) c_int;
extern "c" fn napi_create_double(env: napi_env, value: f64, result: *napi_value) c_int;
extern "c" fn napi_get_value_double(env: napi_env, value: napi_value, result: *f64) c_int;
extern "c" fn napi_create_array_with_length(env: napi_env, len: usize, result: *napi_value) c_int;
extern "c" fn napi_set_element(env: napi_env, object: napi_value, index: u32, value: napi_value) c_int;
extern "c" fn napi_get_element(env: napi_env, object: napi_value, index: u32, result: *napi_value) c_int;
extern "c" fn napi_get_array_length(env: napi_env, value: napi_value, result: *u32) c_int;
extern "c" fn napi_create_object(env: napi_env, result: *napi_value) c_int;
extern "c" fn napi_throw_error(env: napi_env, code: ?[*:0]const u8, msg: [*:0]const u8) c_int;
extern "c" fn napi_is_buffer(env: napi_env, value: napi_value, result: *bool) c_int;
extern "c" fn napi_get_buffer_info(env: napi_env, value: napi_value, data: *?*anyopaque, len: *usize) c_int;
extern "c" fn napi_create_buffer_copy(env: napi_env, len: usize, data: ?*const anyopaque, result_data: ?*?*anyopaque, result: *napi_value) c_int;
extern "c" fn napi_get_typedarray_info(env: napi_env, value: napi_value, type_: ?*c_int, length: *usize, data: *?*anyopaque, arraybuffer: ?*napi_value, byte_offset: *usize) c_int;

/// A JS number as a handle. A fraction, NaN, or an infinity
/// is not a handle. It must not truncate to a live engine.
fn parseHandle(d: f64) ?u64 {
    if (!std.math.isFinite(d) or d < 1 or d > 9_007_199_254_740_991) return null;
    if (@trunc(d) != d) return null;
    return @intFromFloat(d);
}

/// A JS number as an absolute expiry in milliseconds.
/// A non-finite value is an error, not a silent delete.
fn parseExpires(d: f64) ?i64 {
    if (!std.math.isFinite(d)) return null;
    const clamped = @max(-4_000_000_000_000_000.0, @min(d, 4_000_000_000_000_000.0));
    return @intFromFloat(clamped);
}

fn parseKind(d: f64) ?Kind {
    if (!std.math.isFinite(d) or @trunc(d) != d or d < 0 or d > 4) return null;
    return std.enums.fromInt(Kind, @as(u8, @intFromFloat(d)));
}

const Args = struct {
    argv: [5]napi_value = @splat(null),
    argc: usize = 5,
    engine: ?*Engine = null,

    fn load(env: napi_env, info: napi_callback_info) Args {
        var self = Args{};
        _ = napi_get_cb_info(env, info, &self.argc, &self.argv, null, null);
        return self;
    }
    /// Acquire the engine once. Each callback releases it
    /// with a defer, so a destroy cannot free data in use.
    fn handle(self: *Args, env: napi_env) ?*Engine {
        if (self.engine) |engine| return engine;
        var d: f64 = 0;
        if (napi_get_value_double(env, self.argv[0], &d) != 0) return null;
        const parsed = parseHandle(d) orelse return null;
        self.engine = acquireEngine(parsed);
        return self.engine;
    }
    fn release(self: *Args) void {
        if (self.engine) |engine| {
            self.engine = null;
            releaseEngine(engine);
        }
    }
};

/// A JS string read into a stack buffer when it fits (the hot path:
/// keys and cache values), with a heap fallback for large values.
/// A Buffer input is viewed in place with no copy.
const StrBuf = struct {
    stack: [4096]u8 = undefined,
    heap: ?[]u8 = null,
    slice: []const u8 = "",

    fn read(self: *StrBuf, env: napi_env, value: napi_value) bool {
        // Strings are the hot path: read one first, with no type probe.
        // A Buffer fails the string read and takes the view path below.
        var written: usize = 0;
        if (napi_get_value_string_utf8(env, value, &self.stack, self.stack.len, &written) != 0) {
            var is_buf = false;
            if (napi_is_buffer(env, value, &is_buf) == 0 and is_buf) {
                var data: ?*anyopaque = null;
                var len: usize = 0;
                if (napi_get_buffer_info(env, value, &data, &len) != 0) return false;
                if (len == 0) {
                    self.slice = "";
                    return true;
                }
                const ptr: [*]const u8 = @ptrCast(data orelse return false);
                self.slice = ptr[0..len];
                return true;
            }
            return false;
        }
        // A cut at the stack end can stop up to three bytes
        // short at a code point edge. That looks like a short
        // complete string. Check the true length near the edge.
        if (written < self.stack.len - 4) {
            self.slice = self.stack[0..written];
            return true;
        }
        var len: usize = 0;
        if (napi_get_value_string_utf8(env, value, null, 0, &len) != 0) return false;
        if (len == written) {
            self.slice = self.stack[0..len];
            return true;
        }
        const buf = alloc.alloc(u8, len + 1) catch return false;
        written = 0;
        if (napi_get_value_string_utf8(env, value, buf.ptr, len + 1, &written) != 0 or
            written != len)
        {
            alloc.free(buf);
            return false;
        }
        self.heap = buf;
        self.slice = buf[0..written];
        return true;
    }

    fn deinit(self: *StrBuf) void {
        if (self.heap) |buf| alloc.free(buf);
    }
};

fn readString(env: napi_env, value: napi_value) ?[]u8 {
    var buf = StrBuf{};
    if (!buf.read(env, value)) return null;
    defer buf.deinit();
    return alloc.dupe(u8, buf.slice) catch null;
}

fn jsString(env: napi_env, s: []const u8) napi_value {
    var out: napi_value = null;
    _ = napi_create_string_utf8(env, s.ptr, s.len, &out);
    return out;
}
fn jsUndefined(env: napi_env) napi_value {
    var out: napi_value = null;
    _ = napi_get_undefined(env, &out);
    return out;
}
fn jsBool(env: napi_env, b: bool) napi_value {
    var out: napi_value = null;
    _ = napi_get_boolean(env, b, &out);
    return out;
}
fn jsNumber(env: napi_env, n: f64) napi_value {
    var out: napi_value = null;
    _ = napi_create_double(env, n, &out);
    return out;
}
fn jsArray(env: napi_env, len: usize) napi_value {
    var out: napi_value = null;
    _ = napi_create_array_with_length(env, len, &out);
    return out;
}
fn throwErr(env: napi_env, msg: [*:0]const u8) napi_value {
    _ = napi_throw_error(env, null, msg);
    return null;
}

fn cbCreate(env: napi_env, info: napi_callback_info) callconv(.c) napi_value {
    var args = Args.load(env, info);
    defer args.release();
    var shards_d: f64 = 64;
    var max_d: f64 = 0;
    if (args.argc > 0 and napi_get_value_double(env, args.argv[0], &shards_d) != 0)
        return throwErr(env, "beat: shards must be a number");
    if (args.argc > 1 and napi_get_value_double(env, args.argv[1], &max_d) != 0)
        return throwErr(env, "beat: maxEntries must be a number");
    if (!std.math.isFinite(shards_d) or @trunc(shards_d) != shards_d or
        shards_d < 1 or shards_d > 1024)
        return throwErr(env, "beat: shards must be from 1 to 1024");
    if (!std.math.isFinite(max_d) or @trunc(max_d) != max_d or max_d < 0 or
        max_d > 9_007_199_254_740_991)
        return throwErr(env, "beat: maxEntries must be 0 or more");
    const shard_count: usize = @intFromFloat(shards_d);
    const shards = alloc.alloc(Shard, shard_count) catch
        return throwErr(env, "beat: out of memory");
    for (shards) |*shard| shard.* = .{};

    registry_mutex.lock();
    defer registry_mutex.unlock();
    // Reuse a pooled struct. Its generation rises, so an old
    // handle and a stale thread cache cannot match it.
    var engine: *Engine = undefined;
    var gen: u64 = 1;
    if (pool_head) |pooled| {
        pool_head = pooled.pool_next;
        engine = pooled;
        gen = (engine.life.load(.acquire) >> 34) + 1;
    } else {
        // An id must not repeat. A repeat can match a stale
        // handle from a retired engine.
        if (next_id == 0) {
            alloc.free(shards);
            return throwErr(env, "beat: out of memory");
        }
        engine = alloc.create(Engine) catch {
            alloc.free(shards);
            return throwErr(env, "beat: out of memory");
        };
        engine.* = .{};
        engine.id = next_id;
        next_id = if (next_id == std.math.maxInt(u32)) 0 else next_id + 1;
    }
    engine.pool_next = null;
    engine.shards = shards;
    engine.max_entries = @intFromFloat(max_d);
    engine.count.store(0, .monotonic);
    // Mix time, address, id, generation, and a counter.
    // The seed spreads keys. It is not a secret.
    const tick = seed_counter.fetchAdd(1, .monotonic);
    var seed: u64 = @bitCast(wallNowMs());
    seed ^= @intFromPtr(engine) *% 0x9E3779B97F4A7C15;
    seed ^= (@as(u64, engine.id) << 32) | gen;
    seed ^= tick *% 0xC2B2AE3D27D4EB4F;
    seed ^= seed >> 29;
    seed *%= 0xBF58476D1CE4E5B9;
    seed ^= seed >> 32;
    engine.seed = seed;
    engine.shard_bits = if (shard_count > 1 and std.math.isPowerOfTwo(shard_count))
        @intCast(std.math.log2_int(usize, shard_count))
    else
        0;
    const handle = (gen << 32) | engine.id;
    engine.life.store(lifeWord(gen, life_open, 1), .release);
    registry.put(alloc, handle, engine) catch {
        engine.freeData();
        engine.life.store(lifeWord(gen, life_pooled, 0), .release);
        engine.pool_next = pool_head;
        pool_head = engine;
        return throwErr(env, "beat: out of memory");
    };
    return jsNumber(env, @floatFromInt(handle));
}

fn cbDestroy(env: napi_env, info: napi_callback_info) callconv(.c) napi_value {
    var args = Args.load(env, info);
    defer args.release();
    var d: f64 = 0;
    if (napi_get_value_double(env, args.argv[0], &d) != 0)
        return throwErr(env, "beat: bad handle");
    const handle = parseHandle(d) orelse return throwErr(env, "beat: bad handle");
    registry_mutex.lock();
    const removed = registry.fetchRemove(handle);
    registry_mutex.unlock();
    if (cached_handle == handle) {
        cached_handle = 0;
        cached_engine = null;
    }
    const engine = (removed orelse return jsUndefined(env)).value;
    // Close first. Calls in other threads keep their reference
    // and finish on live data. The last release frees it.
    var word = engine.life.load(.acquire);
    while (true) {
        const next = lifeWord(word >> 34, life_closed, word & 0xffff_ffff);
        word = engine.life.cmpxchgWeak(word, next, .acq_rel, .acquire) orelse break;
    }
    releaseEngine(engine);
    return jsUndefined(env);
}

/// Build the JS result for one entry: a string for serialized
/// entries, an envelope object for primitive entries. Caller holds
/// the shard lock, so the value is copied once, into the JS string.
fn jsEntry(env: napi_env, entry: Slot) napi_value {
    if (entry.kind == .serialized) return jsString(env, entry.value());
    // A plain string is the cheapest result. The adapter wraps it in
    // an envelope object on the JS side, where allocation is cheap.
    // Serialized rows return a Buffer instead, so the adapter can
    // tell the two string forms apart.
    if (entry.kind == .string and entry.expires == 0) return jsString(env, entry.value());
    var out: napi_value = null;
    _ = napi_create_object(env, &out);
    const value: napi_value = switch (entry.kind) {
        .serialized, .string => jsString(env, entry.value()),
        .number => jsNumber(env, std.fmt.parseFloat(f64, entry.value()) catch 0),
        .boolean => jsBool(env, std.mem.eql(u8, entry.value(), "true")),
        .null_value => blk: {
            var n: napi_value = null;
            _ = napi_get_null(env, &n);
            break :blk n;
        },
    };
    _ = napi_set_named_property(env, out, "value", value);
    if (entry.expires != 0) {
        _ = napi_set_named_property(env, out, "expires", jsNumber(env, @floatFromInt(entry.expires)));
    }
    return out;
}

fn jsEntryObject(env: napi_env, value: []const u8, expires: i64) napi_value {
    var out: napi_value = null;
    _ = napi_create_object(env, &out);
    _ = napi_set_named_property(env, out, "value", jsString(env, value));
    if (expires != 0) {
        _ = napi_set_named_property(env, out, "expires", jsNumber(env, @floatFromInt(expires)));
    }
    return out;
}

/// Look up one key. The value is copied out under the shard lock;
/// the JS result is built after unlock, so worker threads that
/// share one engine do not wait on JS string allocation.
fn jsGet(env: napi_env, engine: *Engine, key: []const u8, envelope: bool, miss: napi_value) napi_value {
    const hash = engine.hashKey(key);
    const shard = engine.shardForHash(hash);
    var stack: [4096]u8 = undefined;
    var heap: ?[]u8 = null;
    defer if (heap) |buf| alloc.free(buf);
    var kind: Kind = .serialized;
    var expires: i64 = 0;
    var value: []const u8 = "";
    {
        shard.mutex.lock();
        defer shard.mutex.unlock();
        const slot = shard.find(hash, key) orelse {
            shard.misses += 1;
            return miss;
        };
        if (Engine.expired(slot)) {
            shard.removeSlot(slot);
            _ = engine.count.fetchSub(1, .monotonic);
            shard.misses += 1;
            shard.maybeCompact();
            return miss;
        }
        shard.hits += 1;
        kind = slot.kind;
        expires = slot.expires;
        const stored = slot.value();
        if (stored.len <= stack.len) {
            @memcpy(stack[0..stored.len], stored);
            value = stack[0..stored.len];
        } else {
            const buf = alloc.dupe(u8, stored) catch return throwErr(env, "beat: out of memory");
            heap = buf;
            value = buf;
        }
    }
    if (!envelope) return jsString(env, value);
    if (kind == .serialized) {
        var out: napi_value = null;
        _ = napi_create_buffer_copy(env, value.len, value.ptr, null, &out);
        return out;
    }
    return jsEntry(env, .{
        .base = @constCast(value.ptr),
        .value_len = @intCast(value.len),
        .expires = expires,
        .kind = kind,
        .state = .used,
    });
}

fn cbGet(env: napi_env, info: napi_callback_info) callconv(.c) napi_value {
    var args = Args.load(env, info);
    defer args.release();
    const engine = args.handle(env) orelse return throwErr(env, "beat: engine closed");
    var key = StrBuf{};
    defer key.deinit();
    if (!key.read(env, args.argv[1])) return throwErr(env, "beat: key must be a string");
    return jsGet(env, engine, key.slice, false, jsUndefined(env));
}

fn cbGetEnvelope(env: napi_env, info: napi_callback_info) callconv(.c) napi_value {
    var args = Args.load(env, info);
    defer args.release();
    const engine = args.handle(env) orelse return throwErr(env, "beat: engine closed");
    var key = StrBuf{};
    defer key.deinit();
    if (!key.read(env, args.argv[1])) return throwErr(env, "beat: key must be a string");
    return jsGet(env, engine, key.slice, true, jsUndefined(env));
}

fn setImpl(env: napi_env, args: *Args, envelope: bool) napi_value {
    const engine = args.handle(env) orelse return throwErr(env, "beat: engine closed");
    var key = StrBuf{};
    defer key.deinit();
    if (!key.read(env, args.argv[1])) return throwErr(env, "beat: key must be a string");
    var value = StrBuf{};
    defer value.deinit();
    if (!value.read(env, args.argv[2])) return throwErr(env, "beat: value must be a string");
    var kind: Kind = .serialized;
    var expires: f64 = 0;
    if (envelope) {
        var kind_d: f64 = 1;
        if (args.argc > 3 and napi_get_value_double(env, args.argv[3], &kind_d) != 0)
            return throwErr(env, "beat: kind must be a number");
        kind = parseKind(kind_d) orelse return throwErr(env, "beat: kind must be from 0 to 4");
        if (args.argc > 4 and napi_get_value_double(env, args.argv[4], &expires) != 0)
            return throwErr(env, "beat: expires must be a number");
    } else if (args.argc > 3 and napi_get_value_double(env, args.argv[3], &expires) != 0) {
        return throwErr(env, "beat: expires must be a number");
    }
    const expires_ms = parseExpires(expires) orelse
        return throwErr(env, "beat: expires must be finite");
    return jsBool(env, engine.setKind(key.slice, value.slice, expires_ms, kind));
}

fn cbSet(env: napi_env, info: napi_callback_info) callconv(.c) napi_value {
    var args = Args.load(env, info);
    defer args.release();
    return setImpl(env, &args, false);
}

fn cbSetEnvelope(env: napi_env, info: napi_callback_info) callconv(.c) napi_value {
    var args = Args.load(env, info);
    defer args.release();
    return setImpl(env, &args, true);
}

/// Hot set: a string envelope with no expiry. Three arguments, no
/// kind or expiry conversion on the crossing.
fn cbSetString(env: napi_env, info: napi_callback_info) callconv(.c) napi_value {
    var args = Args.load(env, info);
    defer args.release();
    const engine = args.handle(env) orelse return throwErr(env, "beat: engine closed");
    var key = StrBuf{};
    defer key.deinit();
    if (!key.read(env, args.argv[1])) return throwErr(env, "beat: key must be a string");
    var value = StrBuf{};
    defer value.deinit();
    if (!value.read(env, args.argv[2])) return throwErr(env, "beat: value must be a string");
    return jsBool(env, engine.setKind(key.slice, value.slice, 0, .string));
}

fn cbDelete(env: napi_env, info: napi_callback_info) callconv(.c) napi_value {
    var args = Args.load(env, info);
    defer args.release();
    const engine = args.handle(env) orelse return throwErr(env, "beat: engine closed");
    var key = StrBuf{};
    defer key.deinit();
    if (!key.read(env, args.argv[1])) return throwErr(env, "beat: key must be a string");
    return jsBool(env, engine.delete(key.slice));
}

fn cbHas(env: napi_env, info: napi_callback_info) callconv(.c) napi_value {
    var args = Args.load(env, info);
    defer args.release();
    const engine = args.handle(env) orelse return throwErr(env, "beat: engine closed");
    var key = StrBuf{};
    defer key.deinit();
    if (!key.read(env, args.argv[1])) return throwErr(env, "beat: key must be a string");
    return jsBool(env, engine.has(key.slice));
}

/// Shared batch reader: argv[1] is an array of keys.
fn batchKeys(env: napi_env, args: *Args, comptime mode: enum { get, get_envelope, has, delete }) napi_value {
    const engine = args.handle(env) orelse return throwErr(env, "beat: engine closed");
    var len: u32 = 0;
    if (napi_get_array_length(env, args.argv[1], &len) != 0)
        return throwErr(env, "beat: keys must be an array");
    const out = jsArray(env, len);
    // No result array means no work. A delete batch must not
    // run and then return no result.
    if (out == null) return throwErr(env, "beat: out of memory");
    const js_undefined = jsUndefined(env);
    const js_true = jsBool(env, true);
    const js_false = jsBool(env, false);
    var i: u32 = 0;
    while (i < len) : (i += 1) {
        var item: napi_value = null;
        _ = napi_get_element(env, args.argv[1], i, &item);
        var key = StrBuf{};
        defer key.deinit();
        if (!key.read(env, item)) {
            const fallback = if (mode == .get or mode == .get_envelope)
                js_undefined
            else
                js_false;
            if (napi_set_element(env, out, i, fallback) != 0) return null;
            continue;
        }
        const result: napi_value = switch (mode) {
            .get => jsGet(env, engine, key.slice, false, js_undefined),
            .get_envelope => jsGet(env, engine, key.slice, true, js_undefined),
            .has => if (engine.has(key.slice)) js_true else js_false,
            .delete => if (engine.delete(key.slice)) js_true else js_false,
        };
        if (result == null) return null;
        if (napi_set_element(env, out, i, result) != 0) return null;
    }
    return out;
}

fn cbGetMany(env: napi_env, info: napi_callback_info) callconv(.c) napi_value {
    var args = Args.load(env, info);
    defer args.release();
    return batchKeys(env, &args, .get);
}
fn cbGetManyEnvelope(env: napi_env, info: napi_callback_info) callconv(.c) napi_value {
    var args = Args.load(env, info);
    defer args.release();
    return batchKeys(env, &args, .get_envelope);
}
fn cbHasMany(env: napi_env, info: napi_callback_info) callconv(.c) napi_value {
    var args = Args.load(env, info);
    defer args.release();
    return batchKeys(env, &args, .has);
}
fn cbDeleteMany(env: napi_env, info: napi_callback_info) callconv(.c) napi_value {
    var args = Args.load(env, info);
    defer args.release();
    return batchKeys(env, &args, .delete);
}

/// argv[1]: array of [key, value, expires] triples, or with
/// `envelope`, [key, value, kind, expires] quadruples.
fn setManyImpl(env: napi_env, args: *Args, envelope: bool) napi_value {
    const engine = args.handle(env) orelse return throwErr(env, "beat: engine closed");
    var len: u32 = 0;
    if (napi_get_array_length(env, args.argv[1], &len) != 0)
        return throwErr(env, "beat: entries must be an array");
    const out = jsArray(env, len);
    if (out == null) return throwErr(env, "beat: out of memory");
    const js_true = jsBool(env, true);
    const js_false = jsBool(env, false);
    var i: u32 = 0;
    while (i < len) : (i += 1) {
        var entry: napi_value = null;
        _ = napi_get_element(env, args.argv[1], i, &entry);
        var k_val: napi_value = null;
        var v_val: napi_value = null;
        var third: napi_value = null;
        var fourth: napi_value = null;
        _ = napi_get_element(env, entry, 0, &k_val);
        _ = napi_get_element(env, entry, 1, &v_val);
        _ = napi_get_element(env, entry, 2, &third);
        if (envelope) _ = napi_get_element(env, entry, 3, &fourth);
        var key = StrBuf{};
        defer key.deinit();
        var value = StrBuf{};
        defer value.deinit();
        if (!key.read(env, k_val) or !value.read(env, v_val)) {
            if (napi_set_element(env, out, i, js_false) != 0) return null;
            continue;
        }
        var kind: Kind = .serialized;
        var expires: f64 = 0;
        var valid = true;
        if (envelope) {
            var kind_d: f64 = 1;
            if (napi_get_value_double(env, third, &kind_d) != 0) valid = false;
            kind = parseKind(kind_d) orelse blk: {
                valid = false;
                break :blk .serialized;
            };
            if (napi_get_value_double(env, fourth, &expires) != 0) valid = false;
        } else if (napi_get_value_double(env, third, &expires) != 0) {
            valid = false;
        }
        const expires_ms = parseExpires(expires) orelse blk: {
            valid = false;
            break :blk 0;
        };
        const ok = valid and engine.setKind(key.slice, value.slice, expires_ms, kind);
        if (napi_set_element(env, out, i, if (ok) js_true else js_false) != 0) return null;
    }
    return out;
}

/// Flat batch: argv[1] keys[], argv[2] values[], argv[3] kinds
/// (Uint8Array), argv[4] expires (Float64Array). No nested tuples.
fn cbSetManyFlat(env: napi_env, info: napi_callback_info) callconv(.c) napi_value {
    var args = Args.load(env, info);
    defer args.release();
    const engine = args.handle(env) orelse return throwErr(env, "beat: engine closed");
    var len: u32 = 0;
    if (napi_get_array_length(env, args.argv[1], &len) != 0)
        return throwErr(env, "beat: keys must be an array");
    var values_len: u32 = 0;
    if (napi_get_array_length(env, args.argv[2], &values_len) != 0 or values_len < len)
        return throwErr(env, "beat: values must match keys");
    if (len == 0) return jsArray(env, 0);
    // napi_typedarray_type: uint8 is 1, float64 is 8. The data
    // pointer already starts at the view. Do not add the byte
    // offset again: a subarray view reads past its end.
    var kinds_type: c_int = -1;
    var kinds_len: usize = 0;
    var kinds_data: ?*anyopaque = null;
    var kinds_off: usize = 0;
    if (napi_get_typedarray_info(env, args.argv[3], &kinds_type, &kinds_len, &kinds_data, null, &kinds_off) != 0 or
        kinds_type != 1 or kinds_len < len)
        return throwErr(env, "beat: kinds must be a Uint8Array for each key");
    var exp_type: c_int = -1;
    var exp_len: usize = 0;
    var exp_data: ?*anyopaque = null;
    var exp_off: usize = 0;
    if (napi_get_typedarray_info(env, args.argv[4], &exp_type, &exp_len, &exp_data, null, &exp_off) != 0 or
        exp_type != 8 or exp_len < len)
        return throwErr(env, "beat: expires must be a Float64Array for each key");
    const kinds: [*]const u8 = @ptrCast(kinds_data orelse return throwErr(env, "beat: bad kinds"));
    const expires_arr: [*]const f64 = @ptrCast(@alignCast(exp_data orelse
        return throwErr(env, "beat: bad expires")));
    const out = jsArray(env, len);
    if (out == null) return throwErr(env, "beat: out of memory");
    const js_true = jsBool(env, true);
    const js_false = jsBool(env, false);
    var i: u32 = 0;
    while (i < len) : (i += 1) {
        var k_val: napi_value = null;
        var v_val: napi_value = null;
        _ = napi_get_element(env, args.argv[1], i, &k_val);
        _ = napi_get_element(env, args.argv[2], i, &v_val);
        var key = StrBuf{};
        defer key.deinit();
        var value = StrBuf{};
        defer value.deinit();
        if (!key.read(env, k_val) or !value.read(env, v_val)) {
            if (napi_set_element(env, out, i, js_false) != 0) return null;
            continue;
        }
        const kind = std.enums.fromInt(Kind, kinds[i]) orelse {
            if (napi_set_element(env, out, i, js_false) != 0) return null;
            continue;
        };
        const expires_ms = parseExpires(expires_arr[i]) orelse {
            if (napi_set_element(env, out, i, js_false) != 0) return null;
            continue;
        };
        const ok = engine.setKind(key.slice, value.slice, expires_ms, kind);
        if (napi_set_element(env, out, i, if (ok) js_true else js_false) != 0) return null;
    }
    return out;
}

fn cbSetMany(env: napi_env, info: napi_callback_info) callconv(.c) napi_value {
    var args = Args.load(env, info);
    defer args.release();
    return setManyImpl(env, &args, false);
}

fn cbSetManyEnvelope(env: napi_env, info: napi_callback_info) callconv(.c) napi_value {
    var args = Args.load(env, info);
    defer args.release();
    return setManyImpl(env, &args, true);
}

fn scopeArgs(env: napi_env, args: *Args) ?struct { prefix: []u8, separator: []u8, all: bool } {
    const prefix = readString(env, args.argv[1]) orelse return null;
    const separator = readString(env, args.argv[2]) orelse {
        alloc.free(prefix);
        return null;
    };
    var all_d: f64 = 0;
    if (args.argc > 3 and napi_get_value_double(env, args.argv[3], &all_d) != 0) {
        alloc.free(prefix);
        alloc.free(separator);
        return null;
    }
    if (all_d != 0 and all_d != 1) {
        alloc.free(prefix);
        alloc.free(separator);
        return null;
    }
    return .{ .prefix = prefix, .separator = separator, .all = all_d != 0 };
}

fn cbClear(env: napi_env, info: napi_callback_info) callconv(.c) napi_value {
    var args = Args.load(env, info);
    defer args.release();
    const engine = args.handle(env) orelse return throwErr(env, "beat: engine closed");
    const scope = scopeArgs(env, &args) orelse return throwErr(env, "beat: bad scope");
    defer alloc.free(scope.prefix);
    defer alloc.free(scope.separator);
    engine.clear(scope.prefix, scope.separator, scope.all);
    return jsUndefined(env);
}

/// Returns array of [key, value] pairs (snapshot). With `envelope`,
/// primitive entries come back as envelope objects. A shard index
/// limits the snapshot to one shard.
fn scanImpl(env: napi_env, args: *Args, envelope: bool, shard_index: ?usize) napi_value {
    const engine = args.handle(env) orelse return throwErr(env, "beat: engine closed");
    const scope = scopeArgs(env, args) orelse return throwErr(env, "beat: bad scope");
    defer alloc.free(scope.prefix);
    defer alloc.free(scope.separator);
    const pairs = (if (shard_index) |index|
        engine.scanShard(index, scope.prefix, scope.separator, scope.all)
    else
        engine.scan(scope.prefix, scope.separator, scope.all)) orelse
        return throwErr(env, "beat: out of memory");
    defer Engine.freePairs(pairs);
    const out = jsArray(env, pairs.len);
    if (out == null) return throwErr(env, "beat: out of memory");
    for (pairs, 0..) |pair_data, i| {
        const pair = jsArray(env, 2);
        if (pair == null) return throwErr(env, "beat: out of memory");
        const key = jsString(env, pair_data.key);
        if (key == null) return null;
        if (napi_set_element(env, pair, 0, key) != 0) return null;
        const value = if (envelope and pair_data.kind != .string)
            jsEntry(env, .{ .base = pair_data.value.ptr, .value_len = @intCast(pair_data.value.len), .expires = pair_data.expires, .kind = pair_data.kind, .state = .used })
        else if (envelope)
            jsEntryObject(env, pair_data.value, pair_data.expires)
        else
            jsString(env, pair_data.value);
        if (value == null) return null;
        if (napi_set_element(env, pair, 1, value) != 0) return null;
        if (napi_set_element(env, out, @intCast(i), pair) != 0) return null;
    }
    return out;
}

fn cbScan(env: napi_env, info: napi_callback_info) callconv(.c) napi_value {
    var args = Args.load(env, info);
    defer args.release();
    return scanImpl(env, &args, false, null);
}

fn cbScanEnvelope(env: napi_env, info: napi_callback_info) callconv(.c) napi_value {
    var args = Args.load(env, info);
    defer args.release();
    return scanImpl(env, &args, true, null);
}

fn cbScanShardEnvelope(env: napi_env, info: napi_callback_info) callconv(.c) napi_value {
    var args = Args.load(env, info);
    defer args.release();
    var index_d: f64 = 0;
    if (args.argc <= 4 or napi_get_value_double(env, args.argv[4], &index_d) != 0 or
        !std.math.isFinite(index_d) or @trunc(index_d) != index_d or
        index_d < 0 or index_d > 1024)
        return throwErr(env, "beat: shard must be from 0 to 1024");
    return scanImpl(env, &args, true, @intFromFloat(index_d));
}

fn cbClearExpired(env: napi_env, info: napi_callback_info) callconv(.c) napi_value {
    var args = Args.load(env, info);
    defer args.release();
    const engine = args.handle(env) orelse return throwErr(env, "beat: engine closed");
    engine.clearExpired();
    return jsUndefined(env);
}

fn cbStats(env: napi_env, info: napi_callback_info) callconv(.c) napi_value {
    var args = Args.load(env, info);
    defer args.release();
    const engine = args.handle(env) orelse return throwErr(env, "beat: engine closed");
    var bytes: usize = 0;
    var hits: u64 = 0;
    var misses: u64 = 0;
    var evictions: u64 = 0;
    var retained: usize = 0;
    for (engine.shards) |*shard| {
        shard.mutex.lock();
        bytes += shard.bytes;
        hits += shard.hits;
        misses += shard.misses;
        evictions += shard.evictions;
        retained += shard.retainedBytes();
        shard.mutex.unlock();
    }
    var out: napi_value = null;
    _ = napi_create_object(env, &out);
    _ = napi_set_named_property(env, out, "entries", jsNumber(env, @floatFromInt(engine.count.load(.monotonic))));
    _ = napi_set_named_property(env, out, "bytes", jsNumber(env, @floatFromInt(bytes)));
    _ = napi_set_named_property(env, out, "hits", jsNumber(env, @floatFromInt(hits)));
    _ = napi_set_named_property(env, out, "misses", jsNumber(env, @floatFromInt(misses)));
    _ = napi_set_named_property(env, out, "evictions", jsNumber(env, @floatFromInt(evictions)));
    _ = napi_set_named_property(env, out, "shards", jsNumber(env, @floatFromInt(engine.shards.len)));
    _ = napi_set_named_property(env, out, "retainedBytes", jsNumber(env, @floatFromInt(retained)));
    return out;
}

export fn napi_register_module_v1(env: napi_env, exports: napi_value) napi_value {
    const fns = .{
        .{ "create", &cbCreate },
        .{ "destroy", &cbDestroy },
        .{ "get", &cbGet },
        .{ "getEnvelope", &cbGetEnvelope },
        .{ "setEnvelope", &cbSetEnvelope },
        .{ "setString", &cbSetString },
        .{ "getManyEnvelope", &cbGetManyEnvelope },
        .{ "setManyEnvelope", &cbSetManyEnvelope },
        .{ "setManyFlat", &cbSetManyFlat },
        .{ "scanEnvelope", &cbScanEnvelope },
        .{ "scanShardEnvelope", &cbScanShardEnvelope },
        .{ "set", &cbSet },
        .{ "delete", &cbDelete },
        .{ "has", &cbHas },
        .{ "getMany", &cbGetMany },
        .{ "setMany", &cbSetMany },
        .{ "deleteMany", &cbDeleteMany },
        .{ "hasMany", &cbHasMany },
        .{ "clear", &cbClear },
        .{ "scan", &cbScan },
        .{ "clearExpired", &cbClearExpired },
        .{ "stats", &cbStats },
    };
    inline for (fns) |pair| {
        var f: napi_value = null;
        _ = napi_create_function(env, pair[0], pair[0].len, pair[1], null, &f);
        _ = napi_set_named_property(env, exports, pair[0], f);
    }
    return exports;
}
