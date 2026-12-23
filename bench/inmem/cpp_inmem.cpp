// C++ reference for the bts in-memory kernel benchmark.
//
// Each kernel implements the same algorithm as the bts library function the Blood side calls
// (bench/inmem/blood/src/main.blood), so results are bit-identical and the run prints the same
// FNV-1a hash of the complete result:
//   asof         two-pointer backward as-of merge                      (bts.asof_indices)
//   asof_by      open-addressing key interning of the right keys, probe of the left keys, one
//                global merge keeping the last right row per key        (KeyIndex.build/probe + bts.asof_indices_by)
//   bars         key interning, per-key order check, one pass with per-key running OHLCV state,
//                output ordered by (bucket, key)                       (bts.bars)
//   rolling_sum  block decomposition (suffix + prefix sums), W = 100    (bts.rolling_segments .Sum)
//   rolling_min  van Herk-Gil-Werman, W = 100                          (bts.rolling_segments .Min)
//   groupby      key interning + sum/count/mean/min/max, key order       (bts.group_by)
//
// Build: clang++ -O3 -march=native -std=c++20 -o bench/bin/cpp_inmem bench/inmem/cpp_inmem.cpp
// usage: cpp_inmem KERNEL DIR WARMUP REPS   (same output line as bts_inmem)

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <malloc.h>
#include <memory>
#include <numeric>
#include <string>
#include <vector>

using i64 = int64_t;
using u64 = uint64_t;
using u32 = uint32_t;

static constexpr u64 FNV0 = 14695981039346656037ull;
static constexpr u64 FNV_PRIME = 1099511628211ull;
static constexpr u32 NO_GROUP = 4294967295u;

static inline u64 fnv(u64 h, u64 x) { return (h ^ x) * FNV_PRIME; }
static inline u64 bits(double d) { u64 u; std::memcpy(&u, &d, 8); return u; }

template <class T>
static std::vector<T> load(const std::string& path) {
    FILE* f = std::fopen(path.c_str(), "rb");
    if (!f) { std::fprintf(stderr, "cpp_inmem: cannot read %s\n", path.c_str()); std::exit(1); }
    std::fseek(f, 0, SEEK_END);
    long sz = std::ftell(f);
    std::fseek(f, 0, SEEK_SET);
    std::vector<T> v(static_cast<size_t>(sz) / sizeof(T));
    if (std::fread(v.data(), sizeof(T), v.size(), f) != v.size()) { std::exit(1); }
    std::fclose(f);
    return v;
}

// ---- key interning (same hash, probing and growth policy as src/keys.blood) -------------------

static inline u64 hash_u64(u64 x) {
    u64 h = (x ^ (x >> 30)) * 0xBF58476D1CE4E5B9ull;
    h = (h ^ (h >> 27)) * 0x94D049BB133111EBull;
    return h ^ (h >> 31);
}

struct KeyIndex {
    std::vector<u32> slots;  // gid + 1, 0 = empty
    u64 mask;
    std::vector<u64> hashes;
    std::vector<i64> ints;

    KeyIndex() {
        u64 cap = 16;
        while (cap < 1024 * 2) cap *= 2;
        slots.assign(cap, 0);
        mask = cap - 1;
    }
    size_t len() const { return ints.size(); }

    void grow() {
        u64 cap = (mask + 1) * 2, m = cap - 1;
        std::vector<u32> s(cap, 0);
        for (size_t g = 0; g < hashes.size(); g++) {
            u64 p = hashes[g] & m;
            while (s[p] != 0) p = (p + 1) & m;
            s[p] = static_cast<u32>(g) + 1;
        }
        slots.swap(s);
        mask = m;
    }

    // Intern every key; returns per-row group ids (first-appearance order).
    std::vector<u32> build(const std::vector<i64>& v) {
        std::vector<u32> gids;
        gids.reserve(v.size());
        for (i64 k : v) {
            u64 h = hash_u64(static_cast<u64>(k));
            u64 s = h & mask;
            u32 g;
            for (;;) {
                u32 e = slots[s];
                if (e == 0) {
                    g = static_cast<u32>(ints.size());
                    hashes.push_back(h);
                    ints.push_back(k);
                    slots[s] = g + 1;
                    if (ints.size() * 2 > mask) grow();
                    break;
                }
                if (ints[e - 1] == k) { g = e - 1; break; }
                s = (s + 1) & mask;
            }
            gids.push_back(g);
        }
        return gids;
    }

    std::vector<u32> probe(const std::vector<i64>& v) const {
        std::vector<u32> out;
        out.reserve(v.size());
        for (i64 k : v) {
            u64 s = hash_u64(static_cast<u64>(k)) & mask;
            u32 g;
            for (;;) {
                u32 e = slots[s];
                if (e == 0) { g = NO_GROUP; break; }
                if (ints[e - 1] == k) { g = e - 1; break; }
                s = (s + 1) & mask;
            }
            out.push_back(g);
        }
        return out;
    }

    // Group ids in ascending key order (keys are distinct).
    std::vector<u32> sorted_groups() const {
        std::vector<u32> order(ints.size());
        std::iota(order.begin(), order.end(), 0u);
        std::sort(order.begin(), order.end(), [&](u32 a, u32 b) { return ints[a] < ints[b]; });
        return order;
    }
};

// ---- kernels -----------------------------------------------------------------------------------

static std::vector<i64> asof(const std::vector<i64>& lts, const std::vector<i64>& rts) {
    size_t n = lts.size(), m = rts.size(), j = 0;
    std::vector<i64> out(n, -1);
    for (size_t i = 0; i < n; i++) {
        i64 t = lts[i];
        while (j < m && rts[j] <= t) j++;
        out[i] = static_cast<i64>(j) - 1;
    }
    return out;
}

static std::vector<i64> asof_by(const std::vector<i64>& lts, const std::vector<i64>& lkey,
                                const std::vector<i64>& rts, const std::vector<i64>& rkey) {
    KeyIndex ix;
    std::vector<u32> rg = ix.build(rkey);
    std::vector<u32> lg = ix.probe(lkey);
    size_t n = lts.size(), m = rts.size(), j = 0;
    std::vector<i64> last(ix.len(), -1);
    std::vector<i64> out(n, -1);
    for (size_t i = 0; i < n; i++) {
        u32 g = lg[i];
        if (g == NO_GROUP) continue;
        i64 t = lts[i];
        while (j < m) {
            if (rts[j] > t) break;
            u32 r = rg[j];
            if (r != NO_GROUP) last[r] = static_cast<i64>(j);
            j++;
        }
        out[i] = last[g];
    }
    return out;
}

static inline i64 bucket_start(i64 t, i64 w) {
    i64 r = t % w;
    return r < 0 ? t - (r + w) : t - r;
}

struct Bars {
    std::vector<i64> bucket, key, volume, count;
    std::vector<double> open, high, low, close;
};

static Bars bars(const std::vector<i64>& ts, const std::vector<i64>& key, const std::vector<double>& px,
                 const std::vector<i64>& qty, i64 w) {
    KeyIndex ix;
    std::vector<u32> gids = ix.build(key);
    size_t groups = ix.len(), n = ts.size();
    // Per-key order check (as bts does before every bars run).
    {
        std::vector<i64> lastt(groups, std::numeric_limits<i64>::min());
        for (size_t i = 0; i < n; i++) {
            if (ts[i] < lastt[gids[i]]) { std::fprintf(stderr, "cpp_inmem: unsorted\n"); std::exit(1); }
            lastt[gids[i]] = ts[i];
        }
    }
    std::vector<char> active(groups, 0), has_px(groups, 0), has_v(groups, 0);
    std::vector<i64> cur(groups, 0), vi(groups, 0), cnt(groups, 0);
    std::vector<double> op(groups, 0), hi(groups, 0), lo(groups, 0), cl(groups, 0);
    std::vector<i64> o_bucket, o_vi, o_cnt;
    std::vector<u32> o_gid;
    std::vector<double> o_open, o_high, o_low, o_close;
    auto flush = [&](size_t g) {
        o_bucket.push_back(cur[g]); o_gid.push_back(static_cast<u32>(g));
        o_open.push_back(op[g]); o_high.push_back(hi[g]); o_low.push_back(lo[g]); o_close.push_back(cl[g]);
        o_vi.push_back(vi[g]); o_cnt.push_back(cnt[g]);
    };
    bool overflow = false;
    for (size_t i = 0; i < n; i++) {
        i64 b = bucket_start(ts[i], w);
        u32 g = gids[i];
        if (!active[g] || cur[g] != b) {
            if (active[g]) flush(g);
            active[g] = 1; cur[g] = b; has_px[g] = 0; has_v[g] = 0;
            vi[g] = 0; cnt[g] = 0; op[g] = hi[g] = lo[g] = cl[g] = 0.0;
        }
        cnt[g]++;
        double p = px[i];
        if (!std::isnan(p)) {
            if (has_px[g]) {
                if (p > hi[g]) hi[g] = p;
                if (p < lo[g]) lo[g] = p;
            } else {
                op[g] = hi[g] = lo[g] = p;
                has_px[g] = 1;
            }
            cl[g] = p;
        }
        i64 s;
        overflow |= __builtin_add_overflow(vi[g], qty[i], &s);
        vi[g] = s;
        has_v[g] = 1;
    }
    if (overflow) { std::fprintf(stderr, "cpp_inmem: volume overflow\n"); std::exit(1); }
    for (size_t g = 0; g < groups; g++) if (active[g]) flush(g);
    std::vector<u32> order = ix.sorted_groups();
    std::vector<u32> rank(groups);
    for (size_t r = 0; r < order.size(); r++) rank[order[r]] = static_cast<u32>(r);
    size_t k = o_bucket.size();
    std::vector<u64> perm(k);
    std::iota(perm.begin(), perm.end(), 0ull);
    std::sort(perm.begin(), perm.end(), [&](u64 a, u64 b) {
        if (o_bucket[a] != o_bucket[b]) return o_bucket[a] < o_bucket[b];
        return rank[o_gid[a]] < rank[o_gid[b]];
    });
    Bars out;
    out.bucket.reserve(k); out.key.reserve(k); out.volume.reserve(k); out.count.reserve(k);
    out.open.reserve(k); out.high.reserve(k); out.low.reserve(k); out.close.reserve(k);
    for (u64 p : perm) {
        out.bucket.push_back(o_bucket[p]); out.key.push_back(ix.ints[o_gid[p]]);
        out.open.push_back(o_open[p]); out.high.push_back(o_high[p]);
        out.low.push_back(o_low[p]); out.close.push_back(o_close[p]);
        out.volume.push_back(o_vi[p]); out.count.push_back(o_cnt[p]);
    }
    return out;
}

static inline size_t block_end(size_t bs, size_t b, size_t w) { return b - bs > w ? bs + w : b; }

static void vhgw_min(const double* x, size_t a, size_t b, size_t w, double* suf, double* out) {
    for (size_t bs = a; bs < b;) {
        size_t be = block_end(bs, b, w);
        double m = INFINITY;
        for (size_t k = be; k > bs;) {
            k--;
            double v = x[k];
            if (v < m) m = v;
            suf[k] = m;
        }
        bs = be;
    }
    size_t first_end = block_end(a, b, w);
    double pre = INFINITY;
    for (size_t i = a; i < first_end; i++) {
        double v = x[i];
        if (v < pre) pre = v;
        out[i] = pre;
    }
    for (size_t bs = first_end; bs < b;) {
        size_t be = block_end(bs, b, w);
        pre = INFINITY;
        for (size_t i = bs; i < be; i++) {
            double v = x[i];
            if (v < pre) pre = v;
            double s = suf[i + 1 - w];
            out[i] = s < pre ? s : pre;
        }
        bs = be;
    }
}

static void block_sum(const double* x, size_t a, size_t b, size_t w, double* suf, double* out) {
    for (size_t bs = a; bs < b;) {
        size_t be = block_end(bs, b, w);
        double s = 0.0;
        for (size_t k = be; k > bs;) {
            k--;
            s += x[k];
            suf[k] = s;
        }
        bs = be;
    }
    size_t first_end = block_end(a, b, w);
    double pre = 0.0;
    for (size_t i = a; i < first_end; i++) {
        pre += x[i];
        out[i] = pre;
    }
    for (size_t bs = first_end; bs < b;) {
        size_t be = block_end(bs, b, w);
        size_t split = be == bs + w ? be - 1 : be;
        pre = 0.0;
        for (size_t i = bs; i < split; i++) {
            pre += x[i];
            out[i] = suf[i + 1 - w] + pre;
        }
        if (split < be) {
            pre += x[split];
            out[split] = pre;
        }
        bs = be;
    }
}

// Rolling op over one segment [0, n), min_periods = 1, NaN-free fast path (as bts takes here).
static std::unique_ptr<double[]> rolling(const std::vector<double>& x, size_t w, bool is_min) {
    size_t n = x.size();
    for (double v : x) {
        if (std::isnan(v)) { std::fprintf(stderr, "cpp_inmem: NaN input not supported\n"); std::exit(1); }
    }
    // Every slot is written by the kernel: skip zero-filling (malloc, not vector(n, 0.0)).
    std::unique_ptr<double[]> out(new double[n]), suf(new double[n]);
    if (is_min) vhgw_min(x.data(), 0, n, w, suf.get(), out.get());
    else block_sum(x.data(), 0, n, w, suf.get(), out.get());
    return out;
}

struct GroupBy {
    std::vector<i64> key, count;
    std::vector<double> sum, mean, min, max;
};

static GroupBy groupby(const std::vector<i64>& key, const std::vector<double>& v) {
    KeyIndex ix;
    std::vector<u32> gids = ix.build(key);
    size_t groups = ix.len();
    std::vector<i64> cnt(groups, 0);
    std::vector<double> sum(groups, 0.0), mn(groups, INFINITY), mx(groups, -INFINITY);
    for (size_t i = 0; i < v.size(); i++) {
        double x = v[i];
        if (std::isnan(x)) continue;
        u32 g = gids[i];
        cnt[g]++;
        sum[g] += x;
        if (x < mn[g]) mn[g] = x;
        if (x > mx[g]) mx[g] = x;
    }
    GroupBy out;
    for (u32 g : ix.sorted_groups()) {
        out.key.push_back(ix.ints[g]);
        out.count.push_back(cnt[g]);
        out.sum.push_back(sum[g]);
        out.mean.push_back(cnt[g] > 0 ? sum[g] / static_cast<double>(cnt[g]) : 0.0);
        out.min.push_back(mn[g]);
        out.max.push_back(mx[g]);
    }
    return out;
}

// ---- hashing (same order as bts_inmem: column-major, output column order) ----------------------

static u64 hash_i(u64 h, const std::vector<i64>& v) { for (i64 x : v) h = fnv(h, static_cast<u64>(x)); return h; }
static u64 hash_f(u64 h, const std::vector<double>& v) { for (double x : v) h = fnv(h, bits(x)); return h; }

int main(int argc, char** argv) {
    if (argc < 5) { std::fprintf(stderr, "usage: cpp_inmem KERNEL DIR WARMUP REPS\n"); return 2; }
    // Keep freed blocks in the heap instead of returning them to the OS, so repeated runs reuse
    // already-faulted pages (as Blood's allocator does) rather than paying fresh mmap page faults.
    mallopt(M_MMAP_THRESHOLD, 1 << 30);
    mallopt(M_TRIM_THRESHOLD, 1 << 30);
    mallopt(M_TOP_PAD, 64 << 20);
    std::string kernel = argv[1], dir = argv[2];
    int warmup = std::atoi(argv[3]), reps = std::atoi(argv[4]);
    auto lts = load<i64>(dir + "/trades_ts.i64");
    auto lkey = load<i64>(dir + "/trades_sym_id.i64");
    auto px = load<double>(dir + "/trades_px.f64");
    auto qty = load<i64>(dir + "/trades_qty.i64");
    auto rts = load<i64>(dir + "/quotes_ts.i64");
    auto rkey = load<i64>(dir + "/quotes_sym_id.i64");
    const i64 minute_us = 60'000'000;

    std::vector<u64> times;
    u64 check = 0;
    for (int k = 0; k < warmup + reps; k++) {
        auto t0 = std::chrono::steady_clock::now();
        u64 h;
        std::chrono::steady_clock::time_point t1;
        if (kernel == "asof") {
            auto r = asof(lts, rts);
            t1 = std::chrono::steady_clock::now();
            h = hash_i(FNV0, r);
        } else if (kernel == "asof_by") {
            auto r = asof_by(lts, lkey, rts, rkey);
            t1 = std::chrono::steady_clock::now();
            h = hash_i(FNV0, r);
        } else if (kernel == "bars") {
            auto r = bars(lts, lkey, px, qty, minute_us);
            t1 = std::chrono::steady_clock::now();
            h = hash_i(FNV0, r.bucket); h = hash_i(h, r.key);
            h = hash_f(h, r.open); h = hash_f(h, r.high); h = hash_f(h, r.low); h = hash_f(h, r.close);
            h = hash_i(h, r.volume); h = hash_i(h, r.count);
        } else if (kernel == "rolling_sum" || kernel == "rolling_min") {
            auto r = rolling(px, 100, kernel == "rolling_min");
            t1 = std::chrono::steady_clock::now();
            h = FNV0;
            for (size_t i = 0; i < px.size(); i++) h = fnv(h, bits(r[i]));
        } else if (kernel == "groupby") {
            auto r = groupby(lkey, px);
            t1 = std::chrono::steady_clock::now();
            h = hash_i(FNV0, r.key); h = hash_f(h, r.sum); h = hash_i(h, r.count);
            h = hash_f(h, r.mean); h = hash_f(h, r.min); h = hash_f(h, r.max);
        } else {
            std::fprintf(stderr, "cpp_inmem: unknown kernel '%s'\n", kernel.c_str());
            return 2;
        }
        if (k > 0 && h != check) { std::fprintf(stderr, "cpp_inmem: result hash changed\n"); return 1; }
        check = h;
        if (k >= warmup) times.push_back(static_cast<u64>(std::chrono::duration_cast<std::chrono::nanoseconds>(t1 - t0).count()));
    }
    std::printf("kernel=%s n=%zu check=%llu times_ns=", kernel.c_str(), lts.size(), static_cast<unsigned long long>(check));
    for (size_t i = 0; i < times.size(); i++) std::printf(i ? ",%llu" : "%llu", static_cast<unsigned long long>(times[i]));
    std::printf("\n");
    return 0;
}
