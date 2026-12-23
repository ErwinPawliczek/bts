#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <vector>

struct Acc {
    int64_t cnt;
    double sum, hi, lo, last;
};

__attribute__((noinline))
static std::vector<Acc> run_accum(const uint32_t* gids, const double* px, size_t n, size_t groups) {
    std::vector<Acc> accs(groups, Acc{0, 0.0, -1e300, 1e300, 0.0});
    for (size_t i = 0; i < n; i++) {
        Acc& a = accs[gids[i]];
        double p = px[i];
        a.cnt += 1;
        a.sum += p;
        if (p > a.hi) a.hi = p;
        if (p < a.lo) a.lo = p;
        a.last = p;
    }
    return accs;
}

int main() {
    const size_t n = 20000000, groups = 1000;
    std::vector<uint32_t> gids(n);
    std::vector<double> px(n);
    for (size_t i = 0; i < n; i++) {
        gids[i] = uint32_t(i % groups);
        px[i] = double(i % 1000) * 0.25;
    }
    auto w = run_accum(gids.data(), px.data(), n, groups);
    auto t0 = std::chrono::steady_clock::now();
    auto a = run_accum(gids.data(), px.data(), n, groups);
    auto t1 = std::chrono::steady_clock::now();
    uint64_t bits = 0;
    std::memcpy(&bits, &a[0].sum, 8);
    auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(t1 - t0).count();
    std::printf("cpp_ms=%lld sum0=%llu\n", (long long)ms, (unsigned long long)bits);
    return 0;
}
