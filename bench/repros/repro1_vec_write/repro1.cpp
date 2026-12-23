#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <memory>
#include <vector>

__attribute__((noinline))
static std::unique_ptr<double[]> run_uninit(const double* x, size_t n) {
    std::unique_ptr<double[]> out(new double[n]);
    double acc = 0.0;
    for (size_t i = 0; i < n; i++) {
        acc += x[i];
        out[i] = acc;
    }
    return out;
}

int main() {
    const size_t n = 20000000;
    std::vector<double> x(n);
    for (size_t i = 0; i < n; i++) x[i] = double(i % 100) * 0.1;
    auto w = run_uninit(x.data(), n);
    auto t0 = std::chrono::steady_clock::now();
    auto a = run_uninit(x.data(), n);
    auto t1 = std::chrono::steady_clock::now();
    double sum = a[n - 1] + a[n - 1];
    uint64_t bits = 0;
    std::memcpy(&bits, &sum, 8);
    auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(t1 - t0).count();
    std::printf("cpp_uninit_ms=%lld check=%llu\n", (long long)ms, (unsigned long long)bits);
    return 0;
}
