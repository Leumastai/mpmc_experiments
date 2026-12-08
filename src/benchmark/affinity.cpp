#include "benchmark/affinity.hpp"

#if defined(__linux__)
#include <pthread.h>
#include <sched.h>
#include <thread>

namespace benchmark {

bool pin_current_thread_to_cpu(size_t cpu_id) {
    const unsigned int total_cpus = std::thread::hardware_concurrency();
    if (total_cpus == 0) {
        return false;
    }

    cpu_set_t cpuset;
    CPU_ZERO(&cpuset);
    CPU_SET(static_cast<int>(cpu_id % total_cpus), &cpuset);

    pthread_t current_thread = pthread_self();
    return pthread_setaffinity_np(current_thread, sizeof(cpu_set_t), &cpuset) == 0;
}

size_t get_num_cpus() {
    unsigned int n = std::thread::hardware_concurrency();
    return n > 0 ? n : 1;
}

} // namespace benchmark

#else

#include <thread>

namespace benchmark {

bool pin_current_thread_to_cpu([[maybe_unused]] size_t cpu_id) {
    return false; // Unsupported on non-Linux platforms
}

size_t get_num_cpus() {
    return std::thread::hardware_concurrency();
}

} // namespace benchmark

#endif
