#pragma once

#include <cstddef>

namespace benchmark {

// ============================================================================
// CPU Core Affinity Pinning
// ============================================================================
// Pins the calling thread to a specific hardware CPU core using Linux
// pthread_setaffinity_np. This prevents the OS scheduler from bouncing
// worker threads between cores, ensuring stable cache locality and repeatable
// nanosecond latency measurements.
// ============================================================================

// Pin calling thread to cpu_id (modulo available hardware threads)
bool pin_current_thread_to_cpu(size_t cpu_id);

// Returns total number of hardware execution threads detected on this machine
size_t get_num_cpus();

}
