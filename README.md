
## Technical Performance Benchmark of Three High-Concurrency Bounded Queuing Architecture

**Target Hardware:** Intel(R) Core(TM) i7-13620H (10 Cores, 16 Hardware Execution Threads)  
**Operating System:** Linux x86_64 (Kernel 6.16)  
**Compiler:** GCC 16.2.1 (-std=c++20, -O3, -march=native, -pthread)  


---

### Summary

This experiment evaluates the performance characteristics, scalability limits, and latency profiles of three concurrent bounded queue architectures processing high-throughput telemetry streams:
1. **SPSC Lock-Free Ring Buffer (`SPSCRing`)**: Single Producer, Single Consumer lock-free circular queue utilizing acquire/release memory semantics, cache-line isolation, and local cached index tracking.
2. **MPMC Lock-Free Ring Buffer (`MPMCRing`)**: Multi-Producer, Multi-Consumer lock-free circular queue based on Dmitry Vyukov's turn/sequence-number algorithm with exponential CPU pause backoff.
3. **MPMC Lock-Based Queue (`MPMCLockBasedQueue`)**: Fixed-capacity circular queue synchronized via `std::mutex` and two `std::condition_variable` primitives with an explicit shutdown protocol.

#### Key Highlights:
* **Throughput Dominance**: The lock-free MPMC queue sustained **12.58 to 22.09 Million operations/sec (768 to 1,348 MB/s)**, outperforming the lock-based queue by up to **9.6x**.
* **Lock Convoy Collapse**: Under high symmetric contention (8 Producers, 8 Consumers, 16 threads), the lock-based queue collapsed from 4.43 Mops/s down to **1.31 Mops/s** (a 70% throughput drop) due to kernel context-switching and mutex lock convoying.
* **Ultra-Low Latency**: In the single-lane baseline (1P:1C), lock-free queues achieved a median transfer latency of **49–56 nanoseconds**, compared to **675 nanoseconds** for the lock-based queue (a **13.7x reduction in median latency**).
* **Zero Data Races**: All three implementations passed multi-threaded validation under LLVM/GCC **ThreadSanitizer (`-fsanitize=thread`)** with zero race conditions.

#### Take-aways:
1. **For Point-to-Point Pipelines (1 Producer -> 1 Consumer)**:
   * **Always select `SPSCRing`**. It has zero atomic Read-Modify-Write instructions (no CAS), relying purely on load/store with acquire/release memory orders. It achieves the lowest latency profile (56 ns p50, 870 ns p99).
2. **For General High-Throughput Ingestion (Log Aggregators, Telemetry Sinks)**:
   * **Select `MPMCRing` (Vyukov Lock-Free)**. It sustains >12.5 Mops/s even under maximal 16-thread contention and handles burst spikes without degrading.
3. **Use Lock-Based Queues (`MPMCLockBasedQueue`)**:
   * Lock-based queues should be reserved for low-frequency workloads where idle threads must not consume CPU cycles (i.e. where CPU power saving is prioritized over microsecond latency), or when **batch processing** is employed to amortize mutex acquisition costs.

---
To reproduce these experiments and regenerate the charts on **any Linux system**, run the following:

```bash
# 1. Run all unit tests
make test

# 2. Verify zero data races with ThreadSanitizer
make test-tsan

# 3. Run full benchmark suite (outputs results/*.csv and results/*.json)
make bench

# 4. Generate visualization charts
make plot
```

