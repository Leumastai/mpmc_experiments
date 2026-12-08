#include "benchmark/queue_benchmark.hpp"
#include "queues/spsc_ring_queue.hpp"
#include "queues/mpmc_ring_queue.hpp"
#include "queues/mpmc_lock_based_queue.hpp"
#include <fstream>
#include <iostream>
#include <vector>

namespace {

constexpr size_t kQueueCapacity = 4096;
constexpr size_t kItemsStandard  = 500'000;

void export_csv(const std::string& filepath, const std::vector<benchmark::BenchmarkResult>& results) {
    std::ofstream out(filepath);
    if (!out.is_open()) {
        std::cerr << "Failed to open CSV export path: " << filepath << "\n";
        return;
    }

    out << "queue,workload,producers,consumers,total_items,duration_ms,throughput_mops,throughput_mb_s,"
        << "p50_ns,p90_ns,p99_ns,p99_9_ns,mean_ns,max_ns\n";

    for (const auto& r : results) {
        out << r.queue_name << ","
            << r.workload << ","
            << r.num_producers << ","
            << r.num_consumers << ","
            << r.total_items << ","
            << r.duration_ms << ","
            << r.throughput_mops << ","
            << r.throughput_mb_s << ","
            << r.latency.p50_ns << ","
            << r.latency.p90_ns << ","
            << r.latency.p99_ns << ","
            << r.latency.p99_9_ns << ","
            << r.latency.mean_ns << ","
            << r.latency.max_ns << "\n";
    }
    std::cout << "[INFO] Results exported to " << filepath << "\n";
}

void export_json(const std::string& filepath, const std::vector<benchmark::BenchmarkResult>& results) {
    std::ofstream out(filepath);
    if (!out.is_open()) return;

    out << "[\n";
    for (size_t i = 0; i < results.size(); ++i) {
        const auto& r = results[i];
        out << "  {\n"
            << "    \"queue\": \"" << r.queue_name << "\",\n"
            << "    \"workload\": \"" << r.workload << "\",\n"
            << "    \"producers\": " << r.num_producers << ",\n"
            << "    \"consumers\": " << r.num_consumers << ",\n"
            << "    \"total_items\": " << r.total_items << ",\n"
            << "    \"duration_ms\": " << r.duration_ms << ",\n"
            << "    \"throughput_mops\": " << r.throughput_mops << ",\n"
            << "    \"throughput_mb_s\": " << r.throughput_mb_s << ",\n"
            << "    \"p50_ns\": " << r.latency.p50_ns << ",\n"
            << "    \"p90_ns\": " << r.latency.p90_ns << ",\n"
            << "    \"p99_ns\": " << r.latency.p99_ns << ",\n"
            << "    \"p99_9_ns\": " << r.latency.p99_9_ns << ",\n"
            << "    \"mean_ns\": " << r.latency.mean_ns << ",\n"
            << "    \"max_ns\": " << r.latency.max_ns << "\n"
            << "  }" << (i + 1 < results.size() ? "," : "") << "\n";
    }
    out << "]\n";
    std::cout << "[INFO] Results exported to " << filepath << "\n";
}

} // namespace

int main() {
    std::cout << "================================================================================\n";
    std::cout << "       LOW-LEVEL HIGH-PERFORMANCE QUEUE BENCHMARK & EXPERIMENT HARNESS          \n";
    std::cout << "  Testing: SPSC Lock-Free vs MPMC Lock-Free (Vyukov) vs MPMC Lock-Based         \n";
    std::cout << "  Platform: " << benchmark::get_num_cpus() << " hardware CPU execution threads detected\n";
    std::cout << "================================================================================\n\n";

    std::vector<benchmark::BenchmarkResult> all_results;

    auto run_suite = [&](std::string_view section_title, auto&& execute_fn) {
        std::cout << "\n>>> " << section_title << " <<<\n";
        benchmark::print_result_header();
        execute_fn();
    };

    // -------------------------------------------------------------------------
    // 1. Single-Lane Baseline (1P : 1C)
    // -------------------------------------------------------------------------
    run_suite("REGIME 1: Single-Lane Baseline (1P : 1C) - Hardware Ceiling", [&]() {
        // SPSC Lock-Free
        {
            queues::SPSCRing<telemetry::TelemetryFrame, kQueueCapacity> queue;
            benchmark::BenchmarkConfig cfg{
                .queue_name = "SPSC_LF",
                .workload = benchmark::WorkloadType::kSteadyStream,
                .num_producers = 1,
                .num_consumers = 1,
                .total_items = kItemsStandard
            };
            auto res = benchmark::BenchmarkRunner<decltype(queue)>::run(queue, cfg);
            benchmark::print_result_row(res);
            all_results.push_back(res);
        }

        // MPMC Lock-Free (Vyukov)
        {
            queues::MPMCRing<telemetry::TelemetryFrame, kQueueCapacity> queue;
            benchmark::BenchmarkConfig cfg{
                .queue_name = "MPMC_LF",
                .workload = benchmark::WorkloadType::kSteadyStream,
                .num_producers = 1,
                .num_consumers = 1,
                .total_items = kItemsStandard
            };
            auto res = benchmark::BenchmarkRunner<decltype(queue)>::run(queue, cfg);
            benchmark::print_result_row(res);
            all_results.push_back(res);
        }

        // MPMC Lock-Based
        {
            queues::MPMCLockBasedQueue<telemetry::TelemetryFrame, kQueueCapacity> queue;
            benchmark::BenchmarkConfig cfg{
                .queue_name = "MPMC_LB",
                .workload = benchmark::WorkloadType::kSteadyStream,
                .num_producers = 1,
                .num_consumers = 1,
                .total_items = kItemsStandard
            };
            auto res = benchmark::BenchmarkRunner<decltype(queue)>::run(queue, cfg);
            benchmark::print_result_row(res);
            all_results.push_back(res);
        }
    });

    // -------------------------------------------------------------------------
    // 2. Workload Dynamics (Steady Stream vs Bursty Spikes vs Micro-Batch)
    // -------------------------------------------------------------------------
    run_suite("REGIME 2: Workload Sensitivity (2P : 2C - Steady vs Bursty vs Batch)", [&]() {
        const std::vector<benchmark::WorkloadType> workloads = {
            benchmark::WorkloadType::kSteadyStream,
            benchmark::WorkloadType::kBurstySpikes,
            benchmark::WorkloadType::kMicroBatch
        };

        for (auto w : workloads) {
            // MPMC Lock-Free
            {
                queues::MPMCRing<telemetry::TelemetryFrame, kQueueCapacity> queue;
                benchmark::BenchmarkConfig cfg{
                    .queue_name = "MPMC_LF",
                    .workload = w,
                    .num_producers = 2,
                    .num_consumers = 2,
                    .total_items = kItemsStandard,
                    .batch_size = 64
                };
                auto res = benchmark::BenchmarkRunner<decltype(queue)>::run(queue, cfg);
                benchmark::print_result_row(res);
                all_results.push_back(res);
            }
            // MPMC Lock-Based
            {
                queues::MPMCLockBasedQueue<telemetry::TelemetryFrame, kQueueCapacity> queue;
                benchmark::BenchmarkConfig cfg{
                    .queue_name = "MPMC_LB",
                    .workload = w,
                    .num_producers = 2,
                    .num_consumers = 2,
                    .total_items = kItemsStandard,
                    .batch_size = 64
                };
                auto res = benchmark::BenchmarkRunner<decltype(queue)>::run(queue, cfg);
                benchmark::print_result_row(res);
                all_results.push_back(res);
            }
        }
    });

    // -------------------------------------------------------------------------
    // 3. High-Contention Fan-In (Many Producers -> Few Consumers)
    // -------------------------------------------------------------------------
    run_suite("REGIME 3: High-Contention Fan-In (Producer Ingest Bottleneck)", [&]() {
        const std::vector<std::pair<size_t, size_t>> fan_in_configs = {
            {4, 1},
            {8, 2}
        };

        for (const auto& [p, c] : fan_in_configs) {
            // MPMC Lock-Free
            {
                queues::MPMCRing<telemetry::TelemetryFrame, kQueueCapacity> queue;
                benchmark::BenchmarkConfig cfg{
                    .queue_name = "MPMC_LF",
                    .workload = benchmark::WorkloadType::kSteadyStream,
                    .num_producers = p,
                    .num_consumers = c,
                    .total_items = kItemsStandard
                };
                auto res = benchmark::BenchmarkRunner<decltype(queue)>::run(queue, cfg);
                benchmark::print_result_row(res);
                all_results.push_back(res);
            }
            // MPMC Lock-Based
            {
                queues::MPMCLockBasedQueue<telemetry::TelemetryFrame, kQueueCapacity> queue;
                benchmark::BenchmarkConfig cfg{
                    .queue_name = "MPMC_LB",
                    .workload = benchmark::WorkloadType::kSteadyStream,
                    .num_producers = p,
                    .num_consumers = c,
                    .total_items = kItemsStandard
                };
                auto res = benchmark::BenchmarkRunner<decltype(queue)>::run(queue, cfg);
                benchmark::print_result_row(res);
                all_results.push_back(res);
            }
        }
    });

    // -------------------------------------------------------------------------
    // 4. High-Contention Fan-Out (Few Producers -> Many Consumers)
    // -------------------------------------------------------------------------
    run_suite("REGIME 4: High-Contention Fan-Out (Worker Pool Bottleneck)", [&]() {
        const std::vector<std::pair<size_t, size_t>> fan_out_configs = {
            {1, 4},
            {2, 8}
        };

        for (const auto& [p, c] : fan_out_configs) {
            // MPMC Lock-Free
            {
                queues::MPMCRing<telemetry::TelemetryFrame, kQueueCapacity> queue;
                benchmark::BenchmarkConfig cfg{
                    .queue_name = "MPMC_LF",
                    .workload = benchmark::WorkloadType::kSteadyStream,
                    .num_producers = p,
                    .num_consumers = c,
                    .total_items = kItemsStandard
                };
                auto res = benchmark::BenchmarkRunner<decltype(queue)>::run(queue, cfg);
                benchmark::print_result_row(res);
                all_results.push_back(res);
            }
            // MPMC Lock-Based
            {
                queues::MPMCLockBasedQueue<telemetry::TelemetryFrame, kQueueCapacity> queue;
                benchmark::BenchmarkConfig cfg{
                    .queue_name = "MPMC_LB",
                    .workload = benchmark::WorkloadType::kSteadyStream,
                    .num_producers = p,
                    .num_consumers = c,
                    .total_items = kItemsStandard
                };
                auto res = benchmark::BenchmarkRunner<decltype(queue)>::run(queue, cfg);
                benchmark::print_result_row(res);
                all_results.push_back(res);
            }
        }
    });

    // -------------------------------------------------------------------------
    // 5. Symmetric Scaling Sweep (2P:2C, 4P:4C, 6P:6C, 8P:8C)
    // -------------------------------------------------------------------------
    run_suite("REGIME 5: Symmetric Scaling Across Hardware Threads", [&]() {
        const std::vector<size_t> thread_counts = {2, 4, 6, 8};

        for (size_t t : thread_counts) {
            // MPMC Lock-Free
            {
                queues::MPMCRing<telemetry::TelemetryFrame, kQueueCapacity> queue;
                benchmark::BenchmarkConfig cfg{
                    .queue_name = "MPMC_LF",
                    .workload = benchmark::WorkloadType::kSteadyStream,
                    .num_producers = t,
                    .num_consumers = t,
                    .total_items = kItemsStandard
                };
                auto res = benchmark::BenchmarkRunner<decltype(queue)>::run(queue, cfg);
                benchmark::print_result_row(res);
                all_results.push_back(res);
            }
            // MPMC Lock-Based
            {
                queues::MPMCLockBasedQueue<telemetry::TelemetryFrame, kQueueCapacity> queue;
                benchmark::BenchmarkConfig cfg{
                    .queue_name = "MPMC_LB",
                    .workload = benchmark::WorkloadType::kSteadyStream,
                    .num_producers = t,
                    .num_consumers = t,
                    .total_items = kItemsStandard
                };
                auto res = benchmark::BenchmarkRunner<decltype(queue)>::run(queue, cfg);
                benchmark::print_result_row(res);
                all_results.push_back(res);
            }
        }
    });

    // Export output
    export_csv("results/benchmark_results.csv", all_results);
    export_json("results/benchmark_results.json", all_results);

    std::cout << "\n[SUCCESS] Benchmark suite completed successfully.\n";
    return 0;
}
