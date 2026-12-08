
#pragma once

#include "benchmark/affinity.hpp"
#include "benchmark/latency.hpp"
#include "telemetry/generator.hpp"
#include "telemetry/schema.hpp"
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <chrono>
#include <iostream>
#include <ostream>
#include <iomanip>
#include <string>
#include <thread>
#include <vector>

#if defined(__x86_64__) || defined(_M_X64)
#include <immintrin.h>
#define CPU_PAUSE() _mm_pause()
#else
#define CPU_PAUSE() ((void)0)
#endif


namespace benchmark {
    inline uint64_t current_time_ns() {
        using namespace std::chrono;
        return static_cast<uint64_t>(duration_cast<nanoseconds>(steady_clock::now().time_since_epoch().count()));
    }

    enum class WorkloadType {
        kSteadyStream,
        kBurstySpikes,
        kMicroBatch
    };

    inline const char* to_string(WorkloadType type) noexcept {
        switch (type) {
            case WorkloadType::kBurstySpikes: return "BurstySpikes";
            case WorkloadType::kMicroBatch: return "MicroBatch";
            case WorkloadType::kSteadyStream: return "SteadyStream";
            default:  return "Unknown";
        }
    }

    struct BenchmarkConfig {
        std::string queue_name;
        WorkloadType workload{WorkloadType::kSteadyStream};
        size_t num_producers{1};
        size_t num_consumers{1};
        size_t total_items{500'000};
        size_t batch_size{64};       // For MicroBatch workload
        bool pin_threads{true};      // Pin threads to CPU cores
    };

    struct BenchmarkResult {
        std::string queue_name;
        std::string workload;
        size_t num_producers{0};
        size_t num_consumers{0};
        size_t total_items{0};
        double duration_ms{0.0};
        double throughput_mops{0.0};
        double throughput_mb_s{0.0};
        LatencyStats latency;
        uint64_t sink_checksum{0};
    };

    inline void print_result_header(std::ostream& os = std::cout) {
        os << std::left
        << std::setw(12) << "Queue"
        << std::setw(14) << "Workload"
        << std::setw(8)  << "P : C"
        << std::setw(12) << "Mops/sec"
        << std::setw(12) << "MB/sec"
        << std::setw(10) << "p50 (ns)"
        << std::setw(10) << "p99 (ns)"
        << std::setw(12) << "p99.9 (ns)"
        << "\n";
        os << std::string(90, '-') << "\n";
    }

    inline void print_result_row(const BenchmarkResult& r, std::ostream& os = std::cout) {
        std::string pc = std::to_string(r.num_producers) + " : " + std::to_string(r.num_consumers);
        os << std::left
        << std::setw(12) << r.queue_name
        << std::setw(14) << r.workload
        << std::setw(8)  << pc
        << std::setw(12) << std::fixed << std::setprecision(2) << r.throughput_mops
        << std::setw(12) << std::fixed << std::setprecision(2) << r.throughput_mb_s
        << std::setw(10) << static_cast<uint64_t>(r.latency.p50_ns)
        << std::setw(10) << static_cast<uint64_t>(r.latency.p99_ns)
        << std::setw(12) << static_cast<uint64_t>(r.latency.p99_9_ns)
        << "\n";
    }

    // template benchmark runner
    template <typename QueueType>
    class BenchmarkRunner {
        public:
            static BenchmarkResult run(QueueType& queue, const BenchmarkConfig& cfg) {
                BenchmarkResult result;
                result.queue_name = cfg.queue_name;
                result.workload  = std::to_string(cfg.workload);
                result.num_consumers = cfg.num_consumers;
                result.num_producers = cfg.num_producers;
                result.total_items = cfg.total_items;

                const size_t items_per_producer = cfg.total_items / cfg.num_producers;
                
                std::atomic<bool> start_gate{false}; // making sure all the threads start at the same period.
                std::atomic<size_t> active_producers{cfg.num_producers};

                std::vector<uint64_t> consumer_checksums(cfg.num_consumers, 0); //create a vector of number of num_consumer all valued 0,
                std::vector<size_t> consumer_dequeued(cfg.num_consumers, 0);
                std::vector<LatencyCollector> collectors;

                collectors.reserve(cfg.num_consumers);
                for (size_t i = 0; i < cfg.num_consumers; ++i) {
                    collectors.emplace_back(100'000);
                }

                std::vector<std::thread> producers;
                producers.reserve(cfg.num_producers);

                std::vector<std::thread> consumers;
                consumers.reserve(cfg.num_consumers);

                //generator configuration
                telemetry::GeneratorConfig gen_cfg;
                gen_cfg.total_records = items_per_producer;
                if(cfg.workload == WorkloadType::kBurstySpikes) {
                    gen_cfg.burst_period = 300;
                    gen_cfg.burst_duration = 60;
                } else {
                    gen_cfg.burst_duration = 0; // for steady stream
                }

                //step 1. spawn producer threads
                for (size_t p_id = 0; p_id < cfg.num_producers; ++p_id) {
                    producers.emplace_back([&, p_id]() {
                        if (cfg.pin_threads) {
                            pin_current_thread_to_cpu(p_id);
                        }

                        telemetry::FastTelemetryGenerator generator(gen_cfg, p_id * items_per_producer);
                        telemetry::TelemetryFrame frame{};

                        // synchronized start gate:: all threads wait here untill start gate is released
                        while (!start_gate.load(std::memory_order_relaxed)) {
                            CPU_PAUSE();
                        }

                        if (cfg.workload == WorkloadType::kMicroBatch) {
                            std::vector<telemetry::TelemetryFrame> batch(cfg.batch_size);
                            size_t count = 0;
                            while ((count = generator.next_batch(batch)) > 0) {
                                for (size_t b = 0; b < count; ++b) {
                                    batch[b].timestamp_ns = current_time_ns();
                                    queue.push(batch[b]); //performing std::move in push
                                }
                            }
                        } else {
                            while (generator.next(frame)) {
                                frame.timestamp_ns = current_time_ns();
                                queue.push(frame);
                            }
                        }

                        if (active_producers.fetch_sub(1, std::memory_order_acq_rel) == 1) {
                            queue.shutdown();
                        }
                    });
                }

                // step 2. spawn consumers
                for (size_t c_id = 0; c_id < cfg.num_consumers; ++c_id) {
                    consumers.emplace_back([&, c_id]() { // copy c_id by value so all thread have differnt id
                        if (cfg.pin_threads) {
                            pin_current_thread_to_cpu(cfg.num_producers + c_id);
                        }

                        telemetry::TelemetryFrame frame{};
                        uint64_t local_checksum = 0;
                        size_t dequeued = 0;
                        auto& collector = collectors[c_id];
                        
                        while (!start_gate.load(std::memory_order_relaxed)) {
                            CPU_PAUSE();
                        }

                        while (queue.pop(frame)) {
                            const uint64_t now = current_time_ns();
                            if (now >= frame.timestamp_ns && frame.timestamp_ns > 0) {
                                collector.record(now - frame.timestamp_ns);
                            }
                            local_checksum ^= (frame.seq + frame.payload_bytes + frame.service_id);
                            ++dequeued;
                        }

                        consumer_checksums[c_id] = local_checksum;
                        consumer_dequeued[c_id] = dequeued;

                    });
                }

                // relese teh threads and measure them all
                const auto start_time = std::chrono::steady_clock::now();
                start_gate.store(true, std::memory_order_release);

                for (auto& t: producers) { t.join();}
                for (auto& t: consumers) { t.join();}

                const auto end_time = std::chrono::steady_clock::now();
                const auto duration_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(end_time - start_time).count();
                result.duration_ms = static_cast<double>(duration_ns) / 1e6;

                size_t total_received = 0;
                uint64_t total_checksum = 0;
                LatencyCollector combined_collector(200'000);

                for (size_t i = 0; i < cfg.num_consumers; ++i) {
                    total_received += consumer_dequeued[i];
                    total_checksum ^= consumer_checksums[i];
                    combined_collector.merge_from(collectors[i]);
                }

                result.total_items = total_received;
                result.throughput_mops = (static_cast<double>(total_received) / (static_cast<double>(duration_ns) / 1e9)) / 1e6;
                result.throughput_mb_s = (result.throughput_mops * 1e6 * sizeof(telemetry::TelemetryFrame)) / (1024.0 * 1024.0);
                result.latency = combined_collector.compute_stats();
                result.sink_checksum = total_checksum;

                return result;
            }
    };

}