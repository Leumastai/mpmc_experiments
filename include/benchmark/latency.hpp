
#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <vector>

namespace benchmark {
    
    struct LatencyStats {
        uint64_t count{0};
        double min_ns{0};
        double p50_ns{0.0};   // Median
        double p90_ns{0.0};   // 90th percentile
        double p99_ns{0.0};   // 99th percentile (tail latency)
        double p99_9_ns{0.0}; // 99.9th percentile (extreme tail latency)
        double max_ns{0.0};
        double mean_ns{0.0};
    };

    class alignas(64) LatencyCollector {

        private:
            size_t m_max_samples;
            size_t m_total_recorded{0};
            std::vector<uint64_t> m_samples;

            // reducing numerical error when adding sequence of FP numbers -- chaos theory

            double KahanSummation(std::vector<uint64_t>& samples) {
                double sum = 0.0;
                double c = 0.0; // running compensatinos for lost lo-order bits

                for (uint64_t s: samples) {
                    double y = static_cast<double>(s) - c; // apply previous compensation
                    double t = sum + y;
                    c = (t - sum) - y;
                    sum = t;
                }

                return sum;
            }

        public:
            explicit LatencyCollector(size_t max_samples = 100'000)
                : m_max_samples(max_samples) {
                    m_samples.reserve(m_max_samples);
                }

            inline void record(uint64_t latency_ns) noexcept {
                if (m_samples.size() < m_max_samples) {
                    m_samples.push_back(latency_ns);
                } else {
                    // Once capacity is reached, systematically sample 1 in 16 to keep memory fixed
                    ++m_total_recorded;
                    if ((m_total_recorded & 0x0F) == 0) { //if ((m_total_recorded % 16) == 0) {
                        const size_t idx = m_total_recorded % m_max_samples;
                        m_samples[idx] = latency_ns;
                    }
                }
            }

            void merge_from(const LatencyCollector& other) {
                m_samples.insert(m_samples.end(), other.m_samples.begin(), other.m_samples.end());
                m_total_recorded += other.m_total_recorded;
            }

            LatencyStats compute_stats() {
                LatencyStats stats;
                if(m_samples.empty()) { return  stats;}

                std::sort(m_samples.begin(), m_samples.end());
                const size_t n = m_samples.size();
                stats.count = n;
                stats.max_ns = static_cast<double>(m_samples.back());
                stats.min_ns = static_cast<double>(m_samples.front());

                double sum = KahanSummation(m_samples);
                stats.mean_ns = sum / static_cast<double>(n);

                stats.p50_ns = static_cast<double>(m_samples[static_cast<size_t>(n * 0.50)]);
                stats.p90_ns = static_cast<double>(m_samples[static_cast<size_t>(n * 0.90)]);
                stats.p99_ns = static_cast<double>(m_samples[static_cast<size_t>(n * 0.99)]);
                
                const size_t idx_999 = static_cast<size_t>(n * 0.999);
                stats.p99_9_ns = static_cast<double>(m_samples[idx_999 < n ? idx_999 : n - 1]);

                return  stats;
            }
    };
}