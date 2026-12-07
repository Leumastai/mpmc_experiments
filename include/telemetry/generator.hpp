
#pragma once

#include "schema.hpp"
#include <cstddef>
#include <cstdint>
#include <random>
#include <span>
#include <vector>


namespace telemetry {
    struct GeneratorConfig {
        uint64_t seed{42};
        size_t total_records{100'000};
        double poison_rate{0.015};        // ~1.5% marked as poison
        size_t burst_period{500};         // spike every 500 records
        size_t burst_duration{75};        // length of spike window
    };

    class FastTelemetryGenerator {
        private:
            GeneratorConfig m_config;
            uint64_t m_seq{0};
            std::mt19937_64 m_rng;
            std::uniform_real_distribution<double> m_unit_dist{0.0, 1.0};

        public:
            explicit FastTelemetryGenerator(GeneratorConfig config = {}, uint64_t stream_offset = 0);

            bool next(TelemetryFrame& frame); // generate next data for a single frame; streaming mode; tur if generated
            size_t next_batch(std::span<TelemetryFrame> output_batch); //fills a pre-allocated span with frames (Micro-Batch Mode)

            void reset(uint64_t stream_offset = 0);

            [[nodiscard]] size_t total_records() const noexcept { return m_config.total_records;}
            [[nodiscard]] uint64_t current_seq() const noexcept { return m_seq;}
    };

    std::vector<TelemetryFrame> pregenerate_dataset(const GeneratorConfig& config);
        
}