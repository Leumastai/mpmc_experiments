
#include <cstdint>
#include "telemetry/generator.hpp"

namespace telemetry {

    // fixed geenrator message
    constexpr const char* kMessages[] = { // constexpr holding the pointer while const holding the value the pointer is pointing to.. a rare case of using constexp and const together
        "batch processed",
        "connection pool checkout",
        "retry scheduled",
        "schema check passed",
        "downstream timeout warning"
    };

    FastTelemetryGenerator::FastTelemetryGenerator(GeneratorConfig config, uint64_t stream_offset)
        : m_config{config}, 
        m_seq{stream_offset},
        m_rng{config.seed + stream_offset} {}

    bool FastTelemetryGenerator::next(TelemetryFrame& frame) {
        if (m_seq >= m_config.total_records) { return false; }

        const uint64_t current_seq = m_seq++;
        const bool in_burst = (m_config.burst_period > 0) && 
                                ((current_seq % m_config.burst_period) < m_config.burst_duration);
        frame.seq = current_seq;
        frame.timestamp_ns = 0; // stamped at push time
        frame.service_id = static_cast<uint32_t>(m_rng() % static_cast<uint32_t>(ServiceId::kCount));
        
        const bool is_poison = (m_unit_dist(m_rng) < m_config.poison_rate);
        frame.flags = 0;
        if (in_burst)   frame.flags |= TelemetryFrame::kFlagBurst;
        if (is_poison)  frame.flags |= TelemetryFrame::kFlagPoison;

        //log level selection: during bursts, increase WARN probability 
        if (in_burst && m_unit_dist(m_rng) < 0.35) {
            frame.level = static_cast<uint32_t>(LogLevel::kWarn);
        } else {
            frame.level = static_cast<uint32_t>(m_rng() % 3);
        }

        // latency & payload byte simulation
        if (in_burst) {
            frame.latency_ms = static_cast<float>(45.0 + m_unit_dist(m_rng) * (420.0 - 45.0));
            frame.payload_bytes = static_cast<uint32_t>(256 + (m_rng() % (16384 - 256)));
        } else {
            frame.latency_ms = static_cast<float>(1.2 + m_unit_dist(m_rng) * (85.0 - 1.2));
            frame.payload_bytes = static_cast<uint32_t>(256 + (m_rng() % (4096 - 256)));
        }
    
        // set fixed-size inline message
        frame.set_message(kMessages[m_rng() % 5]);
        return true;
    }

    size_t FastTelemetryGenerator::next_batch(std::span<TelemetryFrame> output_batch) {
        size_t count = 0;
        for (auto& slot : output_batch) {
            if (!next(slot)) { break;}
            ++count;
        }
        return count;
    }

    void FastTelemetryGenerator::reset(uint64_t stream_offset) {
        m_seq = stream_offset;
        m_rng.seed(m_config.seed + stream_offset);
    }
    
    std::vector<TelemetryFrame> pregenerate_dataset(const GeneratorConfig& config) {
        std::vector<TelemetryFrame> dataset;
        dataset.resize(config.total_records);
    
        FastTelemetryGenerator gen(config);
        for (size_t i = 0; i < config.total_records; ++i) {
            gen.next(dataset[i]);
        }
        return dataset;
    }
}