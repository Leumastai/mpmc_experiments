#include "telemetry/schema.hpp"
#include "telemetry/generator.hpp"
#include <cassert>
#include <cmath>
#include <iostream>
#include <vector>

void test_streaming_generation() {
    std::cout << "[Test 1] Streaming Generation & Deterministic PRNG...\n";
    telemetry::GeneratorConfig cfg;
    cfg.seed = 42;
    cfg.total_records = 10'000;
    cfg.burst_period = 500;
    cfg.burst_duration = 75;
    cfg.poison_rate = 0.02;

    telemetry::FastTelemetryGenerator gen1(cfg);
    telemetry::FastTelemetryGenerator gen2(cfg);

    telemetry::TelemetryFrame f1{};
    telemetry::TelemetryFrame f2{};

    size_t burst_count = 0;
    size_t poison_count = 0;

    for (size_t i = 0; i < cfg.total_records; ++i) {
        bool ok1 = gen1.next(f1);
        bool ok2 = gen2.next(f2);
        assert(ok1 && ok2);

        // Verify deterministic reproduction
        assert(f1.seq == i);
        assert(f2.seq == i);
        assert(f1.service_id == f2.service_id);
        assert(f1.level == f2.level);
        assert(f1.flags == f2.flags);
        assert(f1.payload_bytes == f2.payload_bytes);

        if (f1.flags & telemetry::TelemetryFrame::kFlagBurst) {
            ++burst_count;
        }
        if (f1.flags & telemetry::TelemetryFrame::kFlagPoison) {
            ++poison_count;
        }
    }

    // Generator should report done after total_records
    assert(!gen1.next(f1));
    assert(!gen2.next(f2));

    // Expected bursts: in 10,000 records with period 500 and duration 75 -> 20 burst windows * 75 = 1,500
    assert(burst_count == 1500);

    // Expected poison: ~2% of 10,000 = ~200 (allow standard statistical fluctuation [150, 250])
    assert(poison_count >= 150 && poison_count <= 250);

    std::cout << "  -> Generated 10,000 records deterministically!\n";
    std::cout << "  -> Burst records: " << burst_count << " (exact 15%)\n";
    std::cout << "  -> Poison records: " << poison_count << " (~2.0%)\n";
    std::cout << "  -> Streaming test passed!\n";
}

void test_batch_generation() {
    std::cout << "[Test 2] Micro-Batch Generation (std::span chunks of 64)...\n";
    telemetry::GeneratorConfig cfg;
    cfg.seed = 123;
    cfg.total_records = 1'000;

    telemetry::FastTelemetryGenerator gen(cfg);
    std::vector<telemetry::TelemetryFrame> batch(64);

    size_t total_generated = 0;
    while (true) {
        size_t count = gen.next_batch(batch);
        if (count == 0) break;
        total_generated += count;
        // Verify frames in this batch
        for (size_t i = 0; i < count; ++i) {
            assert(batch[i].service_id < static_cast<uint32_t>(telemetry::ServiceId::kCount));
        }
    }

    assert(total_generated == cfg.total_records);
    std::cout << "  -> Batch generation passed! Total: " << total_generated << " items.\n";
}

void test_pregenerate_dataset() {
    std::cout << "[Test 3] Pre-generate Dataset in Memory...\n";
    telemetry::GeneratorConfig cfg;
    cfg.seed = 999;
    cfg.total_records = 5'000;

    std::vector<telemetry::TelemetryFrame> dataset = telemetry::pregenerate_dataset(cfg);
    assert(dataset.size() == cfg.total_records);

    for (size_t i = 0; i < dataset.size(); ++i) {
        assert(dataset[i].seq == i);
    }
    std::cout << "  -> Pre-generation passed! Stored 5,000 frames in continuous memory.\n";
}

int main() {
    std::cout << "====================================================\n";
    std::cout << " Testing Telemetry Schema & Fast Generator\n";
    std::cout << "====================================================\n";

    test_streaming_generation();
    test_batch_generation();
    test_pregenerate_dataset();

    std::cout << "\n>>> ALL GENERATOR TESTS PASSED! <<<\n";
    return 0;
}
