#include "queues/mpmc_ring_queue.hpp"
#include "queues/workers.hpp"
#include <cassert>
#include <iostream>
#include <numeric>
#include <thread>
#include <vector>

struct TestEvent {
    uint64_t seq;
    uint64_t value;
};

void test_basic_fifo() {
    std::cout << "[Test 1] MPMC Lock-Free Basic Single-Threaded FIFO Push & Pop...\n";
    queues::MPMCRing<TestEvent, 4> queue;

    assert(queue.empty());
    assert(queue.size() == 0);

    // Push 4 items (fills power-of-2 capacity)
    for (uint64_t i = 1; i <= 4; ++i) {
        bool ok = queue.try_push({i, i * 10});
        assert(ok);
    }
    assert(queue.size() == 4);

    // Non-blocking try_push must fail because queue is full
    bool push_extra = queue.try_push({99, 990});
    assert(!push_extra);

    // Pop all 4 items and verify order
    TestEvent item{};
    for (uint64_t i = 1; i <= 4; ++i) {
        bool ok = queue.try_pop(item);
        assert(ok);
        assert(item.seq == i);
        assert(item.value == i * 10);
    }
    assert(queue.empty());

    // Non-blocking try_pop must fail because queue is empty
    bool pop_extra = queue.try_pop(item);
    assert(!pop_extra);

    // Wrap-around test: 500 laps around the ring
    for (uint64_t lap = 1; lap <= 500; ++lap) {
        for (uint64_t i = 1; i <= 3; ++i) {
            assert(queue.try_push({lap * 10 + i, lap * 100 + i}));
        }
        for (uint64_t i = 1; i <= 3; ++i) {
            assert(queue.try_pop(item));
            assert(item.seq == lap * 10 + i);
            assert(item.value == lap * 100 + i);
        }
    }
    assert(queue.empty());

    std::cout << "  -> Basic FIFO passed!\n";
}

void test_mpmc_threaded() {
    std::cout << "[Test 2] MPMC Multi-Threaded (4 Producers, 4 Consumers, 40,000 items)...\n";
    constexpr size_t kCapacity = 32;
    queues::MPMCRing<TestEvent, kCapacity> queue;

    constexpr size_t kNumProducers = 4;
    constexpr size_t kNumConsumers = 4;
    constexpr uint64_t kItemsPerProducer = 10'000;
    constexpr uint64_t kTotalItems = kNumProducers * kItemsPerProducer;

    std::atomic<uint64_t> total_consumed_count{0};
    std::atomic<uint64_t> total_consumed_sum{0};

    // Expected sum of all values
    uint64_t expected_sum = 0;
    for (size_t p = 0; p < kNumProducers; ++p) {
        for (uint64_t i = 1; i <= kItemsPerProducer; ++i) {
            expected_sum += (p * 100'000 + i);
        }
    }

    // 1. Spawn Consumers
    std::vector<std::thread> consumer_threads;
    consumer_threads.reserve(kNumConsumers);
    for (size_t c = 0; c < kNumConsumers; ++c) {
        consumer_threads.emplace_back([&queue, &total_consumed_count, &total_consumed_sum]() {
            queues::Consumer worker(queue);
            uint64_t local_count = 0;
            uint64_t local_sum = 0;

            TestEvent item{};
            while (worker.consume(item)) {
                ++local_count;
                local_sum += item.value;
            }

            total_consumed_count.fetch_add(local_count, std::memory_order_relaxed);
            total_consumed_sum.fetch_add(local_sum, std::memory_order_relaxed);
        });
    }

    // 2. Spawn Producers
    std::vector<std::thread> producer_threads;
    producer_threads.reserve(kNumProducers);
    for (size_t p = 0; p < kNumProducers; ++p) {
        producer_threads.emplace_back([&queue, p]() {
            queues::Producer worker(queue);
            for (uint64_t i = 1; i <= kItemsPerProducer; ++i) {
                TestEvent evt{i, p * 100'000 + i};
                bool ok = worker.produce(evt);
                assert(ok);
            }
        });
    }

    // 3. Wait for all producers to finish
    for (auto& t : producer_threads) {
        t.join();
    }

    // 4. Signal shutdown to unblock waiting consumers
    queue.shutdown();

    // 5. Wait for all consumers to drain and finish
    for (auto& t : consumer_threads) {
        t.join();
    }

    assert(total_consumed_count.load() == kTotalItems);
    assert(total_consumed_sum.load() == expected_sum);

    std::cout << "  -> Transferred " << total_consumed_count.load()
              << " items with perfect sum (" << total_consumed_sum.load() << ") across 8 threads!\n";
    std::cout << "  -> MPMC Multi-threaded test passed!\n";
}

int main() {
    std::cout << "====================================================\n";
    std::cout << " Testing Refactored MPMCRing (Lock-Free)\n";
    std::cout << "====================================================\n";

    test_basic_fifo();
    test_mpmc_threaded();

    std::cout << "\n>>> ALL MPMC RING TESTS PASSED! <<<\n";
    return 0;
}
