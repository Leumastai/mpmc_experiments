#include "../include/queues/mpmc_lock_based_queue.hpp"
#include <cassert>
#include <iostream>
#include <numeric>
#include <thread>
#include <vector>

// Simple telemetry record matching your schema
struct TestEvent {
    uint64_t seq;
    uint64_t value;
};

void test_basic_fifo() {
    std::cout << "[Test 1] Basic Single-Threaded FIFO Push & Pop...\n";
    queues::MPMCLockBasedQueue<TestEvent, 4> queue;

    assert(queue.empty());
    assert(queue.size() == 0);

    // Push 4 items (fills capacity)
    for (uint64_t i = 1; i <= 4; ++i) {
        bool ok = queue.push({i, i * 10});
        assert(ok);
    }
    assert(queue.size() == 4);

    // Non-blocking try_push should fail now because queue is full
    bool push_extra = queue.try_push({99, 990});
    assert(!push_extra);

    // Pop all 4 items and verify order
    TestEvent item{};
    for (uint64_t i = 1; i <= 4; ++i) {
        bool ok = queue.pop(item);
        assert(ok);
        assert(item.seq == i);
        assert(item.value == i * 10);
    }
    assert(queue.empty());

    // Non-blocking try_pop should fail now because queue is empty
    bool pop_extra = queue.try_pop(item);
    assert(!pop_extra);

    std::cout << "  -> Basic FIFO passed!\n";
}

void test_producer_consumer_threads() {
    std::cout << "[Test 2] Multi-Threaded Producer & Consumer (4 Producers, 4 Consumers)...\n";
    constexpr size_t kCapacity = 16;
    queues::MPMCLockBasedQueue<TestEvent, kCapacity> queue;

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

            // Worker loop: pop items until queue is shut down and empty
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

            // Generate items and push them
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

    // 4. Shut down the queue so waiting consumers exit
    queue.shutdown();

    // 5. Wait for all consumers to drain the queue and exit
    for (auto& t : consumer_threads) {
        t.join();
    }

    assert(total_consumed_count.load() == kTotalItems);
    assert(total_consumed_sum.load() == expected_sum);

    std::cout << "  -> Transferred " << total_consumed_count.load()
              << " items with perfect sum (" << total_consumed_sum.load() << ") across 8 threads!\n";
    std::cout << "  -> Multi-threaded test passed!\n";
}

int main() {
    std::cout << "====================================================\n";
    std::cout << " Testing Refactored MPMCLockBasedQueue\n";
    std::cout << "====================================================\n";

    test_basic_fifo();
    test_producer_consumer_threads();

    std::cout << "\n>>> ALL LOCK-BASED QUEUE TESTS PASSED! <<<\n";
    return 0;
}
