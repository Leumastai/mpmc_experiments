#include "queues/spsc_ring_queue.hpp"
#include <cassert>
#include <iostream>
#include <numeric>
#include <thread>
#include <vector>

struct TestEvent {
    uint64_t seq;
    uint64_t value;
};

void test_spsc_basic_fifo() {
    std::cout << "[Test 1] SPSC Basic Single-Threaded FIFO Push & Pop...\n";
    queues::SPSCRing<TestEvent, 4> queue;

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

    std::cout << "  -> SPSC Basic FIFO passed!\n";
}

void test_spsc_threaded() {
    std::cout << "[Test 2] SPSC Multi-Threaded Producer & Consumer (100,000 items)...\n";
    constexpr size_t kCapacity = 1024;
    queues::SPSCRing<TestEvent, kCapacity> queue;

    constexpr uint64_t kTotalItems = 100'000;
    uint64_t expected_sum = 0;
    for (uint64_t i = 1; i <= kTotalItems; ++i) {
        expected_sum += (i * 7);
    }

    uint64_t consumer_count = 0;
    uint64_t consumer_sum = 0;

    // 1. Consumer Thread
    std::thread consumer([&queue, &consumer_count, &consumer_sum]() {
        queues::Consumer worker(queue);
        TestEvent item{};
        while (worker.consume(item)) {
            ++consumer_count;
            consumer_sum += item.value;
        }
    });

    // 2. Producer Thread
    std::thread producer([&queue]() {
        queues::Producer worker(queue);
        for (uint64_t i = 1; i <= kTotalItems; ++i) {
            bool ok = worker.produce({i, i * 7});
            assert(ok);
        }
    });

    // 3. Wait for producer to finish, then signal shutdown to consumer
    producer.join();
    queue.shutdown();

    // 4. Wait for consumer to drain and finish
    consumer.join();

    assert(consumer_count == kTotalItems);
    assert(consumer_sum == expected_sum);

    std::cout << "  -> Transferred " << consumer_count << " items with perfect sum ("
              << consumer_sum << ") across threads!\n";
    std::cout << "  -> SPSC Multi-threaded test passed!\n";
}

int main() {
    std::cout << "====================================================\n";
    std::cout << " Testing Refactored SPSCRing (Lock-Free)\n";
    std::cout << "====================================================\n";

    test_spsc_basic_fifo();
    test_spsc_threaded();

    std::cout << "\n>>> ALL SPSC RING TESTS PASSED! <<<\n";
    return 0;
}
