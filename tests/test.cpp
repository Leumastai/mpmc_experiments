
#include "queues/spsc_ring_queue.hpp"
#include <cstddef>
#include <cstdint>

struct TestSet{
    uint32_t seq;
    uint32_t value;
};

int main() {

    constexpr size_t kCapacity = 1024;
    queues::SPSCRing<TestSet, kCapacity> queue;

    uint64_t consumer_count = 0;
    uint64_t consumer_sum = 0;

    std::thread consumer()
}