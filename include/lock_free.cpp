
// #pragma once

#include <mutex>
#include <random>
#include <string>
#include <vector>
#include <future>
#include <atomic>
#include <thread>
#include <iostream>
#include <condition_variable>

#include "fixed_queue.hpp"

// namespace pipeline {
//     class IRecordSource {
//         public:
//             virtual ~IRecordSource() = default;
//     }
// }

int get_random_seconds() {

    thread_local std::random_device rd;
    thread_local std::mt19937 gen(rd());

    std::uniform_int_distribution<int> dist(1, 5);
    return dist(gen);
}

namespace {
    std::mutex g_log_mu;
    
    void log_msg(const char* role, const std::string& msg) {
        std::lock_guard<std::mutex> lk(g_log_mu);
        std::cout << "[" << role << " tid=" << std::this_thread::get_id() << "] " << msg << "\n";
    }
}

//expected datatype of telementry data
struct TelementryData {
    long int seq;
    long long int time_ms;
    std::string service;
    std::string level;
    float latency_ms;
    long int bytes;
    std::string msg;
};


// batch producer
struct SharedState {
    static constexpr size_t buffer_len = 5; // need to make this a runtime implementation
    FixedQueue<TelementryData, buffer_len> buff;
    std::atomic<size_t> next_index {0};
    std::condition_variable cv_not_full; //producer
    std::condition_variable cv_not_empty; // consumer
    std::mutex mu;
    size_t in_flight{0};
    bool all_done {false};
};

/* 
first rule of multi-threading;
- any shared variable must be synchronized before read/write

*/

template <size_t capacity>
class SPSCRing { // lock-free single producer/consumer
    
    // capacity & (capacity - 1) == 0 --> faster way od doing modulo
    static_assert(capacity > 0 && ((capacity & (capacity - 1)) == 0), "capacity must be > zero and a power of 2"); //know at compile time
    alignas(64) std::atomic<size_t> producer_index{0}; // using a whole single cache line to avaiod false sharing
    alignas(64) std::atomic<size_t> consumer_index{0};
    alignas(64) std::atomic<bool> all_done{false};
    std::array<TelementryData, capacity> buff;
    
    public:
        SPSCRing() = default;

        bool producer(const std::vector<TelementryData>& valueStream) {
            TelementryData value;
            size_t i{0};
            size_t producer_pos;
            size_t consumer_pos;
            
            while (true) {
                if (i >= valueStream.size()) {
                    log_msg("Producer", "Done processing datta");
                    all_done.store(true, std::memory_order_release);
                    break;
                }
                
                producer_pos = producer_index.load(std::memory_order_acquire); // load with acquire
                consumer_pos = consumer_index.load(std::memory_order_acquire);

                if ((producer_pos - consumer_pos) >= capacity) { // the buffer is full, do what ever youwant
                    while (true) {
                        consumer_pos = consumer_index.load(std::memory_order_acquire); // acquire consumer position again to know if any progress has been made
                        const auto random_seconds = get_random_seconds();
                        log_msg("Producer", "the buffer is full, sleeping for " + std::to_string(random_seconds) + "s" );
                        std::this_thread::sleep_for(std::chrono::seconds(random_seconds));
                        // return false; } 

                        if ((producer_pos - consumer_pos) < capacity) { break; } // get out of teh loop only when there's space in teh buffer
                    }
                }

                
                value = valueStream[i];

                // do something with the value
                const auto random_seconds = get_random_seconds();
                std::this_thread::sleep_for(std::chrono::seconds(random_seconds));


                buff[producer_pos & (capacity -1) ] = value; // wrapping index around capacity
                producer_index.store(producer_pos + 1, std::memory_order_release); //increment producer index. release meaning everything above must run before you increment
                log_msg("Producer", "sent data to the buffer with index ." + std::to_string(producer_pos & (capacity -1)));
                
                ++i;
                
            }
            
            return true;

        }

        bool consumer() {
            
            while (true) {
                size_t producer_pos = producer_index.load(std::memory_order_acquire); // n
                size_t consumer_pos = consumer_index.load(std::memory_order_acquire);

                if ((producer_pos - consumer_pos) == 0 && all_done.load(std::memory_order_acquire)) {
                    log_msg("Consumer", "No more data in the buffer and all data done with");
                    return false; 
                }
                
                // while () {
                //     const auto random_seconds = get_random_seconds();
                //     log_msg("Consumer", "Waiting " + std::to_string(random_seconds) + "s for data to be in the buffer..");
                //     std::this_thread::sleep_for(std::chrono::seconds(random_seconds));
                // }
                if ((producer_pos - consumer_pos) != 0) { // there is data in the buffer

                    TelementryData value = buff[consumer_pos & (capacity - 1)];
                    consumer_index.store(consumer_pos + 1, std::memory_order_release);
        
                    const auto random_seconds = get_random_seconds();
                    std::this_thread::sleep_for(std::chrono::seconds(random_seconds));
        
                    log_msg("Consumer", "processed data at index " + std::to_string(consumer_pos & (capacity - 1)));
                }
            }

            return true;
        }

};


template <size_t capacity>
class SPSCRing { // lock-free single producer/consumer
    
    // capacity & (capacity - 1) == 0 --> faster way od doing modulo
    static_assert(capacity > 0 && ((capacity & (capacity - 1)) == 0), "capacity must be > zero and a power of 2"); //know at compile time
    alignas(64) std::atomic<size_t> producer_index{0}; // using a whole single cache line to avaiod false sharing
    alignas(64) std::atomic<size_t> consumer_index{0};
    alignas(64) std::atomic<bool> all_done{false};
    std::array<TelementryData, capacity> buff;
    
    public:
        SPSCRing() = default;

        bool producer(const std::vector<TelementryData>& valueStream) {
            TelementryData value;
            size_t i{0};
            size_t producer_pos;
            size_t consumer_pos;
            
            while (true) {
                if (i >= valueStream.size()) {
                    log_msg("Producer", "Done processing datta");
                    all_done.store(true, std::memory_order_release);
                    break;
                }
                
                producer_pos = producer_index.load(std::memory_order_acquire); // load with acquire
                consumer_pos = consumer_index.load(std::memory_order_acquire);

                if ((producer_pos - consumer_pos) >= capacity) { // the buffer is full, do what ever youwant
                    while (true) {
                        consumer_pos = consumer_index.load(std::memory_order_acquire); // acquire consumer position again to know if any progress has been made
                        const auto random_seconds = get_random_seconds();
                        log_msg("Producer", "the buffer is full, sleeping for " + std::to_string(random_seconds) + "s" );
                        std::this_thread::sleep_for(std::chrono::seconds(random_seconds));
                        // return false; } 

                        if ((producer_pos - consumer_pos) < capacity) { break; } // get out of teh loop only when there's space in teh buffer
                    }
                }

                
                value = valueStream[i];

                // do something with the value
                const auto random_seconds = get_random_seconds();
                std::this_thread::sleep_for(std::chrono::seconds(random_seconds));


                buff[producer_pos & (capacity -1) ] = value; // wrapping index around capacity
                producer_index.store(producer_pos + 1, std::memory_order_release); //increment producer index. release meaning everything above must run before you increment
                log_msg("Producer", "sent data to the buffer with index ." + std::to_string(producer_pos & (capacity -1)));
                
                ++i;
                
            }
            
            return true;

        }

        bool consumer() {
            
            while (true) {
                size_t producer_pos = producer_index.load(std::memory_order_acquire); // n
                size_t consumer_pos = consumer_index.load(std::memory_order_acquire);

                if ((producer_pos - consumer_pos) == 0 && all_done.load(std::memory_order_acquire)) {
                    log_msg("Consumer", "No more data in the buffer and all data done with");
                    return false; 
                }
                
                // while () {
                //     const auto random_seconds = get_random_seconds();
                //     log_msg("Consumer", "Waiting " + std::to_string(random_seconds) + "s for data to be in the buffer..");
                //     std::this_thread::sleep_for(std::chrono::seconds(random_seconds));
                // }
                if ((producer_pos - consumer_pos) != 0) { // there is data in the buffer

                    TelementryData value = buff[consumer_pos & (capacity - 1)];
                    consumer_index.store(consumer_pos + 1, std::memory_order_release);
        
                    const auto random_seconds = get_random_seconds();
                    std::this_thread::sleep_for(std::chrono::seconds(random_seconds));
        
                    log_msg("Consumer", "processed data at index " + std::to_string(consumer_pos & (capacity - 1)));
                }
            }

            return true;
        }

};


struct slot {

};

template <size_t capacity>
class MPMCRing {
    static_assert(capacity < 0 && (capacity & (capacity - 1) == 0), "capacity must be > 0 and a power of 2");
    alignas(64) std::atomic<size_t> consumer_pos{0};
    alignas(64) std::stomic<size_t> producer_pos{0};
    
    public:
        MPMCRing () = default;
};

int main() {

    std::vector<TelementryData> data {
        {98238, 1763664491190, "ingestor", "WARN", 53.33, 1887, "batch processed"},
        {98239, 1763664491195, "ingestor", "WARN", 13.63, 1566, "batch processed"},
        {98240, 1763664491200, "ingestor", "INFO", 34.29, 3935, "retry scheduled"},
        {98241, 1763664491205, "billing", "WARN", 25.48, 517, "connection pool checkout"},
        {98242, 1763664491210, "worker", "INFO", 42.81, 2654, "connection pool checkout"},
        {98243, 1763664491215, "auth", "ERROR", 34.72, 2137, "retry scheduled"},
        {98244, 1763664491220, "worker", "INFO",2.23, 858, "downstream timeout warning"},
        {98245, 1763664491225, "worker", "ERROR", 36.36, 501, "schema check passed"},
        {98246, 1763664491230, "billing", "INFO", 70.1, 3386, "batch processed"},
    };

    std::vector<std::jthread> active_consumer_threads;
    std::vector<std::jthread> active_producer_threads;
    int num_threads = 10;
    size_t constexpr buffer_capacity {8};

    SharedState ss;
    SPSCRing<buffer_capacity> ring{};

    log_msg("Main", "spawning producer and consumer threads");
    std::jthread producer_threads(&SPSCRing<buffer_capacity>::producer, &ring, data);
    std::jthread consumer_threads(&SPSCRing<buffer_capacity>::consumer, &ring);

    log_msg("Main", "done processing data");

    return 0;
}
