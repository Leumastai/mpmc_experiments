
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

    std::uniform_int_distribution<int> dist(5, 15);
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
// producer only cares about two things
// - putting data in teh queue
// - when there's no more data to expect
class Producer {
    private:
        std::vector<TelementryData> &m_data; // reference to data without making a copy
        SharedState &m_ss;

    public:
        Producer( std::vector<TelementryData> &data, SharedState &ss)
        : m_data{data}, m_ss{ss}
        {}

    void run() {
        while (true) {
            size_t i = 0;
            {   // lock
                std::unique_lock<std::mutex> lock(m_ss.mu); 
                m_ss.cv_not_full.wait(lock, [this](){ // lambda can only capture local variables
                    return m_ss.buffer_len > m_ss.buff.size() || m_ss.next_index.load(std::memory_order_relaxed) >= m_data.size(); // this is a predicate that is checked on every wake, only continue if true, else go back to sleep
                }); // any share asumption made while sleeping, must be checked again upon wake
                
                if (m_ss.next_index.load(std::memory_order_relaxed) >= m_data.size()) {
                    if (m_ss.in_flight == 0 && !m_ss.all_done) {
                        m_ss.all_done = true;
                        m_ss.cv_not_empty.notify_all(); // wake up all consume threads
                    }
                    m_ss.cv_not_full.notify_all(); // wake up all producer threads
                    log_msg("Producer", "existing: all data claimed or done");
                    break;
                }

                i = m_ss.next_index.fetch_add(1, std::memory_order_relaxed);
                ++m_ss.in_flight;
                log_msg("Producer", "claimed index=" + std::to_string(i));
            }
            
            TelementryData tel = m_data[i];
            // do something with the telementry
            auto random_seconds = get_random_seconds();
            std::this_thread::sleep_for(std::chrono::seconds(random_seconds));
            log_msg("Producer", "processing index=" + std::to_string(i) + " event before sending to consumer");

            {
                std::unique_lock<std::mutex> lock(m_ss.mu); 
                // check if buffer is empty, 'cause other threads might take less time than this
                // and pushed to the buffer.
                m_ss.cv_not_full.wait(lock, [this]() {return m_ss.buff.size() < m_ss.buffer_len;}); 
                m_ss.buff.push(std::move(tel));
                --m_ss.in_flight;
                log_msg("Producer", "pushed index=" + std::to_string(i) + " buf_size=" + std::to_string(m_ss.buff.size()));

                if (m_ss.next_index.load(std::memory_order_relaxed) >= m_data.size()) {
                    m_ss.all_done = true;
                    m_ss.cv_not_empty.notify_all();
                } else {m_ss.cv_not_empty.notify_one();} // notify consumer that there's new data
                
            }

        }
    }
};

// consumer only care about two things:
// - draining the queue
// - when there's no more data to expect again in the queue

class Consumer {
    private:
        SharedState& m_ss;

    public:
        explicit Consumer(SharedState &ss)
        : m_ss{ss} {}

    void run() {
        while (true) {
            std::optional<TelementryData> tel;
            {
                std::unique_lock<std::mutex> lock(m_ss.mu);
                m_ss.cv_not_empty.wait(lock, [this](){ return !m_ss.buff.empty() || m_ss.all_done; }); // must be in a lock to protect the predicate state
                
                if (m_ss.all_done && m_ss.buff.empty()) { 
                    log_msg("Consumer", "existing: drained queue and all done");
                    break;
                }

                if (!m_ss.buff.empty()) {
                    tel = m_ss.buff.pop();
                    log_msg("Consumer", "popped item; buf_size=" + std::to_string(m_ss.buff.size()));
                    
                    m_ss.cv_not_full.notify_one();
                }
            }

            if (!tel.has_value()) { continue;}

            // do what you want with the data
            auto random_seconds = get_random_seconds();
            std::this_thread::sleep_for(std::chrono::seconds(random_seconds));
            log_msg("Consumer", "processed item");
        }
    }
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

    SharedState ss;
    Producer p(data, ss);
    Consumer c(ss);

    log_msg("Main", "spawning producer and consumer threads");

    for (int i =0; i < num_threads; ++i) {
        active_producer_threads.push_back(std::jthread(&Producer::run, &p));
        active_consumer_threads.push_back(std::jthread(&Consumer::run, &c));
    }

    log_msg("Main", "done processing data");

    return 0;
}
