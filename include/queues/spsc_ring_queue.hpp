#pragma once

#include "queues/workers.hpp"
#include <algorithm>
#include <array>
#include <atomic>
#include <cstddef>
#include <thread>
#include <utility>

#if defined (__x86_64__) || defined (_M_X64)
#include <immintrin.h>
#define CPU_PAUSE() _mm_pause()
#else
#define CPU_PAUSE() ((void)0)
#endif

namespace queues {

    template<typename T, size_t Capacity>
    class SPSCRing {
        static constexpr size_t kCacheLineSize = 64;
        static_assert(Capacity > 0 && ((Capacity & (Capacity - 1)) == 0), "Capacity must be > 0 and a power of 2");
        
        private:
            static constexpr size_t mask = Capacity -1;
            
            // using a whole single cache line to avaiod false sharing
            alignas(kCacheLineSize) std::atomic<size_t> m_consumer_index{0};
            size_t m_cached_consumer_index{0}; // producer local snapshot of consumer pos
            
            alignas(kCacheLineSize) std::atomic<size_t> m_producer_index{0};
            size_t m_cached_producer_index{0}; // consumer local snapshot of producer pos
            
            alignas(kCacheLineSize) std::atomic<bool> m_all_done{false};
            alignas(kCacheLineSize) std::array<T, Capacity> m_buffer;
        
        public:
            using value_type = T;

            ~SPSCRing() { shutdown(); }
            
            SPSCRing() = default;
            SPSCRing(const SPSCRing&) = delete;
            SPSCRing& operator=(const SPSCRing&&) = delete;
            SPSCRing(SPSCRing&&) = delete;
            SPSCRing& operator=(SPSCRing&&) = delete;

            [[nodiscard]] static constexpr size_t capacity() noexcept { return Capacity;}

            // a non blockking push. return true if queued or false if buffer is full
            bool try_push(T item) {
                const size_t producer_pos = m_producer_index.load(std::memory_order_relaxed); // don't load any torn/incomplete value of m_producer_index
                
                if((producer_pos - m_cached_consumer_index) >= Capacity) { // first check against the local copy of consumer index
                    m_cached_consumer_index = m_consumer_index.load(std::memory_order_acquire);
                    if((producer_pos - m_cached_consumer_index) >= Capacity) {
                        return false; // buffer is genuinely full
                    }
                }

                m_buffer[producer_pos & mask] = std::move(item);
                m_producer_index.store(producer_pos + 1, std::memory_order_release);
                return true;
            }

            // blocking/backoff push
            // spins with CPU pause and yield until space is available or queue is shutdown.
            bool push(T item) {
                size_t spins = 0;
                while(!try_push(std::move(item))) {
                    if(m_all_done.load(std::memory_order_relaxed)) { return false; } // shutting down
                    
                    if (++spins < 16) {
                        CPU_PAUSE(); //short wait, delay next iteration loop by pausing for a few cpu cycle before retrying
                    } else {
                        std::this_thread::yield(); // longer wait, os give up cpu time to another thread and comeback
                    }
                }
                return true;
            }

            bool try_pop(T& item) {
                const size_t consumer_pos = m_consumer_index.load(std::memory_order_relaxed);
                
                if(m_cached_producer_index <= consumer_pos) { // first check against the cached value
                    m_cached_producer_index = m_producer_index.load(std::memory_order_acquire);
                    if (m_cached_producer_index <= consumer_pos) {// then check aginst the real result
                        return false; // queue is genuinly empty
                    }
                }

                item = std::move(m_buffer[consumer_pos & mask]);
                m_consumer_index.store(consumer_pos + 1, std::memory_order_release);
                return true;
            }

            bool pop(T& item) {
                size_t spins = 0;
                while(!try_pop(item)) {
                    if(m_all_done.load(std::memory_order_relaxed)) { return try_pop(item); }// producer finished, attempt one final atempt to drain buffer off
                    
                    if (++spins < 16) { CPU_PAUSE(); } else {std::this_thread::yield(); }
                }
                return true;
            }

            void shutdown() noexcept { m_all_done.store(true, std::memory_order_release); }

            [[nodiscard]]  size_t size () const noexcept { //getter function
                const size_t prod = m_producer_index.load(std::memory_order_relaxed);
                const size_t cons = m_consumer_index.load(std::memory_order_relaxed);

                return prod >= cons ? (prod - cons) : 0;
            }

            [[nodiscard]] bool empty () const noexcept {
                return m_producer_index.load(std::memory_order_relaxed) == 
                        m_consumer_index.load(std::memory_order_relaxed);
            }
    };
}