
#pragma once

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <thread>
#include <utility>
// #include "queues/worker.hpp" // Not needed here!

#if defined(__x86_64__) || defined(_M_X64)
#include <immintrin.h>
#define CPU_PAUSE() _mm_pause()
#else
#define CPU_PAUSE() ((void)0)
#endif

namespace queues {

    template <typename T, size_t Capacity>
    class MPMCRing {
        static constexpr size_t kCacheLineSize{64};
        static_assert(Capacity > 0 && ((Capacity & (Capacity - 1)) == 0), "Capacity must be greater than 0 and a power of 2");
    
    private:
        
        struct alignas(kCacheLineSize) Slot {
            std::atomic<size_t> turn{0};
            T payload;
        };

        static constexpr size_t mask = Capacity -1;
        alignas(kCacheLineSize) std::atomic<size_t> m_producer_pos{0};
        alignas(kCacheLineSize) std::atomic<size_t> m_consumer_pos{0};
        alignas(kCacheLineSize) std::atomic<bool> m_all_done{false};
        alignas(kCacheLineSize) std::array<Slot, Capacity> m_buff{};

    public:
        using value_type = T;
        MPMCRing(const MPMCRing&) = delete;
        MPMCRing& operator=(const MPMCRing&) = delete;
        MPMCRing(MPMCRing&&) = delete;
        MPMCRing& operator=(MPMCRing&&) = delete;

        ~MPMCRing() { shutdown(); }


        MPMCRing() {
            for (size_t i = 0; i < Capacity; ++i) {
                m_buff[i].turn.store(i, std::memory_order_relaxed);
            }
        }

        [[nodiscard]] static constexpr size_t capacity() { return Capacity;}

        // non blocking push
        bool try_push(T item) {
            size_t ticket_id = m_producer_pos.load(std::memory_order_relaxed);
            
            for(;;) {
                Slot& slot = m_buff[ticket_id & mask];
                const size_t turn = slot.turn.load(std::memory_order_acquire);
                const intptr_t diff = static_cast<intptr_t>(turn) - static_cast<intptr_t>(ticket_id); // turn - ticket_id; not ticket_id - turn; very important nuance

                if (diff == 0) { // slot is available for the tickket id; attempt to claim it;
                    if(m_producer_pos.compare_exchange_weak(
                        ticket_id, ticket_id + 1, std::memory_order_relaxed, std::memory_order_relaxed)) {
                            //jackkpot, we've claimed the ticket, we can now write;
                            slot.payload = std::move(item);
                            slot.turn.store(ticket_id + 1, std::memory_order_release); // tell consumer, data is available
                            return true;
                    }   
                } else if ( diff < 0) {
                    // slot from an earlier lap hasn't been freed yet or (buffer full)
                    return false;
                } else { // damn, another producer got m_producer_pos before we did, lets try again
                    ticket_id = m_producer_pos.load(std::memory_order_relaxed);
                }
            }
        }

        // blocking push
        bool push(T item) {
            
            size_t spins = 0;
            size_t ticket_id = m_producer_pos.load(std::memory_order_relaxed);

            for (;;) {
                Slot& slot = m_buff[ticket_id & mask];
                const size_t turn = slot.turn.load(std::memory_order_acquire);
                const intptr_t diff = static_cast<intptr_t>(turn) - static_cast<intptr_t>(ticket_id); // turn - ticket_id; not ticket_id - turn; very important nuance

                if (diff == 0) { // slot is available for the tickket id; attempt to claim it;
                    if(m_producer_pos.compare_exchange_weak(
                        ticket_id, ticket_id + 1, std::memory_order_relaxed, std::memory_order_relaxed)) {
                            //jackkpot, we've claimed the ticket, we can now write;
                            slot.payload = std::move(item);
                            slot.turn.store(ticket_id + 1, std::memory_order_release); // tell consumer, data is available
                            return true;
                    }   
                } else if ( diff < 0) {
                    // slot from an earlier lap hasn't been freed yet or (buffer full)
                    // spin
                    if (m_all_done.load(std::memory_order_relaxed)) { return false;}
                    backoff(spins);
                    ticket_id = m_producer_pos.load(std::memory_order_relaxed);

                } else { // damn, another producer got m_producer_pos before we did, lets try again
                    ticket_id = m_producer_pos.load(std::memory_order_relaxed);
                    spins = 0;
                }
            }
        }

        // non blocking consumer
        bool try_pop(T& item) {
            size_t dispense_id = m_consumer_pos.load(std::memory_order_relaxed);
            for (;;) {
                Slot& slot = m_buff[dispense_id &  mask];
                const size_t turn = slot.turn.load(std::memory_order_acquire);
                const size_t expected_turn = dispense_id + 1;
                const intptr_t diff = static_cast<intptr_t>(turn) - static_cast<intptr_t>(expected_turn);

                if (diff == 0) { // there's data in the slot.. let attempt to get it
                    if(m_consumer_pos.compare_exchange_weak(dispense_id, dispense_id + 1, std::memory_order_relaxed, std::memory_order_relaxed)){
                        item = std::move(slot.payload);
                        slot.turn.store(dispense_id + Capacity, std::memory_order_release); // reset turn to dispense_id + capacity for next producer
                        return true;
                    }
                } else if (diff < 0) {
                    // buffer is full
                    return false;
                } else {
                    dispense_id = m_consumer_pos.load(std::memory_order_relaxed); // anotherr consumer got the slot before us, let try again
                }
            }
        }

        // blocking consumer
        bool pop(T& item) {
            size_t dispense_id = m_consumer_pos.load(std::memory_order_relaxed);
            size_t spins = 0;
            for (;;) {
                Slot& slot = m_buff[dispense_id &  mask];
                const size_t turn = slot.turn.load(std::memory_order_acquire);
                const size_t expected_turn = dispense_id + 1;
                const intptr_t diff = static_cast<intptr_t>(turn) - static_cast<intptr_t>(expected_turn);

                if (diff == 0) { // there's data in the slot.. let attempt to get it
                    if(m_consumer_pos.compare_exchange_weak(dispense_id, dispense_id + 1, std::memory_order_relaxed, std::memory_order_relaxed)){
                        item = std::move(slot.payload);
                        slot.turn.store(dispense_id + Capacity, std::memory_order_release); // reset turn to dispense_id + capacity for next producer
                        return true;
                    }
                } else if (diff < 0) {
                    // buffer is full
                    if (m_all_done.load(std::memory_order_acquire)) {
                        if (try_pop(item)) {return true;} // one final attempt to drain buffer
                        if (m_consumer_pos.load(std::memory_order_acquire) >=
                            m_producer_pos.load(std::memory_order_acquire)) { // i.e bufer completely drained
                            return false;
                        }
                    }

                    backoff(spins);
                    dispense_id = m_consumer_pos.load(std::memory_order_relaxed);

                } else {
                    dispense_id = m_consumer_pos.load(std::memory_order_relaxed); // anotherr consumer got the slot before us, let try again
                    spins = 0;
                }
            }
        }

        void shutdown() {m_all_done.store(true, std::memory_order_release);}

        [[nodiscard]] size_t size() const noexcept {
            const size_t prod = m_producer_pos.load(std::memory_order_relaxed);
            const size_t cons = m_consumer_pos.load(std::memory_order_relaxed);
            
            return prod >= cons ? (prod - cons) : 0;
        }
    
        [[nodiscard]] bool empty() const noexcept {
            return m_producer_pos.load(std::memory_order_relaxed) ==
                   m_consumer_pos.load(std::memory_order_relaxed);
        }
    
        static void backoff(size_t& spins) {
            if (++spins < 16) {
                CPU_PAUSE();
            } else { std::this_thread::yield(); }
        }

    };
}