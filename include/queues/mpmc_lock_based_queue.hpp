#pragma once

#include "queues/workers.hpp"
#include <algorithm>
#include <array>
#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <mutex>
#include <utility>

namespace queues {

    template<typename  T, size_t Capacity>
    class MPMCLockBasedQueue{

        static_assert(Capacity > 0, "Capacity of queue must be > 0" );

        private:
            std::array<T, Capacity> m_buffer{};
            size_t m_head{0}; // for the oldest element (front)
            size_t m_tail{0}; // for the next insertion
            size_t m_count{0};

            mutable std::mutex mtx; //since locking and unlocking a mutex, modifies it, even if you define MPMCLockBasedQueue as a const, mu is still modifiable.
            std::condition_variable m_cv_not_full; // producer checking if buffer not full
            std::condition_variable m_cv_not_empty; //conusemr checking if buffer not empty
            bool m_shutdown {false}; // work's done, we're not expecting anmore data

        public:

            using value_type = T;
            MPMCLockBasedQueue() = default;
            ~MPMCLockBasedQueue() { shutdown();} // shudown all waiting threads

            // since this is a production -like implementation, making sure the 
            // mutexs and cv, are non-movable and copyable
            MPMCLockBasedQueue(const MPMCLockBasedQueue&) = delete; //don't allow creating a new queue from an existing on
            MPMCLockBasedQueue& operator=(const MPMCLockBasedQueue&) = delete; //don't allow overwirtting an existing queue by copying another one into it
            MPMCLockBasedQueue(MPMCLockBasedQueue&&) = delete; // don't allow creating a new queue by moving anotother queue
            MPMCLockBasedQueue& operator=(MPMCLockBasedQueue&&) = delete; // don't allow overwritting an existing queue with another one

            [[nodiscard]] static constexpr size_t capacity() noexcept { return  Capacity;} //uring not to discard the return value of capacity


            bool push(T item) {
                
                {
                    std::unique_lock<std::mutex> lock(mtx);
                    m_cv_not_full.wait(lock, [this](){
                        //predicate is what the thread is gonna use to wake up, if true
                        return m_count < Capacity || m_shutdown;
                    });

                    if (m_shutdown) { return false; }

                    m_buffer[m_tail] = std::move(item);
                    m_tail = (m_tail + 1) % Capacity; // wrap tail around capacity
                    ++m_count;
                } 

                m_cv_not_empty.notify_one(); //notify one consumer
                return true;

            }

            bool pop(T& item) {
                std::unique_lock<std::mutex> lock(mtx);
                m_cv_not_empty.wait(lock, [this](){
                    return m_count > 0 || m_shutdown;
                });

                if (m_count > 0 ) {
                    item = std::move(m_buffer[m_head]);
                    m_head = (m_head + 1) % Capacity;
                    --m_count;

                    lock.unlock();
                    m_cv_not_full.notify_one();
                    return true;
                }
                
                return false; // buffer is empty and shutdown is true
            }

            // non blocking version of push
            // if queue is full, rather than sleeping, complete operation.
            bool try_push(T item) {
                std::unique_lock<std::mutex> lock(mtx, std::try_to_lock);
                if(!lock.owns_lock() || m_count >= Capacity || m_shutdown) { return false; }

                m_buffer[m_tail] = std::move(item);
                m_tail = (m_tail + 1) % Capacity;
                ++m_count;

                lock.unlock();
                m_cv_not_empty.notify_one();
                return true;
            }

            bool try_pop(T& item) {
                std::unique_lock<std::mutex> lock(mtx, std::try_to_lock);
                if(!lock.owns_lock() || m_count == 0) { return false;}

                item = std::move(m_buffer[m_head]);
                m_head = (m_head + 1) % Capacity;
                --m_count;

                lock.unlock();
                m_cv_not_full.notify_one();
                return true;
            }

            // shutdown every thread to terminate cleaning (producers and consumers)
            void shutdown() {
                {
                    std::lock_guard<std::mutex> lock(mtx);
                    m_shutdown = true;
                }
                
                // notify all thread to wake up and shutdown
                m_cv_not_empty.notify_all();
                m_cv_not_full.notify_all();
            }

            [[nodiscard]] size_t size() const {
                std::lock_guard<std::mutex> lock(mtx);
                return m_count;
            }

            [[nodiscard]] bool empty() const { // nodiscard so the programmer knows it a getter not a setter
                std::lock_guard<std::mutex> lock(mtx);
                return m_count == 0;
            }
    };
} //namespace queues