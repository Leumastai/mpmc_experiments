
#pragma  once

#include <cstddef>
#include <utility>
namespace queues {
    
    // generic producve/consumer for any queue that implements push/pop
    template<typename QueueType>
    class Producer{
        private:
            QueueType& m_queue;

        public:
            using ItemType = typename QueueType::value_type;

            explicit Producer(QueueType& queue)
                : m_queue(queue) {}

            // push a single item into the queue
            // do something with the items before pushing to buffer
            bool produce(ItemType item) { return m_queue.push(std::move(item));}
            
            //push a batch/container of item into the queue
            template <typename Container>
            size_t run(const Container& items) {
                size_t count = 0;
                for (const auto& item : items) {
                    // do something with the items before pushing to buffer
                    if (!m_queue.push(item)) {break;}
                    ++count;
                }
                return count;
            }

    };

    template <typename QueueType>
    class Consumer {
        private:
            QueueType& m_queue;

        public:
            using ItemType = typename QueueType::value_type;

            explicit Consumer(QueueType& queue)
                : m_queue(queue) {}

            //pop single item from the queue
            // process the telemetry
            bool consume(ItemType& item) { return m_queue.pop(item); }

            //drain the queue
            template <typename ProcessFn>
            size_t run(ProcessFn&& process_fn) {
                size_t count = 0;
                ItemType item;
                while (m_queue.pop(item)) {
                    process_fn(item);
                    // process the telemetry
                    ++count;
                }
                return count;
            }
    }; // QUEUES_WORKER_HELPERS_DEFINED
}