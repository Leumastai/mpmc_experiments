#pragma once

#include <array>
#include <cstddef>
#include <optional>
#include <utility>

template <typename T, std::size_t Capacity>
class FixedQueue {
    static_assert(Capacity > 0, "FixedQueue Capacity must be greater than 0");

private:
    std::array<T, Capacity> buffer_{};
    std::size_t head_ = 0;  // Index of the oldest item (front)
    std::size_t tail_ = 0;  // Index where the next item goes (back)
    std::size_t count_ = 0; // Current number of items

public:
    constexpr FixedQueue() = default;

    // Status checks
    [[nodiscard]] constexpr bool empty() const noexcept { return count_ == 0; }
    [[nodiscard]] constexpr bool full() const noexcept { return count_ == Capacity; }
    [[nodiscard]] constexpr std::size_t size() const noexcept { return count_; }
    [[nodiscard]] constexpr std::size_t capacity() const noexcept { return Capacity; }

    // Push by copy (returns false if full)
    bool push(const T& item) {
        if (full()) {
            return false;
        }
        buffer_[tail_] = item;
        tail_ = (tail_ + 1) % Capacity;
        ++count_;
        return true;
    }

    // Push by move (avoids unnecessary copies for strings/objects)
    bool push(T&& item) {
        if (full()) {
            return false;
        }
        buffer_[tail_] = std::move(item);
        tail_ = (tail_ + 1) % Capacity;
        ++count_;
        return true;
    }

    // Pop the oldest item (returns std::nullopt if empty)
    std::optional<T> pop() {
        if (empty()) {
            return std::nullopt;
        }
        T item = std::move(buffer_[head_]);
        head_ = (head_ + 1) % Capacity;
        --count_;
        return item;
    }

    // Peek at the front item without removing it (caller must ensure !empty())
    [[nodiscard]] const T& front() const {
        return buffer_[head_];
    }

    [[nodiscard]] T& front() {
        return buffer_[head_];
    }

    // Reset the queue
    void clear() noexcept {
        head_ = 0;
        tail_ = 0;
        count_ = 0;
    }
};
