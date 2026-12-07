#pragma once

#include <cstdint>
#include <cstddef>
#include <cstring>
#include <string_view>

namespace telemetry {

    // service level enum
    enum class ServiceId : uint32_t {
        kAuth = 0,
        kIngestor = 1,
        kRouter = 2,
        kBilling = 3,
        kWorker = 4,
        kCount = 5
    };

    inline const char* to_string(ServiceId id) noexcept {
        switch (id) {
            case ServiceId::kAuth:      return "auth";
            case ServiceId::kIngestor:  return "ingestor";
            case ServiceId::kRouter:    return "router";
            case ServiceId::kBilling:   return "billing";
            case ServiceId::kWorker:    return "worker";
            default:                    return "unknown";
        }
    }

    // log level enum
    enum class LogLevel : uint32_t {
        kInfo = 0,
        kWarn = 1,
        kError = 2
    };
    
    inline const char* to_string(LogLevel lvl) noexcept {
        switch (lvl) {
            case LogLevel::kInfo:  return "INFO";
            case LogLevel::kWarn:  return "WARN";
            case LogLevel::kError: return "ERROR";
            default:               return "UNKNOWN";
        }
    }

    // TelemetryFrame (64-byte POD cache-line aligned)
    // total size to exactly 64 bytes (1 CPU cache line).

    struct alignas(64) TelemetryFrame {
        uint64_t seq{0};            // 8 bytes: sequence number
        uint64_t timestamp_ns{0};   // 8 bytes: enqueue timestamp in nanoseconds
        uint32_t service_id{0};     // 4 bytes: service identifier
        uint32_t level{0};          // 4 bytes: log level
        float latency_ms{0.0f};     // 4 bytes: service latency in milliseconds
        uint32_t payload_bytes{0};  // 4 bytes: simulated payload size
        uint32_t flags{0};          // 4 bytes: metadata flags
        char msg[28]{};             // 28 bytes: null-terminated message string

        static constexpr uint32_t kFlagBurst  = 1U << 0;
        static constexpr uint32_t kFlagPoison = 1U << 1;

        void set_message(std::string_view text) noexcept {
            size_t len = text.size() < (sizeof(msg) - 1) ? text.size() : (sizeof(msg) - 1);
            std::memcpy(msg, text.data(), len);
            msg[len] = '\0';
        }
    };

    static_assert(sizeof(TelemetryFrame) == 64, "TelemetryFrame must be exactly 64 bytes (1 cache line)");

}