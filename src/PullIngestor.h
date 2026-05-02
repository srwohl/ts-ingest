#pragma once

#include "AppConfig.h"
#include "TimescaleWriter.h"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include <tango/tango.h>

struct IngestMetrics
{
    uint64_t pulled_events{0};
    uint64_t pulled_config_events{0};
    uint64_t queued_events{0};
    uint64_t dropped_null_events{0};
    uint64_t flush_count{0};
    uint64_t subscribed_attributes{0};
    uint64_t skipped_attributes{0};
    uint64_t subscription_errors{0};
    uint64_t resubscribe_attempts{0};
    uint64_t resubscribe_successes{0};
};

class PullIngestor
{
  public:
    PullIngestor(AppConfig config, TimescaleWriter &writer, std::atomic<bool> &run_flag);

    void run();
    [[nodiscard]] auto metrics() const -> const IngestMetrics &;

  private:
    struct Subscription
    {
        AttributeRequest request;
        std::string attr_name;
        std::string device_attr_name;
        std::string device_name;
        std::shared_ptr<Tango::DeviceProxy> proxy;
        int event_id{-1};
        int conf_event_id{-1};
        hdbpp::HdbEventDataType event_type;
        std::chrono::steady_clock::time_point next_retry_at{};
        bool active{false};
    };

    void subscribe_all();
    auto make_subscription(const AttributeRequest &attribute) -> Subscription;
    void activate_subscriptions_concurrently(const std::vector<Subscription *> &subscriptions, bool is_retry);
    auto activate_subscription(Subscription &subscription, std::shared_ptr<Tango::DeviceProxy> proxy) -> bool;
    void mark_subscription_failed(Subscription &subscription, const std::string &message);
    void retry_inactive_subscriptions(const std::chrono::steady_clock::time_point now);
    void deactivate_subscription(Subscription &subscription, const char *reason);
    void unsubscribe_all();
    auto configure_attribute_events(Tango::DeviceProxy &proxy,
                                    const std::string &device_attr_name,
                                    const SourceEventConfig &event_config,
                                    Tango::AttributeInfoEx info) const -> Tango::AttributeInfoEx;
    static auto build_event_type(const std::string &attr_name, const Tango::AttributeInfoEx &info)
        -> hdbpp::HdbEventDataType;
    auto subscribe_event(Tango::DeviceProxy &proxy, const std::string &device_attr_name) const -> int;

    void pull_config_events(Subscription &subscription);
    void pull_one(Subscription &subscription,
                  std::vector<BufferedEvent> &buffered_events,
                  std::chrono::steady_clock::time_point &oldest_in_batch,
                  bool &has_batch_rows);

    void flush_if_needed(const std::chrono::steady_clock::time_point now,
                         std::vector<BufferedEvent> &buffered_events,
                         std::chrono::steady_clock::time_point &oldest_in_batch,
                         bool &has_batch_rows,
                         bool force);

    AppConfig config_;
    TimescaleWriter &writer_;
    std::atomic<bool> &run_flag_;
    std::vector<Subscription> subscriptions_;
    IngestMetrics metrics_;
    std::mutex writer_mutex_;
    std::mutex metrics_mutex_;
    mutable std::mutex log_mutex_;
};
