#pragma once

#include "AppConfig.h"
#include "TimescaleWriter.h"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <mutex>
#include <queue>
#include <string>
#include <vector>

#include <blockingconcurrentqueue.h>
#include <tango/tango.h>

struct IngestMetrics
{
    uint64_t pulled_events{0};
    uint64_t pulled_config_events{0};
    uint64_t queued_events{0};
    uint64_t dropped_null_events{0};
    std::atomic<uint64_t> flush_count{0};
    uint64_t subscribed_attributes{0};
    uint64_t skipped_attributes{0};
    uint64_t subscription_errors{0};
    uint64_t resubscribe_attempts{0};
    uint64_t resubscribe_successes{0};
    uint64_t high_water_pulls{0};
    uint64_t saturated_pulls{0};
};

class PullIngestor
{
  public:
    PullIngestor(AppConfig config, TimescaleWriter &writer, std::atomic<bool> &run_flag);
    ~PullIngestor();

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
        std::chrono::steady_clock::time_point last_queue_pressure_warn{};
        bool active{false};
        uint32_t weight{1};         // [1, max_service_weight] — grows on saturation, decays otherwise
        uint32_t visit_credits{0};  // loops to skip before next service; 0 = service this loop
    };

    struct PendingAdd
    {
        std::string name;
        int type;
        int format;
        int write_type;
    };

    struct QueuePressure
    {
        std::size_t events{0};
        std::size_t capacity{0};
        std::size_t high_water_threshold{0};
        uint32_t fill_percent{0};
        bool high_water{false};
        bool saturated{false};
    };

    struct MetricsReport
    {
        uint64_t pulled_events{0};
        double recv_eps{0.0};
        uint64_t written_events{0};
        double written_eps{0.0};
        uint64_t queued_events{0};
        uint64_t pending_events{0};
        std::size_t approximate_queue_size{0};
        uint64_t flush_count{0};
        uint64_t flush_rows_avg{0};
        std::size_t flush_rows_max{0};
        uint64_t flush_p99_us{0};
        std::size_t flush_samples{0};
        uint64_t event_get_events_p99_us{0};
        std::size_t event_get_events_samples{0};
        uint64_t config_get_events_p99_us{0};
        std::size_t config_get_events_samples{0};
        uint64_t pulled_config_events{0};
        uint64_t dropped_null_events{0};
        uint64_t subscription_errors{0};
        uint64_t high_water_pulls{0};
        uint64_t saturated_pulls{0};
        uint64_t resubscribe_successes{0};
        uint64_t resubscribe_attempts{0};
        std::size_t active_subscriptions{0};
        std::size_t total_subscriptions{0};
        uint64_t skipped_attributes{0};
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
    auto pull_one(Subscription &subscription) -> bool;
    [[nodiscard]] auto queue_pressure_for(std::size_t events) const -> QueuePressure;
    void record_queue_pressure(Subscription &subscription, const QueuePressure &pressure);

    void record_flush_timing(std::size_t rows, std::chrono::microseconds elapsed);
    void writer_loop();
    void setup_verbose_output();
    void teardown_verbose_output();
    void log_line(const std::string &line);
    void render_metrics_report(const MetricsReport &report);
    void render_dashboard_locked(const std::string &text);
    [[nodiscard]] static auto format_metrics_report(const MetricsReport &report) -> std::string;

    // config_ must be declared before event_queue_ (member init order)
    AppConfig config_;
    TimescaleWriter &writer_;
    std::atomic<bool> &run_flag_;
    std::vector<Subscription> subscriptions_;
    IngestMetrics metrics_;
    std::mutex metrics_mutex_;
    mutable std::mutex log_mutex_;
    std::vector<uint64_t> event_get_events_us_;
    std::vector<uint64_t> config_get_events_us_;
    std::mutex flush_timing_mutex_;
    std::vector<uint64_t> flush_us_;
    uint64_t flush_rows_total_{0};
    std::size_t flush_rows_max_{0};
    bool interactive_metrics_{false};
    bool dashboard_initialized_{false};

    static constexpr uint32_t max_service_weight_{8};

    moodycamel::BlockingConcurrentQueue<BufferedEvent> event_queue_;
    std::atomic<bool> writer_stop_{false};

    // add_attribute calls from subscription threads are queued here and
    // drained by the writer thread before each flush to avoid racing on db_
    std::mutex pending_add_mutex_;
    std::queue<PendingAdd> pending_adds_;
};
