#include "PullIngestor.h"

#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <future>
#include <iomanip>
#include <iostream>
#include <map>
#include <sstream>
#include <stdexcept>
#include <thread>
#include <utility>

#include <unistd.h>

namespace
{
constexpr auto RetryDelay = std::chrono::seconds(5);
constexpr auto VerboseReportInterval = std::chrono::seconds(5);
constexpr auto QueuePressureWarnInterval = std::chrono::seconds(5);
constexpr std::size_t DashboardHeight = 11;

struct ParsedAttributeName
{
    std::string device_name;
    std::string attr_name;
    std::string storage_name;
};

auto parse_attribute_name(const std::string &full_attr_name) -> ParsedAttributeName
{
    std::string tango_host;
    std::string device_attr_name = full_attr_name;

    constexpr std::string_view tango_prefix{"tango://"};
    if(device_attr_name.rfind(tango_prefix, 0) == 0)
    {
        const auto host_end = device_attr_name.find('/', tango_prefix.size());
        if(host_end == std::string::npos || host_end + 1 == device_attr_name.size())
        {
            throw std::runtime_error("Attribute must be specified as tango://<host:port>/<device>/<attribute>: " +
                                     full_attr_name);
        }

        tango_host = device_attr_name.substr(0, host_end);
        device_attr_name = device_attr_name.substr(host_end + 1);
    }

    const auto attr_separator = device_attr_name.rfind('/');
    if(attr_separator == std::string::npos || attr_separator == 0 || attr_separator + 1 == full_attr_name.size())
    {
        throw std::runtime_error("Attribute must be specified as <device>/<attribute>: " + full_attr_name);
    }

    if(tango_host.empty())
    {
        const char *env_tango_host = std::getenv("TANGO_HOST");
        if(env_tango_host != nullptr && env_tango_host[0] != '\0')
        {
            tango_host = std::string(tango_prefix) + env_tango_host;
        }
    }

    const std::string storage_name = tango_host.empty() ? device_attr_name : tango_host + "/" + device_attr_name;

    return ParsedAttributeName{
        .device_name = device_attr_name.substr(0, attr_separator),
        .attr_name = device_attr_name.substr(attr_separator + 1),
        .storage_name = storage_name,
    };
}

auto percentile99_us(std::vector<uint64_t> &samples) -> uint64_t
{
    if(samples.empty())
    {
        return 0;
    }

    const auto index = ((samples.size() * 99) + 99) / 100 - 1;
    std::nth_element(samples.begin(), samples.begin() + static_cast<std::ptrdiff_t>(index), samples.end());
    return samples[index];
}

} // namespace

PullIngestor::PullIngestor(AppConfig config, TimescaleWriter &writer, std::atomic<bool> &run_flag)
    : config_(std::move(config)),
      writer_(writer),
      run_flag_(run_flag),
      event_queue_(static_cast<size_t>(config_.event_queue_size) * config_.attributes.size())
{
}

PullIngestor::~PullIngestor()
{
    teardown_verbose_output();
}

void PullIngestor::run()
{
    setup_verbose_output();

    if(config_.verbose)
    {
        std::ostringstream line;
        line << "Starting subscriptions for " << config_.attributes.size() << " configured attributes";
        log_line(line.str());
    }

    subscribe_all();

    if(config_.verbose)
    {
        std::ostringstream line;
        line << "Running. subscribed=" << subscriptions_.size() << " skipped=" << metrics_.skipped_attributes
             << " queue_size=" << config_.event_queue_size << " batch_rows=" << config_.max_batch_rows
             << " batch_age_ms=" << config_.max_batch_age_ms;
        log_line(line.str());
    }

    std::thread writer_thread([this] { writer_loop(); });

    std::size_t next_subscription = 0;
    auto last_report = std::chrono::steady_clock::now();
    uint64_t last_report_pulled = metrics_.pulled_events;
    uint64_t last_report_written = writer_.total_rows_written();

    while(run_flag_.load())
    {
        bool any_events_pulled = false;
        const auto now = std::chrono::steady_clock::now();

        retry_inactive_subscriptions(now);

        for(std::size_t i = 0; i < subscriptions_.size(); ++i)
        {
            auto &subscription = subscriptions_[(next_subscription + i) % subscriptions_.size()];
            if(!subscription.active)
            {
                continue;
            }

            if(subscription.visit_credits > 0)
            {
                --subscription.visit_credits;
                continue;
            }

            const auto before = metrics_.pulled_events;
            pull_config_events(subscription);
            const bool saturated = pull_one(subscription);
            if(metrics_.pulled_events != before)
            {
                any_events_pulled = true;
            }

            if(saturated)
                subscription.weight = std::min(subscription.weight + 1, max_service_weight_);
            else if(subscription.weight > 1)
                --subscription.weight;

            // Higher weight = shorter skip = more frequent visits.
            // weight==max → credits=0 → visited every loop.
            // weight==1   → credits=max-1 → visited once every max loops.
            subscription.visit_credits = max_service_weight_ - subscription.weight;
        }

        next_subscription = (next_subscription + 1) % subscriptions_.size();

        if(config_.verbose)
        {
            const auto now2 = std::chrono::steady_clock::now();
            if(now2 - last_report >= VerboseReportInterval)
            {
                const auto report_elapsed = std::chrono::duration<double>(now2 - last_report).count();
                const auto written = writer_.total_rows_written();
                const auto recv_eps =
                    report_elapsed > 0.0
                        ? static_cast<double>(metrics_.pulled_events - last_report_pulled) / report_elapsed
                        : 0.0;
                const auto written_eps =
                    report_elapsed > 0.0 ? static_cast<double>(written - last_report_written) / report_elapsed : 0.0;
                const auto event_get_events_samples = event_get_events_us_.size();
                const auto config_get_events_samples = config_get_events_us_.size();
                const auto event_get_events_p99_us = percentile99_us(event_get_events_us_);
                const auto config_get_events_p99_us = percentile99_us(config_get_events_us_);
                std::vector<uint64_t> flush_us;
                uint64_t flush_rows_total = 0;
                std::size_t flush_rows_max = 0;
                {
                    std::lock_guard<std::mutex> lock(flush_timing_mutex_);
                    flush_us.swap(flush_us_);
                    flush_rows_total = flush_rows_total_;
                    flush_rows_max = flush_rows_max_;
                    flush_rows_total_ = 0;
                    flush_rows_max_ = 0;
                }
                const auto flush_samples = flush_us.size();
                const auto flush_p99_us = percentile99_us(flush_us);
                const auto flush_rows_avg = flush_samples == 0 ? 0 : flush_rows_total / flush_samples;
                const auto pending = metrics_.queued_events > written ? metrics_.queued_events - written : 0;

                const auto active_subscriptions =
                    static_cast<std::size_t>(std::count_if(subscriptions_.begin(), subscriptions_.end(), [](const auto &s) {
                        return s.active;
                    }));

                render_metrics_report(MetricsReport{
                    .pulled_events = metrics_.pulled_events,
                    .recv_eps = recv_eps,
                    .written_events = written,
                    .written_eps = written_eps,
                    .queued_events = metrics_.queued_events,
                    .pending_events = pending,
                    .approximate_queue_size = event_queue_.size_approx(),
                    .flush_count = metrics_.flush_count.load(std::memory_order_relaxed),
                    .flush_rows_avg = flush_rows_avg,
                    .flush_rows_max = flush_rows_max,
                    .flush_p99_us = flush_p99_us,
                    .flush_samples = flush_samples,
                    .event_get_events_p99_us = event_get_events_p99_us,
                    .event_get_events_samples = event_get_events_samples,
                    .config_get_events_p99_us = config_get_events_p99_us,
                    .config_get_events_samples = config_get_events_samples,
                    .pulled_config_events = metrics_.pulled_config_events,
                    .dropped_null_events = metrics_.dropped_null_events,
                    .subscription_errors = metrics_.subscription_errors,
                    .high_water_pulls = metrics_.high_water_pulls,
                    .saturated_pulls = metrics_.saturated_pulls,
                    .resubscribe_successes = metrics_.resubscribe_successes,
                    .resubscribe_attempts = metrics_.resubscribe_attempts,
                    .active_subscriptions = active_subscriptions,
                    .total_subscriptions = subscriptions_.size(),
                    .skipped_attributes = metrics_.skipped_attributes,
                });
                event_get_events_us_.clear();
                config_get_events_us_.clear();
                last_report_pulled = metrics_.pulled_events;
                last_report_written = written;
                last_report = now2;
            }
        }

        if(!any_events_pulled && config_.idle_sleep_us > 0)
        {
            std::this_thread::sleep_for(std::chrono::microseconds(config_.idle_sleep_us));
        }
    }

    // Final drain: pull any events still sitting in Tango's internal queues
    // before we unsubscribe. Must happen while the subscription IDs are still
    // valid and before unsubscribe_all() needs to acquire Tango-internal locks.
    for(auto &subscription : subscriptions_)
    {
        if(!subscription.active)
        {
            continue;
        }
        pull_config_events(subscription);
        pull_one(subscription);
    }

    // Unsubscribe while the writer thread is still running. Tango's delivery
    // threads will deadlock if their internal queues are full and nobody is
    // draining — unsubscribing stops them from pushing before that happens.
    unsubscribe_all();

    // Signal the writer to stop and wait for it to flush everything in the
    // MPSC queue to the DB before we return.
    writer_stop_.store(true, std::memory_order_release);
    writer_thread.join();
    teardown_verbose_output();
}

auto PullIngestor::metrics() const -> const IngestMetrics &
{
    return metrics_;
}

void PullIngestor::record_flush_timing(std::size_t rows, std::chrono::microseconds elapsed)
{
    if(!config_.verbose)
    {
        return;
    }

    std::lock_guard<std::mutex> lock(flush_timing_mutex_);
    flush_us_.push_back(static_cast<uint64_t>(elapsed.count()));
    flush_rows_total_ += rows;
    flush_rows_max_ = std::max(flush_rows_max_, rows);
}

void PullIngestor::setup_verbose_output()
{
    if(!config_.verbose)
    {
        return;
    }

    interactive_metrics_ = isatty(fileno(stderr)) == 1;
    if(!interactive_metrics_)
    {
        return;
    }

    std::lock_guard<std::mutex> lock(log_mutex_);
    std::cerr << "\033[2J\033[H";
    render_dashboard_locked(format_metrics_report(MetricsReport{
        .total_subscriptions = config_.attributes.size(),
    }));
    std::cerr << "\033[" << (DashboardHeight + 1) << ";r";
    std::cerr << "\033[" << (DashboardHeight + 1) << ";1H" << std::flush;
    dashboard_initialized_ = true;
}

void PullIngestor::teardown_verbose_output()
{
    if(!interactive_metrics_ || !dashboard_initialized_)
    {
        return;
    }

    std::lock_guard<std::mutex> lock(log_mutex_);
    std::cerr << "\033[r"
              << "\033[" << (DashboardHeight + 1) << ";1H" << std::flush;
    dashboard_initialized_ = false;
}

void PullIngestor::log_line(const std::string &line)
{
    std::lock_guard<std::mutex> lock(log_mutex_);
    std::cerr << line << '\n';
}

void PullIngestor::render_metrics_report(const MetricsReport &report)
{
    const auto text = format_metrics_report(report);

    std::lock_guard<std::mutex> lock(log_mutex_);
    if(!interactive_metrics_)
    {
        std::cerr << text << '\n';
        return;
    }

    if(!dashboard_initialized_)
    {
        std::cerr << "\033[2J\033[H";
        std::cerr << "\033[" << (DashboardHeight + 1) << ";r";
        dashboard_initialized_ = true;
    }

    std::cerr << "\033[s";
    render_dashboard_locked(text);
    std::cerr << "\033[u" << std::flush;
}

void PullIngestor::render_dashboard_locked(const std::string &text)
{
    std::istringstream lines(text);
    std::string line;
    for(std::size_t row = 1; row <= DashboardHeight; ++row)
    {
        std::getline(lines, line);
        std::cerr << "\033[" << row << ";1H"
                  << "\033[2K" << line;
    }
}

auto PullIngestor::format_metrics_report(const MetricsReport &report) -> std::string
{
    constexpr std::size_t CellWidth = 26;

    auto truncate = [](std::string text) {
        if(text.size() > CellWidth)
        {
            text.resize(CellWidth);
        }
        return text;
    };

    auto cell = [&](std::string text) {
        text = truncate(std::move(text));
        std::ostringstream formatted;
        formatted << ' ' << std::left << std::setw(static_cast<int>(CellWidth)) << text << std::right << ' ';
        return formatted.str();
    };

    auto border = [] {
        std::ostringstream formatted;
        formatted << '+';
        for(std::size_t i = 0; i < 3; ++i)
        {
            formatted << std::string(CellWidth + 2, '-') << '+';
        }
        return formatted.str();
    };

    auto row = [&](std::string first, std::string second, std::string third) {
        std::ostringstream formatted;
        formatted << '|' << cell(std::move(first)) << '|' << cell(std::move(second)) << '|'
                  << cell(std::move(third)) << '|';
        return formatted.str();
    };

    auto fixed1 = [](double value) {
        std::ostringstream formatted;
        formatted << std::fixed << std::setprecision(1) << value;
        return formatted.str();
    };

    std::ostringstream out;
    out << "hdbpp-ts-ingest metrics\n";
    out << border() << '\n';
    out << row("subscriptions",
               "active " + std::to_string(report.active_subscriptions) + "/" +
                   std::to_string(report.total_subscriptions),
               "skipped " + std::to_string(report.skipped_attributes))
        << '\n';
    out << row("events",
               "recv " + std::to_string(report.pulled_events) + " @ " + fixed1(report.recv_eps) + "/s",
               "config " + std::to_string(report.pulled_config_events))
        << '\n';
    out << row("writer",
               "written " + std::to_string(report.written_events) + " @ " + fixed1(report.written_eps) + "/s",
               "pending " + std::to_string(report.pending_events))
        << '\n';
    out << row("queues",
               "enqueued " + std::to_string(report.queued_events),
               "mpsc~ " + std::to_string(report.approximate_queue_size))
        << '\n';
    out << row("flush",
               "count " + std::to_string(report.flush_count) + " avg " + std::to_string(report.flush_rows_avg),
               "max " + std::to_string(report.flush_rows_max) + " p99 " + std::to_string(report.flush_p99_us) + "us")
        << '\n';
    out << row("tango get_events",
               "event p99 " + std::to_string(report.event_get_events_p99_us) + "us " +
                   std::to_string(report.event_get_events_samples) + "x",
               "config p99 " + std::to_string(report.config_get_events_p99_us) + "us " +
                   std::to_string(report.config_get_events_samples) + "x")
        << '\n';
    out << row("health",
               "high80 " + std::to_string(report.high_water_pulls),
               "saturated " + std::to_string(report.saturated_pulls) + " errors " +
                   std::to_string(report.subscription_errors))
        << '\n';
    out << row("resubscribe",
               "success " + std::to_string(report.resubscribe_successes) + "/" +
                   std::to_string(report.resubscribe_attempts),
               "dropped_null " + std::to_string(report.dropped_null_events))
        << '\n';
    out << border();
    return out.str();
}

void PullIngestor::writer_loop()
{
    std::vector<BufferedEvent> batch;
    batch.reserve(config_.max_batch_rows);
    const auto max_batch_age = std::chrono::microseconds(static_cast<int64_t>(config_.max_batch_age_ms) * 1000);
    const auto timeout_us = max_batch_age.count();

    auto flush_batch = [this, &batch](const char *context) {
        if(batch.empty())
        {
            return;
        }

        const auto rows = batch.size();
        const auto flush_start = std::chrono::steady_clock::now();
        try
        {
            writer_.flush(batch);
        }
        catch(const Tango::DevFailed &error)
        {
            std::lock_guard<std::mutex> lock(log_mutex_);
            std::cerr << "Error flushing " << rows << " events " << context << '\n';
            Tango::Except::print_exception(error);
        }
        catch(const std::exception &err)
        {
            std::lock_guard<std::mutex> lock(log_mutex_);
            std::cerr << "Error flushing " << rows << " events " << context << ": " << err.what() << '\n';
        }

        record_flush_timing(rows,
                            std::chrono::duration_cast<std::chrono::microseconds>(
                                std::chrono::steady_clock::now() - flush_start));
        ++metrics_.flush_count;
        batch.clear();
    };

    for(;;)
    {
        // Swap pending add_attribute requests out under a short lock so
        // subscription threads are never blocked for a full DB round-trip.
        std::queue<PendingAdd> local_adds;
        {
            std::lock_guard<std::mutex> lock(pending_add_mutex_);
            local_adds.swap(pending_adds_);
        }
        while(!local_adds.empty())
        {
            auto &a = local_adds.front();
            try
            {
                writer_.add_attribute(a.name, a.type, a.format, a.write_type);
            }
            catch(const std::exception &err)
            {
                std::lock_guard<std::mutex> lock(log_mutex_);
                std::cerr << "Warning: add_attribute failed for " << a.name << ": " << err.what() << '\n';
            }
            local_adds.pop();
        }

        if(writer_stop_.load(std::memory_order_relaxed))
        {
            // drain remaining events without blocking
            batch.clear();
            while(event_queue_.try_dequeue_bulk(std::back_inserter(batch), config_.max_batch_rows) > 0)
            {
                flush_batch("on shutdown");
            }
            break;
        }

        batch.clear();
        const size_t first_count = event_queue_.wait_dequeue_bulk_timed(std::back_inserter(batch), 1, timeout_us);
        if(first_count == 0)
        {
            continue;
        }

        const auto deadline = std::chrono::steady_clock::now() + max_batch_age;
        while(batch.size() < config_.max_batch_rows && !writer_stop_.load(std::memory_order_relaxed))
        {
            const auto now = std::chrono::steady_clock::now();
            if(now >= deadline)
            {
                break;
            }

            const auto remaining = std::chrono::duration_cast<std::chrono::microseconds>(deadline - now).count();
            event_queue_.wait_dequeue_bulk_timed(
                std::back_inserter(batch), config_.max_batch_rows - batch.size(), remaining);
        }

        flush_batch("");
    }
}

void PullIngestor::subscribe_all()
{
    subscriptions_.reserve(config_.attributes.size());

    for(const auto &attribute : config_.attributes)
    {
        subscriptions_.push_back(make_subscription(attribute));
    }

    if(subscriptions_.empty())
    {
        throw std::runtime_error("No subscriptions were configured");
    }

    std::vector<Subscription *> pending;
    pending.reserve(subscriptions_.size());
    for(auto &subscription : subscriptions_)
    {
        pending.push_back(&subscription);
    }
    activate_subscriptions_concurrently(pending, false);
}

auto PullIngestor::make_subscription(const AttributeRequest &attribute) -> Subscription
{
    const auto parsed_attr = parse_attribute_name(attribute.name);

    return Subscription{
        .request = attribute,
        .attr_name = parsed_attr.storage_name,
        .device_attr_name = parsed_attr.attr_name,
        .device_name = parsed_attr.device_name,
        .proxy = nullptr,
        .event_type = {},
        .next_retry_at = std::chrono::steady_clock::now(),
    };
}

void PullIngestor::activate_subscriptions_concurrently(const std::vector<Subscription *> &subscriptions, bool is_retry)
{
    std::map<std::string, std::vector<Subscription *>> subscriptions_by_device;
    for(auto *subscription : subscriptions)
    {
        subscriptions_by_device[subscription->device_name].push_back(subscription);
    }

    std::vector<std::future<void>> futures;
    futures.reserve(config_.subscribe_concurrency);

    auto wait_for_one = [&futures]() {
        futures.front().get();
        futures.erase(futures.begin());
    };

    for(auto &[device_name, device_subscriptions] : subscriptions_by_device)
    {
        while(futures.size() >= config_.subscribe_concurrency)
        {
            wait_for_one();
        }

        futures.push_back(std::async(std::launch::async, [this, device_name, device_subscriptions, is_retry]() {
            std::shared_ptr<Tango::DeviceProxy> proxy;
            const auto proxy_start = std::chrono::steady_clock::now();

            try
            {
                proxy = std::make_shared<Tango::DeviceProxy>(device_name);
            }
            catch(const Tango::DevFailed &error)
            {
                for(auto *subscription : device_subscriptions)
                {
                    if(is_retry)
                    {
                        std::lock_guard<std::mutex> lock(metrics_mutex_);
                        ++metrics_.resubscribe_attempts;
                    }
                    mark_subscription_failed(*subscription, "failed to create Tango device proxy");
                }

                std::lock_guard<std::mutex> lock(log_mutex_);
                Tango::Except::print_exception(error);
                return;
            }

            if(config_.verbose)
            {
                const auto proxy_ms =
                    std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - proxy_start);
                std::lock_guard<std::mutex> lock(log_mutex_);
                std::cerr << "Created Tango proxy for " << device_name << " proxy_ms=" << proxy_ms.count()
                          << " attributes=" << device_subscriptions.size() << '\n';
            }

            for(auto *subscription : device_subscriptions)
            {
                if(is_retry)
                {
                    std::lock_guard<std::mutex> lock(metrics_mutex_);
                    ++metrics_.resubscribe_attempts;
                }

                const bool activated = activate_subscription(*subscription, proxy);

                if(is_retry && activated)
                {
                    std::lock_guard<std::mutex> lock(metrics_mutex_);
                    ++metrics_.resubscribe_successes;
                }
            }
        }));
    }

    for(auto &future : futures)
    {
        future.get();
    }
}

auto PullIngestor::activate_subscription(Subscription &subscription, std::shared_ptr<Tango::DeviceProxy> proxy) -> bool
{
    int event_id = -1;
    int conf_event_id = -1;
    const auto start = std::chrono::steady_clock::now();

    try
    {
        subscription.proxy = std::move(proxy);
        auto &device_proxy = *subscription.proxy;

        if(config_.verbose)
        {
            std::lock_guard<std::mutex> lock(log_mutex_);
            std::cerr << "Subscribing " << subscription.request.name << " as " << subscription.attr_name << '\n';
        }

        auto step_start = std::chrono::steady_clock::now();
        const Tango::AttributeInfoEx info = configure_attribute_events(
            device_proxy,
            subscription.device_attr_name,
            subscription.request.event_config,
            device_proxy.get_attribute_config(subscription.device_attr_name));
        const auto config_ms =
            std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - step_start);

        step_start = std::chrono::steady_clock::now();
        if(config_.add_attributes)
        {
            std::lock_guard<std::mutex> lock(pending_add_mutex_);
            pending_adds_.push({subscription.attr_name, info.data_type, info.data_format, info.writable});
        }
        const auto add_ms =
            std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - step_start);

        step_start = std::chrono::steady_clock::now();
        conf_event_id =
            device_proxy.subscribe_event(subscription.device_attr_name, Tango::ATTR_CONF_EVENT, config_.event_queue_size, false);
        const auto conf_sub_ms =
            std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - step_start);

        step_start = std::chrono::steady_clock::now();
        event_id = subscribe_event(device_proxy, subscription.device_attr_name);
        const auto data_sub_ms =
            std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - step_start);

        subscription.event_id = event_id;
        subscription.conf_event_id = conf_event_id;
        subscription.event_type = build_event_type(subscription.attr_name, info);
        subscription.active = true;
        {
            std::lock_guard<std::mutex> lock(metrics_mutex_);
            ++metrics_.subscribed_attributes;
        }

        if(config_.verbose)
        {
            const auto total_ms =
                std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - start);
            std::lock_guard<std::mutex> lock(log_mutex_);
            std::cerr << "Subscribed " << subscription.attr_name << " event_id=" << event_id
                      << " conf_event_id=" << conf_event_id
                      << " timings_ms=config:" << config_ms.count()
                      << ",add:" << add_ms.count()
                      << ",conf_sub:" << conf_sub_ms.count()
                      << ",data_sub:" << data_sub_ms.count()
                      << ",total:" << total_ms.count() << '\n';
        }
        return true;
    }
    catch(const Tango::DevFailed &error)
    {
        if(subscription.proxy != nullptr)
        {
            try
            {
                if(event_id >= 0)
                {
                    subscription.proxy->unsubscribe_event(event_id);
                }
                if(conf_event_id >= 0)
                {
                    subscription.proxy->unsubscribe_event(conf_event_id);
                }
            }
            catch(const Tango::DevFailed &)
            {
            }
        }

        subscription.event_id = -1;
        subscription.conf_event_id = -1;
        subscription.active = false;
        subscription.next_retry_at = std::chrono::steady_clock::now() + RetryDelay;
        {
            std::lock_guard<std::mutex> lock(metrics_mutex_);
            ++metrics_.skipped_attributes;
        }

        {
            std::lock_guard<std::mutex> lock(log_mutex_);
            std::cerr << "Skipping attribute due to Tango error: " << subscription.request.name
                      << " (will retry in " << RetryDelay.count() << "s)\n";
            Tango::Except::print_exception(error);
        }
    }
    catch(const std::exception &error)
    {
        subscription.event_id = -1;
        subscription.conf_event_id = -1;
        subscription.active = false;
        subscription.next_retry_at = std::chrono::steady_clock::now() + RetryDelay;
        {
            std::lock_guard<std::mutex> lock(metrics_mutex_);
            ++metrics_.skipped_attributes;
        }
        {
            std::lock_guard<std::mutex> lock(log_mutex_);
            std::cerr << "Skipping attribute due to error: " << subscription.request.name << " (" << error.what()
                      << "; will retry in " << RetryDelay.count() << "s)\n";
        }
    }

    return false;
}

void PullIngestor::mark_subscription_failed(Subscription &subscription, const std::string &message)
{
    subscription.event_id = -1;
    subscription.conf_event_id = -1;
    subscription.active = false;
    subscription.next_retry_at = std::chrono::steady_clock::now() + RetryDelay;

    {
        std::lock_guard<std::mutex> lock(metrics_mutex_);
        ++metrics_.skipped_attributes;
    }

    {
        std::lock_guard<std::mutex> lock(log_mutex_);
        std::cerr << "Skipping attribute due to error: " << subscription.request.name << " (" << message
                  << "; will retry in " << RetryDelay.count() << "s)\n";
    }
}

void PullIngestor::retry_inactive_subscriptions(const std::chrono::steady_clock::time_point now)
{
    std::vector<Subscription *> due;

    for(auto &subscription : subscriptions_)
    {
        if(subscription.active || now < subscription.next_retry_at)
        {
            continue;
        }

        due.push_back(&subscription);
    }

    if(!due.empty())
    {
        activate_subscriptions_concurrently(due, true);
    }
}

void PullIngestor::deactivate_subscription(Subscription &subscription, const char *reason)
{
    if(config_.verbose)
    {
        std::lock_guard<std::mutex> lock(log_mutex_);
        std::cerr << "Subscription inactive for " << subscription.attr_name << ": " << reason
                  << "; will retry in " << RetryDelay.count() << "s\n";
    }

    try
    {
        if(subscription.proxy != nullptr && subscription.event_id >= 0)
        {
            subscription.proxy->unsubscribe_event(subscription.event_id);
        }
        if(subscription.proxy != nullptr && subscription.conf_event_id >= 0)
        {
            subscription.proxy->unsubscribe_event(subscription.conf_event_id);
        }
    }
    catch(const Tango::DevFailed &)
    {
    }

    subscription.event_id = -1;
    subscription.conf_event_id = -1;
    subscription.active = false;
    subscription.next_retry_at = std::chrono::steady_clock::now() + RetryDelay;
    ++metrics_.subscription_errors;
}

void PullIngestor::unsubscribe_all()
{
    for(auto &subscription : subscriptions_)
    {
        try
        {
            if(subscription.proxy != nullptr && subscription.event_id >= 0)
            {
                subscription.proxy->unsubscribe_event(subscription.event_id);
                subscription.event_id = -1;
            }
            if(subscription.proxy != nullptr && subscription.conf_event_id >= 0)
            {
                subscription.proxy->unsubscribe_event(subscription.conf_event_id);
                subscription.conf_event_id = -1;
            }
        }
        catch(const Tango::DevFailed &)
        {
        }
    }
}

auto PullIngestor::configure_attribute_events(Tango::DeviceProxy &proxy,
                                              const std::string &device_attr_name,
                                              const SourceEventConfig &event_config,
                                              Tango::AttributeInfoEx info) const -> Tango::AttributeInfoEx
{
    if(!config_.configure_source_events)
    {
        return info;
    }

    bool changed = false;

    if(!event_config.archive_rel_change.empty())
    {
        info.events.arch_event.archive_rel_change = event_config.archive_rel_change;
        changed = true;
    }
    if(!event_config.archive_abs_change.empty())
    {
        info.events.arch_event.archive_abs_change = event_config.archive_abs_change;
        changed = true;
    }
    if(!event_config.archive_period.empty())
    {
        info.events.arch_event.archive_period = event_config.archive_period;
        changed = true;
    }
    if(!event_config.change_rel_change.empty())
    {
        info.events.ch_event.rel_change = event_config.change_rel_change;
        changed = true;
    }
    if(!event_config.change_abs_change.empty())
    {
        info.events.ch_event.abs_change = event_config.change_abs_change;
        changed = true;
    }
    if(!event_config.periodic_event_period.empty())
    {
        info.events.per_event.period = event_config.periodic_event_period;
        changed = true;
    }

    if(!changed)
    {
        return info;
    }

    try
    {
        Tango::AttributeInfoListEx attributes;
        attributes.push_back(info);
        proxy.set_attribute_config(attributes);
        return proxy.get_attribute_config(device_attr_name);
    }
    catch(const Tango::DevFailed &error)
    {
        if(config_.verbose)
        {
            std::lock_guard<std::mutex> lock(log_mutex_);
            std::cerr << "Warning: failed to update source event config for " << device_attr_name
                      << "; subscribing with existing config\n";
            Tango::Except::print_exception(error);
        }
        return proxy.get_attribute_config(device_attr_name);
    }
}

auto PullIngestor::build_event_type(const std::string &attr_name, const Tango::AttributeInfoEx &info)
    -> hdbpp::HdbEventDataType
{
    hdbpp::HdbEventDataType event_type{};
    event_type.attr_name = attr_name;
    event_type.max_dim_x = static_cast<int>(info.max_dim_x);
    event_type.max_dim_y = static_cast<int>(info.max_dim_y);
    event_type.data_type = info.data_type;
    event_type.data_format = info.data_format;
    event_type.write_type = info.writable;
    return event_type;
}

auto PullIngestor::subscribe_event(Tango::DeviceProxy &proxy, const std::string &device_attr_name) const -> int
{
    const bool stateless = false;

    if(config_.event_mode == AppConfig::EventMode::Archive)
    {
        return proxy.subscribe_event(device_attr_name, Tango::ARCHIVE_EVENT, config_.event_queue_size, stateless);
    }

    if(config_.event_mode == AppConfig::EventMode::Change)
    {
        return proxy.subscribe_event(device_attr_name, Tango::CHANGE_EVENT, config_.event_queue_size, stateless);
    }

    try
    {
        return proxy.subscribe_event(device_attr_name, Tango::ARCHIVE_EVENT, config_.event_queue_size, stateless);
    }
    catch(const Tango::DevFailed &)
    {
        return proxy.subscribe_event(device_attr_name, Tango::CHANGE_EVENT, config_.event_queue_size, stateless);
    }
}

void PullIngestor::pull_config_events(Subscription &subscription)
{
    if(subscription.proxy == nullptr || subscription.conf_event_id < 0)
    {
        return;
    }

    try
    {
        if(subscription.proxy->is_event_queue_empty(subscription.conf_event_id))
        {
            return;
        }
    }
    catch(const Tango::DevFailed &)
    {
        deactivate_subscription(subscription, "config event queue check failed");
        return;
    }

    Tango::AttrConfEventDataList events;
    try
    {
        const auto pull_start = std::chrono::steady_clock::now();
        subscription.proxy->get_events(subscription.conf_event_id, events);
        const auto pull_us =
            std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - pull_start);
        if(config_.verbose)
        {
            config_get_events_us_.push_back(static_cast<uint64_t>(pull_us.count()));
        }
    }
    catch(const Tango::DevFailed &)
    {
        deactivate_subscription(subscription, "config event pull failed");
        return;
    }

    metrics_.pulled_config_events += static_cast<uint64_t>(events.size());

    for(auto *&raw_event : events)
    {
        if(raw_event == nullptr)
        {
            continue;
        }

        std::unique_ptr<Tango::AttrConfEventData> event(raw_event);
        raw_event = nullptr;
        if(!event->err && event->attr_conf != nullptr)
        {
            subscription.event_type = build_event_type(subscription.attr_name, *event->attr_conf);
        }
    }
}

auto PullIngestor::pull_one(Subscription &subscription) -> bool
{
    if(subscription.proxy == nullptr || subscription.event_id < 0)
    {
        return false;
    }

    try
    {
        if(subscription.proxy->is_event_queue_empty(subscription.event_id))
        {
            return false;
        }
    }
    catch(const Tango::DevFailed &)
    {
        deactivate_subscription(subscription, "event queue check failed");
        return false;
    }

    Tango::EventDataList events;
    try
    {
        const auto pull_start = std::chrono::steady_clock::now();
        subscription.proxy->get_events(subscription.event_id, events);
        const auto pull_us =
            std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - pull_start);
        if(config_.verbose)
        {
            event_get_events_us_.push_back(static_cast<uint64_t>(pull_us.count()));
        }
    }
    catch(const Tango::DevFailed &)
    {
        deactivate_subscription(subscription, "event pull failed");
        return false;
    }

    metrics_.pulled_events += static_cast<uint64_t>(events.size());

    const auto pressure = queue_pressure_for(events.size());
    record_queue_pressure(subscription, pressure);

    for(auto *&raw_event : events)
    {
        if(raw_event == nullptr)
        {
            ++metrics_.dropped_null_events;
            continue;
        }

        std::unique_ptr<Tango::EventData> event(raw_event);
        raw_event = nullptr;
        event->attr_name = subscription.attr_name;

        if(event->err && event->attr_value == nullptr)
        {
            event->attr_value = new Tango::DeviceAttribute();
        }

        event_queue_.enqueue(BufferedEvent{
            .event = std::move(event),
            .event_type = subscription.event_type,
        });

        ++metrics_.queued_events;
    }

    return pressure.saturated;
}

auto PullIngestor::queue_pressure_for(std::size_t events) const -> QueuePressure
{
    const auto capacity = static_cast<std::size_t>(config_.event_queue_size);
    const auto high_water_threshold = (capacity * 4 + 4) / 5;
    const auto fill_percent = capacity == 0 ? 0 : static_cast<uint32_t>((events * 100) / capacity);

    return QueuePressure{
        .events = events,
        .capacity = capacity,
        .high_water_threshold = high_water_threshold,
        .fill_percent = fill_percent,
        .high_water = events >= high_water_threshold,
        .saturated = events >= capacity,
    };
}

void PullIngestor::record_queue_pressure(Subscription &subscription, const QueuePressure &pressure)
{
    if(!pressure.high_water)
    {
        return;
    }

    ++metrics_.high_water_pulls;
    if(pressure.saturated)
    {
        ++metrics_.saturated_pulls;
    }

    const auto now = std::chrono::steady_clock::now();
    if(now - subscription.last_queue_pressure_warn < QueuePressureWarnInterval)
    {
        return;
    }

    subscription.last_queue_pressure_warn = now;
    std::ostringstream line;
    if(pressure.saturated)
    {
        line << "[warn] event buffer saturated for " << subscription.attr_name
             << " (" << pressure.events << "/" << pressure.capacity << " events drained, "
             << pressure.fill_percent << "% full, tango may have dropped events)";
    }
    else
    {
        line << "[warn] event buffer high-water for " << subscription.attr_name
             << " (" << pressure.events << "/" << pressure.capacity << " events drained, "
             << pressure.fill_percent << "% full, threshold " << pressure.high_water_threshold << ")";
    }
    log_line(line.str());
}
