#include "PullIngestor.h"

#include <cstdlib>
#include <future>
#include <iostream>
#include <map>
#include <stdexcept>
#include <thread>
#include <utility>

namespace
{
constexpr auto RetryDelay = std::chrono::seconds(5);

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

} // namespace

PullIngestor::PullIngestor(AppConfig config, TimescaleWriter &writer, std::atomic<bool> &run_flag)
    : config_(std::move(config)),
      writer_(writer),
      run_flag_(run_flag),
      event_queue_(static_cast<size_t>(config_.event_queue_size) * config_.attributes.size())
{
}

void PullIngestor::run()
{
    if(config_.verbose)
    {
        std::cerr << "Starting subscriptions for " << config_.attributes.size() << " configured attributes\n";
    }

    subscribe_all();

    if(config_.verbose)
    {
        std::cerr << "Running. subscribed=" << subscriptions_.size() << " skipped=" << metrics_.skipped_attributes
                  << " queue_size=" << config_.event_queue_size << " batch_rows=" << config_.max_batch_rows
                  << " batch_age_ms=" << config_.max_batch_age_ms << '\n';
    }

    std::thread writer_thread([this] { writer_loop(); });

    std::size_t next_subscription = 0;
    auto last_report = std::chrono::steady_clock::now();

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

            const auto before = metrics_.pulled_events;
            pull_config_events(subscription);
            pull_one(subscription);
            if(metrics_.pulled_events != before)
            {
                any_events_pulled = true;
            }
        }

        next_subscription = (next_subscription + 1) % subscriptions_.size();

        if(config_.verbose)
        {
            const auto now2 = std::chrono::steady_clock::now();
            if(now2 - last_report >= std::chrono::seconds(1))
            {
                std::cerr << "metrics subscribed=" << subscriptions_.size()
                          << " pulled=" << metrics_.pulled_events
                          << " config_events=" << metrics_.pulled_config_events
                          << " queued=" << metrics_.queued_events
                          << " event_queue_approx=" << event_queue_.size_approx()
                          << " dropped_null=" << metrics_.dropped_null_events
                          << " sub_errors=" << metrics_.subscription_errors
                          << " resubscribe_attempts=" << metrics_.resubscribe_attempts
                          << " resubscribe_successes=" << metrics_.resubscribe_successes
                          << " flushes=" << metrics_.flush_count.load(std::memory_order_relaxed)
                          << " written=" << writer_.total_rows_written() << '\n';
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
}

auto PullIngestor::metrics() const -> const IngestMetrics &
{
    return metrics_;
}

void PullIngestor::writer_loop()
{
    std::vector<BufferedEvent> batch;
    batch.reserve(config_.max_batch_rows);
    const auto timeout_us = static_cast<int64_t>(config_.max_batch_age_ms) * 1000;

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
                try
                {
                    writer_.flush(batch);
                }
                catch(const std::exception &err)
                {
                    std::lock_guard<std::mutex> lock(log_mutex_);
                    std::cerr << "Error flushing events on shutdown: " << err.what() << '\n';
                }
                ++metrics_.flush_count;
                batch.clear();
            }
            break;
        }

        batch.clear();
        const size_t count = event_queue_.wait_dequeue_bulk_timed(
            std::back_inserter(batch), config_.max_batch_rows, timeout_us);

        if(count > 0)
        {
            try
            {
                writer_.flush(batch);
            }
            catch(const std::exception &err)
            {
                std::lock_guard<std::mutex> lock(log_mutex_);
                std::cerr << "Error flushing " << count << " events: " << err.what() << '\n';
            }
            ++metrics_.flush_count;
        }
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
        subscription.proxy->get_events(subscription.conf_event_id, events);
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

void PullIngestor::pull_one(Subscription &subscription)
{
    if(subscription.proxy == nullptr || subscription.event_id < 0)
    {
        return;
    }

    try
    {
        if(subscription.proxy->is_event_queue_empty(subscription.event_id))
        {
            return;
        }
    }
    catch(const Tango::DevFailed &)
    {
        deactivate_subscription(subscription, "event queue check failed");
        return;
    }

    Tango::EventDataList events;
    try
    {
        subscription.proxy->get_events(subscription.event_id, events);
    }
    catch(const Tango::DevFailed &)
    {
        deactivate_subscription(subscription, "event pull failed");
        return;
    }

    metrics_.pulled_events += static_cast<uint64_t>(events.size());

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
}
