#pragma once

#include <cstddef>
#include <string>
#include <vector>

struct SourceEventConfig
{
    std::string archive_rel_change;
    std::string archive_abs_change;
    std::string archive_period;
    std::string change_rel_change;
    std::string change_abs_change;
    std::string periodic_event_period;
};

struct AttributeRequest
{
    std::string name;
    SourceEventConfig event_config;
};

struct AppConfig
{
    enum class EventMode
    {
        Archive,
        Change,
        Auto
    };

    std::vector<AttributeRequest> attributes;
    std::string writer_id{"hdbpp-ts-ingest"};
    std::vector<std::string> lib_configuration;

    EventMode event_mode{EventMode::Auto};
    int event_queue_size{128};
    std::size_t subscribe_concurrency{4};
    std::size_t max_batch_rows{8192};
    int max_batch_age_ms{2};
    int idle_sleep_us{200};

    SourceEventConfig default_event_config;

    bool dry_run{false};
    bool add_attributes{true};
    bool configure_source_events{false};
    bool verbose{false};
};

auto parse_config(int argc, char **argv) -> AppConfig;
void print_usage(const char *argv0);
