#include "AppConfig.h"

#include <cstdlib>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <string>
#include <vector>

namespace
{
auto expect_value(const char *flag, int &index, int argc, char **argv) -> std::string
{
    if(index + 1 >= argc)
    {
        throw std::runtime_error(std::string("Missing value for ") + flag);
    }
    ++index;
    return argv[index];
}

auto parse_event_mode(const std::string &value) -> AppConfig::EventMode
{
    if(value == "archive")
    {
        return AppConfig::EventMode::Archive;
    }
    if(value == "change")
    {
        return AppConfig::EventMode::Change;
    }
    if(value == "auto")
    {
        return AppConfig::EventMode::Auto;
    }

    throw std::runtime_error("Invalid --event-mode value: " + value + " (expected archive|change|auto)");
}

auto split(const std::string &value, char delimiter) -> std::vector<std::string>
{
    std::vector<std::string> parts;
    std::string part;
    for(const char ch : value)
    {
        if(ch == delimiter)
        {
            parts.push_back(part);
            part.clear();
        }
        else
        {
            part.push_back(ch);
        }
    }
    parts.push_back(part);
    return parts;
}

void apply_event_config_entry(SourceEventConfig &config, const std::string &entry)
{
    const auto separator = entry.find('=');
    if(separator == std::string::npos || separator == 0)
    {
        throw std::runtime_error("Invalid event config entry: " + entry + " (expected key=value)");
    }

    const std::string key = entry.substr(0, separator);
    const std::string value = entry.substr(separator + 1);

    if(key == "archive_rel_change")
    {
        config.archive_rel_change = value;
        return;
    }
    if(key == "archive_abs_change")
    {
        config.archive_abs_change = value;
        return;
    }
    if(key == "archive_period")
    {
        config.archive_period = value;
        return;
    }
    if(key == "change_rel_change")
    {
        config.change_rel_change = value;
        return;
    }
    if(key == "change_abs_change")
    {
        config.change_abs_change = value;
        return;
    }
    if(key == "periodic_event_period")
    {
        config.periodic_event_period = value;
        return;
    }

    throw std::runtime_error("Unknown event config key: " + key);
}

void apply_event_config(SourceEventConfig &config, const std::string &value)
{
    for(const auto &entry : split(value, ';'))
    {
        if(!entry.empty())
        {
            apply_event_config_entry(config, entry);
        }
    }
}

auto parse_attribute_entry(const std::string &entry, const SourceEventConfig &default_event_config) -> AttributeRequest
{
    const auto parts = split(entry, ';');
    if(parts.empty() || parts.front().empty())
    {
        throw std::runtime_error("Attribute entry must start with an attribute name");
    }

    AttributeRequest request{
        .name = parts.front(),
        .event_config = default_event_config,
    };

    for(std::size_t i = 1; i < parts.size(); ++i)
    {
        if(parts[i].empty())
        {
            continue;
        }

        const auto separator = parts[i].find('=');
        if(separator == std::string::npos)
        {
            continue;
        }

        const std::string key = parts[i].substr(0, separator);
        if(key == "context" || key == "ttl")
        {
            continue;
        }

        apply_event_config_entry(request.event_config, parts[i]);
    }

    return request;
}

auto read_attribute_file(const std::string &path) -> std::vector<std::string>
{
    std::ifstream input(path);
    if(!input.is_open())
    {
        throw std::runtime_error("Unable to open --attr-file: " + path);
    }

    std::vector<std::string> entries;
    std::string line;
    while(std::getline(input, line))
    {
        if(line.empty() || line.front() == '#')
        {
            continue;
        }
        entries.push_back(line);
    }
    return entries;
}
} // namespace

void print_usage(const char *argv0)
{
    std::cout << "Usage: " << argv0 << " --attr <fqdn/device/attr> [--attr ...] [options]\n"
              << "\n"
              << "Attribute selection:\n"
              << "  --attr <name[;key=value...]> Attribute to subscribe (repeatable)\n"
              << "  --attr-file <path>           Old-style AttributeListFile, one attribute entry per line\n"
              << "\n"
              << "HDB++/Timescale backend options:\n"
              << "  --connect-string <value>     libhdbpp connect_string (or env HDBPP_TS_CONNECT_STRING)\n"
              << "  --libname <value>            Backend shared object for libhdbpp (default: libhdb++timescale.so)\n"
              << "  --lib-option <key=value>     Extra LibConfiguration entry (repeatable)\n"
              << "  --writer-id <value>          Logical writer id passed to create_db (default: hdbpp-ts-ingest)\n"
              << "\n"
              << "Ingest options:\n"
              << "  --event-mode <mode>          archive|change|auto (default: auto)\n"
              << "  --queue-size <int>           Tango pull queue size per attribute (default: 128)\n"
              << "  --subscribe-concurrency <int>\n"
              << "                               Parallel startup/resubscribe workers (default: 4)\n"
              << "  --batch-rows <int>           Max rows before flush (default: 8192)\n"
              << "  --batch-age-ms <int>         Max age of oldest buffered sample (default: 2)\n"
              << "  --idle-sleep-us <int>        Idle sleep when all queues are empty (default: 200)\n"
              << "  --event-config <key=value;...>\n"
              << "                               Default source event config for all attributes\n"
              << "  --configure-source-events    Write parsed event config to source Tango attributes\n"
              << "  --no-add-attributes          Skip add_attribute() at startup\n"
              << "  --dry-run                    Pull and batch only; do not call backend writes\n"
              << "  --verbose                    Print periodic progress\n"
              << "  --help                       Show this help\n";
}

auto parse_config(int argc, char **argv) -> AppConfig
{
    AppConfig config;

    std::string connect_string;
    std::string libname{"libhdb++timescale.so"};
    std::vector<std::string> attribute_entries;

    if(const char *env_connect = std::getenv("HDBPP_TS_CONNECT_STRING"); env_connect != nullptr)
    {
        connect_string = env_connect;
    }

    for(int i = 1; i < argc; ++i)
    {
        const std::string arg{argv[i]};

        if(arg == "--help")
        {
            print_usage(argv[0]);
            std::exit(0);
        }
        if(arg == "--attr")
        {
            attribute_entries.push_back(expect_value("--attr", i, argc, argv));
            continue;
        }
        if(arg == "--attr-file")
        {
            auto file_entries = read_attribute_file(expect_value("--attr-file", i, argc, argv));
            attribute_entries.insert(attribute_entries.end(), file_entries.begin(), file_entries.end());
            continue;
        }
        if(arg == "--connect-string")
        {
            connect_string = expect_value("--connect-string", i, argc, argv);
            continue;
        }
        if(arg == "--libname")
        {
            libname = expect_value("--libname", i, argc, argv);
            continue;
        }
        if(arg == "--lib-option")
        {
            config.lib_configuration.push_back(expect_value("--lib-option", i, argc, argv));
            continue;
        }
        if(arg == "--writer-id")
        {
            config.writer_id = expect_value("--writer-id", i, argc, argv);
            continue;
        }
        if(arg == "--event-mode")
        {
            config.event_mode = parse_event_mode(expect_value("--event-mode", i, argc, argv));
            continue;
        }
        if(arg == "--queue-size")
        {
            config.event_queue_size = std::stoi(expect_value("--queue-size", i, argc, argv));
            continue;
        }
        if(arg == "--subscribe-concurrency")
        {
            config.subscribe_concurrency =
                static_cast<std::size_t>(std::stoul(expect_value("--subscribe-concurrency", i, argc, argv)));
            continue;
        }
        if(arg == "--batch-rows")
        {
            config.max_batch_rows = static_cast<std::size_t>(std::stoul(expect_value("--batch-rows", i, argc, argv)));
            continue;
        }
        if(arg == "--batch-age-ms")
        {
            config.max_batch_age_ms = std::stoi(expect_value("--batch-age-ms", i, argc, argv));
            continue;
        }
        if(arg == "--idle-sleep-us")
        {
            config.idle_sleep_us = std::stoi(expect_value("--idle-sleep-us", i, argc, argv));
            continue;
        }
        if(arg == "--event-config")
        {
            apply_event_config(config.default_event_config, expect_value("--event-config", i, argc, argv));
            continue;
        }
        if(arg == "--configure-source-events")
        {
            config.configure_source_events = true;
            continue;
        }
        if(arg == "--no-add-attributes")
        {
            config.add_attributes = false;
            continue;
        }
        if(arg == "--dry-run")
        {
            config.dry_run = true;
            continue;
        }
        if(arg == "--verbose")
        {
            config.verbose = true;
            continue;
        }

        throw std::runtime_error("Unknown option: " + arg);
    }

    for(const auto &entry : attribute_entries)
    {
        config.attributes.push_back(parse_attribute_entry(entry, config.default_event_config));
    }

    if(config.attributes.empty())
    {
        throw std::runtime_error("At least one --attr must be provided");
    }
    if(config.writer_id.empty())
    {
        throw std::runtime_error("--writer-id must not be empty");
    }
    if(libname.empty())
    {
        throw std::runtime_error("--libname must not be empty");
    }
    if(!config.dry_run && connect_string.empty())
    {
        throw std::runtime_error("--connect-string is required unless --dry-run is set");
    }
    if(config.event_queue_size <= 0)
    {
        throw std::runtime_error("--queue-size must be > 0");
    }
    if(config.subscribe_concurrency == 0)
    {
        throw std::runtime_error("--subscribe-concurrency must be > 0");
    }
    if(config.max_batch_rows == 0)
    {
        throw std::runtime_error("--batch-rows must be > 0");
    }
    if(config.max_batch_age_ms <= 0)
    {
        throw std::runtime_error("--batch-age-ms must be > 0");
    }
    if(config.idle_sleep_us < 0)
    {
        throw std::runtime_error("--idle-sleep-us must be >= 0");
    }

    config.lib_configuration.insert(config.lib_configuration.begin(), "libname=" + libname);
    if(!connect_string.empty())
    {
        config.lib_configuration.push_back("connect_string=" + connect_string);
    }

    return config;
}
