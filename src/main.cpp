#include "AppConfig.h"
#include "PullIngestor.h"
#include "TimescaleWriter.h"

#include <atomic>
#include <csignal>
#include <exception>
#include <iostream>

namespace
{
std::atomic<bool> *g_run_flag = nullptr;

void signal_handler(int)
{
    if(g_run_flag != nullptr)
    {
        g_run_flag->store(false);
    }
}
} // namespace

int main(int argc, char **argv)
{
    try
    {
        const AppConfig config = parse_config(argc, argv);

        std::atomic<bool> run_flag{true};
        g_run_flag = &run_flag;
        std::signal(SIGINT, signal_handler);
        std::signal(SIGTERM, signal_handler);

        TimescaleWriter writer(config.writer_id, config.lib_configuration, config.dry_run);
        writer.connect();

        PullIngestor ingestor(config, writer, run_flag);
        ingestor.run();

        const auto &metrics = ingestor.metrics();
        std::cout << "Stopped. pulled=" << metrics.pulled_events << " queued=" << metrics.queued_events
                  << " dropped_null=" << metrics.dropped_null_events << " flushes=" << metrics.flush_count
                  << " high_water_pulls=" << metrics.high_water_pulls
                  << " saturated_pulls=" << metrics.saturated_pulls
                  << " written=" << writer.total_rows_written() << '\n';

        return 0;
    }
    catch(const Tango::DevFailed &error)
    {
        std::cerr << "Fatal Tango error\n";
        Tango::Except::print_exception(error);
        return 1;
    }
    catch(const std::exception &error)
    {
        std::cerr << "Fatal error: " << error.what() << '\n';
        return 1;
    }
}
