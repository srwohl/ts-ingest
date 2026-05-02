#pragma once

#include <hdb++/AbstractDB.h>
#include <tango/tango.h>

#include <atomic>
#include <cstdint>
#include <memory>
#include <string>
#include <tuple>
#include <vector>

struct BufferedEvent
{
    std::unique_ptr<Tango::EventData> event;
    hdbpp::HdbEventDataType event_type;
};

class TimescaleWriter
{
  public:
    TimescaleWriter(std::string writer_id, std::vector<std::string> lib_configuration, bool dry_run);

    TimescaleWriter(const TimescaleWriter &) = delete;
    auto operator=(const TimescaleWriter &) -> TimescaleWriter & = delete;

    void connect();

    void add_attribute(const std::string &name, int type, int format, int write_type);
    void flush(const std::vector<BufferedEvent> &events);

    [[nodiscard]] auto total_rows_written() const -> uint64_t;

  private:
    std::string writer_id_;
    std::vector<std::string> lib_configuration_;
    bool dry_run_;
    bool batch_insert_supported_{false};

    std::atomic<uint64_t> total_rows_written_{0};
    std::unique_ptr<hdbpp::AbstractDB> db_;
};
