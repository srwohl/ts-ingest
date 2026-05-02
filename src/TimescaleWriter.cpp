#include "TimescaleWriter.h"

#include <stdexcept>

TimescaleWriter::TimescaleWriter(std::string writer_id, std::vector<std::string> lib_configuration, bool dry_run)
    : writer_id_(std::move(writer_id)), lib_configuration_(std::move(lib_configuration)), dry_run_(dry_run)
{
}

void TimescaleWriter::connect()
{
    if(dry_run_)
    {
        return;
    }

    db_.reset(getDBFactory()->create_db(writer_id_, lib_configuration_));
    if(!db_)
    {
        throw std::runtime_error("libhdbpp getDBFactory()->create_db returned null");
    }

    batch_insert_supported_ = db_->supported(hdbpp::HdbppFeatures::BATCH_INSERTS);
}

void TimescaleWriter::add_attribute(const std::string &name, int type, int format, int write_type)
{
    if(dry_run_)
    {
        return;
    }

    if(!db_)
    {
        throw std::runtime_error("Backend connection is not initialized");
    }

    db_->add_attribute(name, type, format, write_type);
}

void TimescaleWriter::flush(const std::vector<BufferedEvent> &events)
{
    if(events.empty())
    {
        return;
    }

    if(dry_run_)
    {
        total_rows_written_ += static_cast<uint64_t>(events.size());
        return;
    }

    if(!db_)
    {
        throw std::runtime_error("Backend connection is not initialized");
    }

    if(batch_insert_supported_ && events.size() > 1)
    {
        std::vector<std::tuple<Tango::EventData *, hdbpp::HdbEventDataType>> batch;
        batch.reserve(events.size());

        for(const auto &item : events)
        {
            batch.emplace_back(item.event.get(), item.event_type);
        }

        db_->insert_events(std::move(batch));
    }
    else
    {
        for(const auto &item : events)
        {
            db_->insert_event(item.event.get(), item.event_type);
        }
    }

    total_rows_written_ += static_cast<uint64_t>(events.size());
}

auto TimescaleWriter::total_rows_written() const -> uint64_t
{
    return total_rows_written_;
}
