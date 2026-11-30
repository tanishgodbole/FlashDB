#pragma once

#include "flashdb/protocol/resp.hpp"
#include "flashdb/persistence/persistence_manager.hpp"
#include "flashdb/storage/database.hpp"

#include <string>
#include <cstdint>

namespace flashdb::commands {

class CommandDispatcher {
public:
    explicit CommandDispatcher(storage::Database& database,
                               persistence::PersistenceManager* persistence = nullptr,
                               bool read_only = false)
        : database_(database), persistence_(persistence), read_only_(read_only) {}
    [[nodiscard]] std::string execute(const protocol::Command& command) const;
    [[nodiscard]] std::string execute_persisted(const protocol::Command& command) const;
    [[nodiscard]] std::string execute_replication(std::uint64_t offset,
                                                  const protocol::Command& command) const;
    [[nodiscard]] std::uint64_t replication_offset() const noexcept {
        return database_.replication_offset();
    }

private:
    storage::Database& database_;
    persistence::PersistenceManager* persistence_;
    bool read_only_;
    [[nodiscard]] std::string execute_command(const protocol::Command& command,
                                              bool allow_internal) const;
};

}  // namespace flashdb::commands
