#pragma once

#include <cstdint>
#include <string>
#include <stop_token>
#include <thread>

namespace flashdb::commands { class CommandDispatcher; }

namespace flashdb::replication {

class ReplicationClient {
public:
    ReplicationClient(std::string host, std::uint16_t port,
                      commands::CommandDispatcher& dispatcher);
    ~ReplicationClient();
    ReplicationClient(const ReplicationClient&) = delete;
    ReplicationClient& operator=(const ReplicationClient&) = delete;

    void start();
    void stop();

private:
    void run(std::stop_token stop);
    std::string host_;
    std::uint16_t port_;
    commands::CommandDispatcher& dispatcher_;
    std::jthread worker_;
};

}  // namespace flashdb::replication
