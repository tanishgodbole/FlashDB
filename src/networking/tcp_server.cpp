#include "flashdb/networking/tcp_server.hpp"

#include "flashdb/commands/command_dispatcher.hpp"
#include "flashdb/concurrency/thread_pool.hpp"
#include "flashdb/protocol/resp.hpp"
#include "flashdb/storage/database.hpp"
#include "flashdb/replication/replication_client.hpp"

#include <arpa/inet.h>
#include <algorithm>
#include <cerrno>
#include <csignal>
#include <cstring>
#include <atomic>
#include <deque>
#include <iostream>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <unistd.h>
#include <unordered_map>

namespace flashdb::networking {
namespace {

volatile std::sig_atomic_t g_stop = 0;
void handle_signal(int) { g_stop = 1; }

class FileDescriptor {
public:
    explicit FileDescriptor(int fd = -1) : fd_(fd) {}
    ~FileDescriptor() { if (fd_ >= 0) ::close(fd_); }
    FileDescriptor(const FileDescriptor&) = delete;
    FileDescriptor& operator=(const FileDescriptor&) = delete;
    FileDescriptor(FileDescriptor&& other) noexcept : fd_(other.fd_) { other.fd_ = -1; }
    [[nodiscard]] int get() const { return fd_; }
private:
    int fd_;
};

struct ClientWork;

struct Connection {
    std::string input;
    std::string output;
    std::size_t written{0};
    std::shared_ptr<ClientWork> work;
};

struct WorkItem {
    protocol::Command command;
    std::string ready_response;
};

struct ClientWork {
    explicit ClientWork(int descriptor) : fd(descriptor) {}
    int fd;
    std::atomic<bool> active{true};
    std::mutex mutex;
    std::deque<WorkItem> pending;
    bool scheduled{false};
};

struct Completion {
    std::shared_ptr<ClientWork> client;
    std::string response;
};

enum class FlushStatus { Drained, WouldBlock, Failed };

FlushStatus flush_output(int fd, Connection& connection) {
    while (connection.written < connection.output.size()) {
        const auto requested = connection.output.size() - connection.written;
        const auto bytes = ::send(fd, connection.output.data() + connection.written,
                                  requested, MSG_NOSIGNAL);
        if (bytes > 0) {
            connection.written += static_cast<std::size_t>(bytes);
            continue;
        }
        if (bytes < 0 && errno == EINTR) continue;
        if (bytes < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) return FlushStatus::WouldBlock;
        return FlushStatus::Failed;
    }
    connection.output.clear();
    connection.written = 0;
    return FlushStatus::Drained;
}

}  // namespace

TcpServer::TcpServer(std::uint16_t port, std::size_t worker_count,
                     std::filesystem::path data_directory,
                     persistence::FsyncPolicy fsync_policy,
                     std::chrono::seconds snapshot_interval,
                     std::size_t max_memory_bytes,
                     std::string replica_host, std::uint16_t replica_port)
    : port_(port), worker_count_(worker_count), data_directory_(std::move(data_directory)),
      fsync_policy_(fsync_policy), snapshot_interval_(snapshot_interval),
      max_memory_bytes_(max_memory_bytes), replica_host_(std::move(replica_host)),
      replica_port_(replica_port) {}

void TcpServer::run() {
    std::signal(SIGINT, handle_signal);
    std::signal(SIGTERM, handle_signal);
    FileDescriptor listener(::socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0));
    if (listener.get() < 0) throw std::runtime_error("socket: " + std::string(std::strerror(errno)));
    int reuse = 1;
    if (::setsockopt(listener.get(), SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse)) < 0)
        throw std::runtime_error("setsockopt: " + std::string(std::strerror(errno)));
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_ANY);
    address.sin_port = htons(port_);
    if (::bind(listener.get(), reinterpret_cast<sockaddr*>(&address), sizeof(address)) < 0)
        throw std::runtime_error("bind: " + std::string(std::strerror(errno)));
    if (::listen(listener.get(), SOMAXCONN) < 0)
        throw std::runtime_error("listen: " + std::string(std::strerror(errno)));

    FileDescriptor poller(::epoll_create1(EPOLL_CLOEXEC));
    if (poller.get() < 0) throw std::runtime_error("epoll_create1 failed");
    FileDescriptor notifier(::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC));
    if (notifier.get() < 0) throw std::runtime_error("eventfd failed: " + std::string(std::strerror(errno)));
    epoll_event event{};
    event.events = EPOLLIN;
    event.data.fd = listener.get();
    if (::epoll_ctl(poller.get(), EPOLL_CTL_ADD, listener.get(), &event) < 0)
        throw std::runtime_error("epoll_ctl listener failed");
    event = {};
    event.events = EPOLLIN;
    event.data.fd = notifier.get();
    if (::epoll_ctl(poller.get(), EPOLL_CTL_ADD, notifier.get(), &event) < 0)
        throw std::runtime_error("epoll_ctl eventfd failed");

    std::unordered_map<int, Connection> connections;
    const bool is_replica = !replica_host_.empty();
    storage::Database database(max_memory_bytes_);
    if (is_replica) database.set_eviction_enabled(false);
    commands::CommandDispatcher recovery_dispatcher(database);
    persistence::PersistenceManager persistence(data_directory_, fsync_policy_);
    persistence.recover(database, recovery_dispatcher);
    std::jthread expiry_worker([&database](std::stop_token stop) {
        while (!stop.stop_requested()) {
            (void)database.expire_due();
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
    });
    if (snapshot_interval_ > std::chrono::seconds::zero()) {
        persistence.start_periodic_snapshots(database, snapshot_interval_);
    }
    commands::CommandDispatcher dispatcher(database, &persistence, is_replica);
    std::mutex completion_mutex;
    std::deque<Completion> completions;
    const std::size_t workers = worker_count_ == 0
        ? std::min<std::size_t>(16, std::max<std::size_t>(2, std::thread::hardware_concurrency()))
        : worker_count_;
    concurrency::ThreadPool pool(workers);
    std::unique_ptr<replication::ReplicationClient> replication_client;
    if (is_replica) {
        replication_client = std::make_unique<replication::ReplicationClient>(
            replica_host_, replica_port_, dispatcher);
        replication_client->start();
    }
    auto enqueue_work = [&](const std::shared_ptr<ClientWork>& client, WorkItem item) {
        bool schedule = false;
        {
            std::lock_guard lock(client->mutex);
            if (!client->active.load(std::memory_order_acquire)) return false;
            client->pending.push_back(std::move(item));
            if (!client->scheduled) {
                client->scheduled = true;
                schedule = true;
            }
        }
        if (!schedule) return true;
        try {
            auto future = pool.submit([&, client] {
                while (true) {
                    WorkItem next;
                    {
                        std::lock_guard lock(client->mutex);
                        if (!client->active.load(std::memory_order_acquire)) {
                            client->pending.clear();
                            client->scheduled = false;
                            return;
                        }
                        if (client->pending.empty()) {
                            client->scheduled = false;
                            return;
                        }
                        next = std::move(client->pending.front());
                        client->pending.pop_front();
                    }
                    std::string response = std::move(next.ready_response);
                    if (response.empty()) {
                        try { response = dispatcher.execute(next.command); }
                        catch (...) { response = protocol::encode_error("internal server error"); }
                    }
                    {
                        std::lock_guard lock(completion_mutex);
                        completions.push_back({client, std::move(response)});
                    }
                    const std::uint64_t one = 1;
                    while (::write(notifier.get(), &one, sizeof(one)) < 0 && errno == EINTR) {}
                }
            });
            (void)future;
        } catch (...) {
            std::lock_guard lock(client->mutex);
            client->scheduled = false;
            client->pending.clear();
            client->active.store(false, std::memory_order_release);
            return false;
        }
        return true;
    };
    std::cout << "FlashDB listening on 0.0.0.0:" << port_ << " with " << workers << " workers" << std::endl;
    epoll_event events[128];
    while (!g_stop) {
        const int ready = ::epoll_wait(poller.get(), events, 128, 250);
        if (ready < 0) {
            if (errno == EINTR) continue;
            throw std::runtime_error("epoll_wait failed: " + std::string(std::strerror(errno)));
        }
        for (int i = 0; i < ready; ++i) {
            const int fd = events[i].data.fd;
            if (fd == notifier.get()) {
                std::uint64_t counter = 0;
                while (::read(notifier.get(), &counter, sizeof(counter)) > 0) {}
                std::deque<Completion> ready_completions;
                {
                    std::lock_guard lock(completion_mutex);
                    ready_completions.swap(completions);
                }
                for (auto& completion : ready_completions) {
                    if (!completion.client->active.load(std::memory_order_acquire)) continue;
                    auto client_it = connections.find(completion.client->fd);
                    if (client_it == connections.end() || client_it->second.work != completion.client) continue;
                    auto& client_connection = client_it->second;
                    client_connection.output += completion.response;
                    epoll_event update{};
                    update.events = EPOLLIN | EPOLLRDHUP | EPOLLOUT;
                    update.data.fd = completion.client->fd;
                    if (::epoll_ctl(poller.get(), EPOLL_CTL_MOD, completion.client->fd, &update) < 0) {
                        completion.client->active.store(false, std::memory_order_release);
                        ::epoll_ctl(poller.get(), EPOLL_CTL_DEL, completion.client->fd, nullptr);
                        ::close(completion.client->fd);
                        connections.erase(client_it);
                    }
                }
                continue;
            }
            if (fd == listener.get()) {
                while (true) {
                    const int client = ::accept4(listener.get(), nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC);
                    if (client < 0) { if (errno == EAGAIN || errno == EWOULDBLOCK) break; if (errno == EINTR) continue; break; }
                    epoll_event client_event{};
                    client_event.events = EPOLLIN | EPOLLRDHUP;
                    client_event.data.fd = client;
                    if (::epoll_ctl(poller.get(), EPOLL_CTL_ADD, client, &client_event) < 0) { ::close(client); continue; }
                    auto work = std::make_shared<ClientWork>(client);
                    connections.emplace(client, Connection{{}, {}, 0, std::move(work)});
                }
                continue;
            }
            auto it = connections.find(fd);
            if (it == connections.end()) continue;
            bool close_client = (events[i].events & (EPOLLERR | EPOLLHUP | EPOLLRDHUP)) != 0;
            auto& connection = it->second;
            if (!close_client && (events[i].events & EPOLLIN) != 0) {
                char buffer[8192];
                while (true) {
                    const auto bytes = ::recv(fd, buffer, sizeof(buffer), 0);
                    if (bytes > 0) {
                        connection.input.append(buffer, static_cast<std::size_t>(bytes));
                    }
                    else if (bytes == 0) { close_client = true; break; }
                    else if (errno == EINTR) continue;
                    else if (errno == EAGAIN || errno == EWOULDBLOCK) break;
                    else { close_client = true; break; }
                }
                while (!close_client && !connection.input.empty()) {
                    auto parsed = protocol::parse_command(connection.input);
                    if (parsed.status == protocol::ParseStatus::Incomplete) break;
                    if (parsed.status == protocol::ParseStatus::Error) {
                        if (!enqueue_work(connection.work, {{}, protocol::encode_error(parsed.error)})) close_client = true;
                        connection.input.clear();
                        break;
                    }
                    if (!enqueue_work(connection.work, {std::move(parsed.command), {}})) close_client = true;
                    connection.input.erase(0, parsed.consumed);
                }
            }
            // Resume queued replies on client readiness. EPOLLOUT stays enabled
            // whenever this flush reaches EAGAIN, preserving the unsent offset.
            if (!close_client && !connection.output.empty() &&
                ((events[i].events & EPOLLIN) != 0 || (events[i].events & EPOLLOUT) != 0)) {
                const auto status = flush_output(fd, connection);
                if (status == FlushStatus::Failed) close_client = true;
            }
            if (!close_client) {
                epoll_event update{};
                update.events = EPOLLIN | EPOLLRDHUP | (connection.output.empty() ? 0U : static_cast<std::uint32_t>(EPOLLOUT));
                update.data.fd = fd;
                if (::epoll_ctl(poller.get(), EPOLL_CTL_MOD, fd, &update) < 0) close_client = true;
            }
            if (close_client) {
                if (connection.work != nullptr) {
                    connection.work->active.store(false, std::memory_order_release);
                    std::lock_guard lock(connection.work->mutex);
                    connection.work->pending.clear();
                }
                ::epoll_ctl(poller.get(), EPOLL_CTL_DEL, fd, nullptr);
                ::close(fd);
                connections.erase(it);
            }
        }
    }
    for (auto& [fd, connection] : connections) {
        if (connection.work != nullptr) connection.work->active.store(false, std::memory_order_release);
        ::close(fd);
    }
    connections.clear();
    if (replication_client != nullptr) replication_client->stop();
    pool.shutdown();
    expiry_worker.request_stop();
    expiry_worker.join();
}

}  // namespace flashdb::networking
