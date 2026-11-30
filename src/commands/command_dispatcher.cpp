#include "flashdb/commands/command_dispatcher.hpp"

#include <charconv>
#include <cmath>
#include <cctype>
#include <chrono>
#include <limits>
#include <optional>
#include <string_view>
#include <system_error>

namespace flashdb::commands {
namespace {

using protocol::Command;

std::string upper(std::string_view value) {
    std::string result(value);
    for (char& ch : result) ch = static_cast<char>(std::toupper(static_cast<unsigned char>(ch)));
    return result;
}

std::string wrong_arity(std::string_view command) {
    return protocol::encode_error("wrong number of arguments for '" + std::string(command) + "' command");
}

bool parse_integer(std::string_view value, long long& result) {
    if (value.empty()) return false;
    const auto parsed = std::from_chars(value.data(), value.data() + value.size(), result);
    return parsed.ec == std::errc{} && parsed.ptr == value.data() + value.size();
}

bool parse_u64(std::string_view value, std::uint64_t& result) {
    if (value.empty()) return false;
    const auto parsed = std::from_chars(value.data(), value.data() + value.size(), result);
    return parsed.ec == std::errc{} && parsed.ptr == value.data() + value.size();
}

bool parse_score(std::string_view value, double& result) {
    if (value.empty()) return false;
    const auto parsed = std::from_chars(value.data(), value.data() + value.size(), result,
                                        std::chars_format::general);
    return parsed.ec == std::errc{} && parsed.ptr == value.data() + value.size() && std::isfinite(result);
}

std::string format_score(double score) {
    char buffer[64];
    const auto formatted = std::to_chars(buffer, buffer + sizeof(buffer), score,
                                         std::chars_format::general);
    if (formatted.ec != std::errc{}) return "0";
    return std::string(buffer, formatted.ptr);
}

std::int64_t unix_now_ms() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
}

std::optional<std::int64_t> expire_deadline_ms(long long seconds) {
    const long double deadline = static_cast<long double>(unix_now_ms()) +
                                 static_cast<long double>(seconds) * 1000.0L;
    if (deadline < static_cast<long double>(std::numeric_limits<std::int64_t>::min()) ||
        deadline > static_cast<long double>(std::numeric_limits<std::int64_t>::max())) return std::nullopt;
    return static_cast<std::int64_t>(deadline);
}

std::string execute_impl(storage::Database& database, const Command& command,
                         const std::string& name) {
    if (name == "__REPL_OFFSET") {
        std::uint64_t offset = 0;
        if (command.size() != 2 || !parse_u64(command[1], offset)) {
            return protocol::encode_error("invalid replication offset record");
        }
        database.set_replication_offset(offset);
        return protocol::encode_simple_string("OK");
    }
    if (name == "__REPL_APPLY") {
        std::uint64_t offset = 0;
        if (command.size() < 4 || !parse_u64(command[1], offset)) {
            return protocol::encode_error("invalid replication apply record");
        }
        Command inner(command.begin() + 2, command.end());
        const std::string inner_name = upper(inner.front());
        const auto response = execute_impl(database, inner, inner_name);
        if (response.empty() || response.front() != '-') database.set_replication_offset(offset);
        return response;
    }
    if (name == "PING") {
        if (command.size() == 1) return protocol::encode_simple_string("PONG");
        if (command.size() == 2) return protocol::encode_bulk_string(command[1]);
        return wrong_arity("ping");
    }
    if (name == "SET") {
        if (command.size() != 3) return wrong_arity("set");
        database.set(command[1], command[2]);
        return protocol::encode_simple_string("OK");
    }
    if (name == "GET") {
        if (command.size() != 2) return wrong_arity("get");
        const auto value = database.get(command[1]);
        return value ? protocol::encode_bulk_string(*value) : protocol::encode_null_bulk_string();
    }
    if (name == "DEL") {
        if (command.size() < 2) return wrong_arity("del");
        std::vector<std::string> keys(command.begin() + 1, command.end());
        return protocol::encode_integer(static_cast<long long>(database.erase(keys)));
    }
    if (name == "EXISTS") {
        if (command.size() < 2) return wrong_arity("exists");
        long long count = 0;
        for (std::size_t i = 1; i < command.size(); ++i) count += database.exists(command[i]) ? 1 : 0;
        return protocol::encode_integer(count);
    }
    if (name == "EXPIRE" || name == "PEXPIREAT") {
        if (command.size() != 3) return wrong_arity(name == "EXPIRE" ? "expire" : "pexpireat");
        long long when = 0;
        if (!parse_integer(command[2], when)) return protocol::encode_error("value is not an integer or out of range");
        std::int64_t deadline = when;
        if (name == "EXPIRE") {
            const auto converted = expire_deadline_ms(when);
            if (!converted) {
                return protocol::encode_error("invalid expire time in 'expire' command");
            }
            deadline = *converted;
        }
        return protocol::encode_integer(database.expire_at(command[1], deadline) ? 1 : 0);
    }
    if (name == "TTL") {
        if (command.size() != 2) return wrong_arity("ttl");
        return protocol::encode_integer(database.ttl_seconds(command[1]));
    }
    if (name == "INCR" || name == "DECR") {
        if (command.size() != 2) return wrong_arity(name == "INCR" ? "incr" : "decr");
        return protocol::encode_integer(database.increment(command[1], name == "INCR" ? 1 : -1));
    }
    if (name == "HSET") {
        if (command.size() < 4 || command.size() % 2 != 0) return wrong_arity("hset");
        std::vector<std::pair<std::string, std::string>> fields;
        fields.reserve((command.size() - 2) / 2);
        for (std::size_t i = 2; i < command.size(); i += 2) fields.emplace_back(command[i], command[i + 1]);
        return protocol::encode_integer(static_cast<long long>(database.hash_set(command[1], fields)));
    }
    if (name == "HGET") {
        if (command.size() != 3) return wrong_arity("hget");
        const auto value = database.hash_get(command[1], command[2]);
        return value ? protocol::encode_bulk_string(*value) : protocol::encode_null_bulk_string();
    }
    if (name == "HGETALL") {
        if (command.size() != 2) return wrong_arity("hgetall");
        const auto fields = database.hash_get_all(command[1]);
        std::string response = protocol::encode_array_header(fields.size() * 2);
        for (const auto& [field, value] : fields) {
            response += protocol::encode_bulk_string(field);
            response += protocol::encode_bulk_string(value);
        }
        return response;
    }
    if (name == "ZADD") {
        if (command.size() < 4 || command.size() % 2 != 0) return wrong_arity("zadd");
        std::vector<std::pair<double, std::string>> members;
        members.reserve((command.size() - 2) / 2);
        for (std::size_t i = 2; i < command.size(); i += 2) {
            double score = 0.0;
            if (!parse_score(command[i], score)) return protocol::encode_error("value is not a valid float");
            members.emplace_back(score, command[i + 1]);
        }
        return protocol::encode_integer(static_cast<long long>(database.sorted_set_add(command[1], members)));
    }
    if (name == "ZRANGE") {
        if (command.size() != 4) return wrong_arity("zrange");
        long long start = 0;
        long long stop = 0;
        if (!parse_integer(command[2], start) || !parse_integer(command[3], stop)) {
            return protocol::encode_error("value is not an integer or out of range");
        }
        const auto items = database.sorted_set_range(command[1], start, stop);
        std::string response = protocol::encode_array_header(items.size());
        for (const auto& item : items) response += protocol::encode_bulk_string(item.member);
        return response;
    }
    if (name == "ZSCORE") {
        if (command.size() != 3) return wrong_arity("zscore");
        const auto score = database.sorted_set_score(command[1], command[2]);
        return score ? protocol::encode_bulk_string(format_score(*score)) : protocol::encode_null_bulk_string();
    }
    if (name == "INFO") {
        if (command.size() != 1) return wrong_arity("info");
        const auto info = database.info();
        const std::string body = "# Server\r\nflashdb_version:0.1.0\r\n"
                                 "# Keyspace\r\nkeys:" + std::to_string(info.keys) + "\r\n"
                                 "# Data types\r\nstring_keys:" + std::to_string(info.string_keys) + "\r\n"
                                 "hash_keys:" + std::to_string(info.hash_keys) + "\r\n"
                                 "sorted_set_keys:" + std::to_string(info.sorted_set_keys) + "\r\n"
                                 "used_memory_bytes:" + std::to_string(info.used_memory_bytes) + "\r\n"
                                 "max_memory_bytes:" + std::to_string(info.max_memory_bytes) + "\r\n"
                                 "evicted_keys:" + std::to_string(info.evicted_keys) + "\r\n"
                                 "expired_keys:" + std::to_string(info.expired_keys) + "\r\n"
                                 "replication_offset:" + std::to_string(database.replication_offset()) + "\r\n";
        return protocol::encode_bulk_string(body);
    }
    return protocol::encode_error("unknown command '" + name + "'");
}

bool validate_persistent_write(storage::Database& database, const Command& command,
                               const std::string& name) {
    if (name == "__REPL_APPLY") {
        std::uint64_t offset = 0;
        if (command.size() < 4 || !parse_u64(command[1], offset)) return false;
        Command inner(command.begin() + 2, command.end());
        const std::string inner_name = upper(inner.front());
        return validate_persistent_write(database, inner, inner_name);
    }
    if (name == "SET") return command.size() == 3;
    if (name == "DEL") return command.size() >= 2;
    if (name == "INCR" || name == "DECR") {
        if (command.size() != 2) return false;
        database.validate_increment(command[1], name == "INCR" ? 1 : -1);
        return true;
    }
    if (name == "HSET") {
        if (command.size() < 4 || command.size() % 2 != 0) return false;
        database.validate_hash_type(command[1]);
        return true;
    }
    if (name == "ZADD") {
        if (command.size() < 4 || command.size() % 2 != 0) return false;
        for (std::size_t i = 2; i < command.size(); i += 2) {
            double score = 0.0;
            if (!parse_score(command[i], score)) return false;
        }
        database.validate_sorted_set_type(command[1]);
        return true;
    }
    if (name == "EXPIRE" || name == "PEXPIREAT") {
        long long value = 0;
        return command.size() == 3 && parse_integer(command[2], value) && database.exists(command[1]);
    }
    return false;
}

}  // namespace

std::string CommandDispatcher::execute(const protocol::Command& command) const {
    return execute_command(command, false);
}

std::string CommandDispatcher::execute_persisted(const protocol::Command& command) const {
    return execute_command(command, true);
}

std::string CommandDispatcher::execute_replication(
    std::uint64_t offset, const protocol::Command& command) const {
    if (command.empty()) return protocol::encode_error("empty replicated command");
    protocol::Command wrapped{"__REPL_APPLY", std::to_string(offset)};
    wrapped.insert(wrapped.end(), command.begin(), command.end());
    const std::string name = upper(command.front());
    try {
        std::string response;
        if (persistence_ != nullptr) {
            response = persistence_->execute_write(wrapped,
                [&] { return validate_persistent_write(database_, command, name); },
                [&] { return execute_impl(database_, command, name); }, nullptr,
                [&] { return database_.take_evicted_keys(); },
                [&] { database_.set_replication_offset(offset); });
        } else {
            response = execute_impl(database_, command, name);
            if (response.empty() || response.front() != '-') database_.set_replication_offset(offset);
        }
        return response;
    } catch (const storage::WrongTypeError& error) {
        return protocol::encode_error(error.what());
    } catch (const std::invalid_argument&) {
        return protocol::encode_error("value is not an integer or out of range");
    } catch (const std::overflow_error&) {
        return protocol::encode_error("increment or decrement would overflow");
    } catch (const std::exception& error) {
        return protocol::encode_error(error.what());
    }
}

std::string CommandDispatcher::execute_command(const protocol::Command& command,
                                               bool allow_internal) const {
    if (command.empty()) return protocol::encode_error("empty command");
    const std::string name = upper(command.front());
    if (!allow_internal && name.starts_with("__")) {
        return protocol::encode_error("unknown command '" + name + "'");
    }
    if (name == "SYNC") {
        std::uint64_t offset = 0;
        if (command.size() != 2 || !parse_u64(command[1], offset)) {
            return wrong_arity("sync");
        }
        if (persistence_ == nullptr) return protocol::encode_error("SYNC is only available on a persistent primary");
        if (read_only_) return protocol::encode_error("SYNC is not served by a replica");
        try {
            const auto batch = persistence_->replication_batch(offset);
            if (batch.current_sequence > static_cast<std::uint64_t>(std::numeric_limits<long long>::max())) {
                return protocol::encode_error("replication sequence exceeds RESP integer range");
            }
            std::string payload;
            for (const auto& item : batch.commands) {
                payload += protocol::encode_array_header(item.size());
                for (const auto& argument : item) payload += protocol::encode_bulk_string(argument);
            }
            return protocol::encode_array_header(2) + protocol::encode_integer(
                static_cast<long long>(batch.current_sequence)) + protocol::encode_bulk_string(payload);
        } catch (const std::exception& error) {
            return protocol::encode_error(error.what());
        }
    }
    const bool mutating = name == "SET" || name == "DEL" || name == "INCR" || name == "DECR" ||
                          name == "HSET" || name == "ZADD" || name == "EXPIRE" || name == "PEXPIREAT" ||
                          name == "__REPL_APPLY";
    if (read_only_ && mutating && name != "__REPL_APPLY") {
        return protocol::encode_error("READONLY replica does not accept writes");
    }
    try {
        if (persistence_ != nullptr && mutating) {
            protocol::Command absolute_expiry;
            const protocol::Command* journal_command = nullptr;
            if (name == "EXPIRE" && command.size() == 3) {
                long long seconds = 0;
                const auto deadline = parse_integer(command[2], seconds) ? expire_deadline_ms(seconds) : std::nullopt;
                if (deadline) {
                    absolute_expiry = {"PEXPIREAT", command[1],
                        std::to_string(*deadline)};
                    journal_command = &absolute_expiry;
                }
            }
            return persistence_->execute_write(command,
                [&] { return validate_persistent_write(database_, command, name); },
                [&] { return execute_impl(database_, command, name); }, journal_command,
                [&] { return database_.take_evicted_keys(); });
        }
        return execute_impl(database_, command, name);
    } catch (const storage::WrongTypeError& error) {
        return protocol::encode_error(error.what());
    } catch (const std::invalid_argument&) {
        return protocol::encode_error("value is not an integer or out of range");
    } catch (const std::overflow_error&) {
        return protocol::encode_error("increment or decrement would overflow");
    } catch (const std::exception& error) {
        return protocol::encode_error(error.what());
    }
}

}  // namespace flashdb::commands
