#include "flashdb/protocol/resp.hpp"

#include <charconv>
#include <limits>

namespace flashdb::protocol {
namespace {

constexpr std::size_t kMaxArguments = 1'000'000;
constexpr std::size_t kMaxBulkLength = 512ULL * 1024ULL * 1024ULL;

struct LineResult {
    bool complete{false};
    std::string_view line;
    std::size_t next{0};
};

LineResult read_line(std::string_view input, std::size_t offset) {
    const auto end = input.find("\r\n", offset);
    if (end == std::string_view::npos) return {};
    return {true, input.substr(offset, end - offset), end + 2};
}

bool parse_size(std::string_view text, long long& value) {
    if (text.empty()) return false;
    const auto result = std::from_chars(text.data(), text.data() + text.size(), value);
    return result.ec == std::errc{} && result.ptr == text.data() + text.size();
}

ParseResult failure(std::string message) {
    return {ParseStatus::Error, {}, 0, std::move(message)};
}

}  // namespace

ParseResult parse_command(std::string_view input) {
    if (input.empty()) return {};
    if (input.front() != '*') return failure("expected RESP array");

    const auto count_line = read_line(input, 1);
    if (!count_line.complete) return {};
    long long count = 0;
    if (!parse_size(count_line.line, count) || count < 1 ||
        static_cast<unsigned long long>(count) > kMaxArguments) {
        return failure("invalid array length");
    }

    std::size_t cursor = count_line.next;
    Command command;
    command.reserve(static_cast<std::size_t>(count));
    for (long long i = 0; i < count; ++i) {
        if (cursor >= input.size()) return {};
        if (input[cursor] != '$') return failure("command arguments must be bulk strings");
        const auto length_line = read_line(input, cursor + 1);
        if (!length_line.complete) return {};
        long long length = 0;
        if (!parse_size(length_line.line, length) || length < 0 ||
            static_cast<unsigned long long>(length) > kMaxBulkLength) {
            return failure("invalid bulk string length");
        }
        cursor = length_line.next;
        const auto bulk_length = static_cast<std::size_t>(length);
        if (bulk_length > input.size() - cursor || input.size() - cursor - bulk_length < 2) return {};
        if (input[cursor + bulk_length] != '\r' || input[cursor + bulk_length + 1] != '\n') {
            return failure("bulk string missing CRLF terminator");
        }
        command.emplace_back(input.substr(cursor, bulk_length));
        cursor += bulk_length + 2;
    }
    return {ParseStatus::Complete, std::move(command), cursor, {}};
}

std::string encode_simple_string(std::string_view value) { return "+" + std::string(value) + "\r\n"; }
std::string encode_error(std::string_view value) { return "-ERR " + std::string(value) + "\r\n"; }
std::string encode_integer(long long value) { return ":" + std::to_string(value) + "\r\n"; }
std::string encode_array_header(std::size_t length) { return "*" + std::to_string(length) + "\r\n"; }
std::string encode_bulk_string(std::string_view value) {
    return "$" + std::to_string(value.size()) + "\r\n" + std::string(value) + "\r\n";
}
std::string encode_null_bulk_string() { return "$-1\r\n"; }

}  // namespace flashdb::protocol
