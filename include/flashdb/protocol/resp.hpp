#pragma once

#include <cstddef>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace flashdb::protocol {

using Command = std::vector<std::string>;

enum class ParseStatus { Complete, Incomplete, Error };

struct ParseResult {
    ParseStatus status{ParseStatus::Incomplete};
    Command command;
    std::size_t consumed{0};
    std::string error;
};

// Parses one RESP2 command encoded as an array of bulk strings. Incomplete
// input is retained by the caller; consumed is nonzero only on success.
[[nodiscard]] ParseResult parse_command(std::string_view input);

[[nodiscard]] std::string encode_simple_string(std::string_view value);
[[nodiscard]] std::string encode_error(std::string_view value);
[[nodiscard]] std::string encode_integer(long long value);
[[nodiscard]] std::string encode_array_header(std::size_t length);
[[nodiscard]] std::string encode_bulk_string(std::string_view value);
[[nodiscard]] std::string encode_null_bulk_string();

}  // namespace flashdb::protocol
