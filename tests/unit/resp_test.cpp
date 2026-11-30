#include "flashdb/protocol/resp.hpp"

#include <cstdlib>
#include <iostream>
#include <string>

namespace {
void require(bool condition, const char* message) {
    if (!condition) { std::cerr << "FAIL: " << message << '\n'; std::exit(1); }
}
}

int main() {
    using flashdb::protocol::ParseStatus;
    const std::string request = "*2\r\n$4\r\nPING\r\n$5\r\nhello\r\n";
    auto parsed = flashdb::protocol::parse_command(request);
    require(parsed.status == ParseStatus::Complete, "valid command parses");
    require(parsed.command.size() == 2 && parsed.command[0] == "PING" && parsed.command[1] == "hello", "arguments preserved");
    require(parsed.consumed == request.size(), "consumed byte count");
    require(flashdb::protocol::parse_command("*1\r\n$4\r\nPI").status == ParseStatus::Incomplete, "partial bulk is incomplete");
    require(flashdb::protocol::parse_command("*2\r\n$4\r\nPING\r\n$5\r\nhello").status == ParseStatus::Incomplete,
            "bulk without trailing CRLF remains incomplete");
    require(flashdb::protocol::parse_command("*2\r\n$4\r\nPING\r\n$5\r\nhello\r\n").status == ParseStatus::Complete,
            "bulk with trailing CRLF parses");
    require(flashdb::protocol::parse_command("!bad\r\n").status == ParseStatus::Error, "bad prefix rejected");
    require(flashdb::protocol::encode_bulk_string("hi") == "$2\r\nhi\r\n", "bulk serialization");
    require(flashdb::protocol::encode_null_bulk_string() == "$-1\r\n", "null serialization");
    std::cout << "RESP tests passed\n";
}
