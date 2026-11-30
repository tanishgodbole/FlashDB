#include "flashdb/commands/command_dispatcher.hpp"

#include <cstdlib>
#include <iostream>
#include <string>
#include <string_view>

namespace {
void require(bool value, const char* message) {
    if (!value) { std::cerr << "FAIL: " << message << '\n'; std::exit(1); }
}

std::string run(const flashdb::commands::CommandDispatcher& dispatcher,
                std::initializer_list<std::string> args) {
    return dispatcher.execute(flashdb::protocol::Command(args));
}

void includes(const std::string& value, std::string_view fragment, const char* message) {
    require(value.find(fragment) != std::string::npos, message);
}
}

int main() {
    flashdb::storage::Database database;
    flashdb::commands::CommandDispatcher dispatcher(database);

    require(run(dispatcher, {"PING"}) == "+PONG\r\n", "PING retained");
    require(run(dispatcher, {"ping", "hello"}) == "$5\r\nhello\r\n", "PING echo and case folding");
    require(run(dispatcher, {"SET", "greeting", "hello world"}) == "+OK\r\n", "SET string");
    require(run(dispatcher, {"GET", "greeting"}) == "$11\r\nhello world\r\n", "GET string");
    require(run(dispatcher, {"GET", "missing"}) == "$-1\r\n", "GET missing is null bulk");
    require(run(dispatcher, {"SET", "greeting", "replaced"}) == "+OK\r\n", "SET overwrites existing key");
    require(run(dispatcher, {"GET", "greeting"}) == "$8\r\nreplaced\r\n", "GET overwritten string");
    require(run(dispatcher, {"EXISTS", "greeting", "missing", "greeting"}) == ":2\r\n", "EXISTS counts each supplied key");
    require(run(dispatcher, {"DEL", "greeting", "missing", "greeting"}) == ":1\r\n", "DEL counts keys deleted once");
    require(run(dispatcher, {"EXISTS", "greeting"}) == ":0\r\n", "DEL removed key");

    require(run(dispatcher, {"INCR", "counter"}) == ":1\r\n", "INCR missing key starts at one");
    require(run(dispatcher, {"INCR", "counter"}) == ":2\r\n", "INCR existing integer");
    require(run(dispatcher, {"DECR", "counter"}) == ":1\r\n", "DECR integer");
    require(run(dispatcher, {"SET", "bad-number", "12x"}) == "+OK\r\n", "store invalid integer text");
    includes(run(dispatcher, {"INCR", "bad-number"}), "not an integer", "INCR rejects non-integer");
    run(dispatcher, {"SET", "max-number", "9223372036854775807"});
    includes(run(dispatcher, {"INCR", "max-number"}), "overflow", "INCR detects overflow");
    run(dispatcher, {"SET", "min-number", "-9223372036854775808"});
    includes(run(dispatcher, {"DECR", "min-number"}), "overflow", "DECR detects overflow");

    require(run(dispatcher, {"HSET", "profile", "name", "Ada", "city", "London"}) == ":2\r\n", "HSET adds fields");
    require(run(dispatcher, {"HSET", "profile", "name", "Grace"}) == ":0\r\n", "HSET update is not a new field");
    require(run(dispatcher, {"HGET", "profile", "name"}) == "$5\r\nGrace\r\n", "HGET field");
    require(run(dispatcher, {"HGET", "profile", "missing"}) == "$-1\r\n", "HGET missing field");
    const auto all_fields = run(dispatcher, {"HGETALL", "profile"});
    require(all_fields.starts_with("*4\r\n"), "HGETALL emits flat field/value array");
    includes(all_fields, "$4\r\nname\r\n$5\r\nGrace\r\n", "HGETALL updated field");
    includes(all_fields, "$4\r\ncity\r\n$6\r\nLondon\r\n", "HGETALL second field");
    includes(run(dispatcher, {"GET", "profile"}), "WRONGTYPE", "GET on hash is WRONGTYPE");
    includes(run(dispatcher, {"HSET", "profile", "odd"}), "wrong number", "HSET validates field/value pairs");

    require(run(dispatcher, {"ZADD", "ranking", "1", "one", "2", "two", "2", "tie"}) == ":3\r\n",
            "ZADD adds multiple members");
    require(run(dispatcher, {"ZSCORE", "ranking", "one"}) == "$1\r\n1\r\n", "ZSCORE finds first inserted member");
    require(run(dispatcher, {"ZSCORE", "ranking", "two"}) == "$1\r\n2\r\n", "ZSCORE finds second inserted member");
    require(run(dispatcher, {"ZSCORE", "ranking", "tie"}) == "$1\r\n2\r\n", "ZSCORE finds equal-score member");
    require(run(dispatcher, {"ZSCORE", "ranking", "not-present"}) == "$-1\r\n", "ZSCORE missing member is null bulk");
    require(run(dispatcher, {"ZADD", "ranking", "0", "two"}) == ":0\r\n", "ZADD score update does not add member");
    require(run(dispatcher, {"ZSCORE", "ranking", "two"}) == "$1\r\n0\r\n", "ZSCORE updated value");
    require(run(dispatcher, {"ZSCORE", "ranking", "missing"}) == "$-1\r\n", "ZSCORE missing member");
    require(run(dispatcher, {"ZRANGE", "ranking", "0", "-1"}) ==
            "*3\r\n$3\r\ntwo\r\n$3\r\none\r\n$3\r\ntie\r\n", "ZRANGE sorts by score then member");
    require(run(dispatcher, {"ZRANGE", "ranking", "-2", "-1"}) ==
            "*2\r\n$3\r\none\r\n$3\r\ntie\r\n", "ZRANGE negative ranks");
    require(run(dispatcher, {"ZRANGE", "ranking", "0", "0"}) == "*1\r\n$3\r\ntwo\r\n",
            "ZRANGE includes both rank boundaries");
    require(run(dispatcher, {"ZRANGE", "ranking", "-1", "-1"}) == "*1\r\n$3\r\ntie\r\n",
            "ZRANGE negative one selects final member");
    require(run(dispatcher, {"ZRANGE", "ranking", "10", "20"}) == "*0\r\n", "ZRANGE empty out of range");
    require(run(dispatcher, {"ZRANGE", "empty", "0", "-1"}) == "*0\r\n", "ZRANGE empty set");
    includes(run(dispatcher, {"ZADD", "ranking", "NaN", "bad"}), "valid float", "ZADD rejects NaN");
    includes(run(dispatcher, {"ZRANGE", "ranking", "left", "2"}), "integer", "ZRANGE validates ranks");
    includes(run(dispatcher, {"GET", "ranking"}), "WRONGTYPE", "GET on sorted set is WRONGTYPE");

    const auto info = run(dispatcher, {"INFO"});
    includes(info, "# Server\r\n", "INFO includes server section");
    includes(info, "string_keys:", "INFO reports string key count");
    includes(info, "hash_keys:1\r\n", "INFO reports hash key count");
    includes(info, "sorted_set_keys:1\r\n", "INFO reports sorted set key count");

    require(run(dispatcher, {"SET", "expires", "soon"}) == "+OK\r\n", "SET before EXPIRE");
    require(run(dispatcher, {"EXPIRE", "expires", "60"}) == ":1\r\n", "EXPIRE sets deadline");
    const auto expires_ttl = run(dispatcher, {"TTL", "expires"});
    require(expires_ttl == ":59\r\n" || expires_ttl == ":60\r\n", "TTL reports remaining whole seconds");
    require(run(dispatcher, {"SET", "forever", "value"}) == "+OK\r\n", "SET persistent TTL control key");
    require(run(dispatcher, {"TTL", "forever"}) == ":-1\r\n", "TTL reports persistent key");
    require(run(dispatcher, {"TTL", "absent"}) == ":-2\r\n", "TTL reports missing key");
    require(run(dispatcher, {"EXPIRE", "absent", "10"}) == ":0\r\n", "EXPIRE missing key returns zero");

    includes(run(dispatcher, {"SET", "only-key"}), "wrong number", "SET validates arity");
    includes(run(dispatcher, {"DEL"}), "wrong number", "DEL validates arity");
    includes(run(dispatcher, {"NO_SUCH_COMMAND"}), "unknown command", "unknown command error");
    std::cout << "Command dispatcher tests passed\n";
}
