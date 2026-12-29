#pragma once

#include <functional>
#include <string>
#include <string_view>

using Emit = std::function<void(
    std::string_view key,
    std::string_view value
)>;

using Next = std::function<bool(
    std::string_view& value
)>;

using ReduceEmit = std::function<void(
    std::string_view value
)>;

using MapFunction = std::function<void(
    std::string document,
    std::string contents,
    const Emit& emit
)>;

using ReduceFunction = std::function<void(
    std::string key,
    const Next& next,
    const ReduceEmit& emit
)>;
