#pragma once

#include <type_traits>

namespace rapidqueue {

template <typename T>
inline constexpr bool is_supported_value_v =
    std::is_move_constructible_v<T> &&
    std::is_move_assignable_v<T>;

template <typename T>
struct dependent_false : std::false_type {};

} // namespace rapidqueue