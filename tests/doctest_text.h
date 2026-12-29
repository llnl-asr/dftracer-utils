// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_TESTS_DOCTEST_TEXT_H
#define DFTRACER_UTILS_TESTS_DOCTEST_TEXT_H

// tests/CMakeLists.txt puts this header before every doctest file. It must not
// include doctest.h, which reads DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN only once.
#include <ostream>

namespace doctest {
namespace detail {

template <typename T, typename Enable>
struct filldata;

/// Prints the text of a character pointer, where doctest prints "1" in C++20.
/// Two pointers still compare as pointers.
template <>
struct filldata<const char *, void> {
    using Text = const char *;
    static void fill(std::ostream *stream, Text text) {
        *stream << (text != nullptr ? text : "nullptr");
    }
};

template <>
struct filldata<char *, void> : filldata<const char *, void> {};

}  // namespace detail
}  // namespace doctest

#endif  // DFTRACER_UTILS_TESTS_DOCTEST_TEXT_H
