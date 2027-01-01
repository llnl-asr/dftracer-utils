// SPDX-License-Identifier: MIT
#include <dftracer/utils/artifact/byte_split.h>

#include <cstring>

namespace dftracer::utils::artifact::detail {

namespace {

enum class Way { Split, Join };

// Byte `b` of value `i` lies at `i * width + b` in the values and at
// `b * count + i` in the split bytes. A width W that is a constant lets the
// compiler unroll the inner loop; 0 takes `any_width`.
template <Way WAY, std::size_t W>
void turn_by(const std::uint8_t* from, std::size_t count, std::uint8_t* out,
             std::size_t any_width = 0) {
    const std::size_t width = W != 0 ? W : any_width;
    for (std::size_t i = 0; i < count; ++i)
        for (std::size_t b = 0; b < width; ++b) {
            if constexpr (WAY == Way::Split)
                out[b * count + i] = from[i * width + b];
            else
                out[i * width + b] = from[b * count + i];
        }
}

template <Way WAY>
void turn(const std::uint8_t* from, std::size_t count, std::size_t width,
          std::uint8_t* out) {
    switch (width) {
        case 1:
            if (count != 0) std::memcpy(out, from, count);
            return;
        case 2:
            return turn_by<WAY, 2>(from, count, out);
        case 4:
            return turn_by<WAY, 4>(from, count, out);
        case 8:
            return turn_by<WAY, 8>(from, count, out);
        case 16:
            return turn_by<WAY, 16>(from, count, out);
        default:
            return turn_by<WAY, 0>(from, count, out, width);
    }
}

template <class T>
void split_deltas_of(const std::uint8_t* values, std::size_t count,
                     std::uint8_t* out) {
    T before = 0;
    for (std::size_t i = 0; i < count; ++i) {
        T value;
        std::memcpy(&value, values + i * sizeof(T), sizeof(T));
        const T delta = static_cast<T>(value - before);
        before = value;
        for (std::size_t b = 0; b < sizeof(T); ++b)
            out[b * count + i] = static_cast<std::uint8_t>(delta >> (8 * b));
    }
}

template <class T>
void add_up(std::uint8_t* values, std::size_t count) {
    T sum = 0;
    for (std::size_t i = 0; i < count; ++i) {
        T delta;
        std::memcpy(&delta, values + i * sizeof(T), sizeof(T));
        sum = static_cast<T>(sum + delta);
        std::memcpy(values + i * sizeof(T), &sum, sizeof(T));
    }
}

}  // namespace

void split_bytes(const std::uint8_t* values, std::size_t count,
                 std::size_t width, std::uint8_t* out) {
    turn<Way::Split>(values, count, width, out);
}

void join_bytes(const std::uint8_t* split, std::size_t count, std::size_t width,
                std::uint8_t* out) {
    turn<Way::Join>(split, count, width, out);
}

void split_deltas(const std::uint8_t* values, std::size_t count,
                  std::size_t width, std::uint8_t* out) {
    switch (width) {
        case 1:
            return split_deltas_of<std::uint8_t>(values, count, out);
        case 2:
            return split_deltas_of<std::uint16_t>(values, count, out);
        case 4:
            return split_deltas_of<std::uint32_t>(values, count, out);
        default:
            return split_deltas_of<std::uint64_t>(values, count, out);
    }
}

void join_deltas(const std::uint8_t* split, std::size_t count,
                 std::size_t width, std::uint8_t* out) {
    join_bytes(split, count, width, out);
    switch (width) {
        case 1:
            return add_up<std::uint8_t>(out, count);
        case 2:
            return add_up<std::uint16_t>(out, count);
        case 4:
            return add_up<std::uint32_t>(out, count);
        default:
            return add_up<std::uint64_t>(out, count);
    }
}

}  // namespace dftracer::utils::artifact::detail
