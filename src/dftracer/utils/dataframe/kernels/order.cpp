// SPDX-License-Identifier: MIT
#include <dftracer/utils/dataframe/internal/column_data.h>
#include <dftracer/utils/dataframe/internal/column_read.h>
#include <dftracer/utils/dataframe/kernels/order.h>
#include <dftracer/utils/dstd/fatal.h>
#include <dftracer/utils/dstd/fmt.h>
#include <dftracer/utils/dstd/optional.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>

#include <algorithm>
#include <cmath>
#include <cstring>
#include <numeric>

namespace dftracer::utils::dataframe {

namespace {

dstd::Optional<ColumnReader::Kind> kind_of(TypeId t) {
    switch (physical_type(t)) {
        case TypeId::Bool:
        case TypeId::Int8:
        case TypeId::Int16:
        case TypeId::Int32:
        case TypeId::Int64:
            return ColumnReader::Kind::Signed;
        case TypeId::Uint8:
        case TypeId::Uint16:
        case TypeId::Uint32:
        case TypeId::Uint64:
            return ColumnReader::Kind::Unsigned;
        case TypeId::Float32:
        case TypeId::Float64:
            return ColumnReader::Kind::Float;
        case TypeId::String:
        case TypeId::Binary:
        case TypeId::LargeString:
        case TypeId::LargeBinary:
            return ColumnReader::Kind::Bytes;
        default:
            return dstd::nullopt;
    }
}

template <class T>
int three_way(T a, T b) {
    return a < b ? -1 : (a > b ? 1 : 0);
}

}  // namespace

bool ColumnReader::supports(TypeId t) noexcept {
    return kind_of(t).has_value();
}

ColumnReader::ColumnReader(const Series& column) : column_(column.share()) {
    type_ = column_.type();
    const auto kind = kind_of(type_);
    if (!kind)
        dstd::fatal(
            dstd::fmt<
                "column type '{}' has no order; check ColumnReader::supports "
                "first">(type_name(type_))
                .c_str());
    kind_ = *kind;
    physical_ = physical_type(type_);
    const dftu_series& h = *column_.handle();
    length_ = h.length;
    flat_ = h.encoding == Encoding::Flat;
    if (!flat_) return;
    data_ = h.data.block() ? h.data.data() : nullptr;
    validity_ = h.validity.block() ? h.validity.data() : nullptr;
    if (kind_ == Kind::Bytes) {
        if (h.wide_offsets())
            off64_ = reinterpret_cast<const std::int64_t*>(h.offsets.data());
        else
            off32_ = reinterpret_cast<const std::int32_t*>(h.offsets.data());
    }
}

ColumnReader::ColumnReader(const ColumnReader& other)
    : column_(other.column_.share()),
      kind_(other.kind_),
      type_(other.type_),
      physical_(other.physical_),
      length_(other.length_),
      flat_(other.flat_),
      data_(other.data_),
      validity_(other.validity_),
      off32_(other.off32_),
      off64_(other.off64_) {}

ColumnReader& ColumnReader::operator=(const ColumnReader& other) {
    if (this != &other) *this = ColumnReader(other);
    return *this;
}

bool ColumnReader::is_null(std::int64_t i) const noexcept {
    if (flat_)
        return validity_ != nullptr && !((validity_[i >> 3] >> (i & 7)) & 1);
    return cell_is_null(column_.handle(), i);
}

std::int64_t ColumnReader::get_int(std::int64_t i) const noexcept {
    const auto at = static_cast<std::size_t>(i);
    if (!flat_) return cell_i64(column_.handle(), i);
    switch (physical_) {
        case TypeId::Bool:
            return (data_[at >> 3] >> (at & 7)) & 1;
        case TypeId::Int8:
            return reinterpret_cast<const std::int8_t*>(data_)[at];
        case TypeId::Int16:
            return reinterpret_cast<const std::int16_t*>(data_)[at];
        case TypeId::Int32:
            return reinterpret_cast<const std::int32_t*>(data_)[at];
        default:
            return reinterpret_cast<const std::int64_t*>(data_)[at];
    }
}

std::uint64_t ColumnReader::get_uint(std::int64_t i) const noexcept {
    const auto at = static_cast<std::size_t>(i);
    if (!flat_) return cell_u64(column_.handle(), i);
    switch (physical_) {
        case TypeId::Uint8:
            return reinterpret_cast<const std::uint8_t*>(data_)[at];
        case TypeId::Uint16:
            return reinterpret_cast<const std::uint16_t*>(data_)[at];
        case TypeId::Uint32:
            return reinterpret_cast<const std::uint32_t*>(data_)[at];
        default:
            return reinterpret_cast<const std::uint64_t*>(data_)[at];
    }
}

double ColumnReader::get_double(std::int64_t i) const noexcept {
    switch (kind_) {
        case Kind::Signed:
            return static_cast<double>(get_int(i));
        case Kind::Unsigned:
            return static_cast<double>(get_uint(i));
        default:
            if (!flat_) return cell_f64(column_.handle(), i);
            if (physical_ == TypeId::Float32)
                return static_cast<double>(reinterpret_cast<const float*>(
                    data_)[static_cast<std::size_t>(i)]);
            return reinterpret_cast<const double*>(
                data_)[static_cast<std::size_t>(i)];
    }
}

dstd::StringView ColumnReader::get_bytes(std::int64_t i) const noexcept {
    const auto at = static_cast<std::size_t>(i);
    if (!flat_) return cell_bytes(column_.handle(), i);
    const char* d = reinterpret_cast<const char*>(data_);
    if (off64_ != nullptr)
        return dstd::StringView(
            d + off64_[at],
            static_cast<std::size_t>(off64_[at + 1] - off64_[at]));
    return dstd::StringView(
        d + off32_[at], static_cast<std::size_t>(off32_[at + 1] - off32_[at]));
}

int ColumnReader::compare(std::int64_t a, const ColumnReader& other,
                          std::int64_t b) const noexcept {
    switch (kind_) {
        case Kind::Signed:
            return three_way(get_int(a), other.get_int(b));
        case Kind::Unsigned:
            return three_way(get_uint(a), other.get_uint(b));
        case Kind::Float:
            return compare_doubles(get_double(a), other.get_double(b));
        default: {
            const dstd::StringView x = get_bytes(a);
            const dstd::StringView y = other.get_bytes(b);
            const int c = x.compare(y);
            return c < 0 ? -1 : (c > 0 ? 1 : 0);
        }
    }
}

dstd::Result<RowVector> order_rows(dstd::Span<const ColumnReader> keys,
                                   std::int64_t n) {
    RowVector order;
    DFTRACER_UTILS_TRY_VOID(order.try_resize(static_cast<std::size_t>(n)));
    std::iota(order.begin(), order.end(), 0);
    if (keys.empty()) return order;
    std::sort(order.begin(), order.end(), [&](std::int64_t a, std::int64_t b) {
        for (const ColumnReader& k : keys) {
            const bool na = k.is_null(a);
            const bool nb = k.is_null(b);
            if (na || nb) {
                if (na && nb) continue;
                return nb;
            }
            const int c = k.compare(a, b);
            if (c != 0) return c < 0;
        }
        return a < b;
    });
    return order;
}

bool same_keys(dstd::Span<const ColumnReader> keys, std::int64_t a,
               std::int64_t b) {
    for (const ColumnReader& k : keys) {
        const bool na = k.is_null(a);
        const bool nb = k.is_null(b);
        if (na != nb) return false;
        if (!na && k.compare(a, b) != 0) return false;
    }
    return true;
}

std::int64_t run_end(dstd::Span<const ColumnReader> keys,
                     dstd::Span<const std::int64_t> order, std::int64_t begin) {
    const auto n = static_cast<std::int64_t>(order.size());
    const std::int64_t rep = order[static_cast<std::size_t>(begin)];
    std::int64_t end = begin + 1;
    while (end < n &&
           same_keys(keys, rep, order[static_cast<std::size_t>(end)]))
        ++end;
    return end;
}

}  // namespace dftracer::utils::dataframe
