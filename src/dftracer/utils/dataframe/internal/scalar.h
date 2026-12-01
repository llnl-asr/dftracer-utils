// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_INTERNAL_SCALAR_H
#define DFTRACER_UTILS_DATAFRAME_INTERNAL_SCALAR_H

#include <dftracer/utils/common/error.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/internal/float16.h>
#include <dftracer/utils/dataframe/types.h>

namespace dftracer::utils::dataframe {

/// Read a dftu_scalar as the column type T (converting from its tagged
/// domain). The inverse of to_scalar; used inside the kernels. A STR, ERR or
/// NULL scalar has no numeric reading (its union member is a pointer or
/// unset), so it reads as T{}; an unknown tag is read as F64 (its widest
/// domain).
template <class T>
inline T scalar_as(const dftu_scalar& s) {
    if (s.kind == static_cast<std::int32_t>(ScalarTag::Str) ||
        s.kind == static_cast<std::int32_t>(ScalarTag::Err) ||
        s.kind == static_cast<std::int32_t>(ScalarTag::Null))
        return T{};
    if (s.kind < static_cast<std::int32_t>(ScalarTag::I64) ||
        s.kind > static_cast<std::int32_t>(ScalarTag::F64))
        return static_cast<T>(s.value.d);
    switch (static_cast<ScalarTag>(s.kind)) {
        case ScalarTag::I64:
            return static_cast<T>(s.value.i);
        case ScalarTag::U64:
            return static_cast<T>(s.value.u);
        case ScalarTag::F64:
            return static_cast<T>(s.value.d);
        case ScalarTag::Str:
        case ScalarTag::Err:
        case ScalarTag::Null:
            return T{};
    }
    return static_cast<T>(s.value.d);
}

/// A number rounded to float32, as numpy meets a Python number with a float32
/// column; any other scalar as it is.
inline dftu_scalar scalar_as_float(dftu_scalar s) {
    if (s.kind != DFTU_SCALAR_TAG_I64 && s.kind != DFTU_SCALAR_TAG_U64 &&
        s.kind != DFTU_SCALAR_TAG_F64)
        return s;
    s.value.d = static_cast<double>(static_cast<float>(scalar_as<double>(s)));
    s.kind = DFTU_SCALAR_TAG_F64;
    return s;
}

/// The F64 scalar that a number `s` is beside a Float16 column: rounded to
/// half, as numpy casts a Python number to the array's float16 type. A scalar
/// that is not a number is returned as it is.
inline dftu_scalar scalar_as_half(dftu_scalar s) {
    if (s.kind != DFTU_SCALAR_TAG_I64 && s.kind != DFTU_SCALAR_TAG_U64 &&
        s.kind != DFTU_SCALAR_TAG_F64)
        return s;
    s.value.d = static_cast<double>(
        half_to_float(double_to_half(scalar_as<double>(s))));
    s.kind = DFTU_SCALAR_TAG_F64;
    return s;
}

/// A reducer that refuses its input returns an ERR scalar (see
/// dftu_series_reduce). This returns `s` when it is a value and an
/// InvalidArgument error with the refusal's message when it is an ERR scalar,
/// so a C++ caller never reads a refusal as a number. It lives here, not in the
/// public scalar.h, because error.h pulls in a dependency (tl/expected) the
/// plugin SDK include directory does not ship.
inline dstd::Result<dftu_scalar> reduction_result(dftu_scalar s) {
    if (s.kind == DFTU_SCALAR_TAG_ERR) {
        const char* msg = s.value.err != nullptr && s.value.err->message
                              ? s.value.err->message
                              : "reduction failed";
        return common::make_error(common::ErrorCode::InvalidArgument, msg);
    }
    return s;
}

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_INTERNAL_SCALAR_H
