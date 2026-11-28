// SPDX-License-Identifier: MIT
#ifndef DFTRACER_UTILS_DATAFRAME_UDF_SUPPORT_H
#define DFTRACER_UTILS_DATAFRAME_UDF_SUPPORT_H

// What the scalar UDF registry and the UDAF registry share: the dftu_ctx a
// callback reports through, the name rules and the types a user function takes.

#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/c_api_udf.h>
#include <dftracer/utils/dataframe/series.h>
#include <dftracer/utils/dataframe/types.h>
#include <dftracer/utils/dstd/error.h>
#include <dftracer/utils/dstd/result.h>
#include <dftracer/utils/dstd/span.h>
#include <dftracer/utils/dstd/string.h>

#include <cstdint>

namespace dftracer::utils::dataframe {

/// The dftu_ctx of one callback: it keeps the message the callback sets and
/// reports the cancel that @ref UdfCancelScope holds on the thread.
class CallContext {
   public:
    CallContext() noexcept;
    CallContext(const CallContext&) = delete;
    CallContext& operator=(const CallContext&) = delete;

    dftu_ctx* get() noexcept { return &ctx_; }
    dstd::StringView message() const noexcept { return message_; }
    void set_message(dstd::StringView text) { message_.assign(text); }

   private:
    dftu_ctx ctx_;
    dstd::String message_;
};

/// Letters, digits and `_`, with `.` between non-empty parts, none starting
/// with a digit.
bool is_function_name(dstd::StringView name);

/// Whether a user function takes or gives a column of this type.
bool takes_type(TypeId id);

/// The error of a failed callback: `kind` is "udf" or "udaf", `step` the
/// callback, and the message the callback set on `ctx` when it set one.
dstd::Error call_error(dstd::StringView kind, dstd::StringView name,
                       dstd::StringView step, dftu_status status,
                       const CallContext& ctx);

/// The column a callback `step` produced, which the host now owns, or the
/// error of a callback that failed, produced no column or one of other than
/// `rows` rows of `result`, or a broken one. `kind` is "udf" or "udaf".
dstd::Result<Series> checked_result(dstd::StringView kind,
                                    dstd::StringView name,
                                    dstd::StringView step, dftu_status status,
                                    const CallContext& ctx,
                                    dftu_series* produced, std::int64_t rows,
                                    TypeId result);

/// What a successful bind of a user function gives.
struct BoundCall {
    void* bound;
    DataType result;
    std::uint32_t arg_count;
};

/// Checks `args` against the argument range and the types a user function
/// takes, calls its bind with `consts` (null where an argument is no constant;
/// empty for none, or with `pad_consts` one null per argument), and checks the
/// result type. `kind` is "udf" or "udaf".
dstd::Result<BoundCall> call_bind(
    dstd::StringView kind, dstd::StringView name, std::int32_t min_args,
    std::int32_t max_args, void* self, decltype(dftu_udf_desc::bind) bind,
    decltype(dftu_udf_desc::free_bound) free_bound,
    dstd::Span<const DataType> args,
    dstd::Span<const dftu_scalar* const> consts, bool pad_consts);

}  // namespace dftracer::utils::dataframe

#endif  // DFTRACER_UTILS_DATAFRAME_UDF_SUPPORT_H
