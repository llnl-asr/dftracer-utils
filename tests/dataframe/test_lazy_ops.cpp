// SPDX-License-Identifier: MIT
// Every "dftu.lazy.*" registry entry, resolved by name and run through
// dftu_op_run_lazy, must collect to the same result as calling the underlying
// dftu_lazyframe_* ABI function directly - proving the .def row's tokens and
// the runner's argument marshalling agree.

#define DOCTEST_CONFIG_IMPLEMENT_WITH_MAIN
#include <dataframe/c_abi_columns.h>
#include <dftracer/utils/dataframe/c_api.h>
#include <dftracer/utils/dataframe/expr.h>
#include <dftracer/utils/dataframe/op.h>
#include <dftracer/utils/dstd/cstring_view.h>
#include <dftracer/utils/dstd/string.h>
#include <dftracer/utils/dstd/vector.h>
#include <doctest/doctest.h>

#include <cstdint>
#include <initializer_list>

using namespace dftracer::utils;
using namespace dftracer::utils::dataframe;

namespace {

// Row/column-count and, for every INT64 column present in both, elementwise
// equality. Sufficient to prove the registry path reached the same function
// with the same arguments as the direct call: on a mismatch either the shape
// or the data would disagree.
void check_same(dftu_dataframe* a, dftu_dataframe* b) {
    REQUIRE(a != nullptr);
    REQUIRE(b != nullptr);
    CHECK(dftu_dataframe_num_rows(a) == dftu_dataframe_num_rows(b));
    CHECK(dftu_dataframe_num_columns(a) == dftu_dataframe_num_columns(b));
    std::int32_t nc = dftu_dataframe_num_columns(a);
    for (std::int32_t i = 0; i < nc; ++i) {
        const char* name = dftu_dataframe_column_name(a, i);
        dftu_series* ca = dftu_dataframe_column(a, name);
        dftu_series* cb = dftu_dataframe_column(b, name);
        REQUIRE(ca != nullptr);
        REQUIRE(cb != nullptr);
        CHECK(dftu_series_type(ca) == dftu_series_type(cb));
        CHECK(dftu_series_length(ca) == dftu_series_length(cb));
        if (dftu_series_type(ca) == DFTU_TYPE_INT64 &&
            dftu_series_type(cb) == DFTU_TYPE_INT64) {
            const std::int64_t* da = i64_of(ca);
            const std::int64_t* db = i64_of(cb);
            std::int64_t n = dftu_series_length(ca);
            for (std::int64_t r = 0; r < n; ++r) CHECK(da[r] == db[r]);
        }
        dftu_series_free(ca);
        dftu_series_free(cb);
    }
}

void check_kind_and_arity(dstd::CStringView name, std::uint32_t expect_arity) {
    const dftu_op_desc* op = dftu_op_find(name.c_str());
    REQUIRE(op != nullptr);
    CHECK(dftu_op_kind_of(op->sig) == DFTU_OP_KIND_LAZY);
    CHECK(dftu_op_arity(op->sig) == expect_arity);
}

// Runs `name` through the registry against `lf1` and directly via `direct`
// against `lf2`, collects both, and checks they agree.
dftu_dataframe* run_registry(dstd::CStringView name, const dftu_lazyframe* lf,
                             const dftu_op_arg* a) {
    const dftu_op_desc* op = dftu_op_find(name.c_str());
    REQUIRE(op != nullptr);
    const dftu_lazyframe* in[1] = {lf};
    dftu_lazyframe* out = dftu_op_run_lazy(op, in, 1, a);
    REQUIRE(out != nullptr);
    dftu_dataframe* collected = dftu_lazyframe_collect(out, 0);
    dftu_lazyframe_free(out);
    return collected;
}

// `name` run through the registry on a lazy plan over `df`, and `direct` run on
// a second plan over it; both collected. The frames, plans and results are
// freed with the object.
class Compared {
   public:
    template <class Direct>
    Compared(dstd::CStringView name, dftu_dataframe* df,
             const dftu_op_arg* args, Direct direct)
        : lf1(dftu_dataframe_lazy(df)), lf2(dftu_dataframe_lazy(df)) {
        check_kind_and_arity(name, 1);
        via_registry = run_registry(name, lf1, args);
        direct_lf = direct(lf2);
        REQUIRE(direct_lf != nullptr);
        via_direct = dftu_lazyframe_collect(direct_lf, 0);
    }
    Compared(const Compared&) = delete;
    Compared& operator=(const Compared&) = delete;
    ~Compared() {
        dftu_dataframe_free(via_registry);
        dftu_dataframe_free(via_direct);
        dftu_lazyframe_free(direct_lf);
        dftu_lazyframe_free(lf1);
        dftu_lazyframe_free(lf2);
    }

    // The two collected frames agree.
    void check() const { check_same(via_registry, via_direct); }

    dftu_lazyframe* lf1;
    dftu_lazyframe* lf2;
    dftu_lazyframe* direct_lf = nullptr;
    dftu_dataframe* via_registry = nullptr;
    dftu_dataframe* via_direct = nullptr;
};

}  // namespace

TEST_SUITE("lazy_ops") {
    TEST_CASE("no-operand lazy ops match their direct ABI call") {
        struct Case {
            const char* name;
            dftu_lazyframe* (*fn)(const dftu_lazyframe*);
        };
        const Case cases[] = {
            {"dftu.lazy.auto_spill", dftu_lazyframe_auto_spill},
            {"dftu.lazy.describe", dftu_lazyframe_describe},
            {"dftu.lazy.drop_duplicates", dftu_lazyframe_drop_duplicates},
            {"dftu.lazy.drop_nulls", dftu_lazyframe_drop_nulls},
            {"dftu.lazy.is_duplicated", dftu_lazyframe_is_duplicated},
            {"dftu.lazy.is_unique", dftu_lazyframe_is_unique},
            {"dftu.lazy.null_count", dftu_lazyframe_null_count},
            {"dftu.lazy.unique", dftu_lazyframe_unique},
            {"dftu.lazy.reverse", dftu_lazyframe_reverse},
        };
        for (const Case& c : cases) {
            INFO(c.name);
            dftu_dataframe* df = make_frame({1, 1, 2}, {5, 5, 9});
            REQUIRE(df != nullptr);
            {
                const Compared run(c.name, df, nullptr, c.fn);
                run.check();
            }
            dftu_dataframe_free(df);
        }
    }

    TEST_CASE("STR-operand lazy ops match their direct ABI call") {
        dftu_dataframe* df = make_frame({1, 2}, {10, 20});
        REQUIRE(df != nullptr);

        {
            OpArgs a;
            a.str(1, "idx");
            const Compared run("dftu.lazy.with_row_index", df, a,
                               [](const dftu_lazyframe* lf) {
                                   return dftu_lazyframe_with_row_index(lf,
                                                                        "idx");
                               });
            run.check();
        }
        {
            OpArgs a;
            a.str(1, "k");
            const Compared run("dftu.lazy.to_dummies", df, a,
                               [](const dftu_lazyframe* lf) {
                                   return dftu_lazyframe_to_dummies(lf, "k");
                               });
            run.check();
        }

        dftu_dataframe_free(df);
    }

    TEST_CASE("dftu.lazy.explode matches dftu_lazyframe_explode") {
        std::int32_t offs[3] = {0, 2, 4};
        std::int64_t items[4] = {1, 2, 3, 4};
        dftu_series* item_col = i64_col(items, 4);
        dftu_series* list_col = dftu_series_new_list(offs, 2, item_col);
        REQUIRE(list_col != nullptr);
        dftu_series* cols[1] = {list_col};
        const char* names[1] = {"xs"};
        dftu_dataframe* df = dftu_dataframe_new(names, cols, 1);
        REQUIRE(df != nullptr);

        {
            OpArgs a;
            a.str(1, "xs");
            const Compared run("dftu.lazy.explode", df, a,
                               [](const dftu_lazyframe* lf) {
                                   return dftu_lazyframe_explode(lf, "xs");
                               });
            run.check();
            CHECK(dftu_dataframe_num_rows(run.via_registry) == 4);
        }
        dftu_dataframe_free(df);
    }

    TEST_CASE("dftu.lazy.fill_null matches dftu_lazyframe_fill_null") {
        std::int64_t k[3] = {1, 2, 3};
        std::int64_t v[3] = {10, 0, 30};
        dftu_series* kc = i64_col(k, 3);
        std::uint8_t validity = 0b101;  // row 1 is null
        dftu_series* vc =
            dftu_series_new_flat(DFTU_TYPE_INT64, v, 3, &validity);
        REQUIRE(vc != nullptr);
        dftu_series* cols[2] = {kc, vc};
        const char* names[2] = {"k", "v"};
        dftu_dataframe* df = dftu_dataframe_new(names, cols, 2);
        REQUIRE(df != nullptr);

        {
            OpArgs a;
            a.scalar(1, i64_scalar(-1));
            const Compared run(
                "dftu.lazy.fill_null", df, a, [](const dftu_lazyframe* lf) {
                    return dftu_lazyframe_fill_null(lf, i64_scalar(-1));
                });
            run.check();
        }
        dftu_dataframe_free(df);
    }

    TEST_CASE("dftu.lazy.filter matches dftu_lazyframe_filter") {
        dftu_dataframe* df = make_frame({1, 1, 2, 3}, {5, 15, 20, 8});
        REQUIRE(df != nullptr);
        dftu_expr* col1 = dftu_expr_col(1);
        dftu_expr* pred = dftu_expr_cmp(DFTU_CMP_GT, col1, i64_scalar(10));
        dftu_expr_free(col1);  // a child is shared, the handle is the caller's
        REQUIRE(pred != nullptr);

        {
            OpArgs a;
            a.expr(1, pred);
            const Compared run("dftu.lazy.filter", df, a,
                               [&](const dftu_lazyframe* lf) {
                                   return dftu_lazyframe_filter(lf, pred);
                               });
            run.check();
            CHECK(dftu_dataframe_num_rows(run.via_registry) == 2);
        }
        dftu_expr_free(pred);
        dftu_dataframe_free(df);
    }

    TEST_CASE("dftu.lazy.with_column matches dftu_lazyframe_with_column") {
        dftu_dataframe* df = make_frame({1, 2, 3}, {10, 20, 30});
        REQUIRE(df != nullptr);
        dftu_expr* col1 = dftu_expr_col(1);
        dftu_expr* one = dftu_expr_lit_i64(1);
        dftu_expr* expr = dftu_expr_binary(0 /* BinaryOp::Add */, col1, one);
        dftu_expr_free(col1);
        dftu_expr_free(one);
        REQUIRE(expr != nullptr);

        {
            OpArgs a;
            a.str(1, "v_plus_1");
            a.expr(2, expr);
            const Compared run(
                "dftu.lazy.with_column", df, a, [&](const dftu_lazyframe* lf) {
                    return dftu_lazyframe_with_column(lf, "v_plus_1", expr);
                });
            run.check();

            dftu_series* added =
                dftu_dataframe_column(run.via_registry, "v_plus_1");
            REQUIRE(added != nullptr);
            CHECK(i64_of(added)[0] == 11);
            dftu_series_free(added);
        }
        dftu_expr_free(expr);
        dftu_dataframe_free(df);
    }

    TEST_CASE("dftu.lazy.head / dftu.lazy.tail match their direct ABI call") {
        dftu_dataframe* df = make_frame({1, 2, 3, 4}, {10, 20, 30, 40});
        REQUIRE(df != nullptr);

        {
            OpArgs a;
            a.i64(1, 2);
            const Compared run("dftu.lazy.head", df, a,
                               [](const dftu_lazyframe* lf) {
                                   return dftu_lazyframe_head(lf, 2);
                               });
            run.check();
            CHECK(dftu_dataframe_num_rows(run.via_registry) == 2);
        }
        {
            OpArgs a;
            a.i64(1, 2);
            const Compared run("dftu.lazy.tail", df, a,
                               [](const dftu_lazyframe* lf) {
                                   return dftu_lazyframe_tail(lf, 2);
                               });
            run.check();
            CHECK(dftu_dataframe_num_rows(run.via_registry) == 2);
        }

        dftu_dataframe_free(df);
    }

    TEST_CASE("dftu.lazy.memory_budget matches dftu_lazyframe_memory_budget") {
        dftu_dataframe* df = make_frame({1, 2, 3}, {10, 20, 30});
        REQUIRE(df != nullptr);

        {
            OpArgs a;
            a.i64(1, 1024);
            const Compared run(
                "dftu.lazy.memory_budget", df, a, [](const dftu_lazyframe* lf) {
                    return dftu_lazyframe_memory_budget(lf, 1024);
                });
            run.check();
        }
        dftu_dataframe_free(df);
    }

    TEST_CASE("dftu.lazy.slice matches dftu_lazyframe_slice") {
        dftu_dataframe* df = make_frame({1, 2, 3, 4}, {10, 20, 30, 40});
        REQUIRE(df != nullptr);

        {
            OpArgs a;
            a.i64(1, 1).i64(2, 2);
            const Compared run("dftu.lazy.slice", df, a,
                               [](const dftu_lazyframe* lf) {
                                   return dftu_lazyframe_slice(lf, 1, 2);
                               });
            run.check();
            CHECK(dftu_dataframe_num_rows(run.via_registry) == 2);
        }
        dftu_dataframe_free(df);
    }

    TEST_CASE(
        "dftu.lazy.sample matches dftu_lazyframe_sample for a shared seed") {
        dftu_dataframe* df = make_frame({1, 2, 3, 4, 5}, {1, 2, 3, 4, 5});
        REQUIRE(df != nullptr);

        {
            OpArgs a;
            a.i64(1, 2).i64(2, 42);
            const Compared run("dftu.lazy.sample", df, a,
                               [](const dftu_lazyframe* lf) {
                                   return dftu_lazyframe_sample(lf, 2, 42);
                               });
            run.check();
            CHECK(dftu_dataframe_num_rows(run.via_registry) == 2);
        }
        dftu_dataframe_free(df);
    }

    TEST_CASE("dftu.lazy.select / dftu.lazy.rename match their direct call") {
        dftu_dataframe* df = make_frame({1, 2}, {10, 20});
        REQUIRE(df != nullptr);

        {
            const char* names[1] = {"v"};
            OpArgs a;
            a.strlist(1, {names, 1});
            const Compared run("dftu.lazy.select", df, a,
                               [&](const dftu_lazyframe* lf) {
                                   return dftu_lazyframe_select(lf, names, 1);
                               });
            run.check();
            CHECK(dftu_dataframe_num_columns(run.via_registry) == 1);
        }
        {
            const char* names[2] = {"key", "val"};
            OpArgs a;
            a.strlist(1, {names, 2});
            const Compared run("dftu.lazy.rename", df, a,
                               [&](const dftu_lazyframe* lf) {
                                   return dftu_lazyframe_rename(lf, names, 2);
                               });
            run.check();
            CHECK(dftu_dataframe_column_name(run.via_registry, 0) ==
                  dstd::String("key"));
        }

        dftu_dataframe_free(df);
    }

    TEST_CASE("dftu.lazy.unpivot / dftu.lazy.melt match their direct call") {
        dftu_dataframe* df = make_frame({1, 2}, {10, 20});
        REQUIRE(df != nullptr);
        const char* id_vars[1] = {"k"};
        const char* value_vars[1] = {"v"};

        for (const char* name : {"dftu.lazy.unpivot", "dftu.lazy.melt"}) {
            INFO(name);
            OpArgs a;
            a.strlist(1, {id_vars, 1});
            a.strlist(2, {value_vars, 1});
            const Compared run(name, df, a, [&](const dftu_lazyframe* lf) {
                return dstd::String(name) == "dftu.lazy.unpivot"
                           ? dftu_lazyframe_unpivot(lf, id_vars, 1, value_vars,
                                                    1)
                           : dftu_lazyframe_melt(lf, id_vars, 1, value_vars, 1);
            });
            run.check();
        }

        dftu_dataframe_free(df);
    }

    TEST_CASE("dftu.lazy.group_by matches dftu_lazyframe_group_by") {
        dftu_dataframe* df = make_frame({1, 1, 2, 3}, {5, 15, 20, 8});
        REQUIRE(df != nullptr);
        const char* keys[1] = {"k"};
        dftu_group_agg aggs[1] = {{"sum", "v", "v_sum"}};

        OpArgs a;
        a.strlist(1, {keys, 1});
        a.agglist(2, {aggs, 1});
        const Compared run(
            "dftu.lazy.group_by", df, a, [&](const dftu_lazyframe* lf) {
                return dftu_lazyframe_group_by(lf, keys, 1, aggs, 1);
            });

        // group_by's output row order is not guaranteed, so sort both sides by
        // "k" before comparing.
        dftu_lazyframe* sr = dftu_dataframe_lazy(run.via_registry);
        dftu_lazyframe* sd = dftu_dataframe_lazy(run.via_direct);
        dftu_lazyframe* sr_sorted = dftu_lazyframe_sort_by(sr, "k", 0);
        dftu_lazyframe* sd_sorted = dftu_lazyframe_sort_by(sd, "k", 0);
        dftu_dataframe* out_r = dftu_lazyframe_collect(sr_sorted, 0);
        dftu_dataframe* out_d = dftu_lazyframe_collect(sd_sorted, 0);
        check_same(out_r, out_d);
        CHECK(dftu_dataframe_num_rows(out_r) == 3);

        dftu_dataframe_free(out_r);
        dftu_dataframe_free(out_d);
        dftu_lazyframe_free(sr_sorted);
        dftu_lazyframe_free(sd_sorted);
        dftu_lazyframe_free(sr);
        dftu_lazyframe_free(sd);
        dftu_dataframe_free(df);
    }

    TEST_CASE("dftu.lazy.sort_by matches dftu_lazyframe_sort_by") {
        dftu_dataframe* df = make_frame({3, 1, 2}, {30, 10, 20});
        REQUIRE(df != nullptr);

        {
            OpArgs a;
            a.str(1, "k").i32(2, 0).i32(3, 1);
            const Compared run("dftu.lazy.sort_by", df, a,
                               [](const dftu_lazyframe* lf) {
                                   return dftu_lazyframe_sort_by(lf, "k", 0);
                               });
            run.check();
            dftu_series* kc = dftu_dataframe_column(run.via_registry, "k");
            REQUIRE(kc != nullptr);
            CHECK(i64_of(kc)[0] == 1);
            dftu_series_free(kc);
        }
        dftu_dataframe_free(df);
    }

    TEST_CASE("dftu.lazy.topk matches dftu_lazyframe_topk") {
        dftu_dataframe* df = make_frame({1, 2, 3, 4}, {40, 10, 30, 20});
        REQUIRE(df != nullptr);

        {
            OpArgs a;
            a.str(1, "v").i64(2, 2).i32(3, 1);
            const Compared run("dftu.lazy.topk", df, a,
                               [](const dftu_lazyframe* lf) {
                                   return dftu_lazyframe_topk(lf, "v", 2, 1);
                               });
            run.check();
            CHECK(dftu_dataframe_num_rows(run.via_registry) == 2);
        }
        dftu_dataframe_free(df);
    }

    TEST_CASE("dftu.lazy.pivot matches dftu_lazyframe_pivot") {
        dftu_dataframe* df = make_frame({1, 2}, {10, 20});
        REQUIRE(df != nullptr);

        {
            OpArgs a;
            a.str(1, "k").str(2, "k").str(3, "v").str(4, "sum");
            const Compared run(
                "dftu.lazy.pivot", df, a, [](const dftu_lazyframe* lf) {
                    return dftu_lazyframe_pivot(lf, "k", "k", "v", "sum");
                });
            run.check();
        }
        dftu_dataframe_free(df);
    }

    TEST_CASE("dftu.lazy.filter_mask matches dftu_lazyframe_filter_mask") {
        dftu_dataframe* df = make_frame({1, 2, 3}, {10, 20, 30});
        REQUIRE(df != nullptr);

        const std::uint8_t mask_bits = 0b101;  // rows 0 and 2 set.
        dftu_series* mask =
            dftu_series_new_flat(DFTU_TYPE_BOOL, &mask_bits, 3, nullptr);
        REQUIRE(mask != nullptr);
        {
            OpArgs a;
            a.series(1, mask);
            const Compared run("dftu.lazy.filter_mask", df, a,
                               [&](const dftu_lazyframe* lf) {
                                   return dftu_lazyframe_filter_mask(lf, mask);
                               });
            run.check();
            CHECK(dftu_dataframe_num_rows(run.via_registry) == 2);
        }
        dftu_series_free(mask);
        dftu_dataframe_free(df);
    }

    TEST_CASE("dftu.lazy.sort_by_multi matches dftu_lazyframe_sort_by_multi") {
        dftu_dataframe* df = make_frame({2, 1, 1}, {20, 30, 10});
        REQUIRE(df != nullptr);

        {
            const char* by[2] = {"k", "v"};
            OpArgs a;
            a.strlist(1, {by, 2}).i32(2, 0).i32(3, 1);
            const Compared run("dftu.lazy.sort_by_multi", df, a,
                               [&](const dftu_lazyframe* lf) {
                                   return dftu_lazyframe_sort_by_multi(lf, by,
                                                                       2, 0);
                               });
            run.check();
            dftu_series* kc = dftu_dataframe_column(run.via_registry, "k");
            dftu_series* vc = dftu_dataframe_column(run.via_registry, "v");
            REQUIRE(kc != nullptr);
            REQUIRE(vc != nullptr);
            CHECK(i64_of(kc)[0] == 1);
            CHECK(i64_of(vc)[0] == 10);
            dftu_series_free(kc);
            dftu_series_free(vc);
        }
        dftu_dataframe_free(df);
    }

    TEST_CASE("dftu.lazy.take matches dftu_lazyframe_take") {
        dftu_dataframe* df = make_frame({1, 2, 3, 4}, {10, 20, 30, 40});
        REQUIRE(df != nullptr);

        {
            const std::int64_t idx[3] = {2, 0, 0};
            OpArgs a;
            a.i64list(1, idx);
            const Compared run("dftu.lazy.take", df, a,
                               [&](const dftu_lazyframe* lf) {
                                   return dftu_lazyframe_take(lf, idx, 3);
                               });
            run.check();
            CHECK(dftu_dataframe_num_rows(run.via_registry) == 3);
            dftu_series* kc = dftu_dataframe_column(run.via_registry, "k");
            REQUIRE(kc != nullptr);
            CHECK(i64_of(kc)[0] == 3);
            CHECK(i64_of(kc)[1] == 1);
            CHECK(i64_of(kc)[2] == 1);
            dftu_series_free(kc);
        }
        dftu_dataframe_free(df);
    }

    TEST_CASE(
        "dftu.lazy.group_by_dynamic matches dftu_lazyframe_group_by_dynamic") {
        dftu_dataframe* df = make_frame({0, 1, 2, 10, 11}, {1, 2, 3, 4, 5});
        REQUIRE(df != nullptr);

        {
            dftu_group_agg aggs[1] = {{"sum", "v", "v_sum"}};
            OpArgs a;
            a.str(1, "k")
                .i64(2, 10)
                .i64(3, 10)
                .agglist(4, {aggs, 1})
                .i64(5, 0)
                .i32(6, 0);
            const Compared run("dftu.lazy.group_by_dynamic", df, a,
                               [&](const dftu_lazyframe* lf) {
                                   return dftu_lazyframe_group_by_dynamic(
                                       lf, "k", 10, 10, aggs, 1, 0, 0);
                               });
            run.check();
            CHECK(dftu_dataframe_num_rows(run.via_registry) == 2);
        }
        dftu_dataframe_free(df);
    }

    TEST_CASE("collect/schema/explain/free stay out of the lazy op table") {
        CHECK(dftu_op_find("dftu.lazy.collect") == nullptr);
        CHECK(dftu_op_find("dftu.lazy.schema") == nullptr);
        CHECK(dftu_op_find("dftu.lazy.explain") == nullptr);
        CHECK(dftu_op_find("dftu.lazy.free") == nullptr);
    }
}
