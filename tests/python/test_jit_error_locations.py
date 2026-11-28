# SPDX-License-Identifier: MIT
"""Every JIT compile error names the offending file, line and column, then
shows the source line, in one stable form:

    <file>:<line>:<col>: <reason>
    <source line>

Each test marks the offending line with a trailing ``# MARK:<name>`` comment and
asserts the exact position of the construct the JIT rejected.
"""

import contextlib
import copy
import pickle
from collections import defaultdict
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, FrozenSet, List, Set, Tuple

import pytest

from dftracer.utils import Series, jit

_LINES = Path(__file__).read_text(encoding="utf-8").splitlines()


def _check(err: jit.JitError, mark: str, needle: str) -> None:
    line = next(i for i, text in enumerate(_LINES, 1) if text.rstrip().endswith(f"# MARK:{mark}"))
    source = _LINES[line - 1]
    col = source.index(needle) + 1
    assert err.file is not None and Path(err.file).resolve() == Path(__file__).resolve()
    assert (err.line, err.col, err.source) == (line, col, source)
    assert str(err) == f"{err.file}:{line}:{col}: {err.reason}\n{source}"


@contextlib.contextmanager
def _rejects(match, mark, needle):
    with pytest.raises(jit.JitError, match=match) as ei:
        yield
    _check(ei.value, mark, needle)


class TestEachEventBody:
    def test_unsupported_statement(self):
        with _rejects("for loop", "for", "for _ in"):

            @jit.plugin
            class Loop:
                hits = jit.map(key=(jit.i64,), value=jit.count())

                @jit.each_event
                def step(self, e):
                    for _ in range(2):  # MARK:for
                        self.hits[(e.pid,)] += 1

    def test_unsupported_expression_points_at_the_expression(self):
        with _rejects("conditional expression", "ifexp", "e.dur if"):

            @jit.plugin
            class Cond:
                hits = jit.map(key=(jit.i64,), value=jit.sum())

                @jit.each_event
                def step(self, e):
                    self.hits[(e.pid,)] += e.dur if e.tid else 1  # MARK:ifexp

    def test_unknown_event_field(self):
        with _rejects("event field e.nope", "field", "self.hits"):

            @jit.plugin
            class Field:
                hits = jit.map(key=(jit.i64,), value=jit.count())

                @jit.each_event
                def step(self, e):
                    self.hits[(e.nope,)] += 1  # MARK:field

    def test_unknown_map(self):
        with _rejects("unknown map self.missing", "unknown", "self.missing"):

            @jit.plugin
            class Unknown:
                hits = jit.map(key=(jit.i64,), value=jit.count())

                @jit.each_event
                def step(self, e):
                    self.missing[(e.pid,)] += 1  # MARK:unknown

    def test_observe_without_by(self):
        with _rejects("requires by=", "noby", "self.hot"):

            @jit.plugin
            class NoBy:
                hot = jit.map(key=(jit.i64,), value=jit.argmax(of=jit.str_))

                @jit.each_event
                def step(self, e):
                    self.hot[(e.pid,)].observe(e.name)  # MARK:noby

    def test_wrong_element_type(self):
        with _rejects("str-valued element", "elem", "e.dur"):

            @jit.plugin
            class Elem:
                names = jit.map(key=(jit.i64,), value=jit.set())

                @jit.each_event
                def step(self, e):
                    self.names[(e.pid,)].observe(e.dur)  # MARK:elem

    def test_integer_literal_out_of_range(self):
        with _rejects("does not fit in 64 bits", "big", "self.hits"):

            @jit.plugin
            class Big:
                hits = jit.map(key=(jit.i64,), value=jit.sum())

                @jit.each_event
                def step(self, e):
                    self.hits[(e.pid,)] += e.dur + 100000000000000000000000  # MARK:big

    def test_error_inside_a_guard_names_the_inner_line(self):
        with _rejects("arithmetic operator", "mod", "e.dur % 3"):

            @jit.plugin
            class Guarded:
                hits = jit.map(key=(jit.i64,), value=jit.sum())

                @jit.each_event
                def step(self, e):
                    if e.dur > 1:
                        self.hits[(e.pid,)] += e.dur % 3  # MARK:mod


class TestDeclarations:
    def test_no_each_event_method_points_at_the_class(self):
        with _rejects("exactly one @jit.each_event", "noeach", "class NoEach"):

            @jit.plugin
            class NoEach:  # MARK:noeach
                hits = jit.map(key=(jit.i64,), value=jit.count())

    def test_string_product_component_points_at_the_map(self):
        with _rejects("string-valued reduction", "strprod", "bad = "):

            @jit.plugin
            class StrProduct:
                bad = jit.map(key=(jit.i64,), value=(jit.count(), jit.set()))  # MARK:strprod

                @jit.each_event
                def step(self, e):
                    self.bad[(e.pid,), 0] += 1

    def test_raw_body_must_return_a_string(self):
        with _rejects("must return a C\\+\\+ body string", "raw", "def step"):

            @jit.plugin
            class Raw:
                hits = jit.map(key=(jit.i64,), value=jit.count())

                @jit.each_event(raw=True)
                def step(self):  # MARK:raw
                    return 123

    def test_map_key_must_be_a_jit_type(self):
        with _rejects("map key components", "key", "jit.map("):
            jit.map(key=(1,), value=jit.count())  # MARK:key

    def test_map_value_must_be_a_reduction(self):
        with _rejects("map value must be", "value", "jit.map("):
            jit.map(key=(jit.i64,), value=3)  # MARK:value

    def test_min_of_needs_a_fixed_width_type(self):
        with _rejects("fixed-width", "minof", "jit.min("):
            jit.min(of=jit.str_)  # MARK:minof

    def test_topk_needs_a_positive_k(self):
        with _rejects("positive integer", "topk", "jit.topk("):
            jit.topk(0)  # MARK:topk

    def test_quantile_outside_unit_interval(self):
        with _rejects("outside", "quant", "jit.quantiles("):
            jit.quantiles((1.5,))  # MARK:quant

    def test_consume_needs_a_publish_port(self):
        with _rejects("jit.publish attribute", "consume", "jit.consume("):
            jit.consume(object())  # type: ignore[arg-type]  # MARK:consume

    def test_package_namespace_is_checked(self):
        with _rejects("reserved dftu namespace", "pkg", "jit.JitPackage("):
            jit.JitPackage("dftu")  # MARK:pkg


class TestVfoldAndSeries:
    def test_vfold_body_statement_is_located(self):
        with _rejects("@jit.vfold body must be", "vbody", "self.total"):

            @jit.vfold
            class Bad:
                total = jit.sum()

                @jit.each_batch
                def step(self, df):
                    self.total = df["dur"].sum()  # MARK:vbody

    def test_vfold_unknown_accumulator(self):
        with _rejects("not a declared accumulator", "vunknown", "self.other"):

            @jit.vfold
            class Unknown:
                total = jit.sum()

                @jit.each_batch
                def step(self, df):
                    self.other += df["dur"].sum()  # MARK:vunknown

    def test_vfold_without_each_batch_points_at_the_class(self):
        with _rejects("exactly one @jit.each_batch", "vnobatch", "class NoBatch"):

            @jit.vfold
            class NoBatch:  # MARK:vnobatch
                total = jit.sum()

    def test_series_needs_an_argument(self):
        with _rejects("at least one column argument", "series", "jit.series("):

            @jit.series(module="locs")  # MARK:series
            def nothing():
                return None


class TestOpAndSameNameClasses:
    def test_op_body_error_points_at_the_node(self):
        with pytest.raises(jit.JitError, match="only \\+ - \\* / % are allowed") as ei:

            @jit.op
            def shifted(x: int) -> int:
                return x << 2  # MARK:opbody

        assert type(ei.value).__name__ == "JitOpError"
        _check(ei.value, "opbody", "x << 2")

    def test_op_missing_annotation_points_at_the_function(self):
        with _rejects("needs annotations", "opann", "def bare"):

            @jit.op
            def bare(x):  # MARK:opann
                return x

    def test_same_class_name_twice_locates_the_right_one(self):
        def first():
            @dataclass(frozen=True)
            class Cfg:
                ok: int = 0

            return Cfg

        def second():
            @dataclass(frozen=True)
            class Cfg:
                names: List[str] = field(default_factory=list)  # MARK:samename

            return Cfg

        first()
        cfg = second()
        with _rejects("config field 'names'", "samename", "names"):

            @jit.plugin
            class Twice:
                config: cfg
                hits = jit.map(key=(jit.i64,), value=jit.count())

                @jit.each_event
                def step(self, e):
                    self.hits[(e.pid,)] += 1


class TestCopyAndPickle:
    def _errors(self):
        with pytest.raises(jit.JitError) as plain:
            jit.min(of=jit.str_)  # MARK:copy

        with pytest.raises(jit.JitError) as op:

            @jit.op
            def shifted(x: int) -> int:
                return x << 2

        return [plain.value, op.value]

    def test_copy_and_pickle_keep_one_location(self):
        for err in self._errors():
            assert err.file is not None
            for clone in (copy.copy(err), pickle.loads(pickle.dumps(err))):
                assert type(clone) is type(err)
                assert str(clone) == str(err)
                assert (clone.file, clone.line, clone.col, clone.source, clone.reason) == (
                    err.file,
                    err.line,
                    err.col,
                    err.source,
                    err.reason,
                )
                assert str(clone).count(err.reason) == 1


class TestPlainState:
    def test_plain_dict_plus_equals_is_a_key_error(self):
        with _rejects("raises KeyError for a missing key", "plus_equals", "self.counts"):

            @jit.plugin
            class PlusEquals:
                counts: Dict[int, int] = {}

                @jit.each_event
                def step(self, e):
                    self.counts[e.pid] += 1  # MARK:plus_equals

    def test_plain_dict_max_of_index_is_a_key_error(self):
        with _rejects("raises KeyError for a missing key", "index_max", "self.top[e.pid], e.dur"):

            @jit.plugin
            class IndexMax:
                top: Dict[int, int] = {}

                @jit.each_event
                def step(self, e):
                    self.top[e.pid] = max(self.top[e.pid], e.dur)  # MARK:index_max

    def test_plain_assignment_has_no_inferable_merge(self):
        with _rejects("cannot infer how worker slices merge", "assign", "self.last"):

            @jit.plugin
            class Assign:
                last: Dict[int, int] = defaultdict(int)

                @jit.each_event
                def step(self, e):
                    self.last[e.pid] = e.dur  # MARK:assign

    def test_scalar_assignment_has_no_inferable_merge(self):
        with _rejects("n \\+= x", "scalar_assign", "self.n"):

            @jit.plugin
            class ScalarAssign:
                n: int = 0

                @jit.each_event
                def step(self, e):
                    self.n = e.dur  # MARK:scalar_assign

    def test_other_augmented_operator(self):
        with _rejects("operator other than", "minus", "self.n"):

            @jit.plugin
            class Minus:
                n: int = 0

                @jit.each_event
                def step(self, e):
                    self.n -= 1  # MARK:minus

    def test_dict_method_call(self):
        with _rejects("cannot infer how worker slices merge", "pop", "self.d.pop"):

            @jit.plugin
            class Pop:
                d: Dict[int, int] = defaultdict(int)

                @jit.each_event
                def step(self, e):
                    self.d[e.pid] += 1
                    self.d.pop(e.pid)  # MARK:pop

    def test_set_method_other_than_add(self):
        with _rejects("s.add\\(x\\)", "discard", "self.s.discard"):

            @jit.plugin
            class Discard:
                s: Set[int] = set()

                @jit.each_event
                def step(self, e):
                    self.s.add(e.pid)
                    self.s.discard(e.tid)  # MARK:discard

    def test_list_method_other_than_append(self):
        with _rejects("lst.append\\(x\\)", "extend", "self.seq.extend"):

            @jit.plugin
            class Extend:
                seq: List[int] = []

                @jit.each_event
                def step(self, e):
                    self.seq.extend(e.pid)  # MARK:extend

    def test_state_cannot_be_read(self):
        with _rejects("write-only in the body", "read_back", "self.n"):

            @jit.plugin
            class ReadBack:
                n: int = 0
                hits: Dict[int, int] = defaultdict(int)

                @jit.each_event
                def step(self, e):
                    self.n += 1
                    self.hits[e.pid] += self.n  # MARK:read_back

    def test_one_field_cannot_have_two_merges(self):
        with _rejects("a field has one merge", "two", "self.d[e.pid] = max"):

            @jit.plugin
            class Two:
                d: Dict[int, int] = defaultdict(int)

                @jit.each_event
                def step(self, e):
                    self.d[e.pid] += 1
                    self.d[e.pid] = max(self.d[e.pid], e.dur)  # MARK:two

    def test_field_never_updated(self):
        with _rejects("never updated", "unused", "idle"):

            @jit.plugin
            class Unused:
                n: int = 0
                idle: int = 0  # MARK:unused

                @jit.each_event
                def step(self, e):
                    self.n += 1

    def test_nonempty_default(self):
        with _rejects("starts empty|must start", "seeded", "d: Dict"):

            @jit.plugin
            class Seeded:
                d: Dict[int, int] = {1: 2}  # MARK:seeded

                @jit.each_event
                def step(self, e):
                    self.d[e.pid] = self.d.get(e.pid, 0) + 1

    def test_nonzero_scalar_start(self):
        with _rejects("must start at 0", "started", "n: int"):

            @jit.plugin
            class Started:
                n: int = 5  # MARK:started

                @jit.each_event
                def step(self, e):
                    self.n += 1

    def test_defaultdict_factory_must_match_the_value_type(self):
        with _rejects("defaultdict\\(float\\)", "factory", "d: Dict"):

            @jit.plugin
            class Factory:
                d: Dict[int, float] = defaultdict(int)  # MARK:factory

                @jit.each_event
                def step(self, e):
                    self.d[e.pid] += 1.5

    def test_unsupported_key_type(self):
        with _rejects("needs Dict\\[K, V\\]", "float_key", "d: Dict"):

            @jit.plugin
            class FloatKey:
                d: Dict[float, int] = {}  # MARK:float_key

                @jit.each_event
                def step(self, e):
                    self.d[e.pid] = self.d.get(e.pid, 0) + 1

    def test_unsupported_container(self):
        with _rejects("is not scan state", "frozen", "f: FrozenSet"):

            @jit.plugin
            class Frozen:
                f: FrozenSet[int] = frozenset()  # MARK:frozen

                @jit.each_event
                def step(self, e):
                    self.f.add(e.pid)

    def test_key_family_mismatch(self):
        with _rejects("is a number", "wrong_key", "e.name"):

            @jit.plugin
            class WrongKey:
                d: Dict[int, int] = defaultdict(int)

                @jit.each_event
                def step(self, e):
                    self.d[e.name] += 1  # MARK:wrong_key

    def test_element_family_mismatch(self):
        with _rejects("is a str", "wrong_elem", "e.pid"):

            @jit.plugin
            class WrongElem:
                s: Set[str] = set()

                @jit.each_event
                def step(self, e):
                    self.s.add(e.pid)  # MARK:wrong_elem

    def test_key_arity(self):
        with _rejects("takes 2 key components", "arity", "self.d[e.pid]"):

            @jit.plugin
            class Arity:
                d: Dict[Tuple[int, int], int] = defaultdict(int)

                @jit.each_event
                def step(self, e):
                    self.d[e.pid] += 1  # MARK:arity

    def test_raw_body_cannot_use_plain_state(self):
        with _rejects("AST-compiled", "raw_plain", "class Raw"):

            @jit.plugin
            class Raw:  # MARK:raw_plain
                n: int = 0

                @jit.each_event(raw=True)
                def step(self):
                    return "int x = 0; (void)x;"

    def test_series_cannot_be_kept_on_self(self):
        with _rejects("batch value is valid only inside one step", "escape", "col:"):

            @jit.plugin
            class Escape:
                col: Series  # MARK:escape
                n: int = 0

                @jit.each_event
                def step(self, e):
                    self.n += 1


class TestStringAsNumber:
    def test_scalar_sum(self):
        with _rejects("string field", "num_scalar", "e.name"):

            @jit.plugin
            class ScalarStr:
                n: int = 0

                @jit.each_event
                def step(self, e):
                    self.n += e.name  # MARK:num_scalar

    def test_dict_sum(self):
        with _rejects("string field", "num_dict", "e.cat"):

            @jit.plugin
            class DictStr:
                d: Dict[int, int] = defaultdict(int)

                @jit.each_event
                def step(self, e):
                    self.d[e.pid] += e.cat  # MARK:num_dict

    def test_max_of_a_string(self):
        with _rejects("string field", "num_max", "e.name)"):

            @jit.plugin
            class MaxStr:
                d: Dict[int, int] = defaultdict(int)

                @jit.each_event
                def step(self, e):
                    self.d[e.pid] = max(self.d[e.pid], e.name)  # MARK:num_max

    def test_get_sum_operand(self):
        with _rejects("string field", "num_get", "e.name"):

            @jit.plugin
            class GetStr:
                d: Dict[int, int] = {}

                @jit.each_event
                def step(self, e):
                    self.d[e.pid] = self.d.get(e.pid, 0) + e.name  # MARK:num_get

    def test_descriptor_sum(self):
        with _rejects("string field", "num_map", "e.name"):

            @jit.plugin
            class MapStr:
                m = jit.map(key=(jit.i64,), value=jit.count())

                @jit.each_event
                def step(self, e):
                    self.m[(e.pid,)] += e.name  # MARK:num_map

    def test_descriptor_max(self):
        with _rejects("string field", "num_mapmax", "e.name"):

            @jit.plugin
            class MapMaxStr:
                m = jit.map(key=(jit.i64,), value=jit.max())

                @jit.each_event
                def step(self, e):
                    self.m[(e.pid,)].observe(e.name)  # MARK:num_mapmax

    def test_store_put_value(self):
        with _rejects("string field", "num_put", "e.name"):

            @jit.plugin
            class PutStr:
                r: jit.Store[int, int]

                @jit.each_event
                def step(self, e):
                    self.r.put(e.pid, e.name)  # MARK:num_put

    def test_store_get_default(self):
        with _rejects("string field", "num_getdef", "e.name"):

            @jit.plugin
            class GetDefaultStr:
                r: jit.Store[int, int]
                n: int = 0

                @jit.each_event
                def step(self, e):
                    self.n += self.r.get(e.pid, e.name)  # MARK:num_getdef

    def test_constant_on_the_class_is_not_state(self):
        with _rejects("use ClassVar\\[int\\] for a constant", "limit", "LIMIT:"):

            @jit.plugin
            class Limit:
                LIMIT: int = 100  # MARK:limit
                n: int = 0

                @jit.each_event
                def step(self, e):
                    self.n += 1

    def test_reading_state_into_a_local(self):
        with _rejects("write-only in the body", "local", "self.d.get"):

            @jit.plugin
            class Local:
                d: Dict[int, int] = {}

                @jit.each_event
                def step(self, e):
                    x = self.d.get(e.pid, 0)  # MARK:local
                    self.d[e.pid] = self.d.get(e.pid, 0) + x


class TestStoreErrors:
    def test_store_has_no_default(self):
        with _rejects("annotation only", "default", "seen:"):

            @jit.plugin
            class Default:
                seen: jit.Store[int, int] = None  # type: ignore[assignment]  # MARK:default

                @jit.each_event
                def step(self, e):
                    self.seen.put(e.pid, 1)

    def test_store_value_type(self):
        with _rejects("V an int or a float", "str_value", "seen:"):

            @jit.plugin
            class StrValue:
                seen: jit.Store[int, str]  # MARK:str_value

                @jit.each_event
                def step(self, e):
                    self.seen.put(e.pid, e.name)

    def test_store_cannot_hold_a_series(self):
        with _rejects("batch value is valid only inside one step", "series_value", "seen:"):

            @jit.plugin
            class SeriesValue:
                seen: jit.Store[int, Series]  # MARK:series_value

                @jit.each_event
                def step(self, e):
                    self.seen.get(e.pid, 0)

    def test_store_name_is_a_namespace(self):
        with _rejects("lowercase ASCII", "upper", "Seen:"):

            @jit.plugin
            class Upper:
                Seen: jit.Store[int, int]  # MARK:upper

                @jit.each_event
                def step(self, e):
                    self.Seen.put(e.pid, 1)

    def test_store_get_is_a_value(self):
        with _rejects("use put\\(key, value\\)", "get_statement", "self.seen.get"):

            @jit.plugin
            class GetStatement:
                seen: jit.Store[int, int]

                @jit.each_event
                def step(self, e):
                    self.seen.get(e.pid, 0)  # MARK:get_statement

    def test_store_put_is_a_statement(self):
        with _rejects("is a statement, not a value", "put_value", "self.seen.put"):

            @jit.plugin
            class PutValue:
                seen: jit.Store[int, int]
                total: int = 0

                @jit.each_event
                def step(self, e):
                    self.total += self.seen.put(e.pid, 1)  # MARK:put_value

    def test_store_unknown_method(self):
        with _rejects("store method .erase", "erase", "self.seen.erase"):

            @jit.plugin
            class Erase:
                seen: jit.Store[int, int]

                @jit.each_event
                def step(self, e):
                    self.seen.erase(e.pid)  # MARK:erase

    def test_store_get_needs_a_default(self):
        with _rejects("takes a key and a default", "no_default", "self.seen.get"):

            @jit.plugin
            class NoDefault:
                seen: jit.Store[int, int]
                total: int = 0

                @jit.each_event
                def step(self, e):
                    self.total += self.seen.get(e.pid)  # MARK:no_default

    def test_store_key_arity(self):
        with _rejects("takes 2 key components", "store_arity", "e.pid"):

            @jit.plugin
            class StoreArity:
                seen: jit.Store[Tuple[int, str], int]

                @jit.each_event
                def step(self, e):
                    self.seen.put(e.pid, 1)  # MARK:store_arity

    def test_store_key_family(self):
        with _rejects("is a str", "store_key", "e.pid"):

            @jit.plugin
            class StoreKey:
                seen: jit.Store[str, int]

                @jit.each_event
                def step(self, e):
                    self.seen.put(e.pid, 1)  # MARK:store_key

    def test_store_float_into_int_value(self):
        with _rejects("float value", "float_value", "e.dur * 0.5"):

            @jit.plugin
            class FloatValue:
                seen: jit.Store[int, int]

                @jit.each_event
                def step(self, e):
                    self.seen.put(e.pid, e.dur * 0.5)  # MARK:float_value

    def test_store_cannot_be_read_bare(self):
        with _rejects("use self.seen.get", "bare", "self.seen"):

            @jit.plugin
            class Bare:
                seen: jit.Store[int, int]
                total: int = 0

                @jit.each_event
                def step(self, e):
                    self.total += self.seen  # MARK:bare


class TestConditions:
    def test_walrus(self):
        with _rejects("assignment expression", "walrus", "d := e.dur"):

            @jit.plugin
            class Walrus:
                hits = jit.map(key=(jit.i64,), value=jit.count())

                @jit.each_event
                def step(self, e):
                    if (d := e.dur) > 3:  # MARK:walrus
                        self.hits[(e.pid,)] += d

    def test_function_call_in_a_condition(self):
        with _rejects("function call", "call", "len(e.name)"):

            @jit.plugin
            class Call:
                hits = jit.map(key=(jit.i64,), value=jit.count())

                @jit.each_event
                def step(self, e):
                    if len(e.name) > 3:  # MARK:call
                        self.hits[(e.pid,)] += 1

    def test_string_compared_with_a_number(self):
        with _rejects("string and a number", "mixed", "e.cat"):

            @jit.plugin
            class Mixed:
                hits = jit.map(key=(jit.i64,), value=jit.count())

                @jit.each_event
                def step(self, e):
                    if e.cat == 3:  # MARK:mixed
                        self.hits[(e.pid,)] += 1

    def test_number_compared_with_a_string_in_a_chain(self):
        with _rejects("string", "chain", "e.dur"):

            @jit.plugin
            class Chained:
                hits = jit.map(key=(jit.i64,), value=jit.count())

                @jit.each_event
                def step(self, e):
                    if 1 < e.dur < "x":  # MARK:chain
                        self.hits[(e.pid,)] += 1

    def test_is_none_on_a_number(self):
        with _rejects("is None", "isnone", "e.dur"):

            @jit.plugin
            class NumNone:
                hits = jit.map(key=(jit.i64,), value=jit.count())

                @jit.each_event
                def step(self, e):
                    if e.dur is None:  # MARK:isnone
                        self.hits[(e.pid,)] += 1

    def test_is_with_something_other_than_none(self):
        with _rejects("is None", "isother", "e.fhash is e.name"):

            @jit.plugin
            class IsOther:
                hits = jit.map(key=(jit.i64,), value=jit.count())

                @jit.each_event
                def step(self, e):
                    if e.fhash is e.name:  # MARK:isother
                        self.hits[(e.pid,)] += 1

    def test_in_a_non_literal(self):
        with _rejects("literal tuple", "innonlit", "e.tid"):

            @jit.plugin
            class InName:
                hits = jit.map(key=(jit.i64,), value=jit.count())

                @jit.each_event
                def step(self, e):
                    if e.pid in e.tid:  # MARK:innonlit
                        self.hits[(e.pid,)] += 1

    def test_in_with_a_computed_element(self):
        with _rejects("takes only literals", "inexpr", "(1, e.tid)"):

            @jit.plugin
            class InExpr:
                hits = jit.map(key=(jit.i64,), value=jit.count())

                @jit.each_event
                def step(self, e):
                    if e.pid in (1, e.tid):  # MARK:inexpr
                        self.hits[(e.pid,)] += 1

    def test_ordered_string_comparison(self):
        with pytest.raises(jit.JitError, match="other than == / !="):

            @jit.plugin
            class Ordered:
                hits = jit.map(key=(jit.i64,), value=jit.count())

                @jit.each_event
                def step(self, e):
                    if e.cat < "Z":
                        self.hits[(e.pid,)] += 1

    def test_string_as_a_truth_value(self):
        with _rejects("not a truth value", "truth", "e.name"):

            @jit.plugin
            class Truth:
                hits = jit.map(key=(jit.i64,), value=jit.count())

                @jit.each_event
                def step(self, e):
                    if e.name:  # MARK:truth
                        self.hits[(e.pid,)] += 1

    def test_is_none_on_a_required_config_field(self):
        @dataclass(frozen=True)
        class Cfg:
            cap: int = 3

        with _rejects("not optional", "required", "self.config.cap"):

            @jit.plugin
            class Required:
                config: Cfg
                hits = jit.map(key=(jit.i64,), value=jit.count())

                @jit.each_event
                def step(self, e):
                    if self.config.cap is None:  # MARK:required
                        self.hits[(e.pid,)] += 1


class TestBatchHook:
    def test_series_stored_on_self(self):
        with _rejects("stored on self escapes", "b_stored", "self.saved"):

            @jit.plugin
            class Stored:
                total: int = 0

                @jit.each_batch
                def step(self, df):
                    self.saved = df["dur"]  # MARK:b_stored
                    self.total += df["dur"].sum()

    def test_series_returned(self):
        with _rejects("cannot be returned", "b_returned", "return df"):

            @jit.plugin
            class Returned:
                total: int = 0

                @jit.each_batch
                def step(self, df):
                    self.total += df["dur"].sum()
                    return df["dur"]  # MARK:b_returned

    def test_series_folded_without_a_reduction(self):
        with _rejects("reduce it first", "b_unreduced", 'df["dur"]'):

            @jit.plugin
            class Unreduced:
                total: int = 0

                @jit.each_batch
                def step(self, df):
                    self.total += df["dur"]  # MARK:b_unreduced

    def test_method_outside_the_vocabulary(self):
        with _rejects(r"\.std\(\) is outside", "b_std", 'df["dur"].std()'):

            @jit.plugin
            class Std:
                total: float = 0.0

                @jit.each_batch
                def step(self, df):
                    self.total += df["dur"].std()  # MARK:b_std

    def test_function_outside_the_vocabulary(self):
        with _rejects(r"call to len\(\)", "b_len", 'len(df["dur"])'):

            @jit.plugin
            class Len:
                total: int = 0

                @jit.each_batch
                def step(self, df):
                    self.total += len(df["dur"])  # MARK:b_len

    def test_string_column(self):
        with _rejects("is a string", "b_text", 'df["name"]'):

            @jit.plugin
            class Text:
                total: int = 0

                @jit.each_batch
                def step(self, df):
                    self.total += df["name"].count()  # MARK:b_text

    def test_and_between_columns(self):
        with pytest.raises(jit.JitError, match="write .a. & .b."):

            @jit.plugin
            class AndOp:
                total: int = 0

                @jit.each_batch
                def step(self, df):
                    self.total += ((df["dur"] > 1) and (df["pid"] > 1)).sum()

    def test_not_on_a_column(self):
        with pytest.raises(jit.JitError, match="write ~"):

            @jit.plugin
            class NotOp:
                total: int = 0

                @jit.each_batch
                def step(self, df):
                    self.total += (not (df["dur"] > 1)).sum()

    def test_control_flow(self):
        with _rejects("If in a batch hook", "b_branch", "if True"):

            @jit.plugin
            class Branch:
                total: int = 0

                @jit.each_batch
                def step(self, df):
                    if True:  # MARK:b_branch
                        self.total += df["dur"].sum()

    def test_in_on_a_column(self):
        with _rejects("`In` on columns", "b_incol", 'df["pid"] in'):

            @jit.plugin
            class InCol:
                total: int = 0

                @jit.each_batch
                def step(self, df):
                    self.total += (df["pid"] in (1, 2)).sum()  # MARK:b_incol

    def test_mixed_row_sets(self):
        with _rejects("different row sets", "b_rows", "dur[dur > 3] + dur"):

            @jit.plugin
            class Rows:
                total: int = 0

                @jit.each_batch
                def step(self, df):
                    dur = df["dur"]
                    self.total += (dur[dur > 3] + dur).sum()  # MARK:b_rows

    def test_float_reduction_into_an_integer_field(self):
        with _rejects("integer field and this reduction is a float", "b_narrow", "(df"):

            @jit.plugin
            class Narrow:
                total: int = 0

                @jit.each_batch
                def step(self, df):
                    self.total += (df["dur"] * 0.5).sum()  # MARK:b_narrow

    def test_unknown_name(self):
        with _rejects("unknown name nope", "b_nope", "nope.sum"):

            @jit.plugin
            class Nope:
                total: int = 0

                @jit.each_batch
                def step(self, df):
                    self.total += nope.sum()  # noqa: F821  # MARK:b_nope

    def test_reading_state(self):
        with _rejects("write-only", "b_read", "self.total"):

            @jit.plugin
            class ReadState:
                total: int = 0

                @jit.each_batch
                def step(self, df):
                    keep = self.total + df["dur"]  # MARK:b_read
                    self.total += keep.sum()

    def test_assigning_a_reduction(self):
        with _rejects("has no merge", "b_assign", "self.total"):

            @jit.plugin
            class Assign:
                total: int = 0

                @jit.each_batch
                def step(self, df):
                    self.total = df["dur"].sum()  # MARK:b_assign

    def test_keyed_state(self):
        with _rejects("keyed update", "b_keyed", "self.by_pid"):

            @jit.plugin
            class Keyed:
                by_pid = jit.map(key=(jit.i64,), value=jit.sum())

                @jit.each_batch
                def step(self, df):
                    self.by_pid[(1,)] += df["dur"].sum()  # MARK:b_keyed

    def test_container_state(self):
        with _rejects("is a set", "b_container", "self.seen"):

            @jit.plugin
            class Container:
                seen: Set[int] = set()

                @jit.each_batch
                def step(self, df):
                    self.seen += df["pid"].max()  # MARK:b_container

    def test_list_append_of_a_series(self):
        with _rejects("stored on self escapes", "b_append", "self.keep.append"):

            @jit.plugin
            class Appended:
                total: int = 0
                keep: List[int] = []

                @jit.each_batch
                def step(self, df):
                    self.keep.append(df["dur"])  # MARK:b_append
                    self.total += 1

    def test_bare_batch_name(self):
        with _rejects("is the batch", "b_bare", "df.sum"):

            @jit.plugin
            class Bare:
                total: int = 0

                @jit.each_batch
                def step(self, df):
                    self.total += df.sum()  # MARK:b_bare

    def test_column_name_must_be_literal(self):
        with _rejects("takes a column name string", "b_dynamic", "pick"):

            @jit.plugin
            class Dynamic:
                total: int = 0

                @jit.each_batch
                def step(self, df):
                    pick = 3
                    self.total += df[pick].sum()  # MARK:b_dynamic

    def test_each_event_and_each_batch_together(self):
        with pytest.raises(jit.JitError, match="not both"):

            @jit.plugin
            class Both:
                total: int = 0

                @jit.each_event
                def step(self, e):
                    self.total += 1

                @jit.each_batch
                def other(self, df):
                    self.total += df["dur"].sum()

    def test_a_field_the_batch_never_updates(self):
        with pytest.raises(jit.JitError, match="never updated in the each_batch body"):

            @jit.plugin
            class Idle:
                total: int = 0
                other: int = 0

                @jit.each_batch
                def step(self, df):
                    self.total += df["dur"].sum()

    def test_a_batch_body_that_folds_nothing(self):
        with pytest.raises(jit.JitError, match="folds nothing"):

            @jit.plugin
            class Nothing:
                total: int = 0

                @jit.each_batch
                def step(self, df):
                    dur = df["dur"]  # noqa: F841

    def test_a_store_needs_each_event(self):
        with pytest.raises(jit.JitError, match="need @jit.each_event"):

            @jit.plugin
            class WithStore:
                seen: jit.Store[int, int]
                total: int = 0

                @jit.each_batch
                def step(self, df):
                    self.total += df["dur"].sum()
