# SPDX-License-Identifier: MIT
"""scripts/check_copies.py on small git repositories."""

import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

_SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "check_copies.py"

pytestmark = pytest.mark.skipif(
    not _SCRIPT.exists() or not shutil.which("git"), reason="needs the repository and git"
)

# About 170 tokens.
CODE = """
int sum_of_even(const Table& table, int first) {
    int total = 0;
    for (int row = first; row < table.rows(); ++row) {
        const Cell& cell = table.at(row, 3);
        if (!cell.is_valid() || cell.is_odd()) continue;
        switch (cell.kind()) {
            case Kind::Number:
                total += cell.number() * scale_of(table, row);
                break;
            case Kind::Text:
                total += parse(cell.text(), 10);
                break;
            default:
                return fail("no number", row);
        }
        while (total > LIMIT) total = fold(total, LIMIT);
    }
    log_total(table.name(), total);
    return total;
}
"""
OTHER = "int other(int a) { return a + 1; }\n"


class Repo:
    def __init__(self, root: Path):
        self.root = root
        self.git("init", "-q")

    def git(self, *args: str) -> None:
        env = os.environ | {
            "GIT_CONFIG_GLOBAL": os.devnull,
            "GIT_CONFIG_NOSYSTEM": "1",
            "GIT_AUTHOR_NAME": "t",
            "GIT_AUTHOR_EMAIL": "t@t",
            "GIT_COMMITTER_NAME": "t",
            "GIT_COMMITTER_EMAIL": "t@t",
        }
        subprocess.run(["git", *args], cwd=self.root, env=env, check=True)

    def commit(self, **files: str) -> None:
        for name, text in files.items():
            path = self.root / "src" / f"{name}.cpp"
            path.parent.mkdir(exist_ok=True)
            path.write_text(text)
        self.git("add", "-A")
        self.git("commit", "-q", "-m", "x")

    def check(self) -> tuple[int, str]:
        done = subprocess.run(
            [sys.executable, str(_SCRIPT), "HEAD^", "HEAD"],
            cwd=self.root,
            capture_output=True,
            text=True,
        )
        assert not done.stderr
        return done.returncode, done.stdout


@pytest.fixture
def repo(tmp_path):
    made = Repo(tmp_path)
    made.commit(a=OTHER + CODE)
    return made


def test_a_copy_with_a_few_new_names_fails(repo):
    copy = CODE.replace("sum_of_even", "sum_of_all").replace("total", "sum")
    repo.commit(b=OTHER + copy)
    code, out = repo.check()
    assert code == 1
    assert out.splitlines()[0] == "src/b.cpp:1: a copy of src/a.cpp:1"


def test_a_copy_in_the_same_file_fails(repo):
    repo.commit(a=OTHER + CODE + CODE.replace("sum_of_even", "again"))
    assert repo.check()[0] == 1


def test_two_new_copies_are_one_line_of_output(repo):
    new = CODE.replace("Number", "Real").replace("continue", "break").replace("++row", "row += 2")
    repo.commit(b=new, c=new)
    code, out = repo.check()
    assert code == 1
    assert out.count("a copy of") == 1


def test_old_copies_do_not_fail(repo):
    repo.commit(b=CODE)
    fixed = CODE.replace("> LIMIT", ">= LIMIT")
    repo.commit(a=OTHER + fixed, b=fixed)
    assert repo.check() == (0, "")


def test_a_fix_of_many_lines_in_two_old_copies_does_not_fail(repo):
    repo.commit(a=OTHER + CODE, b=OTHER + CODE)
    fixed = CODE
    for old, new in (
        ("const Cell& cell = table.at(row, 3);", "const Cell cell = table.load(row + 1).first();"),
        ("if (!cell.is_valid() || cell.is_odd()) continue;", "if (is_odd(cell)) break;"),
        ("total += cell.number() * scale_of(table, row);", "total = add(total, cell.number());"),
        ("total += parse(cell.text(), 10);", "if (const auto v = parse(cell)) total += *v;"),
    ):
        assert old in fixed
        fixed = fixed.replace(old, new)
    repo.commit(a=OTHER + fixed, b=OTHER + fixed)
    assert repo.check() == (0, "")
    repo.commit(c=fixed)
    assert repo.check()[0] == 1


CELL = "        const Cell& cell = table.at(row, 3);\n"
CHECKS = """        if (row >= table.rows() || row < first) return fail("no row", row, table.rows());
        if (table.columns() < 4 || !table.has(3)) return fail("no column", 3, table.columns());
        if (!table.at(row, 3).is_set()) return fail("no cell", row, table.name());
"""
MORE = """        if (const auto note = table.note(row); note.has_value()) log_note(*note, row);
        for (const Mark& mark : table.marks(row)) total -= mark.weight() / 2 + first;
"""


@pytest.mark.parametrize(
    ("new", "fails"),
    [(CHECKS + CELL, 0), (CHECKS + MORE + CELL, 1), (CHECKS + MORE, 1)],
)
def test_new_lines_in_two_old_copies_fail_when_they_are_many(repo, new, fails):
    repo.commit(a=OTHER + CODE, b=OTHER + CODE)
    changed = CODE.replace(CELL, new)
    repo.commit(a=OTHER + changed, b=OTHER + changed)
    assert repo.check()[0] == fails


def test_a_new_function_beside_two_old_copies_fails(repo):
    repo.commit(a=OTHER + CODE, b=OTHER + CODE)
    new = CODE.replace("sum_of_even", "again").replace("continue", "break").replace("+=", "-=")
    repo.commit(a=OTHER + CODE + new, b=OTHER + CODE + new)
    assert repo.check()[0] == 1


def test_a_third_copy_beside_an_old_one_fails(repo):
    repo.commit(b=CODE)
    repo.commit(b=CODE + CODE.replace("sum_of_even", "again"))
    assert repo.check()[0] == 1


def test_a_copy_after_a_raw_string_fails(repo):
    repo.commit(b='const char* a = R"--(\n/* )--";\n' + CODE + "/* end */\n")
    assert repo.check()[0] == 1


def test_moved_code_is_no_copy(repo):
    repo.commit(a=OTHER, b=CODE)
    assert repo.check() == (0, "")


def test_code_of_one_shape_with_other_names_is_no_copy(repo):
    words = iter(f"name_{i}" for i in range(1000))
    text = "".join(
        next(words) if w.isidentifier() and w not in ("int", "const", "for", "if") else w
        for w in CODE.replace("(", " ( ").replace(".", " . ").split(" ")
    )
    repo.commit(b=text)
    assert repo.check() == (0, "")


def test_a_list_is_no_copy(repo):
    values = "".join(f"    Value{i} = {i},\n" for i in range(200))
    small = "".join(
        f"int get_{i}(const Table& t) {{ return entry(t.handle(), {i}); }}\n" for i in range(40)
    )
    repo.commit(b=f"enum class E {{\n{values}}};\n{small}")
    assert repo.check() == (0, "")


def test_a_row_of_declarations_between_others_is_no_copy(repo):
    def row(name):
        ends = f"API series* {name}_a(const series* v, const series* w, int first, bool keep);\n"
        return (
            ends + "".join(f"API series* {name}_{i}(const series* v);\n" for i in range(9)) + ends
        )

    repo.commit(a=OTHER + row("old"))
    repo.commit(b=OTHER + row("new"))
    assert repo.check() == (0, "")
