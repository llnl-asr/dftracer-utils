#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Fail when commits add copied C or C++ code to src or include.

Usage: scripts/check_copies.py [<base> [<head>]]    (default: origin/develop HEAD)

Two places are copies when WINDOW tokens in a row have one shape and SAME_NAMES
of their names, numbers and strings are equal, so a copy with a few new names is
found. A copy counts when the commits add most of its tokens, it has more places
than before and the two were no copies already, so a moved block or a fix in two
old copies passes. A list, such as enum values or a row of small
functions of one shape, is no copy.
"""

import os
import re
import subprocess
import sys
import tarfile
from collections import defaultdict
from difflib import SequenceMatcher
from operator import eq

PATHS = ("src", "include")
SUFFIXES = (".c", ".cpp", ".h", ".hpp")
VENDOR = "include/dftracer/utils/dstd/vendor/"
WINDOW = 100
SAME_NAMES = 0.8

KEYWORDS = frozenset(
    """auto bool break case catch char class const constexpr continue co_await co_return
    co_yield default delete do double else enum explicit false float for if inline int
    namespace new noexcept nullptr operator private public return sizeof static struct
    switch template this true typename union using virtual void while""".split()
)
TOKEN = re.compile(
    r'//[^\n]*|/\*.*?\*/|(?:u8|[uUL])?R"([^\s()\\]*)\(.*?\)\1"|"(?:\\.|[^"\\\n])*"|\'(?:\\.|[^\'\\\n])*\''
    r"|[A-Za-z_]\w*|\d[\w.']*|[^\s\w]",
    re.DOTALL,
)
INCLUDE = re.compile(r"^#include[^\n]*", re.MULTILINE)
HUNK = re.compile(r"^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@")


def git(*args):
    return subprocess.run(["git", *args], check=True, stdout=subprocess.PIPE).stdout


class File:
    """The tokens of a file, the line of each and its shape."""

    def __init__(self, text):
        self.tokens, self.lines, self.shapes = [], [], []
        line = at = 0
        for m in TOKEN.finditer(INCLUDE.sub("", text)):
            token = m.group()
            line += m.string.count("\n", at, m.start())
            at = m.start()
            if token.startswith(("//", "/*")):
                continue
            is_word = token[0].isalnum() or token[0] in "_\"'"
            self.tokens.append(token)
            self.lines.append(line + 1)
            self.shapes.append("" if is_word and token not in KEYWORDS else token)

    def windows(self):
        """The place and the hash of each window."""
        mod, factor = (1 << 61) - 1, 1_000_003
        drop = pow(factor, WINDOW, mod)
        value = 0
        for end, shape in enumerate(self.shapes, 1):
            value = value * factor + hash(shape)
            if end > WINDOW:
                value -= hash(self.shapes[end - WINDOW - 1]) * drop
            value %= mod
            if end >= WINDOW:
                yield end - WINDOW, value


def files_of(commit):
    """The source files of a commit, by name."""
    found = {}
    paths = [p for p in PATHS if git("ls-tree", commit, "--", p)]
    if not paths:
        return found
    with subprocess.Popen(
        ["git", "archive", commit, "--", *paths], stdout=subprocess.PIPE
    ) as archive:
        with tarfile.open(fileobj=archive.stdout, mode="r|") as tar:
            for item in tar:
                if item.name.endswith(SUFFIXES) and not item.name.startswith(VENDOR):
                    found[item.name] = File(tar.extractfile(item).read().decode(errors="replace"))
    return found


class Change:
    """What the commits change in a file of head."""

    def __init__(self, old_name):
        self.old_name = old_name
        self.hunks = []

    def added(self):
        return {line for _, _, at, count in self.hunks for line in range(at, at + count)}

    def old_lines(self, first, last):
        """The lines of the base that became the lines from first to last."""
        low, high = first, last
        for old, old_count, at, count in self.hunks:
            # A side with no lines names the line before it.
            old, at = old + (not old_count), at + (not count)
            end = at + count
            shift = old + old_count - end
            if first >= end:
                low = first + shift
            elif first >= at:
                low = old
            if last >= end:
                high = last + shift
            elif last >= at:
                high = old + old_count - 1
        return range(low, high + 1)


def changes_of(base, head):
    """The changes of the commits, by the name of the file in head."""
    changes = {}
    old_name = None
    diff = git("-c", "diff.noprefix=false", "diff", "-U0", "-M", base, head, "--", *PATHS)
    for line in diff.decode(errors="replace").splitlines():
        if line.startswith(("--- a/", "--- /dev/null")):
            old_name = line[6:]
        elif line.startswith(("+++ b/", "+++ /dev/null")):
            change = changes[line[6:]] = Change(old_name)
        elif m := HUNK.match(line):
            change.hunks.append([int(n or 1) for n in m.groups()])
    return changes


def added_windows(file, added):
    """The windows that are for the most part on added lines."""
    before = [0]
    for line in file.lines:
        before.append(before[-1] + (line in added))
    for at, value in file.windows():
        if 2 * (before[at + WINDOW] - before[at]) > WINDOW:
            yield at, value


def places_of(files, wanted):
    """Where each wanted window is. One that overlaps itself is in a list."""
    places = defaultdict(list)
    lists = set()
    for name, file in files.items():
        for at, value in file.windows():
            if value not in wanted:
                continue
            known = places[value]
            if known and known[-1][0] == name and at - known[-1][1] < WINDOW:
                lists.add(value)
            known.append((name, at))
    return {value: known for value, known in places.items() if value not in lists}


def is_list(file, at):
    """Whether half of the tokens of a window have the shape of the one a step before."""
    shapes = file.shapes[at : at + WINDOW]
    return any(
        sum(map(eq, shapes, shapes[step:])) >= (WINDOW - step) / 2 for step in range(1, WINDOW // 2)
    )


def has_same_names(files, one, other):
    file, at = files[one[0]], one[1]
    there, to = files[other[0]], other[1]
    same = [
        file.tokens[at + i] == there.tokens[to + i]
        for i in range(WINDOW)
        if not file.shapes[at + i]
    ]
    return sum(same) >= SAME_NAMES * len(same)


def same_shape(one, at, other, to):
    """The first and the last token around at whose shapes other has around to."""
    first, last = at, at + WINDOW - 1
    step = to - at
    while first > 0 and first + step > 0 and one[first - 1] == other[first + step - 1]:
        first -= 1
    while last + 1 < min(len(one), len(other) - step) and one[last + 1] == other[last + step + 1]:
        last += 1
    return first, last


class OldCode:
    """The code of the base that the code of head replaces."""

    def __init__(self, files, old_files, changes):
        self.files, self.old_files, self.changes = files, old_files, changes
        self.answers = {}

    def tokens(self, name, first, last):
        change = self.changes.get(name, Change(name))
        old = self.old_files.get(change.old_name)
        if not old:
            return []
        lines = self.files[name].lines
        wanted = change.old_lines(lines[first], lines[last])
        return [t for t, line in zip(old.tokens, old.lines) if line in wanted]

    def is_new(self, name, at):
        """Whether all lines of a window are added and replace less than half of it."""
        last = at + WINDOW - 1
        added = self.changes[name].added() if name in self.changes else ()
        return (
            all(line in added for line in self.files[name].lines[at : last + 1])
            and 2 * len(self.tokens(name, at, last)) < WINDOW
        )

    def were_copies(self, place, other):
        """Whether the two hold old code and were copies, as far as they are now."""
        (name, at), (there, to) = place, other
        if self.is_new(*place) or self.is_new(*other):
            return False
        first, last = same_shape(self.files[name].shapes, at, self.files[there].shapes, to)
        key = (name, there, first, last, to - at)
        if key not in self.answers:
            one = self.tokens(name, first, last)
            two = self.tokens(there, first + to - at, last + to - at)
            least = min(len(one), len(two))
            blocks = SequenceMatcher(None, one, two, autojunk=False).get_matching_blocks()
            same = sum(b.size for b in blocks)
            self.answers[key] = 2 * least >= WINDOW and same >= SAME_NAMES * least
        return self.answers[key]


def new_copies(base, head):
    """Each place that the commits add and where else its code is, as lines."""
    changes = changes_of(base, head)
    files = files_of(head) if changes else {}
    fresh = defaultdict(list)
    for name in changes.keys() & files.keys():
        for at, value in added_windows(files[name], changes[name].added()):
            fresh[value].append((name, at))
    now = {v: p for v, p in places_of(files, fresh).items() if len(p) > 1}
    old_files = files_of(base) if now else {}
    before = places_of(old_files, now)

    old = OldCode(files, old_files, changes)

    def is_new_copy(place, other):
        return (
            other != place
            and has_same_names(files, place, other)
            and not is_list(files[place[0]], place[1])
            and not old.were_copies(place, other)
        )

    copies = {}
    for value, places in now.items():
        if len(places) <= len(before.get(value, ())):
            continue
        for place in fresh[value]:
            other = next((p for p in places if is_new_copy(place, p)), None)
            if other:
                copies[place] = other

    shown = []
    last = ("", 0)
    for place, other in sorted(copies.items()):
        is_same = place[0] == last[0] and place[1] - last[1] <= WINDOW
        last = place
        if is_same:
            continue
        lines = [f"{name}:{files[name].lines[at]}" for name, at in (place, other)]
        if lines[::-1] not in shown:
            shown.append(lines)
    return shown


def main():
    os.chdir(git("rev-parse", "--show-toplevel").decode().strip())
    base, head = [*sys.argv[1:], *["origin/develop", "HEAD"][len(sys.argv) - 1 :]]
    base = git("merge-base", base, head).decode().strip()
    copies = new_copies(base, head)
    for place, other in copies:
        print(f"{place}: a copy of {other}")
    if copies:
        print("Use the code that is there, or move both into one shared function.")
    return 1 if copies else 0


if __name__ == "__main__":
    sys.exit(main())
