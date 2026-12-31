#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
"""Fails when a test case that starts a process has no line in skipped.txt, because
WebAssembly has no processes. Run: check_skipped.py <root>."""

import json
import re
import sys
from fnmatch import fnmatchcase
from pathlib import Path

TEXT = re.compile(r'"((?:[^"\\]|\\.)*)"')
NAME = re.compile(rf"{TEXT.pattern}(?:\s*{TEXT.pattern})*")
CASE = re.compile(r"(?ms)^( *)TEST_CASE\w*\((.*?)\)\s*\{([^\n]*\}$|.*?^\1\})")
# A function or a type at the start of a line, up to its closing brace.
BLOCK = re.compile(r"(?ms)^(?!TEST_|namespace|extern)([A-Za-z][^;{}]*?)\{([^\n]*\}$|\s*\n.*?^\})")
# A function that is only stored, such as a hook, starts nothing by itself.
CALL = r"{}(?:<[\w:, ]*>)?\("
INCLUDE = re.compile(r"(?m)^#include <([^>]+)>")
DEFINED = {"__EMSCRIPTEN__": True, "__linux__": False, "__APPLE__": False}


def holds(kind, condition):
    """Whether the branch is in WebAssembly, or None for a condition not known here."""
    if kind == "else":
        return True
    either = "||" in condition
    values = []
    for term in re.split(r"&&|\|\|", condition):
        macro = re.fullmatch(r"\s*(!?)\s*(?:defined)?\s*\(?(\w+)\)?\s*", term)
        value = DEFINED.get(macro[2]) if macro else None
        values.append(value if value is None else value != (macro[1] == "!" or kind == "ifndef"))
    if either in values:
        return either
    return None if None in values else not either


def wasm_code(source):
    """The source with no comments and no branch that WebAssembly leaves out."""
    source = re.sub(r"(?m)(^|\s)//[^\n]*", "", source)
    kept, branches = [], []
    for line in source.split("\n"):
        word = re.match(r"\s*#\s*(ifdef|ifndef|if|elif|else|endif)\b(.*)", line)
        if word:
            kind, condition = word.groups()
            taken = branches.pop()[1] if kind in ("else", "elif", "endif") else False
            if kind != "endif":
                value = holds(kind, condition)
                branches.append((not taken and value is not False, taken or value is True))
        elif all(keep for keep, _ in branches):
            kept.append(line)
    return "\n".join(kept)


class Tests:
    def __init__(self, root):
        self.root = root
        self.known = {}

    def read(self, path):
        """The code of a test file, and what in it or its headers starts a process."""
        if path not in self.known:
            code = wasm_code(path.read_text(encoding="utf-8"))
            names = {CALL.format("fork"), CALL.format("posix_spawnp?")}
            self.known[path] = code, names
            for name in INCLUDE.findall(code):
                header = self.root / name
                for file in (header, header.with_suffix(".cpp")):
                    if file.is_file() and file != path:
                        names |= self.read(file)[1]
            blocks = []
            for head, body in BLOCK.findall(code):
                if function := re.search(r"(\w+)\s*\(", head):
                    blocks.append((CALL.format(function[1]), body))
                elif type_ := re.search(r"(?:struct|class) (\w+)", head):
                    blocks.append((rf"{type_[1]}\b", body))
            size = 0
            while size != len(names):
                size = len(names)
                names |= {name for name, body in blocks if uses(body, names)}
        return self.known[path]


def uses(body, names):
    return re.search(rf"\b(?:{'|'.join(names)})", TEXT.sub('""', body))


def main(root):
    presets = json.loads((root / "CMakePresets.json").read_text(encoding="utf-8"))["testPresets"]
    wasm = next(p for p in presets if p["name"] == "wasm-tests")
    built = re.compile(wasm["filter"]["include"]["name"])
    left_out = re.compile(wasm["filter"]["exclude"]["name"])
    skipped = set((root / "tests/wasm/skipped.txt").read_text(encoding="utf-8").splitlines())
    tests = Tests(root / "tests")
    found, missing = 0, []
    for path in sorted(tests.root.rglob("test_*.cpp")):
        test = path.relative_to(tests.root).with_suffix("").as_posix()
        if not built.match(test) or left_out.match(test) or f"{test}: *" in skipped:
            continue
        code, names = tests.read(path)
        cases = []
        for _, head, body in CASE.findall(code):
            name = "".join(TEXT.findall(NAME.search(head)[0])).replace('\\"', '"')
            cases.append((name, re.search(r"skip\((true)?\)", head), body))
        # A case that only a new process runs is named in the case that starts it.
        hidden = [name for name, skips, body in cases if skips and uses(body, names)]
        for name, skips, body in cases:
            texts = TEXT.findall(re.sub(r'"\s*"', "", body))
            runs = any(fnmatchcase(h, text) for text in texts if text.strip("*") for h in hidden)
            if skips or not (runs or uses(body, names)):
                continue
            found += 1
            if f"{test}: {name}" not in skipped:
                missing.append(f"{test}: {name}")
    if not found:
        sys.exit("found no test case that starts a process, so the check is broken")
    if missing:
        sys.exit(
            "These test cases start a process, which WebAssembly cannot do.\n"
            "Add each line to tests/wasm/skipped.txt:\n" + "\n".join(missing)
        )


if __name__ == "__main__":
    main(Path(sys.argv[1]))
