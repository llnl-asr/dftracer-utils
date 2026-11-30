# SPDX-License-Identifier: MIT
"""Emit llms.txt, llms-full.txt and llms/<section>.txt at the end of an HTML build.

``llms.txt`` is a short map: usage facts, then each section's pages linked to
their Markdown copies, then the bundled files with their sizes. Each
``llms/<section>.txt`` inlines one sidebar section; the generated API trees get
their own files. ``llms-full.txt`` inlines every hand-written page and leaves
out the generated API reference and the changelog.

Wired from ``conf.py`` via ``build-finished``. Needs markdownify +
beautifulsoup4; without them it falls back to the raw reStructuredText sources.
"""

from __future__ import annotations

import re
from collections.abc import Callable
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from sphinx.application import Sphinx

try:
    from bs4 import BeautifulSoup
    from markdownify import markdownify as _markdownify

    _HAVE_MD = True
except Exception:
    _HAVE_MD = False

# Sphinx smartquotes / autodoc glyphs -> plain ASCII (keyed by code point).
_ASCII = {
    0x2192: "->",
    0x00B6: "",
    0x00A0: " ",
    0x2018: "'",
    0x2019: "'",
    0x201C: '"',
    0x201D: '"',
    0x2013: "-",
    0x2014: "-",
    0x2026: "...",
}

_SUMMARY = (
    "Reading, indexing, aggregating, and analyzing DFTracer trace files "
    "(.pfw / .pfw.gz): a coroutine-based C++20 engine with a native columnar "
    "SIMD DataFrame, the duql query language, and a plugin SDK, exposed through Python "
    "bindings (import as `dftracer.utils`) and `dftracer_*` CLI binaries."
)

_USAGE = (
    "How to use this file: read the facts below, pick the section that matches "
    "the task and fetch only the pages you need. Links are relative to this file."
)
_USAGE_MD = "Each link points to the Markdown copy of a page; swap `.md` for `.html` to get the rendered page."
_USAGE_RST = "Each link points to the reStructuredText source of a page."

_FACTS = [
    "Install with `pip install dftracer-utils`; import as `dftracer.utils`.",
    "To query trace files, use `TraceViewer` from Python or `View` from C++. "
    "Filter with duql text or predicates, then run `collect()` to get a native "
    "`DataFrame` (in C++ it returns a task: call `.get().value()` or `co_await` it).",
    "`DataFrame` and `Series` compute over data already in memory. They do not read trace files.",
    "Build a `.dftindex` with `dftracer_index` once; later queries use it to "
    "skip the chunks a filter rules out. The first query builds it if it is missing.",
    "Before you write a plugin, check whether duql and `group_by`/`agg` already "
    "do the job. Prefer a JIT plugin (`@jit.plugin`) over a compiled C plugin.",
    "Most command-line tools (`dftracer_view`, `dftracer_index`, `dftracer_server` "
    "and others) take trace files or one folder as positional PATH arguments, "
    "not a `-d` flag. Check each tool's flags in cli.md.",
]

# Top-level pages that hold no usage facts; left out of llms-full.txt.
_OPTIONAL = {"changelog", "citation", "open-source"}

LinkFor = Callable[["Sphinx", str], str]
Section = tuple[str, str, str, list[str]]

# Generated reference trees: each gets its own file, outside llms-full.txt.
_GENERATED = (
    ("api/", "api-python", "Python API reference"),
    ("cpp_api/", "api-cpp", "C++ API reference"),
    ("c_api/", "api-c", "C API reference"),
)


def _title(app: Sphinx, docname: str) -> str:
    node = app.env.titles.get(docname)
    return (node.astext() if node is not None else docname).translate(_ASCII)


def _description(app: Sphinx, docname: str) -> str:
    """The page's :description: meta field, if any (empty otherwise)."""
    meta = app.env.metadata.get(docname, {})
    return str(meta.get("description", "")).strip().translate(_ASCII)


def _children(app: Sphinx, docname: str) -> list[str]:
    """Docnames this page pulls in through its toctree directives, in order."""
    return app.env.toctree_includes.get(docname, [])


def _page_uri(app: Sphinx, docname: str) -> str:
    uri = app.builder.get_target_uri(docname)
    if uri.endswith("/"):
        uri += "index.html"
    return uri


def _md_uri(app: Sphinx, docname: str) -> str:
    """Link to the sibling Markdown copy that conf.py writes for every page."""
    return re.sub(r"\.html$", ".md", _page_uri(app, docname))


def _src_link(app: Sphinx, docname: str) -> str:
    """Relative link to the raw reStructuredText source (fallback)."""
    rel = Path(app.env.doc2path(docname)).relative_to(app.srcdir)
    return f"_sources/{rel.as_posix()}{app.config.html_sourcelink_suffix or '.txt'}"


def clean_html_to_md(html: str) -> str | None:
    """Clean Markdown from a rendered-page HTML fragment or full document.

    Shared by the llms.txt dump and the per-page copy-to-clipboard button
    (conf.py). Accepts either a whole built page or just its body HTML.
    """
    if not _HAVE_MD:
        return None
    soup = BeautifulSoup(html, "html.parser")
    root = soup.find("article", attrs={"role": "main"}) or soup
    for el in root.select(".headerlink, .viewcode-link, .dftu-copy-page"):
        el.decompose()
    # Keep diagram source as text for agents, without the injected theme config.
    diagrams = []
    for el in root.select("pre.mermaid"):
        src = re.sub(r"\A\s*---\n.*?\n---\n", "", el.get_text(), flags=re.S)
        diagrams.append(src.strip())
        el.replace_with(f"DFTUMERMAID{len(diagrams) - 1}X")
    # Cross-reference links are noise in a flat text dump: every C++ type
    # reference carries a mangled ``#_CPPv4...`` anchor and every Python type an
    # intersphinx URL. Keep the link text, drop the link.
    for a in root.select("a.reference.internal"):
        a.replace_with(a.get_text())
    for a in root.select("a.reference.external[href]"):
        if "docs.python.org" in a.get("href", ""):
            a.replace_with(a.get_text())
    try:
        text = _markdownify(
            str(root),
            heading_style="ATX",
            escape_underscores=False,
            escape_asterisks=False,
        )
    except TypeError:  # older markdownify without the escape_* options
        text = _markdownify(str(root), heading_style="ATX")
    text = text.translate(_ASCII)
    text = re.sub(
        r"DFTUMERMAID(\d+)X",
        lambda m: f"\n```mermaid\n{diagrams[int(m.group(1))]}\n```\n",
        text,
    )
    text = re.sub(r"\n{3,}", "\n\n", text)
    return text.strip()


def _page_markdown(app: Sphinx, docname: str) -> str | None:
    """Clean Markdown for a built page, from its rendered HTML file."""
    if not _HAVE_MD:
        return None
    html_path = Path(app.outdir) / _page_uri(app, docname)
    try:
        return clean_html_to_md(html_path.read_text(encoding="utf-8"))
    except OSError:
        return None


def _slug(text: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", text.lower()).strip("-")


def _subtree_pages(app: Sphinx, docname: str, seen: set[str]) -> list[str]:
    out = [docname]
    for child in _children(app, docname):
        if child in seen:
            continue
        seen.add(child)
        out.extend(_subtree_pages(app, child, seen))
    return out


def _sections(app: Sphinx) -> list[Section]:
    """(slug, title, hub docname, pages) per file, in sidebar order.

    Each top-level hub is one section. Generated API trees under a hub split
    into their own files; the top-level leaves form one "More" section.
    """
    root = app.config.root_doc
    seen = {root}
    out = []
    more: list[str] = []
    for entry in _children(app, root):
        if entry in seen:
            continue
        seen.add(entry)
        if not _children(app, entry):
            if entry not in _OPTIONAL:
                more.append(entry)
            continue
        own = [entry]
        split: dict[str, list[str]] = {}
        for child in _children(app, entry):
            if child in seen:
                continue
            seen.add(child)
            pages = _subtree_pages(app, child, seen)
            gen = next((g for g in _GENERATED if child.startswith(g[0])), None)
            if gen:
                split.setdefault(gen[1], []).extend(pages)
            else:
                own.extend(pages)
        title = _title(app, entry)
        out.append((_slug(title), title, entry, own))
        for _prefix, slug, gtitle in _GENERATED:
            if slug in split:
                out.append((slug, gtitle, split[slug][0], split[slug]))
    if more:
        out.append(("more", "More", more[0], more))
    return out


def _words(text: str) -> int:
    return len(text.split())


# ---- llms.txt (map) --------------------------------------------------------


def _list_item(app: Sphinx, docname: str, depth: int, link: str) -> str:
    item = f"{'  ' * depth}- [{_title(app, docname)}]({link})"
    desc = _description(app, docname)
    return f"{item}: {desc}" if desc else item


def _subtree(app: Sphinx, docname: str, depth: int, seen: set[str], link_for: LinkFor) -> list[str]:
    out = [_list_item(app, docname, depth, link_for(app, docname))]
    for child in _children(app, docname):
        if child in seen:
            continue
        seen.add(child)
        out.extend(_subtree(app, child, depth + 1, seen, link_for))
    return out


def _header(app: Sphinx) -> list[str]:
    version = app.config.release or app.config.version
    title = f"# {app.config.project}"
    return [title, "", f"> {_SUMMARY}", "", f"Version: {version}", ""]


def _build_llms_txt(app: Sphinx, link_for: LinkFor, files: list[tuple[str, str, int, int]]) -> str:
    """The map: facts, then each section's pages, then the bundled files."""
    root = app.config.root_doc
    usage = f"{_USAGE} {_USAGE_MD if _HAVE_MD else _USAGE_RST}"
    lines = _header(app) + [usage, "", "Facts that prevent common mistakes:", ""]
    lines += [f"- {fact}" for fact in _FACTS] + [""]

    generated = {slug for _, slug, _ in _GENERATED}
    seen = {root}
    for slug, title, hub, pages in _sections(app):
        lines.append(f"## {title}")
        lines.append("")
        if slug == "more" or slug in generated:
            for d in pages if slug == "more" else pages[:1]:
                seen.add(d)
                lines.append(_list_item(app, d, 0, link_for(app, d)))
        else:
            seen.add(hub)
            lines.append(_list_item(app, hub, 0, link_for(app, hub)))
            for child in _children(app, hub):
                if child in seen or any(child.startswith(g[0]) for g in _GENERATED):
                    continue
                seen.add(child)
                lines.extend(_subtree(app, child, 1, seen, link_for))
        lines.append("")

    lines.append("## Bundled files")
    lines.append("")
    lines.append(
        f"Each file inlines whole pages as {'Markdown' if _HAVE_MD else 'reStructuredText'}. "
        "Fetch one section file rather than the full file when you can."
    )
    lines.append("")
    for name, desc, pages, words in files:
        lines.append(
            f"- [{name}]({name}): {desc} ({pages} page{'s' if pages != 1 else ''}, about {words:,} words)"
        )
    lines.append("")
    lines.append("## Optional")
    lines.append("")
    lines.append("Pages with no usage facts, not in any bundled file.")
    lines.append("")
    lines.extend(_list_item(app, d, 0, link_for(app, d)) for d in sorted(_OPTIONAL))
    return "\n".join(lines).rstrip() + "\n"


# ---- bundled files ---------------------------------------------------------


def _ordered_pages(app: Sphinx) -> list[str]:
    """All docnames in toctree (reading) order, depth first from the root."""
    root = app.config.root_doc
    seen = {root}
    order = [root]

    def walk(docname: str) -> None:
        for child in _children(app, docname):
            if child in seen:
                continue
            seen.add(child)
            order.append(child)
            walk(child)

    walk(root)
    return order


def _bundle(app: Sphinx, intro: str, pages: list[str], bodies: dict[str, str], up: str) -> str:
    parts = _header(app) + [intro, ""]
    for docname in pages:
        body = bodies.get(docname)
        if body is None:
            continue
        link = up + (_md_uri(app, docname) if _HAVE_MD else _src_link(app, docname))
        parts.append("=" * 80)
        parts.append(f"# {_title(app, docname)}")
        parts.append(f"Source: {link}")
        parts.append("=" * 80)
        parts.append("")
        parts.append(body)
        parts.append("")
    return "\n".join(parts).rstrip() + "\n"


def _check_coverage(app: Sphinx, sections: list[Section]) -> None:
    """Warn when a page sits in no bundled file or in more than one."""
    from collections import Counter

    from sphinx.util import logging

    log = logging.getLogger(__name__)
    count = Counter(d for _, _, _, pages in sections for d in pages)
    skip = {app.config.root_doc} | _OPTIONAL
    for docname in _ordered_pages(app):
        if docname in skip:
            continue
        if count[docname] == 0:
            log.warning("llms: page %s is in no bundled file", docname)
        elif count[docname] > 1:
            log.warning("llms: page %s is in %d bundled files", docname, count[docname])


def generate(app: Sphinx, exception: Exception | None) -> None:
    # conf.py writes <page>.md next to <page>.html, which only the html builder lays out.
    if exception is not None or app.builder.name != "html":
        return
    outdir = Path(app.outdir)

    if _HAVE_MD:  # links map to the Markdown copies; bundles are Markdown
        link_for = _md_uri

        def page_body(app: Sphinx, docname: str) -> str | None:
            return _page_markdown(app, docname)
    else:  # fallback: link and inline the raw reStructuredText sources
        link_for = _src_link

        def page_body(app: Sphinx, docname: str) -> str | None:
            try:
                return Path(app.env.doc2path(docname)).read_text(encoding="utf-8").rstrip()
            except OSError:
                return None

    from sphinx.util import logging

    log = logging.getLogger(__name__)
    sections = _sections(app)
    _check_coverage(app, sections)
    bodies = {}
    for _, _, _, pages in sections:
        for d in pages:
            body = page_body(app, d)
            if body is None:
                log.warning("llms: page %s has no body to inline", d)
            else:
                bodies[d] = body

    generated = {slug for _, slug, _ in _GENERATED}
    files = []
    (outdir / "llms").mkdir(exist_ok=True)
    full_pages: list[str] = []
    for slug, title, _, pages in sections:
        name = f"llms/{slug}.txt"
        intro = f"This file inlines the {title} pages in reading order."
        (outdir / name).write_text(_bundle(app, intro, pages, bodies, "../"), encoding="utf-8")
        words = sum(_words(bodies.get(d, "")) for d in pages)
        kept = sum(d in bodies for d in pages)
        files.append((name, f"the {title} section", kept, words))
        if slug not in generated:
            full_pages.extend(pages)

    full_intro = (
        "This file inlines every hand-written page in reading order, except the "
        "home page. It leaves "
        "out the generated API reference (see llms/api-*.txt) and the pages under "
        "Optional in llms.txt (changelog, citation, open source)."
    )
    (outdir / "llms-full.txt").write_text(
        _bundle(app, full_intro, full_pages, bodies, ""), encoding="utf-8"
    )
    full_words = sum(_words(bodies.get(d, "")) for d in full_pages)
    kept = sum(d in bodies for d in full_pages)
    files.insert(
        0, ("llms-full.txt", "every hand-written page but the home page", kept, full_words)
    )
    (outdir / "llms.txt").write_text(_build_llms_txt(app, link_for, files), encoding="utf-8")
