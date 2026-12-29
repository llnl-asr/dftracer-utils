// SPDX-License-Identifier: MIT
import { createSignal } from "solid-js";
import type { Shell } from "./shell";

export function createSearch(shell: Shell) {
  const [searchTerm, setSearchTerm] = createSignal("");
  const [matchCount, setMatchCount] = createSignal(0);
  const [matchPos, setMatchPos] = createSignal(0);
  let input: HTMLInputElement | undefined;

  function doSearch(term: string) {
    setSearchTerm(term);
    setMatchCount(shell.timeline()?.setSearch(term) ?? 0);
    setMatchPos(0);
  }

  function navMatch(dir: 1 | -1) {
    if (matchCount() > 0) setMatchPos(shell.timeline()?.focusMatch(dir) ?? 0);
  }

  function onSearchKey(e: KeyboardEvent) {
    if (e.key === "Enter") {
      e.preventDefault();
      navMatch(e.shiftKey ? -1 : 1);
    } else if (e.key === "Escape") {
      doSearch("");
      input?.blur();
    }
  }

  return {
    searchTerm,
    matchCount,
    matchPos,
    doSearch,
    navMatch,
    onSearchKey,
    setInput: (el: HTMLInputElement) => {
      input = el;
    },
    focusInput: () => {
      input?.focus();
      input?.select();
    },
  };
}

export type Search = ReturnType<typeof createSearch>;
