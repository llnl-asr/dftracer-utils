// SPDX-License-Identifier: MIT
import { createSignal } from "solid-js";
import type { ThemeMode } from "../timeline/theme";

const THEME_KEY = "dftracer:theme";

// Saved choice if the user has toggled before, else the OS preference.
function initialTheme(): ThemeMode {
  try {
    const saved = localStorage.getItem(THEME_KEY);
    if (saved === "dark" || saved === "light") return saved;
  } catch {
    /* localStorage may be unavailable */
  }
  return typeof matchMedia === "function" && matchMedia("(prefers-color-scheme: light)").matches
    ? "light"
    : "dark";
}

export function createTheme(deps: { onApply: (m: ThemeMode) => void }) {
  const [theme, setTheme] = createSignal<ThemeMode>(initialTheme());

  // persist=true records an explicit user choice; the initial sync and
  // OS-preference changes leave localStorage untouched so we keep following
  // the OS until the user actually picks.
  function applyTheme(m: ThemeMode, persist = false) {
    setTheme(m);
    document.documentElement.dataset.theme = m;
    deps.onApply(m);
    if (persist) {
      try {
        localStorage.setItem(THEME_KEY, m);
      } catch {
        /* ignore */
      }
    }
  }

  // Follow OS changes until the user makes an explicit choice.
  function followSystem() {
    if (typeof matchMedia !== "function") return;
    const mq = matchMedia("(prefers-color-scheme: light)");
    mq.addEventListener?.("change", (e) => {
      let saved: string | null = null;
      try {
        saved = localStorage.getItem(THEME_KEY);
      } catch {
        /* ignore */
      }
      if (saved !== "dark" && saved !== "light") applyTheme(e.matches ? "light" : "dark");
    });
  }

  return { theme, applyTheme, followSystem };
}

export type Theme = ReturnType<typeof createTheme>;
