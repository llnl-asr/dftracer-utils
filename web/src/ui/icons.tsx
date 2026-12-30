// SPDX-License-Identifier: MIT

const IconTimeline = () => (
  <svg viewBox="0 0 16 16" width="16" height="16" fill="currentColor">
    <rect x="1.5" y="3" width="9" height="2.2" rx="1" />
    <rect x="1.5" y="6.9" width="13" height="2.2" rx="1" />
    <rect x="1.5" y="10.8" width="6" height="2.2" rx="1" />
  </svg>
);
const IconFlame = () => (
  <svg viewBox="0 0 16 16" width="16" height="16" fill="currentColor">
    <rect x="2" y="2.5" width="12" height="2.4" rx="1" />
    <rect x="2" y="6.3" width="8" height="2.4" rx="1" />
    <rect x="2" y="10.1" width="4" height="2.4" rx="1" />
  </svg>
);
const IconSandwich = () => (
  <svg viewBox="0 0 16 16" width="16" height="16" fill="currentColor">
    <rect x="2" y="2.6" width="12" height="2.4" rx="1" opacity=".45" />
    <rect x="2" y="6.3" width="12" height="2.4" rx="1" />
    <rect x="2" y="10" width="12" height="2.4" rx="1" opacity=".45" />
  </svg>
);
const IconApi = () => (
  <svg
    viewBox="0 0 16 16"
    width="16"
    height="16"
    fill="none"
    stroke="currentColor"
    stroke-width="1.6"
  >
    <path d="M5.5 4 2 8l3.5 4M10.5 4 14 8l-3.5 4" />
  </svg>
);

const IconProv = () => (
  <svg
    viewBox="0 0 16 16"
    width="16"
    height="16"
    fill="none"
    stroke="currentColor"
    stroke-width="1.5"
  >
    <circle cx="3.5" cy="4" r="2" />
    <circle cx="3.5" cy="12" r="2" />
    <circle cx="12.5" cy="8" r="2" />
    <path d="M5.5 4.6 10.6 7.3M5.5 11.4 10.6 8.7" />
  </svg>
);

export const NAV_VIEWS = [
  ["timeline", "Timeline", IconTimeline],
  ["flamegraph", "Flamegraph", IconFlame],
  ["sandwich", "Sandwich", IconSandwich],
  ["provenance", "Provenance", IconProv],
  ["api", "API", IconApi],
] as const;

export const IconGear = () => (
  <svg
    viewBox="0 0 24 24"
    width="16"
    height="16"
    fill="none"
    stroke="currentColor"
    stroke-width="1.6"
    stroke-linecap="round"
    stroke-linejoin="round"
  >
    <circle cx="12" cy="12" r="3" />
    <path d="M19.4 15a1.65 1.65 0 0 0 .33 1.82l.06.06a2 2 0 1 1-2.83 2.83l-.06-.06a1.65 1.65 0 0 0-1.82-.33 1.65 1.65 0 0 0-1 1.51V21a2 2 0 0 1-4 0v-.09a1.65 1.65 0 0 0-1-1.51 1.65 1.65 0 0 0-1.82.33l-.06.06a2 2 0 1 1-2.83-2.83l.06-.06a1.65 1.65 0 0 0 .33-1.82 1.65 1.65 0 0 0-1.51-1H3a2 2 0 0 1 0-4h.09a1.65 1.65 0 0 0 1.51-1 1.65 1.65 0 0 0-.33-1.82l-.06-.06a2 2 0 1 1 2.83-2.83l.06.06a1.65 1.65 0 0 0 1.82.33H9a1.65 1.65 0 0 0 1-1.51V3a2 2 0 0 1 4 0v.09a1.65 1.65 0 0 0 1 1.51 1.65 1.65 0 0 0 1.82-.33l.06-.06a2 2 0 1 1 2.83 2.83l-.06.06a1.65 1.65 0 0 0-.33 1.82V9a1.65 1.65 0 0 0 1.51 1H21a2 2 0 0 1 0 4h-.09a1.65 1.65 0 0 0-1.51 1z" />
  </svg>
);
