// SPDX-License-Identifier: MIT
import { defineConfig } from "vitest/config";

// Unit tests cover pure modules (no DOM/JSX), so run them in the node
// environment and skip the app's Vite/Solid build plugins.
export default defineConfig({
  // Node resolves solid-js to its server build, where signals and memos do not update.
  ssr: { resolve: { conditions: ["browser", "development"] } },
  test: {
    environment: "node",
    include: ["src/**/*.test.ts"],
    server: { deps: { inline: [/solid-js/, /@solidjs/] } },
  },
});
