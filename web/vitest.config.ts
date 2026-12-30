// SPDX-License-Identifier: MIT
import { defineConfig } from "vitest/config";

// Unit tests cover pure modules (no DOM/JSX), so run them in the node
// environment and skip the app's Vite/Solid build plugins.
export default defineConfig({
  // Node resolves solid-js to its server build, where signals and memos do not update.
  resolve: { alias: [{ find: /^solid-js$/, replacement: "solid-js/dist/solid.js" }] },
  test: {
    environment: "node",
    include: ["src/**/*.test.ts"],
  },
});
