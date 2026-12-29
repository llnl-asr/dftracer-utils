// SPDX-License-Identifier: MIT
import { For } from "solid-js";
import { NAV_VIEWS, ICON_GEAR } from "./icons";
import type { Shell, View } from "../state/shell";

export function Nav(props: { shell: Shell; showView: (view: View) => void }) {
  return (
    <nav class="leftnav" classList={{ collapsed: props.shell.navCollapsed() }}>
      <div class="nav-top">
        <div class="brand" title="DFTracer">
          <span class="brand-mark" />
          <span class="brand-text">DFTracer</span>
        </div>
        <button
          type="button"
          class="nav-collapse"
          title={props.shell.navCollapsed() ? "Expand sidebar" : "Collapse sidebar"}
          onClick={props.shell.toggleNav}
        >
          {props.shell.navCollapsed() ? ">" : "<"}
        </button>
      </div>
      <div class="nav-views">
        <For each={NAV_VIEWS}>
          {([id, label, icon]) => (
            <button
              type="button"
              class="nav-item"
              classList={{ active: props.shell.view() === id }}
              title={label}
              onClick={() => props.showView(id)}
            >
              <span class="nav-icon" innerHTML={icon} />
              <span class="nav-label">{label}</span>
            </button>
          )}
        </For>
      </div>
      <div class="nav-bottom">
        <button
          type="button"
          class="nav-item"
          classList={{ active: props.shell.showSettings() }}
          title="Settings"
          onClick={() => props.shell.setShowSettings((v) => !v)}
        >
          <span class="nav-icon" innerHTML={ICON_GEAR} />
          <span class="nav-label">Settings</span>
        </button>
      </div>
    </nav>
  );
}
