// SPDX-License-Identifier: MIT
import { Show } from "solid-js";
import { CONFIG } from "../data/config";
import { post } from "../data/vscode";
import { NEEDS_LOAD, type Shell } from "../state/shell";

export function LoadScreen(props: { shell: Shell }) {
  return (
    <Show when={NEEDS_LOAD}>
      <div class="load-screen">
        <div class="load-card">
          <div class="load-title">DFTracer Trace Viewer</div>
          <Show when={CONFIG.error}>
            <div class="load-error">{CONFIG.error}</div>
          </Show>
          <div class="load-field">
            <label>dftracer_server path (this machine)</label>
            <input
              type="text"
              class="settings-input"
              placeholder="dftracer_server"
              value={props.shell.serverPath()}
              onInput={(e) => props.shell.setServerPath(e.currentTarget.value)}
              onChange={(e) => post({ type: "setServerPath", path: e.currentTarget.value })}
            />
            <div class="muted sm">
              Set the full path if it is not on PATH. When connected to a remote host, this is the
              path on that host.
            </div>
          </div>
          <div class="load-actions">
            <button class="primary" onClick={() => post({ type: "pickTrace", mode: "dir" })}>
              Open trace directory...
            </button>
            <button class="ghost" onClick={() => post({ type: "pickTrace", mode: "file" })}>
              Open trace file...
            </button>
            <Show when={CONFIG.error}>
              <button class="ghost" onClick={() => post({ type: "retry" })}>
                Retry
              </button>
            </Show>
          </div>
        </div>
      </div>
    </Show>
  );
}
