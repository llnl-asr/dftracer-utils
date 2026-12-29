// SPDX-License-Identifier: MIT
import { Show } from "solid-js";
import { CONFIG } from "../data/config";
import { post } from "../data/vscode";
import type { Shell } from "../state/shell";
import type { Theme } from "../state/theme";
import { Modal } from "./Modal";

export function SettingsDialog(props: { shell: Shell; theme: Theme }) {
  return (
    <Show when={props.shell.showSettings()}>
      <Modal title="Settings" close={() => props.shell.setShowSettings(false)}>
        <div class="settings-body">
          <div class="settings-row">
            <span>Theme</span>
            <button
              class="ghost sm"
              onClick={() =>
                props.theme.applyTheme(props.theme.theme() === "dark" ? "light" : "dark", true)
              }
            >
              {props.theme.theme() === "dark" ? "Switch to light" : "Switch to dark"}
            </button>
          </div>
          <Show when={CONFIG.vscode}>
            <div class="settings-section">dftracer_server</div>
            <div class="settings-row">
              <span>Server path</span>
              <input
                type="text"
                class="settings-input"
                placeholder="dftracer_server"
                value={props.shell.serverPath()}
                onChange={(e) => {
                  props.shell.setServerPath(e.currentTarget.value);
                  post({ type: "setServerPath", path: e.currentTarget.value });
                }}
              />
            </div>
            <div class="settings-section">Load traces</div>
            <div class="settings-row">
              <button class="ghost sm" onClick={() => post({ type: "pickTrace", mode: "file" })}>
                Open trace file...
              </button>
              <button class="ghost sm" onClick={() => post({ type: "pickTrace", mode: "dir" })}>
                Open trace directory...
              </button>
            </div>
          </Show>
        </div>
      </Modal>
    </Show>
  );
}
