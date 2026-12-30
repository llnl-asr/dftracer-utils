// SPDX-License-Identifier: MIT
import { For, Show } from "solid-js";
import type { Shell } from "../state/shell";
import { Modal } from "./Modal";

export function HelpDialog(props: { shell: Shell }) {
  return (
    <Show when={props.shell.showHelp()}>
      <Modal title="Keyboard & mouse" close={() => props.shell.setShowHelp(false)}>
        <table class="help">
          <tbody>
            <For
              each={[
                ["drag / two-finger swipe", "pan"],
                ["wheel", "scroll lanes"],
                ["ctrl+wheel / pinch", "zoom at cursor"],
                ["W / S", "zoom in / out (time)"],
                ["A / D", "pan left / right"],
                ["- / =", "lane rows: shorter / taller"],
                ["0", "fit all lanes on screen"],
                ["shift+wheel", "zoom lane rows"],
                ["double-click", "zoom in"],
                ["drag on ruler / shift+drag", "measure a range (stats)"],
                ["click a slice", "details"],
                ["Ctrl+F", "find events"],
                ["Enter / Shift+Enter", "next / previous match"],
                ["minimap: click / drag", "jump / zoom to region"],
                ["?", "this help"],
              ]}
            >
              {([k, v]) => (
                <tr>
                  <td class="help-k">{k}</td>
                  <td class="help-v">{v}</td>
                </tr>
              )}
            </For>
          </tbody>
        </table>
      </Modal>
    </Show>
  );
}
