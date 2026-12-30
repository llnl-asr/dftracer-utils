// SPDX-License-Identifier: MIT
import type { Element } from "solid-js";

export function Modal(props: { title: string; close: () => void; children: Element }) {
  return (
    <div class="modal-backdrop" onClick={() => props.close()}>
      <div class="modal" onClick={(e) => e.stopPropagation()}>
        <div class="modal-head">
          <b>{props.title}</b>
          <button class="ghost sm" onClick={() => props.close()}>
            x
          </button>
        </div>
        {props.children}
      </div>
    </div>
  );
}
