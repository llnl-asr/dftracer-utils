// SPDX-License-Identifier: MIT
export function PanelHead(props: { title: string; close: () => void }) {
  return (
    <div class="panel-head">
      <span>{props.title}</span>
      <button class="ghost sm" onClick={() => props.close()}>
        x
      </button>
    </div>
  );
}
