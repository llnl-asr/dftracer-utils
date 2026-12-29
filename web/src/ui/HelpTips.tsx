// SPDX-License-Identifier: MIT
import { Show } from "solid-js";
import type { Tip, Tips } from "../state/tips";

function HelpTip(props: { tip: Tip | null }) {
  return (
    <Show when={props.tip}>
      {(tip) => (
        <div
          class="tooltip help-tip"
          style={{ left: `${tip().x + 14}px`, top: `${tip().y + 18}px` }}
        >
          {tip().text}
        </div>
      )}
    </Show>
  );
}

export function HelpTips(props: { tips: Tips }) {
  return (
    <>
      <HelpTip tip={props.tips.headerHelp()} />
      <HelpTip tip={props.tips.laneTip()} />
    </>
  );
}
