// SPDX-License-Identifier: MIT
import { colorFor } from "../timeline/color";

export function CounterSwatch(props: { name: string }) {
  return (
    <i
      style={{
        background: colorFor(props.name),
        display: "inline-block",
        width: "8px",
        height: "8px",
        "border-radius": "2px",
        "margin-right": "5px",
      }}
    />
  );
}
