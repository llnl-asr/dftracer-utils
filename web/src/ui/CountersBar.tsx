// SPDX-License-Identifier: MIT
import { For, Show } from "solid-js";
import { ADD_ALL_CAP, CROW_H } from "../state/counters";
import type { Counters } from "../state/counters";

export function CountersBar(props: { counters: Counters }) {
  return (
    <Show when={props.counters.counterSeries().length > 0}>
      <div class="counters-bar">
        <span class="counters-title">COUNTERS</span>
        <div class="counters-modes">
          <button
            classList={{ active: props.counters.counterMode() === "multiples" }}
            onClick={() => props.counters.setCounterMode("multiples")}
            title="One auto-scaled row per counter"
          >
            Small multiples
          </button>
          <button
            classList={{ active: props.counters.counterMode() === "overlay" }}
            onClick={() => props.counters.setCounterMode("overlay")}
            title="All lines overlaid, each normalized to its window"
          >
            Overlay
          </button>
        </div>
        <div class="counters-pick">
          <button
            class="counters-pick-btn"
            onClick={() => props.counters.setCounterPickerOpen((v) => !v)}
          >
            Pick counters ({props.counters.selectedCounters().length}/
            {props.counters.counterSeries().length}) ▾
          </button>
          <Show when={props.counters.selectedCounters().length > 0}>
            <button class="counters-clear" onClick={() => props.counters.setSelectedCounters([])}>
              clear
            </button>
          </Show>
          <Show when={props.counters.counterPickerOpen()}>
            <div class="counters-picker">
              <input
                class="counters-search"
                placeholder="filter: substring, glob (PAPI_L*), or /regex/"
                value={props.counters.counterFilter()}
                onInput={(e) => props.counters.setCounterFilter(e.currentTarget.value)}
              />
              <div class="counters-picker-actions">
                <span class="counters-match-count">
                  {props.counters.filteredCounterSeries().length} match
                  {props.counters.filteredCounterSeries().length === 1 ? "" : "es"}
                </span>
                <button
                  class="counters-bulk"
                  disabled={props.counters.filteredCounterSeries().length === 0}
                  onClick={props.counters.addAllFiltered}
                  title={`Select up to ${ADD_ALL_CAP} matching`}
                >
                  + add {Math.min(props.counters.filteredCounterSeries().length, ADD_ALL_CAP)}
                </button>
                <button
                  class="counters-bulk"
                  disabled={props.counters.filteredCounterSeries().length === 0}
                  onClick={props.counters.removeAllFiltered}
                >
                  − remove
                </button>
              </div>
              <div
                class="counters-list"
                onScroll={(e) => props.counters.setCounterScrollTop(e.currentTarget.scrollTop)}
              >
                <Show
                  when={props.counters.counterWindow().total > 0}
                  fallback={<div class="counters-empty">no match</div>}
                >
                  <div
                    class="counters-vspace"
                    style={{ height: `${props.counters.counterWindow().total * CROW_H}px` }}
                  >
                    <For each={props.counters.counterWindow().rows}>
                      {(s, i) => (
                        <label
                          class="counters-item"
                          style={{
                            position: "absolute",
                            top: `${(props.counters.counterWindow().start + i()) * CROW_H}px`,
                            left: "0",
                            right: "0",
                            height: `${CROW_H}px`,
                          }}
                        >
                          <input
                            type="checkbox"
                            checked={props.counters.selectedCounterSet().has(s.name)}
                            onChange={() => props.counters.toggleCounter(s.name)}
                          />
                          <span class="counters-cname">{s.name}</span>
                          <span
                            class="counters-cbadge"
                            classList={{ node: s.nodeLevel, proc: !s.nodeLevel }}
                          >
                            {s.nodeLevel ? "node" : `${s.sources} proc`}
                          </span>
                        </label>
                      )}
                    </For>
                  </div>
                </Show>
              </div>
            </div>
          </Show>
        </div>
      </div>
    </Show>
  );
}
