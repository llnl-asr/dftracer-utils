// SPDX-License-Identifier: MIT
import { createSignal, flush } from "solid-js";
import { fetchRowset } from "../data/api";
import { setEntityLabels } from "../data/fields";
import type { ProcTreeNode, TraceEvent } from "../data/types";
import type { Shell } from "./shell";

export function createNames(shell: Shell) {
  // Resolution maps accumulated from HH/FH metadata (persist across fetches;
  // metadata has no ts so it only arrives on the full-range load).
  const [hostByHash, setHostByHash] = createSignal<Map<string, string>>(new Map());
  const [fileByHash, setFileByHash] = createSignal<Map<string, string>>(new Map());
  const [procRank, setProcRank] = createSignal<Map<string, string>>(new Map());
  const [hostByPid, setHostByPid] = createSignal<Map<string, string>>(new Map());
  // Real name -> category from /viz/layers; empty until it loads.
  let layerMap: Record<string, string> = {};

  // Heuristic fallback for names the summary never saw.
  function layerOf(name: string): string {
    const real = layerMap[name];
    if (real) return real;
    if (/^MPI_/.test(name)) return "MPI-IO";
    if (/^(fopen|fread|fwrite|fclose|fseek|fgets|fputs|fprintf)/.test(name)) return "STDIO";
    if (
      /^(open|read|write|pread|pwrite|lseek|close|fsync|fdatasync|stat|opendir|readdir|mkdir|unlink|access|dup|fcntl|creat|truncate)/.test(
        name,
      ) ||
      /^__[a-z]*stat/.test(name) ||
      /64$/.test(name)
    )
      return "POSIX";
    return "app";
  }

  function setLayerMap(map: Record<string, string>) {
    layerMap = map;
  }

  // Hashes seen but not resolved yet, so a miss is only ever fetched once.
  const resolvePending = new Set<string>();

  function resolveHashes(hashes: string[], type: "file" | "host"): Promise<void> {
    const fresh = hashes.filter((h) => !resolvePending.has(type + ":" + h));
    if (!fresh.length) return Promise.resolve();
    for (const h of fresh) resolvePending.add(type + ":" + h);
    const request =
      type === "file"
        ? fetchRowset("files", "fhash", "path", fresh)
        : fetchRowset("hosts", "hhash", "name", fresh);
    return request
      .then((r) => {
        const entries = Object.entries(r.names);
        if (!entries.length) return;
        const add = (known: Map<string, string>) => new Map([...known, ...entries]);
        if (type === "file") setFileByHash(add);
        else setHostByHash(add);
      })
      .catch(() => {
        for (const h of fresh) resolvePending.delete(type + ":" + h);
      });
  }

  function resolveHash(hash: string, type: "file" | "host"): void {
    void resolveHashes([hash], type);
  }

  function showHosts(): void {
    const hh = hostByHash();
    const hosts = new Map<number, string>();
    for (const [pid, hash] of hostByPid()) {
      const host = hh.get(hash);
      if (host) hosts.set(Number(pid), host);
    }
    shell.timeline()?.setHosts(hosts);
  }

  function noteHosts(events: TraceEvent[]) {
    const known = hostByPid();
    const added = new Map<string, string>();
    for (const ev of events) {
      const pid = String(ev.pid);
      const args = (ev.args ?? {}) as Record<string, unknown>;
      if (args.hhash != null && !known.has(pid) && !added.has(pid)) {
        added.set(pid, String(args.hhash));
      }
    }
    if (!added.size) return;
    setHostByPid(new Map([...known, ...added]));
    flush(); // refreshHosts reads the map
  }

  // Label the lanes with the hosts known now, then again once the rest resolve.
  function refreshHosts() {
    showHosts();
    const unnamed = [...new Set(hostByPid().values())].filter((h) => !hostByHash().has(h));
    if (unnamed.length) void resolveHashes(unnamed, "host").then(showHosts);
  }

  function resolvedRows(ev: TraceEvent): [string, string][] {
    const args = (ev.args ?? {}) as Record<string, unknown>;
    const out: [string, string][] = [];
    if (args.hhash != null) {
      const hash = String(args.hhash);
      const host = hostByHash().get(hash);
      if (host) out.push(["host", host]);
      else resolveHash(hash, "host");
    }
    if (args.fhash != null) {
      const hash = String(args.fhash);
      const file = fileByHash().get(hash);
      if (file) out.push(["file", file]);
      else resolveHash(hash, "file");
    }
    return out;
  }

  function analyzeLabel(tab: string, raw: string): string {
    if (tab === "file") return fileByHash().get(raw) ?? raw;
    if (tab === "pid") {
      const host = hostByHash().get(hostByPid().get(raw) ?? "");
      return host ? `${host} / P${raw}` : `Process ${raw}`;
    }
    return raw;
  }

  function applyProcTree(nodes: ProcTreeNode[]) {
    shell.timeline()?.setProcTree(nodes);
    const hosts = new Map<number, string>();
    const bytes = new Map<number, number>();
    const ioBusy = new Map<number, number>();
    const labels = new Map<string, string>();
    const ranks = new Map<string, string>();
    const entities = new Map<string, string>();
    for (const n of nodes) {
      if (n.host) hosts.set(n.pid, n.host);
      if (n.bytes) bytes.set(n.pid, n.bytes);
      if (n.io_busy) ioBusy.set(n.pid, n.io_busy);
      const hasRank = n.rank != null && n.rank !== "";
      if (n.label) entities.set(String(n.pid), n.label);
      labels.set(String(n.pid), hasRank ? `rank ${n.rank}` : (n.label ?? `proc ${n.pid}`));
      if (hasRank) ranks.set(String(n.pid), n.rank as string);
    }
    setEntityLabels(entities);
    shell.timeline()?.setHosts(hosts);
    shell.timeline()?.setBytes(bytes);
    shell.timeline()?.setIoBusy(ioBusy);
    shell.timeline()?.setProcessLabels(labels);
    setProcRank(ranks);
  }

  return {
    hostByHash,
    fileByHash,
    procRank,
    layerOf,
    setLayerMap,
    noteHosts,
    refreshHosts,
    resolvedRows,
    analyzeLabel,
    applyProcTree,
  };
}

export type Names = ReturnType<typeof createNames>;
