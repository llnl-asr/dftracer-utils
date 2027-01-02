// SPDX-License-Identifier: MIT
import { DftracerError } from "./error.ts";

/** A file that the engine reads in pieces, from any place. */
export interface Source {
  readonly name: string;
  readonly size: number;
  /** In milliseconds since 1970. */
  readonly modified: number;
  /** Where it is, for a file behind a URL. */
  readonly href?: string;
  /** Of a URL: changes with the content. Of a local file: its folder. */
  readonly version: string;
  read(at: number, length: number): Promise<Uint8Array<ArrayBuffer>>;
  /** Ends each read that waits for a server, so that a later one asks again. */
  stop?(): void;
}

function fileSource(file: File): Source {
  return {
    name: file.name,
    size: file.size,
    modified: Math.max(0, file.lastModified),
    version: file.webkitRelativePath,
    async read(at, length) {
      try {
        return new Uint8Array(await file.slice(at, at + length).arrayBuffer());
      } catch (error) {
        throw new DftracerError("IO", `cannot read ${file.name}: it changed or is gone`, {
          cause: error,
        });
      }
    },
  };
}

function decoded(text: string): string {
  try {
    return decodeURIComponent(text);
  } catch {
    return text;
  }
}

const BLOCK = 2 ** 20;
/** For all URLs together. */
const KEPT_BLOCKS = 64;
const blocks = new Map<string, Block>();
interface Block {
  bytes: Promise<Uint8Array<ArrayBuffer>>;
  /** Ends its request, and is gone when the bytes are there. */
  signal?: AbortSignal;
}
let urlCount = 0;

async function urlSource(href: string, signal: AbortSignal): Promise<Source> {
  const fail = (why: string, cause?: unknown) =>
    new DftracerError("IO", `cannot read ${href}: ${why}`, { cause });
  const request = async (init: RequestInit): Promise<Response> => {
    let response: Response;
    try {
      // The cache of the browser can hold an older file.
      response = await fetch(href, { ...init, cache: "no-store" });
    } catch (error) {
      throw fail("no answer, or the server does not allow this page to read it (CORS)", error);
    }
    if (!response.ok) throw fail(`the server answered ${response.status}`);
    return response;
  };
  const versionOf = ({ headers }: Response) =>
    `${headers.get("etag") ?? ""} ${headers.get("last-modified") ?? ""}`.trim();

  const head = await request({ method: "HEAD", signal });
  const size = Number(head.headers.get("content-length") ?? NaN);
  if (!(size >= 0)) throw fail("the server does not tell the size");
  if (head.headers.has("content-encoding"))
    throw fail("the server sends it with a Content-Encoding, so the browser gets other bytes");
  const version = versionOf(head);
  if (!version)
    throw fail("the server sends no Last-Modified or ETag, which tell when the file changes");

  // Each request takes a round trip, so one gets more than the engine asked
  // for. The engine reads many parts of a file at the same time.
  const url = urlCount++;
  let reads = new AbortController();
  const fetchBlock = async (index: number): Promise<Uint8Array<ArrayBuffer>> => {
    const from = index * BLOCK;
    const last = Math.min(from + BLOCK, size) - 1;
    const response = await request({
      headers: { Range: `bytes=${from}-${last}` },
      signal: reads.signal,
    });
    if (response.status !== 206) {
      await response.body?.cancel();
      throw fail("the server does not give parts of a file (range requests)");
    }
    if (versionOf(response) !== version) throw fail("the file changed");
    // A server of another website can hide it.
    const range = response.headers.get("content-range");
    const isAsked = new RegExp(`^bytes ${from}-${last}/(?:${size}|\\*)$`, "i");
    if (range !== null && !isAsked.test(range))
      throw fail(`the server sent ${range || "no range"} and not bytes ${from}-${last}/${size}`);
    const bytes = new Uint8Array(
      await response.arrayBuffer().catch((error: unknown) => {
        throw fail("the answer broke off", error);
      }),
    );
    if (bytes.length !== last - from + 1) throw fail("the server sent a part of another size");
    return bytes;
  };
  const block = (index: number): Promise<Uint8Array<ArrayBuffer>> => {
    const key = `${url} ${index}`;
    let block = blocks.get(key);
    if (!block || block.signal?.aborted) {
      const made: Block = { bytes: fetchBlock(index), signal: reads.signal };
      made.bytes.then(
        () => delete made.signal,
        () => blocks.get(key) === made && blocks.delete(key),
      );
      block = made;
    }
    blocks.delete(key);
    blocks.set(key, block);
    if (blocks.size > KEPT_BLOCKS) blocks.delete(blocks.keys().next().value!);
    return block.bytes;
  };

  return {
    name: decoded(new URL(href).pathname.split("/").pop()!),
    size,
    modified: Math.max(0, Date.parse(head.headers.get("last-modified") ?? "") || 0),
    href,
    version,
    async read(at, length) {
      const all = new Uint8Array(Math.max(0, Math.min(length, size - at)));
      const wanted = [];
      for (let index = Math.floor(at / BLOCK); index * BLOCK < at + all.length; index++)
        wanted.push(
          block(index).then((bytes) => {
            const start = index * BLOCK - at;
            const from = Math.max(0, -start);
            all.set(bytes.subarray(from, all.length - start), start + from);
          }),
        );
      await Promise.all(wanted);
      return all;
    },
    stop() {
      reads.abort();
      reads = new AbortController();
    },
  };
}

/** `signal` ends the opening and not the later reads. */
export const openSource = async (file: File | string, signal: AbortSignal): Promise<Source> =>
  typeof file === "string" ? urlSource(file, signal) : fileSource(file);

const SAMPLE = 2 ** 14;
const SAMPLES = 16;
const CHUNK = 2 ** 22;

const digestOf = async (parts: Uint8Array<ArrayBuffer>[]): Promise<Uint8Array<ArrayBuffer>> =>
  new Uint8Array(await crypto.subtle.digest("SHA-256", await new Blob(parts).arrayBuffer()));

/**
 * A name that stays the same for the same file, also on the next visit, so that
 * its index is found again. It reads some parts of a local file, or with
 * `isWhole` all of it.
 */
export async function keyOf(source: Source, isWhole = false): Promise<string> {
  const { name, size, modified, href, version } = source;
  const parts = [new TextEncoder().encode(JSON.stringify([name, size, modified, href, version]))];
  if (isWhole)
    for (let at = 0; at < size; at += CHUNK)
      parts.push(await digestOf([await source.read(at, Math.min(CHUNK, size - at))]));
  else if (!href) {
    const last = Math.max(0, size - SAMPLE);
    const starts = Array.from({ length: SAMPLES }, (_, i) =>
      Math.floor((last * i) / (SAMPLES - 1)),
    );
    for (const at of new Set(starts))
      parts.push(await source.read(at, Math.min(SAMPLE, size - at)));
  }
  const digest = await digestOf(parts);
  return Array.from(digest.subarray(0, 16), (byte) => byte.toString(16).padStart(2, "0")).join("");
}

/** Whether two sources with one key are the same file. It reads both local files. */
export async function isSameFile(a: Source, b: Source): Promise<boolean> {
  if (a.href) return true;
  for (let at = 0; at < a.size; at += CHUNK) {
    const [x, y] = await Promise.all([a.read(at, CHUNK), b.read(at, CHUNK)]);
    // The fastest way that a browser has to compare bytes.
    if (indexedDB.cmp(x, y) !== 0) return false;
  }
  return true;
}
