# dftracer-utils for the browser

Opens DFTracer traces in a web page and runs duql queries on them, with no server.

## Install

Take `dftracer-utils-<version>-js.tar.gz` from a [GitHub release](https://github.com/llnl-asr/dftracer-utils/releases).

```bash
npm install ./dftracer-utils-<version>-js.tar.gz
```

It needs Chrome 133, Firefox 135, Safari 27 or later.
The server must send the page with two headers, or the browser gives it no threads.

```text
Cross-Origin-Opener-Policy: same-origin
Cross-Origin-Embedder-Policy: require-corp
```

## Quickstart

```ts
import { c, fn, TraceViewer } from "dftracer-utils";

const [file] = document.querySelector<HTMLInputElement>("input[type=file]")!.files!;

const top = await new TraceViewer(file!)
  .where(c("cat").eq("POSIX"))
  .group("name", { calls: fn.count(), total: c("dur").sum() })
  .sort("-total")
  .take(10)
  .collect();

console.table(top.rows());
```

The engine runs in a worker, so the page stays free.
The types of the columns follow the query, so `top.column("totl")` is an error of the compiler.

## Learn more

- [Query a trace in a web page](https://dftracer.readthedocs.io/projects/utils/en/latest/guides/serving/browser.html)
- [The duql reference](https://dftracer.readthedocs.io/projects/utils/en/latest/reference/duql.html)
- [Report a bug](https://github.com/llnl-asr/dftracer-utils/issues)

## Work on it

The engine is a WebAssembly build of the C++ library, so it needs Emscripten.

```bash
. <emsdk>/emsdk_env.sh
cmake --preset wasm-tests && cmake --build --preset wasm-tests --target dftracer_utils_js
cd js && npm ci && npm run typecheck && npm test
npx playwright install chromium
DFTRACER_UTILS_JS_ENGINE=../build/build-wasm-tests/js npm run test:browser
```

## License

MIT, see [LICENSE](https://github.com/llnl-asr/dftracer-utils/blob/develop/LICENSE).
