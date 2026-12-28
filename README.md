# electric-effect

Server-hosted `effect/ui` over the wire — live reactive UIs with `WireHost`, `ClientLeaf` (`BrowserHost`), reconnect frame replay, and `LiveCollection` incremental view maintenance (IVM).

## Features

- **Server-hosted `effect/ui`**: Run standard `Html.component` apps on the server with SSR, live SSE DOM patch streaming, and typed browser event forwarding — without shipping your application state or business logic to the browser.
- **Tiny browser runtime (`electric.js`)**: A dependency-free client applier adopts SSR DOM nodes via `data-eid` and applies batched `WireFrame` patches (`setAttr`, `removeAttr`, `setText`, `setProp`, `insertBefore`, `remove`, `setHead`).
- **Reconnect frame replay & snapshot fallback**: Bounded ring buffer of sequenced `WireFrame` diffs supports lossless `Last-Event-ID` / `?since=` replay on SSE reconnect, automatically falling back to an atomic full-DOM snapshot when a client falls behind the buffer.
- **Hybrid `ClientLeaf` islands**: Mount zero-latency client-side `effect/ui` components (such as `effect/ui/kit` primitives) inside `<electric-client>` custom elements powered by `BrowserHost.mountEffect`, with reactive server-driven prop updates and event bridging.
- **`LiveCollection` IVM**: Maintain keyed collections incrementally via `insert` / `update` / `delete` deltas with `Stream` support so large lists diff in O(delta) instead of O(N).
- **Homoiconic inspection & dispatch**: Every live session exposes `/_electric/inspect/:sessionId` (current `Model` JSON) and `/_electric/dispatch/:sessionId` (schema-validated `Message` dispatch) for debugging, testing, and AI/agent automation.

## Installation

```bash
pnpm add electric-effect effect
```

## Quickstart

```ts
import { createServer } from "node:http";
import { NodeHttpServer, NodeRuntime } from "@effect/platform-node";
import { Layer, Schema } from "effect";
import { HttpRouter } from "effect/http";
import { Head, UiSchema } from "effect/ui";
import { Html } from "effect/ui/html";
import { Session } from "electric-effect";

const Msg = UiSchema.TaggedEnum({
  Inc: {},
  Dec: {},
});

const Counter = Html.component({
  name: "Counter",
  model: Schema.Struct({ count: Schema.Number }),
  message: Msg,
}).make({
  init: () => ({ count: 0 }),
  head: ({ model }) => [Head.title(`Count: ${model.count}`)],
  update: {
    Inc: ($) => $.evolve({ count: (n) => n + 1 }),
    Dec: ($) => $.evolve({ count: (n) => n - 1 }),
  },
  view: (h, model) =>
    h.main.children(
      h.h1.children(`Count: ${model.count}`),
      h.button.on("click", Msg.Dec()).children("-"),
      h.button.on("click", Msg.Inc()).children("+"),
    ),
});

const AppLayer = HttpRouter.serve(Session.serve(Counter, { path: "/", title: "Counter" })).pipe(
  Layer.provide(NodeHttpServer.layer(createServer, { port: 3000 })),
);

NodeRuntime.runMain(Layer.launch(AppLayer));
```

## Architecture

| Module | Export | Role |
| --- | --- | --- |
| `WireHost` | `electric-effect/WireHost` | Virtual DOM `Renderer.Host` that assigns monotonic node IDs, serializes initial SSR HTML + `__electric_init__`, records batched `WireFrame` patches in a bounded replay buffer, and generates full-DOM snapshots on buffer eviction. |
| `Session` | `electric-effect/Session` | Runtime-agnostic `HttpRouter` integration (`Session.serve`, `Session.toWebHandler`) and `SessionStore` / `SessionIdGenerator` Effect services managing per-tab `LiveSession` lifecycles, idle eviction, SSE streaming with `Last-Event-ID` replay, event dispatch, and introspection endpoints. |
| `ClientScript` | `electric-effect/ClientScript` | Embedded browser runtime (`ELECTRIC_CLIENT_JS`) and injectable `ClientScript` Effect service (`ClientScript.layerDefault` / `ClientScript.layer(code)`) with zero `node:fs` dependencies. |
| `Protocol` | `electric-effect/Protocol` | Effect `Schema` definitions for `PatchOp`, `WireFrame`, `ClientEvent`, `InitPayload`, and `SnapshotPayload`. |
| `ClientLeaf` | `electric-effect/ClientLeaf` | Server-side declarative marker (`ClientLeaf.define`) that renders `<electric-client data-leaf="..." data-props="...">` placeholders and wires custom leaf events back to server messages. |
| `browser` | `electric-effect/browser` | Browser-side `registerClientLeaves` helper that defines `<electric-client>` using `effect/ui/html`'s `BrowserHost.mountEffect` for zero-latency client islands. |
| `LiveCollection` | `electric-effect/LiveCollection` | Incremental View Maintenance (`LiveCollection.fromStream` / `applyDelta`) for keyed collections driven by `insert` / `update` / `delete` deltas. |
| `electric.js` | `electric-effect/client/electric.js` | Thin browser runtime served automatically at `/_electric/electric.js` (and importable directly for custom bundling). |

### Built-in HTTP Endpoints

When mounted with `Session.serve(Component, { path: "/", prefix: "/_electric" })`:

- `GET /` — Renders initial SSR HTML with embedded `#__electric_init__` metadata and `/_electric/electric.js`.
- `GET /_electric/stream/:sessionId` — Streams sequenced `WireFrame` diffs over Server-Sent Events (supports `Last-Event-ID` and `?since=` for reconnect replay, or emits an atomic `snapshot` frame if the client fell behind).
- `POST /_electric/event` — Receives serialized DOM or `ClientLeaf` events from the browser and routes them to the server `WireHost`.
- `GET /_electric/inspect/:sessionId` — Returns the live `Model` JSON for the session (homoiconic state inspection).
- `POST /_electric/dispatch/:sessionId` — Decodes and dispatches a typed `Message` directly into the live session's `update` loop.
- `GET /_electric/electric.js` — Serves the browser applier script.

## Cloudflare Durable Objects

`electric-effect` has **zero `node:*` dependencies** in `src/` and runs directly inside Cloudflare Durable Objects, Workers, Deno, Bun, or Node using `Session.toWebHandler`:

```ts
import { DurableObject } from "cloudflare:workers";
import { Session } from "electric-effect";
import { Counter } from "./Counter.js";

export class CounterRoom extends DurableObject {
  private readonly electric = Session.toWebHandler(Counter, {
    path: "/",
    title: "Counter Room",
    props: {},
    disableLogger: true,
  });

  override fetch(request: Request): Promise<Response> {
    return this.electric.handler(request);
  }
}
```

You can also customize `SessionStore`, `ClientScript`, or `SessionIdGenerator` via Effect `Layer`s using the `layer` option on `Session.toWebHandler` or `Layer.provide(...)` on `Session.serve`.

## Running the Kanban Board Example

`examples/board` is a full multi-tab realtime Kanban board demonstrating `Session.serve`, `Reactivity`-backed live cross-tab sync, and a hybrid `ClientLeaf` (`PriorityPicker` built with `effect/ui/kit/Select`):

```bash
pnpm install
pnpm dev:board
```

Open `http://localhost:3000` in two browser tabs to see live cross-tab updates, inspect live state at `/_electric/inspect/<sessionId>`, or run the test suite with `pnpm check`.

Run the Playwright browser tests with `pnpm test:e2e` (first time: `pnpm exec playwright install chromium`).

## License

MIT
