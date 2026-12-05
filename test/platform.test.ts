import { readdirSync, readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { Effect, Layer, Schema } from "effect";
import { HttpRouter } from "effect/http";
import { Head, UiSchema } from "effect/ui";
import { Html } from "effect/ui/html";
import { describe, expect, it } from "vitest";
import { ClientScript, ELECTRIC_CLIENT_JS } from "../src/ClientScript.js";
import type { InitPayload, WireFrame } from "../src/Protocol.js";
import * as Session from "../src/Session.js";

const CounterMsg = UiSchema.TaggedEnum({
  Inc: {},
  Add: { amount: Schema.Number },
});

const Counter = Html.component({
  name: "PlatformCounter",
  model: Schema.Struct({ count: Schema.Number }),
  message: CounterMsg,
}).make({
  init: () => ({ count: 0 }),
  head: ({ model }) => [Head.title(`Count: ${model.count}`)],
  update: {
    Inc: ($) => $.evolve({ count: (n) => n + 1 }),
    Add: ($, { amount }) => $.evolve({ count: (n) => n + amount }),
  },
  view: (h, model) =>
    h.main.children(
      h.span.class("count").children(`Count: ${model.count}`),
      h.button.class("inc").on("click", CounterMsg.Inc()).children("+"),
    ),
});

const extractInit = (html: string): InitPayload => {
  const match = html.match(
    /<script type="application\/json" id="__electric_init__">([\s\S]*?)<\/script>/,
  );
  if (!match) throw new Error("Missing __electric_init__ script");
  return JSON.parse(match[1]!) as InitPayload;
};

describe("Runtime-agnostic platform guarantees", () => {
  it("has zero node:* imports anywhere in src/", () => {
    const srcDir = fileURLToPath(new URL("../src", import.meta.url));
    const files = readdirSync(srcDir).filter((f) => f.endsWith(".ts"));
    expect(files.length).toBeGreaterThan(0);

    for (const file of files) {
      const source = readFileSync(new URL(`../src/${file}`, import.meta.url), "utf8");
      expect(source, `src/${file} must not import node:* modules`).not.toMatch(
        /from\s+["']node:|import\s+["']node:|require\(\s*["']node:/,
      );
    }
  });

  it("keeps embedded ELECTRIC_CLIENT_JS in sync with client/electric.js", () => {
    const diskScript = readFileSync(
      fileURLToPath(new URL("../client/electric.js", import.meta.url)),
      "utf8",
    );
    expect(ELECTRIC_CLIENT_JS).toBe(diskScript);
  });
});

describe("Session.toWebHandler (pure Web Request/Response)", () => {
  it("handles all endpoints and cleans up sessions on dispose()", async () => {
    const app = Session.toWebHandler(Counter, {
      props: {},
      title: "Platform Counter",
      keepaliveInterval: "10 seconds",
      disableLogger: true,
    });

    try {
      expect(app.store.size()).toBe(0);

      // 1. GET / — SSR HTML
      const pageRes = await app.handler(new Request("https://do.example/"));
      expect(pageRes.status).toBe(200);
      expect(pageRes.headers.get("content-type")).toContain("text/html");
      const html = await pageRes.text();
      expect(html).toContain("Count: 0");
      const init = extractInit(html);
      expect(pageRes.headers.get("x-electric-session")).toBe(init.sessionId);
      expect(app.store.size()).toBe(1);

      // 2. GET /_electric/electric.js — embedded client script
      const jsRes = await app.handler(new Request("https://do.example/_electric/electric.js"));
      expect(jsRes.status).toBe(200);
      expect(jsRes.headers.get("content-type")).toContain("application/javascript");
      expect(await jsRes.text()).toBe(ELECTRIC_CLIENT_JS);

      // 3. GET /_electric/stream/:id — SSE stream
      const ctrl = new AbortController();
      const sseRes = await app.handler(
        new Request(`https://do.example/_electric/stream/${init.sessionId}`, {
          signal: ctrl.signal,
        }),
      );
      expect(sseRes.status).toBe(200);
      expect(sseRes.headers.get("content-type")).toContain("text/event-stream");
      const reader = sseRes.body!.getReader();
      const decoder = new TextDecoder();

      const firstChunk = await reader.read();
      expect(decoder.decode(firstChunk.value)).toContain(`connected ${init.sessionId}`);

      // 4. POST /_electric/event — click button -> count: 1
      const clickNodeId = Number(
        Object.entries(init.events).find(([, specs]) => specs.some((s) => s.name === "click"))![0],
      );
      const evRes = await app.handler(
        new Request("https://do.example/_electric/event", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({
            sessionId: init.sessionId,
            nodeId: clickNodeId,
            event: "click",
            payload: {},
          }),
        }),
      );
      expect(evRes.status).toBe(200);
      expect(await evRes.json()).toEqual({ ok: true, handled: true });

      const patchChunk = await reader.read();
      const patchText = decoder.decode(patchChunk.value);
      expect(patchText).toContain("event: frame");
      const dataLine = patchText.split("\n").find((l) => l.startsWith("data: "));
      expect(dataLine).toBeDefined();
      const frame = JSON.parse(dataLine!.slice(6)) as WireFrame;
      expect(JSON.stringify(frame)).toContain("Count: 1");

      // 5. GET /_electric/inspect/:id
      const inspectRes = await app.handler(
        new Request(`https://do.example/_electric/inspect/${init.sessionId}`),
      );
      expect(inspectRes.status).toBe(200);
      expect(await inspectRes.json()).toEqual({
        sessionId: init.sessionId,
        component: "/PlatformCounter",
        model: { count: 1 },
      });

      // 6. POST /_electric/dispatch/:id
      const dispatchRes = await app.handler(
        new Request(`https://do.example/_electric/dispatch/${init.sessionId}`, {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ _tag: "Add", amount: 5 }),
        }),
      );
      expect(dispatchRes.status).toBe(200);
      expect(await dispatchRes.json()).toEqual({ ok: true, model: { count: 6 } });

      ctrl.abort();
      await reader.cancel().catch(() => {});
    } finally {
      // 7. dispose() tears down all sessions
      await app.dispose();
    }

    expect(app.store.size()).toBe(0);
  });
});

describe("Injectable Effect Services & Layers", () => {
  it("supports custom SessionStore, ClientScript, and SessionIdGenerator via Layer", async () => {
    const customStore = Session.createMemorySessionStore();
    const customJs = "console.log('custom-electric-client');";
    let nextId = 1;

    const customLayer = Layer.mergeAll(
      Layer.succeed(Session.SessionStore, customStore),
      ClientScript.layer(customJs),
      Session.SessionIdGenerator.layer(() => `session-${nextId++}`),
    );

    const app = Session.toWebHandler(Counter, {
      props: {},
      layer: customLayer,
      disableLogger: true,
    });

    try {
      const pageRes = await app.handler(new Request("https://do.example/"));
      expect(pageRes.status).toBe(200);
      expect(pageRes.headers.get("x-electric-session")).toBe("session-1");
      expect(customStore.size()).toBe(1);
      expect(customStore.get("session-1")).toBeDefined();
      expect(app.store.get("session-1")).toBeDefined();

      const jsRes = await app.handler(new Request("https://do.example/_electric/electric.js"));
      expect(jsRes.status).toBe(200);
      expect(await jsRes.text()).toBe(customJs);
    } finally {
      await Effect.runPromise(customStore.closeAll());
      await app.dispose();
    }
  });

  it("SessionStore.layerMemory automatically closes all sessions when its Scope closes", async () => {
    let observedStore: Session.SessionManager | undefined;

    const appLayer = Session.serve(Counter, {
      props: {},
      onManager: (m) => {
        observedStore = m;
      },
    }).pipe(
      Layer.provide(Layer.mergeAll(Session.SessionStore.layerMemory, ClientScript.layerDefault)),
    );

    const app = HttpRouter.toWebHandler(appLayer, { disableLogger: true });

    const res = await app.handler(new Request("http://localhost/"));
    expect(res.status).toBe(200);
    expect(observedStore?.size()).toBe(1);

    await app.dispose();
    expect(observedStore?.size()).toBe(0);
  });
});
