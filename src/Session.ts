/**
 * Runtime-agnostic HTTP/SSE session manager for server-hosted `effect/ui`
 * components.
 *
 * Runs with zero `node:*` dependencies across Cloudflare Durable Objects,
 * Node, Bun, and Deno.
 *
 * `Session.serve(component, options)` (and `Session.toWebHandler(component, options)`)
 * turns any `effect/ui` `Html.component` into a live multi-tab realtime web application:
 * - `GET <path>` renders initial SSR HTML + embeds `__electric_init__`
 * - `GET /_electric/stream/:sessionId` streams batched `WireFrame` diffs over SSE
 * - `POST /_electric/event` forwards browser events into the server component
 * - `GET /_electric/inspect/:sessionId` exposes the live `Model` (homoiconic inspection)
 * - `POST /_electric/dispatch/:sessionId` dispatches a typed `Message` directly
 * - `GET /_electric/electric.js` serves the thin browser applier
 */
import { Context, Duration, Effect, Exit, Layer, Queue, Schema, Scope, Stream } from "effect";
import { HttpRouter, HttpServerRequest, HttpServerResponse } from "effect/http";
import type { Component, Renderer, View } from "effect/ui";
import type { Html } from "effect/ui/html";
import { ClientScript, ELECTRIC_CLIENT_JS } from "./ClientScript.js";
import { ClientEvent, type SnapshotPayload, type WireFrame } from "./Protocol.js";
import * as WireHost from "./WireHost.js";

export { ClientScript, ELECTRIC_CLIENT_JS } from "./ClientScript.js";

const unrefTimer = (
  timer: ReturnType<typeof setTimeout> | ReturnType<typeof setInterval>,
): void => {
  if (
    typeof timer === "object" &&
    timer !== null &&
    "unref" in timer &&
    typeof (timer as { readonly unref?: unknown }).unref === "function"
  ) {
    (timer as { readonly unref: () => void }).unref();
  }
};

export interface LiveSession {
  readonly id: string;
  readonly wire: WireHost.WireHostInstance;
  readonly root: Renderer.Root<any, any, any>;
  readonly scope: Scope.Closeable;
  readonly messageSchema: Schema.Top;
  lastActive: number;
  activeStreams: number;
  evictionTimer: ReturnType<typeof setTimeout> | undefined;
}

export interface SessionManager {
  readonly get: (id: string) => LiveSession | undefined;
  readonly size: () => number;
  readonly close: (id: string) => Effect.Effect<void>;
  readonly closeAll: () => Effect.Effect<void>;
}

export interface SessionStoreService extends SessionManager {
  readonly get: (id: string) => LiveSession | undefined;
  readonly set: (id: string, session: LiveSession) => void;
  readonly delete: (id: string) => boolean;
  readonly size: () => number;
  readonly close: (id: string) => Effect.Effect<void>;
  readonly closeAll: () => Effect.Effect<void>;
}

const cancelEviction = (session: LiveSession): void => {
  if (session.evictionTimer !== undefined) {
    clearTimeout(session.evictionTimer);
    session.evictionTimer = undefined;
  }
};

/**
 * Creates a fresh in-memory `SessionStoreService` backed by a `Map`.
 */
export const createMemorySessionStore = (): SessionStoreService => {
  const sessions = new Map<string, LiveSession>();

  const close = (id: string): Effect.Effect<void> =>
    Effect.suspend(() => {
      const session = sessions.get(id);
      if (!session) return Effect.void;
      cancelEviction(session);
      sessions.delete(id);
      return Scope.close(session.scope, Exit.void);
    });

  const closeAll = (): Effect.Effect<void> =>
    Effect.forEach(Array.from(sessions.keys()), close, { discard: true });

  return {
    get: (id) => sessions.get(id),
    set: (id, session) => {
      sessions.set(id, session);
    },
    delete: (id) => sessions.delete(id),
    size: () => sessions.size,
    close,
    closeAll,
  };
};

/**
 * Scoped Effect that creates an in-memory `SessionStoreService` and
 * automatically closes all live sessions when its `Scope` closes.
 */
export const makeMemorySessionStore: Effect.Effect<SessionStoreService, never, Scope.Scope> =
  Effect.acquireRelease(Effect.sync(createMemorySessionStore), (store) => store.closeAll());

/**
 * Effect `Context.Service` managing live `effect/ui` sessions.
 *
 * Provide `SessionStore.layerMemory` (or a custom implementation) to share
 * sessions across multiple routes or own them inside a Durable Object.
 */
export class SessionStore extends Context.Service<SessionStore, SessionStoreService>()(
  "electric-effect/SessionStore",
) {
  static readonly layerMemory: Layer.Layer<SessionStore> = Layer.effect(
    SessionStore,
    makeMemorySessionStore,
  );
}

export interface SessionIdGeneratorService {
  readonly generate: Effect.Effect<string>;
}

/**
 * Effect `Context.Service` for generating session IDs.
 * Defaults to Web-standard `globalThis.crypto.randomUUID()`.
 */
export class SessionIdGenerator extends Context.Service<
  SessionIdGenerator,
  SessionIdGeneratorService
>()("electric-effect/SessionIdGenerator") {
  static readonly layerDefault: Layer.Layer<SessionIdGenerator> = Layer.succeed(
    SessionIdGenerator,
    {
      generate: Effect.sync(() => globalThis.crypto.randomUUID()),
    },
  );

  static readonly layer = (
    generate: Effect.Effect<string> | (() => string),
  ): Layer.Layer<SessionIdGenerator> =>
    Layer.succeed(SessionIdGenerator, {
      generate: Effect.isEffect(generate) ? generate : Effect.sync(generate),
    });
}

export interface ServeOptions<Props, R = never> {
  /** Mount path for the HTML page (default `"/"`). */
  readonly path?: `/${string}` | undefined;
  /** Prefix for internal wire endpoints (default `"/_electric"`). */
  readonly prefix?: `/${string}` | undefined;
  /** Document title fallback if the component sets no `head`. */
  readonly title?: string | undefined;
  /** Inline or linked CSS for the HTML document shell. */
  readonly css?: string | undefined;
  /** Optional stylesheet URLs to include in `<head>`. */
  readonly stylesheets?: ReadonlyArray<string> | undefined;
  /** Compute props for each incoming page request. */
  readonly props: Effect.Effect<Props, never, R> | Props;
  /** Grace period before evicting a disconnected session with no active SSE stream (default `30 seconds`). */
  readonly gracePeriod?: Duration.Input | undefined;
  /** Interval between SSE keepalive comments (default `15 seconds`). */
  readonly keepaliveInterval?: Duration.Input | undefined;
  /** Maximum number of committed frames retained per session for delta replay (default `64`). */
  readonly maxHistory?: number | undefined;
  /** Optional hook to expose the session manager for tests / metrics. */
  readonly onManager?: ((manager: SessionManager) => void) | undefined;
}

export interface WebHandlerOptions<Props, R = never> extends ServeOptions<Props, R> {
  /** Optional Layer providing component dependencies, `SessionStore`, `ClientScript`, or `SessionIdGenerator`. */
  readonly layer?: Layer.Layer<any, never, never> | undefined;
  /** Disable Effect's default HTTP request logger (default `false`). */
  readonly disableLogger?: boolean | undefined;
}

export interface WebHandler {
  readonly handler: (request: Request) => Promise<Response>;
  readonly dispose: () => Promise<void>;
  readonly store: SessionStoreService;
}

const textEncoder = new TextEncoder();

const encodeSseFrame = (frame: WireFrame): Uint8Array =>
  textEncoder.encode(`id: ${frame.seq}\nevent: frame\ndata: ${JSON.stringify(frame)}\n\n`);

const encodeSseSnapshot = (snapshot: SnapshotPayload): Uint8Array =>
  textEncoder.encode(`id: ${snapshot.seq}\nevent: snapshot\ndata: ${JSON.stringify(snapshot)}\n\n`);

const encodeSseComment = (comment: string): Uint8Array => textEncoder.encode(`: ${comment}\n\n`);

const parseSinceSeq = (req: HttpServerRequest.HttpServerRequest): number | undefined => {
  const url = new URL(req.url, "http://localhost");
  const raw = url.searchParams.get("since") ?? req.headers["last-event-id"];
  if (raw === null || raw === undefined || raw.trim() === "") return undefined;
  const parsed = Number(raw);
  return Number.isInteger(parsed) ? parsed : undefined;
};

const serializeJsonSafe = (value: unknown): string =>
  JSON.stringify(value).replace(
    /[<\u2028\u2029]/g,
    (c) => `\\u${c.charCodeAt(0).toString(16).padStart(4, "0")}`,
  );

const renderShell = (options: {
  readonly title: string;
  readonly css?: string | undefined;
  readonly stylesheets?: ReadonlyArray<string> | undefined;
  readonly bodyHtml: string;
  readonly initJson: string;
  readonly clientJsUrl: string;
}): string => {
  const links = (options.stylesheets ?? [])
    .map((href) => `<link rel="stylesheet" href="${href}">`)
    .join("\n  ");
  const inlineStyle = options.css ? `<style>${options.css}</style>` : "";
  return `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>${options.title.replace(/[&<>]/g, (c) => (c === "&" ? "&amp;" : c === "<" ? "&lt;" : "&gt;"))}</title>
  ${links}
  ${inlineStyle}
</head>
<body>
  <div id="electric-root" data-e-id="0">${options.bodyHtml}</div>
  <script type="application/json" id="__electric_init__">${options.initJson}</script>
  <script type="module" src="${options.clientJsUrl}"></script>
</body>
</html>`;
};

/**
 * Serves an `effect/ui` `Html.component` directly from the server over
 * `WireHost` + SSE as an Effect `HttpRouter` Layer.
 *
 * Uses `SessionStore`, `ClientScript`, and `SessionIdGenerator` from context
 * when provided, or falls back to scoped in-memory defaults automatically.
 */
export const serve = <
  Name extends string,
  Props,
  Model,
  Msg,
  Events,
  R,
  V extends View.Elements,
  RP = never,
>(
  component: Component.Members<Name, Props, Model, Msg, Events, R, V, any>,
  options: ServeOptions<Props, RP>,
): Layer.Layer<
  never,
  never,
  HttpRouter.HttpRouter | Exclude<R | RP, Renderer.Renderer | Html.Host>
> => {
  const pagePath = options.path ?? "/";
  const prefix = options.prefix ?? "/_electric";
  const gracePeriodMs = Duration.toMillis(
    Duration.fromInputUnsafe(options.gracePeriod ?? "30 seconds"),
  );
  const keepaliveMs = Duration.toMillis(
    Duration.fromInputUnsafe(options.keepaliveInterval ?? "15 seconds"),
  );

  return HttpRouter.use((router) =>
    Effect.gen(function* () {
      const ctx = yield* Effect.context<Exclude<R | RP, Renderer.Renderer | Html.Host>>();

      const providedStore = yield* Effect.serviceOption(SessionStore);
      const store: SessionStoreService =
        providedStore._tag === "Some" ? providedStore.value : yield* makeMemorySessionStore;

      const providedClientScript = yield* Effect.serviceOption(ClientScript);
      const clientJs =
        providedClientScript._tag === "Some" ? providedClientScript.value.code : ELECTRIC_CLIENT_JS;

      const providedIdGen = yield* Effect.serviceOption(SessionIdGenerator);
      const generateSessionId: Effect.Effect<string> =
        providedIdGen._tag === "Some"
          ? providedIdGen.value.generate
          : Effect.sync(() => globalThis.crypto.randomUUID());

      const scheduleEviction = (session: LiveSession) => {
        cancelEviction(session);
        const timer = setTimeout(() => {
          session.evictionTimer = undefined;
          if (session.activeStreams === 0 && store.get(session.id) !== undefined) {
            Effect.runFork(store.close(session.id));
          }
        }, gracePeriodMs);
        unrefTimer(timer);
        session.evictionTimer = timer;
      };

      options.onManager?.(store);

      // Serve the thin browser applier (~3 KB)
      yield* router.add(
        "GET",
        `${prefix}/electric.js` as `/${string}`,
        Effect.sync(() =>
          HttpServerResponse.text(clientJs, {
            headers: {
              "content-type": "application/javascript; charset=utf-8",
              "cache-control": "no-cache",
            },
          }),
        ),
      );

      // Mount a fresh server-hosted `effect/ui` session and return SSR HTML
      yield* router.add(
        "GET",
        pagePath,
        Effect.gen(function* () {
          const scope = yield* Scope.make();
          const sessionId = yield* generateSessionId;
          const propsInput = Effect.isEffect(options.props)
            ? yield* options.props as Effect.Effect<
                Props,
                never,
                Exclude<R | RP, Renderer.Renderer | Html.Host>
              >
            : options.props;

          const mounted = yield* (
            WireHost.mount(component, propsInput as never, {
              maxHistory: options.maxHistory,
            }) as Effect.Effect<
              WireHost.MountedWire<Model, Msg, Props>,
              never,
              Exclude<R | RP, Renderer.Renderer | Html.Host> | Scope.Scope
            >
          ).pipe(Effect.provideContext(ctx), Scope.provide(scope));

          const session: LiveSession = {
            id: sessionId,
            wire: mounted.wire,
            root: mounted.root,
            scope,
            messageSchema: component.message,
            lastActive: Date.now(),
            activeStreams: 0,
            evictionTimer: undefined,
          };
          store.set(sessionId, session);

          const init = mounted.wire.initPayload({
            sessionId,
            streamUrl: `${prefix}/stream/${sessionId}`,
            eventUrl: `${prefix}/event`,
          });

          const html = renderShell({
            title: mounted.wire.title() ?? options.title ?? mounted.root.path,
            css: options.css,
            stylesheets: options.stylesheets,
            bodyHtml: mounted.wire.toHtml(),
            initJson: serializeJsonSafe(init),
            clientJsUrl: `${prefix}/electric.js`,
          });

          return HttpServerResponse.text(html, {
            contentType: "text/html; charset=utf-8",
            headers: {
              "cache-control": "no-store",
              "x-electric-session": sessionId,
            },
          });
        }).pipe(Effect.provideContext(ctx)),
      );

      // Stream live `WireFrame` diffs over SSE with reconnect replay & grace-window eviction
      yield* router.add(
        "GET",
        `${prefix}/stream/:sessionId` as `/${string}`,
        Effect.gen(function* () {
          const params = yield* HttpRouter.params;
          const req = yield* HttpServerRequest.HttpServerRequest;
          const sessionId = params.sessionId;
          const session = sessionId ? store.get(sessionId) : undefined;
          if (!sessionId || !session) {
            return HttpServerResponse.text("Session not found", { status: 404 });
          }

          const sinceSeq = parseSinceSeq(req);
          cancelEviction(session);
          session.lastActive = Date.now();

          const initOptions: WireHost.InitPayloadOptions = {
            sessionId,
            streamUrl: `${prefix}/stream/${sessionId}`,
            eventUrl: `${prefix}/event`,
          };

          const sseStream = Stream.callback<Uint8Array>((queue) =>
            Effect.acquireRelease(
              Effect.sync(() => {
                cancelEviction(session);
                session.activeStreams += 1;
                session.lastActive = Date.now();

                let minLiveSeq = -1;
                const unsubscribe = session.wire.subscribe((frame) => {
                  if (frame.seq > minLiveSeq) {
                    session.lastActive = Date.now();
                    Queue.offerUnsafe(queue, encodeSseFrame(frame));
                  }
                });

                Queue.offerUnsafe(queue, encodeSseComment(`connected ${sessionId}`));

                if (sinceSeq !== undefined) {
                  const replay = session.wire.framesSince(sinceSeq, initOptions);
                  if (replay._tag === "Delta") {
                    minLiveSeq = sinceSeq;
                    for (const frame of replay.frames) {
                      Queue.offerUnsafe(queue, encodeSseFrame(frame));
                      if (frame.seq > minLiveSeq) minLiveSeq = frame.seq;
                    }
                  } else {
                    Queue.offerUnsafe(
                      queue,
                      encodeSseSnapshot({
                        seq: replay.seq,
                        html: replay.html,
                        init: replay.init,
                      }),
                    );
                    minLiveSeq = replay.seq;
                  }
                }

                const keepaliveTimer =
                  keepaliveMs > 0
                    ? setInterval(() => {
                        Queue.offerUnsafe(queue, encodeSseComment("keepalive"));
                      }, keepaliveMs)
                    : undefined;
                if (keepaliveTimer !== undefined) {
                  unrefTimer(keepaliveTimer);
                }

                return { unsubscribe, keepaliveTimer };
              }),
              ({ unsubscribe, keepaliveTimer }) =>
                Effect.sync(() => {
                  unsubscribe();
                  if (keepaliveTimer !== undefined) {
                    clearInterval(keepaliveTimer);
                  }
                  session.activeStreams = Math.max(0, session.activeStreams - 1);
                  session.lastActive = Date.now();
                  if (session.activeStreams === 0 && store.get(sessionId) !== undefined) {
                    scheduleEviction(session);
                  }
                }),
            ),
          );

          return HttpServerResponse.stream(sseStream, {
            headers: {
              "content-type": "text/event-stream; charset=utf-8",
              "cache-control": "no-cache",
              connection: "keep-alive",
            },
          });
        }),
      );

      // Receive browser DOM events and dispatch into the server `effect/ui` runtime
      yield* router.add(
        "POST",
        `${prefix}/event` as `/${string}`,
        Effect.gen(function* () {
          const req = yield* HttpServerRequest.HttpServerRequest;
          const raw = yield* req.json.pipe(Effect.orElseSucceed(() => undefined));
          const decoded = Schema.decodeUnknownOption(ClientEvent)(raw);
          if (decoded._tag === "None") {
            return HttpServerResponse.jsonUnsafe({ error: "Invalid ClientEvent" }, { status: 400 });
          }
          const ev = decoded.value;
          const session = store.get(ev.sessionId);
          if (!session) {
            return HttpServerResponse.jsonUnsafe({ error: "Session not found" }, { status: 404 });
          }
          session.lastActive = Date.now();
          const handled = session.wire.dispatchEvent(ev.nodeId, ev.event, ev.payload);
          return HttpServerResponse.jsonUnsafe({ ok: true, handled });
        }),
      );

      // Homoiconic live introspection: read the live server-resident Model
      yield* router.add(
        "GET",
        `${prefix}/inspect/:sessionId` as `/${string}`,
        Effect.gen(function* () {
          const params = yield* HttpRouter.params;
          const sessionId = params.sessionId;
          const session = sessionId ? store.get(sessionId) : undefined;
          if (!session) {
            return HttpServerResponse.jsonUnsafe({ error: "Session not found" }, { status: 404 });
          }
          return HttpServerResponse.jsonUnsafe({
            sessionId: session.id,
            component: session.root.path,
            model: session.root.model(),
          });
        }),
      );

      // Agentic / DevTools direct typed Message dispatch
      yield* router.add(
        "POST",
        `${prefix}/dispatch/:sessionId` as `/${string}`,
        Effect.gen(function* () {
          const params = yield* HttpRouter.params;
          const sessionId = params.sessionId;
          const session = sessionId ? store.get(sessionId) : undefined;
          if (!session) {
            return HttpServerResponse.jsonUnsafe({ error: "Session not found" }, { status: 404 });
          }
          const req = yield* HttpServerRequest.HttpServerRequest;
          const raw = yield* req.json.pipe(Effect.orElseSucceed(() => undefined));
          const decoded = Schema.decodeUnknownOption(
            session.messageSchema as Schema.Codec<unknown, unknown>,
          )(raw);
          if (decoded._tag === "None") {
            return HttpServerResponse.jsonUnsafe(
              { error: "Invalid message for component schema" },
              { status: 400 },
            );
          }
          session.lastActive = Date.now();
          session.root.send(decoded.value);
          return HttpServerResponse.jsonUnsafe({ ok: true, model: session.root.model() });
        }),
      );
    }),
  ) as Layer.Layer<
    never,
    never,
    HttpRouter.HttpRouter | Exclude<R | RP, Renderer.Renderer | Html.Host>
  >;
};

/**
 * Creates a standalone Web-standard `(request: Request) => Promise<Response>`
 * handler for a server-hosted `effect/ui` component — drop-in for Cloudflare
 * Durable Objects (`fetch(request)`), Workers, Deno, Bun, or Node.
 *
 * Calling `dispose()` closes the underlying Effect `Scope` and tears down all
 * active sessions in the `SessionStore`.
 */
export const toWebHandler = <
  Name extends string,
  Props,
  Model,
  Msg,
  Events,
  R,
  V extends View.Elements,
  RP = never,
>(
  component: Component.Members<Name, Props, Model, Msg, Events, R, V, any>,
  options: WebHandlerOptions<Props, RP>,
): WebHandler => {
  const defaultStore = createMemorySessionStore();
  let activeStore: SessionStoreService = defaultStore;

  const defaultStoreLayer: Layer.Layer<SessionStore> = Layer.effect(
    SessionStore,
    Effect.acquireRelease(Effect.succeed(defaultStore), (s) => s.closeAll()),
  );

  const depsLayer: Layer.Layer<any, never, never> = options.layer
    ? Layer.merge(defaultStoreLayer, options.layer)
    : defaultStoreLayer;

  const routeLayer = serve(component, {
    ...options,
    onManager: (manager) => {
      activeStore = manager as SessionStoreService;
      options.onManager?.(manager);
    },
  }).pipe(Layer.provide(depsLayer)) as Layer.Layer<never, never, HttpRouter.HttpRouter>;

  const web = HttpRouter.toWebHandler(routeLayer, {
    disableLogger: options.disableLogger,
  });

  const storeProxy: SessionStoreService = {
    get: (id) => activeStore.get(id),
    set: (id, session) => activeStore.set(id, session),
    delete: (id) => activeStore.delete(id),
    size: () => activeStore.size(),
    close: (id) => activeStore.close(id),
    closeAll: () => activeStore.closeAll(),
  };

  return {
    handler: (request: Request) => web.handler(request),
    dispose: () => web.dispose(),
    store: storeProxy,
  };
};
