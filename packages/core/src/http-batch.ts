/**
 * HTTP batching -- many REST calls in one `multipart/mixed` POST.
 *
 * Google's discovery APIs (Workspace, and the GCP APIs that declare a
 * `batchPath`) accept a batch request: one POST to the API's batch endpoint
 * whose body is a `multipart/mixed` document of `application/http` parts,
 * each a complete HTTP request; the response is a `multipart/mixed`
 * document of HTTP responses, matched to requests by `Content-ID`
 * (<https://developers.google.com/workspace/calendar/api/guides/batch>).
 *
 * {@link batch} groups the operation calls it is given without touching
 * them: it runs them concurrently against a recording `HttpClient`, so each
 * call still encodes, decodes, raises its typed errors, retries and records
 * telemetry exactly as it would alone. Only the transport changes: the
 * recorded requests are sent as one POST per batch endpoint (chunked to
 * `maxBatchSize`), and every part of the reply is handed back to its call as
 * an ordinary `HttpClientResponse`.
 *
 * A protocol opts in by stamping {@link BATCH_URL_HEADER} on requests it can
 * batch -- only while {@link BatchScope} is in the calling fiber's context,
 * so the header never reaches the wire. Requests without it (or with a body
 * that is not JSON/text) pass through to the real client unbatched.
 *
 * When to send: calls issue requests at different times (credentials may
 * resolve asynchronously, a call may make several requests in sequence), so
 * a batch goes out once every call is either waiting on a response or done.
 * Each call counts as "running" until it records a request, again once its
 * response arrives, and stops counting when it ends. A call that waits
 * (retry backoff) holds the batch until it records its request or ends.
 */
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientError from "effect/http/HttpClientError";
import * as HttpClientRequest from "effect/http/HttpClientRequest";
import * as HttpClientResponse from "effect/http/HttpClientResponse";
import type * as Result from "effect/Result";
import type * as Scope from "effect/Scope";

//#region Protocol hooks

/**
 * Present in a call's context while it runs inside {@link batch}. Protocols
 * read it (`Effect.serviceOption(BatchScope)`) to decide whether to stamp
 * {@link BATCH_URL_HEADER}.
 */
export class BatchScope
  extends /*@__PURE__*/ Context.Service<BatchScope, true>()(
    "@distilled.cloud/core/http-batch/BatchScope",
  ) {}

/**
 * Request header naming the batch endpoint a request may be sent through.
 * Set by the protocol, read and removed by the batching client: it is never
 * sent.
 */
export const BATCH_URL_HEADER = "x-distilled-batch-url";

//#endregion

//#region Multipart codec

/** One request of a batch, as the codec sees it. */
export interface BatchPart {
  readonly id: string;
  readonly request: HttpClientRequest.HttpClientRequest;
  readonly url: URL;
}

/** One response part of a batch reply. */
export interface BatchResponsePart {
  /** The part's `Content-ID`, without angle brackets or `response-` prefix. */
  readonly contentId: string | undefined;
  readonly status: number;
  readonly headers: ReadonlyArray<readonly [string, string]>;
  readonly body: string;
}

const textEncoder = /*@__PURE__*/ new TextEncoder();
const textDecoder = /*@__PURE__*/ new TextDecoder();

/** The request body as text, or `undefined` for a body the codec cannot carry. */
const bodyText = (
  body: HttpClientRequest.HttpClientRequest["body"],
): { readonly text: string; readonly contentType?: string } | undefined => {
  switch (body._tag) {
    case "Empty":
      return { text: "" };
    case "Uint8Array":
      return { text: textDecoder.decode(body.body), contentType: body.contentType };
    case "Raw":
      return typeof body.body === "string"
        ? { text: body.body, contentType: body.contentType }
        : undefined;
    default:
      return undefined;
  }
};

/** Whether the batching client can carry `request` in a part. */
export const isBatchable = (request: HttpClientRequest.HttpClientRequest): boolean =>
  bodyText(request.body) !== undefined;

/**
 * Headers the outer request carries for every part (Google applies outer
 * headers to parts that do not set them); parts still carry their own copy.
 */
const OUTER_HEADERS = ["authorization", "x-goog-user-project"] as const;

/** Encode `parts` as a `multipart/mixed` body delimited by `boundary`. */
export const encodeBatch = (parts: ReadonlyArray<BatchPart>, boundary: string): string => {
  let out = "";
  for (const { id, request, url } of parts) {
    const body = bodyText(request.body) ?? { text: "" };
    out += `--${boundary}\r\nContent-Type: application/http\r\nContent-ID: <${id}>\r\n\r\n`;
    out += `${request.method} ${url.pathname}${url.search} HTTP/1.1\r\n`;
    for (const [name, value] of Object.entries(request.headers)) {
      // Body headers are rewritten below from the body itself.
      if (name === BATCH_URL_HEADER || name === "content-type" || name === "content-length") {
        continue;
      }
      out += `${name}: ${value}\r\n`;
    }
    if (body.text.length > 0) {
      out += `content-type: ${body.contentType ?? "application/json"}\r\n`;
      out += `content-length: ${textEncoder.encode(body.text).byteLength}\r\n`;
    }
    out += `\r\n${body.text}\r\n`;
  }
  return `${out}--${boundary}--\r\n`;
};

/** The `boundary` parameter of a `multipart/*` content type. */
export const boundaryOf = (contentType: string | undefined): string | undefined => {
  if (!contentType || !/^\s*multipart\//i.test(contentType)) return undefined;
  const match = /;\s*boundary=(?:"([^"]+)"|([^;\s]+))/i.exec(contentType);
  return match ? (match[1] ?? match[2]) : undefined;
};

/** Split `text` at its first blank line (CRLF or LF). */
const splitHead = (text: string): readonly [string, string] => {
  const match = /\r?\n\r?\n/.exec(text);
  return match
    ? [text.slice(0, match.index), text.slice(match.index + match[0].length)]
    : [text, ""];
};

const parseHeaderLines = (lines: ReadonlyArray<string>): Array<[string, string]> => {
  const headers: Array<[string, string]> = [];
  for (const line of lines) {
    const colon = line.indexOf(":");
    if (colon <= 0) continue;
    headers.push([line.slice(0, colon).trim().toLowerCase(), line.slice(colon + 1).trim()]);
  }
  return headers;
};

const stripContentId = (raw: string): string => raw.replace(/^<|>$/g, "").replace(/^response-/, "");

/**
 * Decode a `multipart/mixed` batch reply into its HTTP responses. Parts that
 * are not HTTP responses are skipped.
 */
export const decodeBatch = (text: string, boundary: string): Array<BatchResponsePart> => {
  const parts: Array<BatchResponsePart> = [];
  const delimiter = `--${boundary}`;
  const chunks = text.split(delimiter);
  // chunks[0] is the preamble; the closing delimiter leaves `--...` behind.
  for (const chunk of chunks.slice(1)) {
    if (chunk.startsWith("--")) break;
    const part = chunk.replace(/^[ \t]*\r?\n/, "").replace(/\r?\n$/, "");
    const [partHead, message] = splitHead(part);
    const partHeaders = parseHeaderLines(partHead.split(/\r?\n/));
    const [head, body] = splitHead(message);
    const [statusLine = "", ...headerLines] = head.split(/\r?\n/);
    const status = /^HTTP\/\d(?:\.\d)?\s+(\d{3})/.exec(statusLine.trim());
    if (!status) continue;
    const contentId = partHeaders.find(([name]) => name === "content-id")?.[1];
    parts.push({
      contentId: contentId === undefined ? undefined : stripContentId(contentId),
      status: Number(status[1]),
      headers: parseHeaderLines(headerLines),
      body,
    });
  }
  return parts;
};

//#endregion

//#region Batching client

interface Pending {
  readonly id: string;
  readonly request: HttpClientRequest.HttpClientRequest;
  readonly url: URL;
  readonly batchUrl: string;
  readonly deferred: Deferred.Deferred<
    HttpClientResponse.HttpClientResponse,
    HttpClientError.HttpClientError
  >;
  settled: boolean;
}

interface State {
  /** Calls not waiting on a response and not done (see the module comment). */
  active: number;
  pending: Array<Pending>;
  next: number;
}

/** Statuses whose `Response` must have a null body. */
const NULL_BODY = /*@__PURE__*/ new Set([101, 103, 204, 205, 304]);

const syntheticResponse = (
  request: HttpClientRequest.HttpClientRequest,
  status: number,
  headers: ReadonlyArray<readonly [string, string]>,
  body: string,
): HttpClientResponse.HttpClientResponse =>
  HttpClientResponse.fromWeb(
    request,
    new Response(NULL_BODY.has(status) ? null : body, {
      status,
      headers: headers as Array<[string, string]>,
    }),
  );

const randomToken = (): string =>
  Array.from(crypto.getRandomValues(new Uint8Array(12)), (b) =>
    b.toString(16).padStart(2, "0"),
  ).join("");

const makeBatcher = (
  client: HttpClient.HttpClient,
  scope: Scope.Scope,
  calls: number,
  maxBatchSize: number,
) => {
  const state: State = { active: calls, pending: [], next: 0 };
  const prefix = randomToken();

  const settle = (
    p: Pending,
    exit: Exit.Exit<HttpClientResponse.HttpClientResponse, HttpClientError.HttpClientError>,
  ): void => {
    if (p.settled) return;
    p.settled = true;
    // The call runs again once it has its response.
    state.active++;
    Deferred.doneUnsafe(p.deferred, exit);
  };

  const sendChunk = (chunk: ReadonlyArray<Pending>) =>
    Effect.gen(function* () {
      const first = chunk[0]!;
      const boundary = `batch_${prefix}_${state.next++}`;
      const headers: Record<string, string> = {};
      for (const name of OUTER_HEADERS) {
        const value = first.request.headers[name];
        if (value !== undefined) headers[name] = value;
      }
      const outer = HttpClientRequest.post(first.batchUrl).pipe(
        HttpClientRequest.setHeaders(headers),
        HttpClientRequest.bodyText(
          encodeBatch(chunk, boundary),
          `multipart/mixed; boundary=${boundary}`,
        ),
      );
      const exit = yield* Effect.exit(
        Effect.flatMap(client.execute(outer), (response) =>
          Effect.map(response.text, (text) => [response, text] as const),
        ),
      );
      if (Exit.isFailure(exit)) {
        for (const p of chunk) settle(p, Exit.failCause(exit.cause));
        return;
      }
      const [response, text] = exit.value;
      const replyBoundary = boundaryOf(response.headers["content-type"]);
      if (response.status >= 300 || replyBoundary === undefined) {
        // The batch as a whole failed (auth, malformed batch, too many
        // parts): every call sees the outer response as its own, so it
        // fails with the same typed error it would have alone.
        const replay = Object.entries(response.headers);
        for (const p of chunk) {
          settle(p, Exit.succeed(syntheticResponse(p.request, response.status, replay, text)));
        }
        return;
      }
      const replies = decodeBatch(text, replyBoundary);
      const byId = new Map(replies.map((r) => [r.contentId, r] as const));
      chunk.forEach((p, i) => {
        // Match by Content-ID; fall back to position for servers that omit it.
        const reply =
          byId.get(p.id) ?? (replies[i]?.contentId === undefined ? replies[i] : undefined);
        if (reply === undefined) {
          settle(
            p,
            Exit.fail(
              new HttpClientError.HttpClientError({
                reason: new HttpClientError.DecodeError({
                  request: p.request,
                  response,
                  description: `batch response has no part for Content-ID <${p.id}>`,
                }),
              }),
            ),
          );
          return;
        }
        settle(
          p,
          Exit.succeed(syntheticResponse(p.request, reply.status, reply.headers, reply.body)),
        );
      });
    }).pipe(
      // A defect while sending must not leave calls waiting forever.
      Effect.catchCause((cause) =>
        Effect.sync(() => {
          for (const p of chunk) settle(p, Exit.failCause(cause));
        }),
      ),
    );

  const send = (taken: ReadonlyArray<Pending>) => {
    const groups = new Map<string, Array<Pending>>();
    for (const p of taken) {
      const group = groups.get(p.batchUrl);
      if (group) group.push(p);
      else groups.set(p.batchUrl, [p]);
    }
    const chunks: Array<ReadonlyArray<Pending>> = [];
    for (const group of groups.values()) {
      for (let i = 0; i < group.length; i += maxBatchSize) {
        chunks.push(group.slice(i, i + maxBatchSize));
      }
    }
    return Effect.forEach(chunks, sendChunk, { discard: true });
  };

  /** Send what is pending once no call is running. */
  const maybeFlush = Effect.suspend(() => {
    if (state.active > 0 || state.pending.length === 0) return Effect.void;
    const taken = state.pending;
    state.pending = [];
    return Effect.asVoid(Effect.forkIn(send(taken), scope));
  });

  const batching = HttpClient.make((request, url) => {
    const batchUrl = request.headers[BATCH_URL_HEADER];
    if (batchUrl === undefined || !isBatchable(request)) {
      return client.execute(
        batchUrl === undefined
          ? request
          : HttpClientRequest.removeHeader(request, BATCH_URL_HEADER),
      );
    }
    return Effect.suspend(() => {
      const p: Pending = {
        id: `${prefix}+${state.next++}`,
        request,
        url,
        batchUrl,
        deferred: Deferred.makeUnsafe(),
        settled: false,
      };
      state.pending.push(p);
      state.active--;
      return Effect.andThen(maybeFlush, Deferred.await(p.deferred)).pipe(
        Effect.onInterrupt(() =>
          Effect.sync(() => {
            // Interrupted before it was sent: drop it from the batch.
            const i = state.pending.indexOf(p);
            if (i >= 0) {
              state.pending.splice(i, 1);
              state.active++;
            }
          }),
        ),
      );
    });
  });

  /** Run one call against the batching client. */
  const wrap = <A, E, R>(effect: Effect.Effect<A, E, R>): Effect.Effect<A, E, R> =>
    effect.pipe(
      Effect.provideService(HttpClient.HttpClient, batching),
      Effect.provideService(BatchScope, true),
      Effect.ensuring(
        Effect.suspend(() => {
          state.active--;
          return maybeFlush;
        }),
      ),
    ) as Effect.Effect<A, E, R>;

  return wrap;
};

//#endregion

//#region batch

export interface BatchOptions {
  /**
   * Most parts in one batch POST; larger groups are split into several
   * POSTs, sent one after another. Google caps batches at 1000 parts, and
   * several APIs lower that (Calendar documents 50, Gmail and Drive 100).
   * Default 50.
   */
  readonly maxBatchSize?: number;
  /**
   * `"default"` fails with the first call's error, like `Effect.all`: the
   * other calls are interrupted, but requests already sent still run on the
   * server.
   * `"result"` returns every call's outcome as a `Result`.
   */
  readonly mode?: "default" | "result";
}

type Calls = ReadonlyArray<Effect.Effect<any, any, any>>;

/**
 * Run `calls` concurrently, sending their requests through their APIs'
 * batch endpoints instead of one HTTP request each.
 *
 * ```ts
 * const [a, b] = yield* batch([
 *   Calendar.insertEvents({ calendarId: "primary", body: first }),
 *   Calendar.deleteEvents({ calendarId: "primary", eventId }),
 * ]);
 * ```
 *
 * Calls may be any effects, not only single operations: a call that makes
 * several requests in sequence has each one batched with whatever the other
 * calls are sending at the time. Calls to different APIs go out as one POST
 * per batch endpoint. Requests a protocol does not mark as batchable go out
 * on their own, unchanged.
 *
 * Each part counts against the API's quota like a separate request; batching
 * saves round trips, not quota. Operations captured outside the batch
 * (`const fn = yield* operation`) keep the client they captured and are not
 * batched.
 */
export const batch: {
  <const Arg extends Calls>(
    calls: Arg,
    options?: BatchOptions & { readonly mode?: "default" },
  ): Effect.Effect<
    { -readonly [K in keyof Arg]: Effect.Success<Arg[K]> },
    Effect.Error<Arg[number]>,
    Exclude<Effect.Services<Arg[number]>, BatchScope> | HttpClient.HttpClient
  >;
  <const Arg extends Calls>(
    calls: Arg,
    options: BatchOptions & { readonly mode: "result" },
  ): Effect.Effect<
    { -readonly [K in keyof Arg]: Result.Result<Effect.Success<Arg[K]>, Effect.Error<Arg[K]>> },
    never,
    Exclude<Effect.Services<Arg[number]>, BatchScope> | HttpClient.HttpClient
  >;
} = ((calls: Calls, options?: BatchOptions) =>
  Effect.scoped(
    Effect.gen(function* () {
      const client = yield* HttpClient.HttpClient;
      const scope = yield* Effect.scope;
      const maxBatchSize = Math.max(1, options?.maxBatchSize ?? 50);
      const wrap = makeBatcher(client, scope, calls.length, maxBatchSize);
      return yield* Effect.all(calls.map(wrap), {
        concurrency: "unbounded",
        mode: options?.mode ?? "default",
      });
    }),
  )) as any;

//#endregion
