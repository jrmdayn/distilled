import { boundaryOf } from "@distilled.cloud/core/http-batch";
import * as Effect from "effect/Effect";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientResponse from "effect/http/HttpClientResponse";
import * as Layer from "effect/Layer";
import * as Redacted from "effect/Redacted";
import * as Result from "effect/Result";
import { describe, expect, test } from "vitest";
import { batch } from "../src/batch.ts";
import { Credentials, fromAccessToken } from "../src/credentials.ts";
import { Unauthorized } from "../src/errors.ts";
import * as Retry from "../src/retry.ts";
import { deleteEvents, getEvents, insertEvents, NotFound } from "../src/services/calendar_v3.ts";
import { insertTasklists } from "../src/services/tasks_v1.ts";

interface InnerRequest {
  readonly contentId: string;
  readonly method: string;
  readonly path: string;
  readonly headers: Record<string, string>;
  readonly body: string;
}

interface Outer {
  readonly url: string;
  readonly headers: Record<string, string>;
  readonly parts: ReadonlyArray<InnerRequest>;
}

type Route = (req: InnerRequest) => { status: number; body?: unknown };

/** Parse a batch request the way Google's batch endpoint would. */
const parseBatchRequest = (body: string, boundary: string): InnerRequest[] =>
  body
    .split(`--${boundary}`)
    .slice(1)
    .filter((chunk) => !chunk.startsWith("--"))
    .map((chunk) => {
      const [partHead, ...rest] = chunk.trim().split("\r\n\r\n");
      const [head, ...bodyParts] = rest.join("\r\n\r\n").split("\r\n\r\n");
      const [requestLine, ...headerLines] = head.split("\r\n");
      const [method, path] = requestLine.split(" ");
      const headers = Object.fromEntries(
        headerLines.map((l) => [l.slice(0, l.indexOf(":")), l.slice(l.indexOf(":") + 1).trim()]),
      );
      const contentId = /Content-ID: <([^>]+)>/.exec(partHead)![1];
      return { contentId, method, path, headers, body: bodyParts.join("\r\n\r\n") };
    });

/**
 * A fake Google batch endpoint: records every HTTP request, answers batch
 * POSTs part by part through `route`, and plain requests with `plain`.
 */
const fakeGoogle = (
  route: Route,
  options: {
    reverse?: boolean;
    outer?: { status: number; body: unknown };
    plain?: { status: number; body: unknown };
  } = {},
) => {
  const batches: Outer[] = [];
  const plain: Array<{ url: string; headers: Record<string, string> }> = [];
  const layer = Layer.succeed(
    HttpClient.HttpClient,
    HttpClient.make((request, url) =>
      Effect.sync(() => {
        const headers = { ...request.headers };
        const body =
          request.body._tag === "Uint8Array"
            ? new TextDecoder().decode(request.body.body)
            : undefined;
        const boundary =
          request.body._tag === "Uint8Array" ? boundaryOf(request.body.contentType) : undefined;
        if (boundary === undefined || body === undefined) {
          plain.push({ url: url.href, headers });
          const reply = options.plain ?? { status: 200, body: {} };
          return HttpClientResponse.fromWeb(
            request,
            new Response(JSON.stringify(reply.body), { status: reply.status }),
          );
        }
        const parts = parseBatchRequest(body, boundary);
        batches.push({ url: url.href, headers, parts });
        if (options.outer) {
          return HttpClientResponse.fromWeb(
            request,
            new Response(JSON.stringify(options.outer.body), {
              status: options.outer.status,
              headers: { "content-type": "application/json" },
            }),
          );
        }
        const ordered = options.reverse ? [...parts].reverse() : parts;
        const replyBoundary = "batch_reply";
        let reply = "";
        for (const part of ordered) {
          const { status, body: payload } = route(part);
          const text = payload === undefined ? "" : JSON.stringify(payload);
          reply +=
            `--${replyBoundary}\r\nContent-Type: application/http\r\n` +
            `Content-ID: <response-${part.contentId}>\r\n\r\n` +
            `HTTP/1.1 ${status} X\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n` +
            `${text}\r\n`;
        }
        reply += `--${replyBoundary}--\r\n`;
        return HttpClientResponse.fromWeb(
          request,
          new Response(reply, {
            status: 200,
            headers: { "content-type": `multipart/mixed; boundary=${replyBoundary}` },
          }),
        );
      }),
    ),
  );
  return { batches, plain, layer };
};

const token = fromAccessToken({ accessToken: Redacted.make("ya29.batch") });

const run = <A, E>(
  program: Effect.Effect<A, E, Credentials | HttpClient.HttpClient>,
  http: Layer.Layer<HttpClient.HttpClient>,
) => Effect.runPromise(program.pipe(Retry.none, Effect.provide(token), Effect.provide(http)));

/** Echo the event id from the path back as the resource. */
const echo: Route = (req) => ({
  status: 200,
  body: { id: req.path.split("/").pop(), method: req.method },
});

describe("Batch.batch", () => {
  test("sends calls to one API as a single multipart POST to its batch endpoint", async () => {
    const google = fakeGoogle(echo);
    const [a, b] = await run(
      batch([
        getEvents({ calendarId: "primary", eventId: "e1" }),
        getEvents({ calendarId: "team@x.com", eventId: "e2" }),
      ]),
      google.layer,
    );
    expect(a).toMatchObject({ id: "e1" });
    expect(b).toMatchObject({ id: "e2" });

    expect(google.plain).toEqual([]);
    expect(google.batches).toHaveLength(1);
    const [outer] = google.batches;
    expect(outer.url).toBe("https://www.googleapis.com/batch/calendar/v3");
    expect(outer.headers.authorization).toBe("Bearer ya29.batch");
    expect(outer.parts.map((p) => `${p.method} ${p.path}`)).toEqual([
      "GET /calendar/v3/calendars/primary/events/e1",
      "GET /calendar/v3/calendars/team%40x.com/events/e2",
    ]);
    expect(outer.parts[0].headers.authorization).toBe("Bearer ya29.batch");
  });

  test("never sends the batch-url marker header", async () => {
    const google = fakeGoogle(echo);
    await run(
      batch([getEvents({ calendarId: "primary", eventId: "e1" })]).pipe(
        Effect.andThen(getEvents({ calendarId: "primary", eventId: "e2" })),
      ),
      google.layer,
    );
    expect(google.batches[0].parts[0].headers).not.toHaveProperty("x-distilled-batch-url");
    expect(google.batches[0].headers).not.toHaveProperty("x-distilled-batch-url");
    // The call outside the batch goes out on its own, unmarked.
    expect(google.plain).toHaveLength(1);
    expect(google.plain[0].headers).not.toHaveProperty("x-distilled-batch-url");
  });

  test("carries JSON request bodies with their content type", async () => {
    const google = fakeGoogle(() => ({ status: 200, body: { id: "new" } }));
    await run(
      batch([insertEvents({ calendarId: "primary", body: { summary: "Standup" } })]),
      google.layer,
    );
    const [part] = google.batches[0].parts;
    expect(part.method).toBe("POST");
    expect(part.headers["content-type"]).toBe("application/json");
    expect(JSON.parse(part.body)).toEqual({ summary: "Standup" });
  });

  test("matches replies to calls by Content-ID, not position", async () => {
    const google = fakeGoogle(echo, { reverse: true });
    const results = await run(
      batch([
        getEvents({ calendarId: "c", eventId: "1" }),
        getEvents({ calendarId: "c", eventId: "2" }),
        getEvents({ calendarId: "c", eventId: "3" }),
      ]),
      google.layer,
    );
    expect(results.map((r) => r.id)).toEqual(["1", "2", "3"]);
  });

  test("a failed part fails only its own call, with its typed error", async () => {
    const google = fakeGoogle((req) =>
      req.path.endsWith("/missing")
        ? { status: 404, body: { error: { code: 404, message: "Not Found", status: "NOT_FOUND" } } }
        : { status: 204 },
    );
    const [ok, missing] = await run(
      batch(
        [
          deleteEvents({ calendarId: "c", eventId: "there" }),
          deleteEvents({ calendarId: "c", eventId: "missing" }),
        ],
        { mode: "result" },
      ),
      google.layer,
    );
    expect(Result.isSuccess(ok)).toBe(true);
    expect(Result.isFailure(missing)).toBe(true);
    const error = Result.isFailure(missing) ? missing.failure : undefined;
    // Workspace errors dispatch by status and match the per-service class by tag.
    expect(error).toMatchObject({ _tag: NotFound.name, message: "Not Found", status: "NOT_FOUND" });
  });

  test("default mode fails with the call's typed error", async () => {
    const google = fakeGoogle(() => ({
      status: 404,
      body: { error: { code: 404, message: "Not Found" } },
    }));
    const error = await run(
      batch([getEvents({ calendarId: "c", eventId: "x" })]).pipe(Effect.flip),
      google.layer,
    );
    expect(error).toMatchObject({ _tag: NotFound.name });
  });

  test("a failed batch POST fails every call with the outer response's error", async () => {
    const google = fakeGoogle(echo, {
      outer: { status: 401, body: { error: { code: 401, message: "Invalid Credentials" } } },
    });
    const results = await run(
      batch(
        [
          getEvents({ calendarId: "c", eventId: "1" }),
          getEvents({ calendarId: "c", eventId: "2" }),
        ],
        { mode: "result" },
      ),
      google.layer,
    );
    for (const r of results) {
      expect(Result.isFailure(r)).toBe(true);
      if (Result.isFailure(r)) {
        expect(r.failure).toMatchObject({
          _tag: Unauthorized.name,
          message: "Invalid Credentials",
        });
      }
    }
  });

  test("calls to different APIs go to their own batch endpoints", async () => {
    const google = fakeGoogle(() => ({ status: 200, body: { id: "x" } }));
    await run(
      batch([
        getEvents({ calendarId: "c", eventId: "1" }),
        insertTasklists({ body: { title: "Groceries" } }),
        getEvents({ calendarId: "c", eventId: "2" }),
      ]),
      google.layer,
    );
    expect(google.batches.map((b) => [b.url, b.parts.length])).toEqual([
      ["https://www.googleapis.com/batch/calendar/v3", 2],
      ["https://tasks.googleapis.com/batch", 1],
    ]);
    expect(google.batches[1].parts[0].path).toBe("/tasks/v1/users/@me/lists");
  });

  test("splits a group larger than maxBatchSize into several POSTs", async () => {
    const google = fakeGoogle(echo);
    const ids = ["1", "2", "3", "4", "5"];
    const results = await run(
      batch(
        ids.map((eventId) => getEvents({ calendarId: "c", eventId })),
        { maxBatchSize: 2 },
      ),
      google.layer,
    );
    expect(results.map((r) => r.id)).toEqual(ids);
    expect(google.batches.map((b) => b.parts.length)).toEqual([2, 2, 1]);
  });

  test("a call that makes requests in sequence joins one batch per step", async () => {
    const google = fakeGoogle(echo);
    const [chained, single] = await run(
      batch([
        Effect.gen(function* () {
          const first = yield* getEvents({ calendarId: "c", eventId: "a" });
          return yield* getEvents({ calendarId: "c", eventId: `${first.id}-next` });
        }),
        getEvents({ calendarId: "c", eventId: "b" }),
      ]),
      google.layer,
    );
    expect(chained.id).toBe("a-next");
    expect(single.id).toBe("b");
    expect(google.batches.map((b) => b.parts.map((p) => p.path.split("/").pop()))).toEqual([
      ["a", "b"],
      ["a-next"],
    ]);
  });

  test("a part retried under the operation's policy goes out in the next batch", async () => {
    let attempts = 0;
    const google = fakeGoogle((req) => {
      if (req.path.endsWith("/flaky") && attempts++ === 0) {
        return { status: 503, body: { error: { code: 503, message: "Backend Error" } } };
      }
      return echo(req);
    });
    const [flaky, steady] = await Effect.runPromise(
      batch([
        getEvents({ calendarId: "c", eventId: "flaky" }),
        getEvents({ calendarId: "c", eventId: "steady" }),
      ]).pipe(
        Retry.policy({
          while: () => true,
          backoff: { baseMs: 0, factor: 1, capMs: 0, maxRetries: 2 },
        }),
        Effect.provide(token),
        Effect.provide(google.layer),
      ),
    );
    expect([flaky.id, steady.id]).toEqual(["flaky", "steady"]);
    expect(google.batches.map((b) => b.parts.length)).toEqual([2, 1]);
  });

  test("calls that make no request do not hold up the batch", async () => {
    const google = fakeGoogle(echo);
    const results = await run(
      batch(
        [
          Effect.fail("nope" as const),
          Effect.succeed(1),
          getEvents({ calendarId: "c", eventId: "1" }),
        ],
        { mode: "result" },
      ),
      google.layer,
    );
    expect(Result.isFailure(results[0])).toBe(true);
    expect(results[1]).toEqual(Result.succeed(1));
    expect(Result.isSuccess(results[2])).toBe(true);
    expect(google.batches).toHaveLength(1);
  });
});
