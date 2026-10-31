import * as Effect from "effect/Effect";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";
import * as HttpClientResponse from "effect/http/HttpClientResponse";
import * as Layer from "effect/Layer";
import { describe, expect, test } from "vitest";
import {
  BATCH_URL_HEADER,
  batch,
  boundaryOf,
  decodeBatch,
  encodeBatch,
} from "../src/http-batch.ts";

describe("boundaryOf", () => {
  test("reads plain and quoted boundaries of multipart types only", () => {
    expect(boundaryOf("multipart/mixed; boundary=batch_abc")).toBe("batch_abc");
    expect(boundaryOf('multipart/mixed; charset=utf-8; boundary="a b"')).toBe("a b");
    expect(boundaryOf("application/json")).toBeUndefined();
    expect(boundaryOf(undefined)).toBeUndefined();
  });
});

describe("encodeBatch", () => {
  test("writes one application/http part per request", () => {
    const get = HttpClientRequest.get("https://api.example/v1/things/1?fields=id").pipe(
      HttpClientRequest.setHeaders({ authorization: "Bearer t", [BATCH_URL_HEADER]: "x" }),
    );
    const post = HttpClientRequest.post("https://api.example/v1/things").pipe(
      HttpClientRequest.bodyText('{"name":"é"}', "application/json"),
    );
    const body = encodeBatch(
      [
        { id: "a", request: get, url: new URL(get.url) },
        { id: "b", request: post, url: new URL(post.url) },
      ],
      "B",
    );
    expect(body).toBe(
      [
        "--B",
        "Content-Type: application/http",
        "Content-ID: <a>",
        "",
        "GET /v1/things/1?fields=id HTTP/1.1",
        "authorization: Bearer t",
        "",
        "",
        "--B",
        "Content-Type: application/http",
        "Content-ID: <b>",
        "",
        "POST /v1/things HTTP/1.1",
        "content-type: application/json",
        // byte length, not string length
        "content-length: 13",
        "",
        '{"name":"é"}',
        "--B--",
        "",
      ].join("\r\n"),
    );
  });
});

describe("decodeBatch", () => {
  test("parses CRLF replies with a preamble, Content-IDs and empty bodies", () => {
    const text = [
      "preamble",
      "--R",
      "Content-Type: application/http",
      "Content-ID: <response-a>",
      "",
      "HTTP/1.1 200 OK",
      "Content-Type: application/json",
      'ETag: "1"',
      "",
      '{"id":"a"}',
      "--R",
      "Content-Type: application/http",
      "Content-ID: <response-b>",
      "",
      "HTTP/1.1 204 No Content",
      "",
      "",
      "--R--",
      "",
    ].join("\r\n");
    expect(decodeBatch(text, "R")).toEqual([
      {
        contentId: "a",
        status: 200,
        headers: [
          ["content-type", "application/json"],
          ["etag", '"1"'],
        ],
        body: '{"id":"a"}',
      },
      { contentId: "b", status: 204, headers: [], body: "" },
    ]);
  });

  test("accepts bare LF line endings and parts without Content-ID", () => {
    const text = "--R\nContent-Type: application/http\n\nHTTP/1.1 404 Not Found\n\n{}\n--R--\n";
    expect(decodeBatch(text, "R")).toEqual([
      { contentId: undefined, status: 404, headers: [], body: "{}" },
    ]);
  });
});

describe("batch", () => {
  test("passes unmarked requests through to the real client", async () => {
    const seen: string[] = [];
    const layer = Layer.succeed(
      HttpClient.HttpClient,
      HttpClient.make((request, url) =>
        Effect.sync(() => {
          seen.push(`${request.method} ${url.href}`);
          return HttpClientResponse.fromWeb(request, new Response("ok"));
        }),
      ),
    );
    const call = Effect.flatMap(HttpClient.HttpClient, (client) =>
      Effect.flatMap(client.get("https://api.example/plain"), (r) => r.text),
    );
    const result = await Effect.runPromise(batch([call, call]).pipe(Effect.provide(layer)));
    expect(result).toEqual(["ok", "ok"]);
    expect(seen).toEqual(["GET https://api.example/plain", "GET https://api.example/plain"]);
  });

  test("an interrupted call's unsent request is dropped from the batch", async () => {
    const posts: string[] = [];
    const layer = Layer.succeed(
      HttpClient.HttpClient,
      HttpClient.make((request) =>
        Effect.sync(() => {
          const body =
            request.body._tag === "Uint8Array" ? new TextDecoder().decode(request.body.body) : "";
          posts.push(body);
          const ids = [...body.matchAll(/Content-ID: <([^>]+)>/g)].map((m) => m[1]);
          const reply =
            ids
              .map(
                (id) =>
                  `--R\r\nContent-Type: application/http\r\nContent-ID: <response-${id}>\r\n\r\nHTTP/1.1 200 OK\r\n\r\n"${id}"\r\n`,
              )
              .join("") + "--R--\r\n";
          return HttpClientResponse.fromWeb(
            request,
            new Response(reply, { headers: { "content-type": "multipart/mixed; boundary=R" } }),
          );
        }),
      ),
    );
    const marked = (path: string) =>
      Effect.flatMap(HttpClient.HttpClient, (client) =>
        client.execute(
          HttpClientRequest.get(`https://api.example${path}`).pipe(
            HttpClientRequest.setHeader(BATCH_URL_HEADER, "https://api.example/batch"),
          ),
        ),
      );
    // `slow` keeps the batch open while `doomed` records its request and is
    // then interrupted by its timeout, before anything is sent.
    const doomed = marked("/doomed").pipe(Effect.timeout("1 millis"), Effect.option);
    const slow = Effect.andThen(Effect.sleep("20 millis"), marked("/kept"));
    await Effect.runPromise(batch([doomed, slow]).pipe(Effect.provide(layer)));
    expect(posts).toHaveLength(1);
    expect(posts[0]).toContain("GET /kept HTTP/1.1");
    expect(posts[0]).not.toContain("/doomed");
  });
});
