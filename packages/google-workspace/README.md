# @distilled.cloud/google-workspace

Effect-native SDK for [google-workspace](https://www.npmjs.com/package/@distilled.cloud/google-workspace).

## Installation

```bash
npm install @distilled.cloud/google-workspace effect
```

## Quick start

```ts
import { Effect, Layer } from "effect";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as GoogleWorkspace from "@distilled.cloud/google-workspace";

const program = Effect.gen(function* () {
  const result = yield* GoogleWorkspace.admin_reports_v1.listActivities({});
  return result;
});

const Live = Layer.mergeAll(
  FetchHttpClient.layer,
  GoogleWorkspace.CredentialsFromEnv,
  GoogleWorkspace.GoogleWorkspaceProtocol,
);

program.pipe(Effect.provide(Live), Effect.runPromise);
```

## Auth

Required: `GOOGLE_ACCESS_TOKEN`, `GOOGLE_PROJECT_ID`.

## Batching

`Batch.batch` runs calls concurrently and sends them through each API's
[batch endpoint](https://developers.google.com/workspace/calendar/api/guides/batch)
as one `multipart/mixed` request instead of one request per call. Each call
still returns its own result and fails with its own typed error.

```ts
import { Effect } from "effect";
import * as Batch from "@distilled.cloud/google-workspace/Batch";
import { deleteEvents, insertEvents } from "@distilled.cloud/google-workspace/calendar_v3";

const program = Effect.gen(function* () {
  const [created] = yield* Batch.batch([
    insertEvents({ calendarId: "primary", body: { summary: "Standup" } }),
    deleteEvents({ calendarId: "primary", eventId: "stale-event-id" }),
  ]);
  return created;
});
```

- Calls to different APIs go out as one request per API. A call that makes
  several requests in sequence has each one batched with whatever the other
  calls send at the same time.
- Groups larger than `maxBatchSize` (default 50, the Calendar limit) are
  split into several batch requests.
- `{ mode: "result" }` returns every call's outcome as a `Result` instead of
  failing with the first error.
- Every part still counts against the API's quota. Batching saves round
  trips, not quota.
