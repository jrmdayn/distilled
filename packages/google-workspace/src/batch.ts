/**
 * Google Workspace HTTP batching -- hand-written.
 *
 * `batch([...calls])` runs Workspace operation calls concurrently and sends
 * their requests through each API's batch endpoint (`rootUrl + batchPath`
 * from its discovery document, baked into every operation's `T.Http`
 * trait as `batchUrl`) -- one `multipart/mixed` POST per API instead of one
 * request per call. Every call still decodes, fails with its typed errors
 * and retries as it would alone.
 *
 * ```ts
 * import * as Batch from "@distilled.cloud/google-workspace/Batch";
 * import { deleteEvents, insertEvents } from "@distilled.cloud/google-workspace/calendar_v3";
 *
 * const [created] = yield* Batch.batch([
 *   insertEvents({ calendarId: "primary", body: event }),
 *   deleteEvents({ calendarId: "primary", eventId: stale }),
 * ]);
 * ```
 *
 * See `@distilled.cloud/core/http-batch` for how calls are grouped.
 */
export { batch, type BatchOptions } from "@distilled.cloud/core/http-batch";
