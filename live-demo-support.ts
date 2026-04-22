import { startPrismaDevServer } from "@prisma/dev";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { Sql } from "postgres";
import postgres from "postgres";

import {
  isPrismaWalChangeEvent,
  subscribeToWalStream,
  waitForWalStream,
  type WalSubscription,
} from "./src/subscribe";

type SettleMode = "flush";

export type TemplateEncoding = "int64" | "string";

export interface TemplateFieldDecl {
  encoding: TemplateEncoding;
  name: string;
}

export interface TemplateDecl {
  entity: string;
  fields: TemplateFieldDecl[];
}

export interface TouchMetaResponse {
  activeTemplates: number;
  cursor: string;
  lagSourceOffsets: number;
  settled?: boolean;
  touchMode: string;
}

export interface TouchWaitResponse {
  cursor?: string;
  effectiveWaitKind?: string;
  error?: {
    code: string;
    message: string;
  };
  stale?: boolean;
  touched?: boolean;
}

export interface LiveSubscription {
  exact?: boolean;
  interestMode?: "coarse" | "fine";
  keys: string[];
  templateIdsUsed?: string[];
}

export interface QuerySnapshot<T> {
  cursor: string;
  result: T;
  runCount: number;
  subscription: LiveSubscription;
}

export interface WalMirror {
  forwardedChangeCount(): number;
  waitForForwardedChangeCount(target: number, timeoutMs?: number): Promise<void>;
  waitForIdle(timeoutMs?: number, idleMs?: number): Promise<void>;
}

export interface MirroredLiveRuntime {
  bundledStreamsServerUrl: string;
  bundledWalStreamUrl: string;
  databaseUrl: string;
  liveServerUrl: string;
  liveStreamUrl: string;
  sql: Sql;
  walMirror: WalMirror;
  close(): Promise<void>;
}

interface LocalDurableStreamsServer {
  close(): Promise<void>;
  exports: {
    http: {
      port: number;
      url: string;
    };
    name: string;
    pid: number;
    sqlite: {
      path: string;
    };
  };
}

const LIVE_STREAM_NAME = "prisma-wal";
const STREAM_READY_TIMEOUT_MS = 15_000;
const TEMPLATE_INACTIVITY_TTL_MS = 5 * 60_000;
const VERIFY_WAIT_TIMEOUT_MS = 500;

export async function startMirroredLiveRuntime(args: {
  name: string;
}): Promise<MirroredLiveRuntime> {
  const prismaDevServer = await startPrismaDevServer({
    name: args.name,
  });
  const databaseUrl = prismaDevServer.database.connectionString;
  const bundledStreamsServerUrl = prismaDevServer.experimental.streams.serverUrl;
  const bundledWalStreamUrl = prismaDevServer.experimental.streams.url;
  const sql = postgres(databaseUrl, { max: 1 });

  const previousLocalDataRoot = process.env.DS_LOCAL_DATA_ROOT;
  const localDataRoot = mkdtempSync(join(tmpdir(), "prisma-live-exact-"));
  process.env.DS_LOCAL_DATA_ROOT = localDataRoot;

  let localServer: LocalDurableStreamsServer | null = null;
  let walMirror: ReturnType<typeof createWalMirror> | null = null;

  try {
    await waitForWalStream(bundledStreamsServerUrl, STREAM_READY_TIMEOUT_MS);
    localServer = await startLocalStreamsServer({
      name: `${args.name}-exact`,
    });

    const liveServerUrl = localServer.exports.http.url;
    const liveStreamUrl = new URL(
      `v1/stream/${encodeURIComponent(LIVE_STREAM_NAME)}`,
      withTrailingSlash(liveServerUrl),
    ).toString();

    await ensureLiveStream(liveServerUrl, LIVE_STREAM_NAME);
    walMirror = createWalMirror({
      liveStreamUrl,
      sourceStreamsServerUrl: bundledStreamsServerUrl,
    });
    await walMirror.start();

    return {
      bundledStreamsServerUrl,
      bundledWalStreamUrl,
      databaseUrl,
      liveServerUrl,
      liveStreamUrl,
      sql,
      walMirror,
      async close(): Promise<void> {
        try {
          await cleanupAll([
            async () => {
              if (walMirror) {
                await walMirror.close();
              }
            },
            () => sql.end({ timeout: 5 }),
            async () => {
              if (localServer) {
                await localServer.close();
              }
            },
            () => prismaDevServer.close(),
          ]);
        } finally {
          restoreLocalDataRoot(previousLocalDataRoot);
          rmSync(localDataRoot, { force: true, recursive: true });
        }
      },
    };
  } catch (error) {
    try {
      await cleanupAll([
        async () => {
          if (walMirror) {
            await walMirror.close();
          }
        },
        () => sql.end({ timeout: 5 }),
        async () => {
          if (localServer) {
            await localServer.close();
          }
        },
        () => prismaDevServer.close(),
      ]);
    } finally {
      restoreLocalDataRoot(previousLocalDataRoot);
      rmSync(localDataRoot, { force: true, recursive: true });
    }

    throw error;
  }
}

export function logMirroredRuntimeDetails(args: {
  bundledStreamsServerUrl: string;
  bundledWalStreamUrl: string;
  databaseUrl: string;
  liveServerUrl: string;
  liveStreamUrl: string;
}): void {
  console.log("[demo] prisma dev runtime is ready");
  console.log(`[demo] postgres url: ${args.databaseUrl}`);
  console.log(
    `[demo] bundled streams server url: ${args.bundledStreamsServerUrl}`,
  );
  console.log(`[demo] bundled wal stream url: ${args.bundledWalStreamUrl}`);
  console.log(`[demo] exact live server url: ${args.liveServerUrl}`);
  console.log(`[demo] exact live stream url: ${args.liveStreamUrl}`);
  console.log("");
}

export async function createSchema(sql: Sql): Promise<void> {
  console.log("[db] creating schema");

  await sql.unsafe(`drop table if exists message cascade`);
  await sql.unsafe(`drop table if exists channel cascade`);

  await sql.unsafe(`
    create table channel (
      id integer primary key generated by default as identity,
      name text not null
    )
  `);

  await sql.unsafe(`
    create table message (
      id integer primary key generated by default as identity,
      "channelId" integer not null references channel(id) on delete cascade,
      text text not null,
      author text not null,
      "createdAt" timestamptz not null default now()
    )
  `);
}

export async function activateTemplates(
  streamUrl: string,
  templates: TemplateDecl[],
): Promise<void> {
  const response = await fetch(`${streamUrl}/touch/templates/activate`, {
    method: "POST",
    headers: {
      "content-type": "application/json",
    },
    body: JSON.stringify({
      inactivityTtlMs: TEMPLATE_INACTIVITY_TTL_MS,
      templates,
    }),
  });

  if (!response.ok) {
    throw new Error(
      `[live] failed to activate templates: ${response.status} ${await response.text()}`,
    );
  }

  const payload = (await response.json()) as {
    activated?: Array<{ templateId?: string }>;
  };
  const activatedTemplateIds = (payload.activated ?? [])
    .map((record) => record.templateId)
    .filter((templateId): templateId is string => typeof templateId === "string");

  console.log(
    `[live] activated ${activatedTemplateIds.length} template(s): ${activatedTemplateIds.join(", ")}`,
  );
}

export async function getTouchMeta(
  streamUrl: string,
  args?: {
    settle?: SettleMode;
    timeoutMs?: number;
  },
): Promise<TouchMetaResponse> {
  const url = new URL(`${streamUrl}/touch/meta`);
  if (args?.settle) {
    url.searchParams.set("settle", args.settle);
  }
  if (typeof args?.timeoutMs === "number" && Number.isFinite(args.timeoutMs)) {
    url.searchParams.set(
      "timeoutMs",
      String(Math.max(0, Math.floor(args.timeoutMs))),
    );
  }

  const response = await fetch(url);

  if (!response.ok) {
    throw new Error(
      `[live] failed to read touch/meta: ${response.status} ${await response.text()}`,
    );
  }

  return (await response.json()) as TouchMetaResponse;
}

export async function settleTouch(streamUrl: string): Promise<void> {
  await getTouchMeta(streamUrl, {
    settle: "flush",
    timeoutMs: STREAM_READY_TIMEOUT_MS,
  });
}

export async function waitForTouch(
  streamUrl: string,
  args: {
    cursor: string;
    exact?: boolean;
    interestMode?: "coarse" | "fine";
    keys: string[];
    templateIdsUsed?: string[];
    timeoutMs: number;
  },
): Promise<TouchWaitResponse> {
  const response = await fetch(`${streamUrl}/touch/wait`, {
    method: "POST",
    headers: {
      "content-type": "application/json",
    },
    body: JSON.stringify(args),
  });

  if (!response.ok) {
    throw new Error(
      `[live] touch/wait failed: ${response.status} ${await response.text()}`,
    );
  }

  return (await response.json()) as TouchWaitResponse;
}

export async function captureQuerySnapshot<T>(args: {
  reason: string;
  runCount: number;
  runQuery(): Promise<T>;
  formatResult(result: T): string[];
  streamUrl: string;
  subscription: LiveSubscription;
}): Promise<QuerySnapshot<T>> {
  await primeSubscription(args.streamUrl, args.subscription);
  const touchMeta = await getTouchMeta(args.streamUrl, {
    settle: "flush",
    timeoutMs: STREAM_READY_TIMEOUT_MS,
  });
  const result = await args.runQuery();
  const runCount = args.runCount + 1;

  console.log("");
  console.log(`[query] run #${runCount} (${args.reason})`);
  for (const line of args.formatResult(result)) {
    console.log(`[query] ${line}`);
  }

  return {
    cursor: touchMeta.cursor,
    result,
    runCount,
    subscription: args.subscription,
  };
}

export async function expectNoRelevantChange<T>(args: {
  label: string;
  mutate(): Promise<void>;
  expectedMirroredChanges: number;
  snapshot: QuerySnapshot<T>;
  streamUrl: string;
  walMirror: WalMirror;
}): Promise<QuerySnapshot<T>> {
  console.log("");
  console.log(`[step] ${args.label}`);

  await args.walMirror.waitForIdle();
  const beforeChangeCount = args.walMirror.forwardedChangeCount();
  await args.mutate();
  await args.walMirror.waitForForwardedChangeCount(
    beforeChangeCount + args.expectedMirroredChanges,
  );
  await settleTouch(args.streamUrl);

  const wait = await waitForTouch(args.streamUrl, {
    cursor: args.snapshot.cursor,
    exact: args.snapshot.subscription.exact,
    interestMode: args.snapshot.subscription.interestMode,
    keys: args.snapshot.subscription.keys,
    templateIdsUsed: args.snapshot.subscription.templateIdsUsed,
    timeoutMs: VERIFY_WAIT_TIMEOUT_MS,
  });

  if (wait.stale) {
    throw new Error(
      `[live] expected a quiet timeout after "${args.label}", but the cursor went stale: ${wait.error?.message ?? "unknown error"}`,
    );
  }
  if (wait.touched) {
    throw new Error(
      `[live] expected "${args.label}" to stay irrelevant, but the exact wait woke anyway.`,
    );
  }

  console.log(
    `[live] ignored "${args.label}" as expected; effectiveWaitKind=${wait.effectiveWaitKind ?? "unknown"} and the query did not rerun.`,
  );

  return {
    ...args.snapshot,
    cursor: requireTouchCursor(wait, args.snapshot.cursor),
  };
}

export async function expectRelevantChange<T>(args: {
  label: string;
  mutate(): Promise<void>;
  expectedMirroredChanges: number;
  snapshot: QuerySnapshot<T>;
  streamUrl: string;
  walMirror: WalMirror;
  runQuery(): Promise<T>;
  formatResult(result: T): string[];
  resultsEqual(left: T, right: T): boolean;
}): Promise<QuerySnapshot<T>> {
  console.log("");
  console.log(`[step] ${args.label}`);

  await args.walMirror.waitForIdle();
  const beforeChangeCount = args.walMirror.forwardedChangeCount();
  await args.mutate();
  await args.walMirror.waitForForwardedChangeCount(
    beforeChangeCount + args.expectedMirroredChanges,
  );
  await settleTouch(args.streamUrl);

  const wait = await waitForTouch(args.streamUrl, {
    cursor: args.snapshot.cursor,
    exact: args.snapshot.subscription.exact,
    interestMode: args.snapshot.subscription.interestMode,
    keys: args.snapshot.subscription.keys,
    templateIdsUsed: args.snapshot.subscription.templateIdsUsed,
    timeoutMs: VERIFY_WAIT_TIMEOUT_MS,
  });

  if (wait.stale) {
    throw new Error(
      `[live] expected "${args.label}" to wake the query, but the cursor went stale: ${wait.error?.message ?? "unknown error"}`,
    );
  }
  if (!wait.touched) {
    throw new Error(
      `[live] expected "${args.label}" to wake the query, but the exact wait stayed quiet.`,
    );
  }

  console.log(
    `[live] "${args.label}" woke the query; effectiveWaitKind=${wait.effectiveWaitKind ?? "unknown"}. Rerunning...`,
  );

  const rerunSnapshot = await captureQuerySnapshot({
    reason: args.label,
    runCount: args.snapshot.runCount,
    runQuery: args.runQuery,
    formatResult: args.formatResult,
    streamUrl: args.streamUrl,
    subscription: args.snapshot.subscription,
  });

  if (args.resultsEqual(rerunSnapshot.result, args.snapshot.result)) {
    throw new Error(
      `[live] expected "${args.label}" to change the SQL result, but the rerun result was unchanged.`,
    );
  }

  return rerunSnapshot;
}

export function getSortedFieldNames(fields: TemplateFieldDecl[]): string[] {
  return [...fields].map((field) => field.name).sort();
}

export function encodeInt64TemplateArg(value: number | string | bigint): string {
  if (typeof value === "bigint") {
    return value.toString();
  }

  if (typeof value === "number") {
    if (!Number.isInteger(value)) {
      throw new Error(
        `[live] int64 template argument must be an integer, received ${value}.`,
      );
    }

    return String(value);
  }

  const normalized = value.trim();
  if (!/^-?(0|[1-9][0-9]*)$/.test(normalized)) {
    throw new Error(
      `[live] int64 template argument must be an integer string, received ${JSON.stringify(value)}.`,
    );
  }

  return normalized;
}

export function encodeStringTemplateArg(value: string): string {
  return value;
}

export function templateIdFor(
  entity: string,
  fieldNamesSorted: string[],
): string {
  const parts: Uint8Array[] = [utf8("tpl\0"), utf8(entity), utf8("\0")];

  for (let index = 0; index < fieldNamesSorted.length; index += 1) {
    if (index > 0) {
      parts.push(utf8("\0"));
    }
    parts.push(utf8(fieldNamesSorted[index]));
  }

  return xxh3Hex(concatBytes(parts));
}

export function tableKeyFor(entity: string): string {
  return xxh3Hex(concatBytes([utf8("tbl\0"), utf8(entity)]));
}

export function membershipKeyFor(
  templateIdHex16: string,
  encodedArgs: string[],
): string {
  const templateBytes = encodeU64Be(BigInt(`0x${templateIdHex16}`));
  const parts: Uint8Array[] = [utf8("mem\0"), templateBytes];

  for (const encodedArg of encodedArgs) {
    parts.push(utf8("\0"));
    parts.push(utf8(encodedArg));
  }

  return xxh3Hex(concatBytes(parts));
}

export function projectedFieldKeyFor(
  templateIdHex16: string,
  fieldName: string,
  encodedArgs: string[],
): string {
  const templateBytes = encodeU64Be(BigInt(`0x${templateIdHex16}`));
  const parts: Uint8Array[] = [
    utf8("fld\0"),
    templateBytes,
    utf8("\0"),
    utf8(fieldName),
  ];

  for (const encodedArg of encodedArgs) {
    parts.push(utf8("\0"));
    parts.push(utf8(encodedArg));
  }

  return xxh3Hex(concatBytes(parts));
}

export function watchKeyFor(
  templateIdHex16: string,
  encodedArgs: string[],
): string {
  const templateBytes = encodeU64Be(BigInt(`0x${templateIdHex16}`));
  const parts: Uint8Array[] = [utf8("key\0"), templateBytes];

  for (const encodedArg of encodedArgs) {
    parts.push(utf8("\0"));
    parts.push(utf8(encodedArg));
  }

  return xxh3Hex(concatBytes(parts));
}

export function requireTouchCursor(
  wait: TouchWaitResponse,
  fallbackCursor: string,
): string {
  return typeof wait.cursor === "string" && wait.cursor.length > 0
    ? wait.cursor
    : fallbackCursor;
}

export async function cleanupAll(
  cleanupCallbacks: Array<() => Promise<void> | void>,
): Promise<void> {
  const results = await Promise.allSettled(
    cleanupCallbacks.map((cleanup) => Promise.resolve().then(cleanup)),
  );
  const errors = results
    .filter((result): result is PromiseRejectedResult => result.status === "rejected")
    .map((result) => result.reason);

  if (errors.length > 0) {
    throw new AggregateError(errors, "Failed to clean up demo resources.");
  }
}

function createWalMirror(args: {
  liveStreamUrl: string;
  sourceStreamsServerUrl: string;
}): {
  close(): Promise<void>;
  forwardedChangeCount(): number;
  start(): Promise<void>;
  waitForForwardedChangeCount(target: number, timeoutMs?: number): Promise<void>;
  waitForIdle(timeoutMs?: number, idleMs?: number): Promise<void>;
} {
  let failure: Error | null = null;
  let forwardedChangeCount = 0;
  let lastForwardedAt = Date.now();
  let queue: Promise<void> = Promise.resolve();
  let subscription: WalSubscription | null = null;
  const ready = createDeferred<void>();
  let hasReceivedBatch = false;

  return {
    async close(): Promise<void> {
      await queue.catch(() => {});
      if (subscription) {
        subscription.unsubscribe();
        subscription = null;
      }
    },
    forwardedChangeCount() {
      return forwardedChangeCount;
    },
    async start(): Promise<void> {
      subscription = await subscribeToWalStream({
        onBatch: async (batch) => {
          if (!hasReceivedBatch) {
            hasReceivedBatch = true;
            ready.resolve();
          }

          const changes = batch.items.filter(isPrismaWalChangeEvent);
          if (changes.length === 0) {
            return;
          }

          queue = queue.then(async () => {
            for (const change of changes) {
              const response = await fetch(args.liveStreamUrl, {
                method: "POST",
                headers: {
                  "content-type": "application/json",
                },
                body: JSON.stringify(change),
              });

              if (!response.ok) {
                throw new Error(
                  `[live] failed to mirror WAL change into the local exact stream: ${response.status} ${await response.text()}`,
                );
              }

              forwardedChangeCount += 1;
              lastForwardedAt = Date.now();
            }
          });

          try {
            await queue;
          } catch (error) {
            failure = asError(error);
            throw failure;
          }
        },
        streamsServerUrl: args.sourceStreamsServerUrl,
      });

      await withTimeout(
        ready.promise,
        STREAM_READY_TIMEOUT_MS,
        "Timed out waiting for the mirrored WAL subscription to receive its first batch.",
      );
    },
    async waitForForwardedChangeCount(
      target: number,
      timeoutMs = STREAM_READY_TIMEOUT_MS,
    ): Promise<void> {
      const deadline = Date.now() + timeoutMs;

      while (Date.now() <= deadline) {
        if (failure) {
          throw failure;
        }
        await queue.catch(() => {});
        if (forwardedChangeCount >= target) {
          return;
        }
        await Bun.sleep(20);
      }

      throw new Error(
        `[live] timed out waiting for mirrored WAL changes: expected at least ${target}, observed ${forwardedChangeCount}.`,
      );
    },
    async waitForIdle(
      timeoutMs = STREAM_READY_TIMEOUT_MS,
      idleMs = 75,
    ): Promise<void> {
      const deadline = Date.now() + timeoutMs;

      while (Date.now() <= deadline) {
        if (failure) {
          throw failure;
        }
        await queue.catch(() => {});
        if (Date.now() - lastForwardedAt >= idleMs) {
          return;
        }
        await Bun.sleep(20);
      }

      throw new Error("[live] timed out waiting for the mirrored WAL stream to go idle.");
    },
  };
}

async function ensureLiveStream(
  baseUrl: string,
  streamName: string,
): Promise<void> {
  const streamUrl = `${baseUrl}/v1/stream/${encodeURIComponent(streamName)}`;
  const createResponse = await fetch(streamUrl, {
    method: "PUT",
    headers: {
      "content-type": "application/json",
    },
  });

  if (!createResponse.ok) {
    throw new Error(
      `[live] failed to create the local exact stream: ${createResponse.status} ${await createResponse.text()}`,
    );
  }

  const profileResponse = await fetch(`${streamUrl}/_profile`, {
    method: "POST",
    headers: {
      "content-type": "application/json",
    },
    body: JSON.stringify({
      apiVersion: "durable.streams/profile/v1",
      profile: {
        kind: "state-protocol",
        touch: {
          enabled: true,
          memory: {
            bucketMs: 50,
          },
        },
      },
    }),
  });

  if (!profileResponse.ok) {
    throw new Error(
      `[live] failed to install the local exact stream profile: ${profileResponse.status} ${await profileResponse.text()}`,
    );
  }
}

async function primeSubscription(
  streamUrl: string,
  subscription: LiveSubscription,
): Promise<void> {
  if (!(subscription.exact && subscription.interestMode === "fine")) {
    return;
  }

  const response = await waitForTouch(streamUrl, {
    cursor: "now",
    exact: subscription.exact,
    interestMode: subscription.interestMode,
    keys: subscription.keys,
    templateIdsUsed: subscription.templateIdsUsed,
    timeoutMs: 0,
  });

  if (response.stale || response.touched) {
    throw new Error(
      `[live] failed to prime exact fine keys before capturing a snapshot: ${response.error?.message ?? "unexpected wait response"}`,
    );
  }
}

export async function expectFalseWake<T>(args: {
  formatResult(result: T): string[];
  label: string;
  mutate(): Promise<void>;
  expectedMirroredChanges: number;
  resultsEqual(left: T, right: T): boolean;
  runQuery(): Promise<T>;
  snapshot: QuerySnapshot<T>;
  streamUrl: string;
  walMirror: WalMirror;
}): Promise<QuerySnapshot<T>> {
  console.log("");
  console.log(`[step] ${args.label}`);

  await args.walMirror.waitForIdle();
  const beforeChangeCount = args.walMirror.forwardedChangeCount();
  await args.mutate();
  await args.walMirror.waitForForwardedChangeCount(
    beforeChangeCount + args.expectedMirroredChanges,
  );
  await settleTouch(args.streamUrl);

  const wait = await waitForTouch(args.streamUrl, {
    cursor: args.snapshot.cursor,
    exact: args.snapshot.subscription.exact,
    interestMode: args.snapshot.subscription.interestMode,
    keys: args.snapshot.subscription.keys,
    templateIdsUsed: args.snapshot.subscription.templateIdsUsed,
    timeoutMs: VERIFY_WAIT_TIMEOUT_MS,
  });

  if (wait.stale) {
    throw new Error(
      `[live] expected "${args.label}" to produce a false wake, but the cursor went stale: ${wait.error?.message ?? "unknown error"}`,
    );
  }
  if (!wait.touched) {
    throw new Error(
      `[live] expected "${args.label}" to produce a false wake, but the wait stayed quiet.`,
    );
  }

  console.log(
    `[live] "${args.label}" woke the query; effectiveWaitKind=${wait.effectiveWaitKind ?? "unknown"}. Rerunning to confirm the SQL result stayed the same...`,
  );

  const rerunSnapshot = await captureQuerySnapshot({
    reason: `${args.label} (false wake)`,
    runCount: args.snapshot.runCount,
    runQuery: args.runQuery,
    formatResult: args.formatResult,
    streamUrl: args.streamUrl,
    subscription: args.snapshot.subscription,
  });

  if (!args.resultsEqual(rerunSnapshot.result, args.snapshot.result)) {
    throw new Error(
      `[live] expected "${args.label}" to keep the SQL result unchanged, but the rerun result actually changed.`,
    );
  }

  console.log(
    `[live] verified false wake: "${args.label}" woke the query even though the SQL result was unchanged.`,
  );

  return rerunSnapshot;
}

export async function expectMissedRelevantChange<T>(args: {
  formatResult(result: T): string[];
  label: string;
  mutate(): Promise<void>;
  expectedMirroredChanges: number;
  resultsEqual(left: T, right: T): boolean;
  runQuery(): Promise<T>;
  snapshot: QuerySnapshot<T>;
  streamUrl: string;
  walMirror: WalMirror;
}): Promise<QuerySnapshot<T>> {
  console.log("");
  console.log(`[step] ${args.label}`);

  await args.walMirror.waitForIdle();
  const beforeChangeCount = args.walMirror.forwardedChangeCount();
  await args.mutate();
  await args.walMirror.waitForForwardedChangeCount(
    beforeChangeCount + args.expectedMirroredChanges,
  );
  await settleTouch(args.streamUrl);

  const wait = await waitForTouch(args.streamUrl, {
    cursor: args.snapshot.cursor,
    exact: args.snapshot.subscription.exact,
    interestMode: args.snapshot.subscription.interestMode,
    keys: args.snapshot.subscription.keys,
    templateIdsUsed: args.snapshot.subscription.templateIdsUsed,
    timeoutMs: VERIFY_WAIT_TIMEOUT_MS,
  });

  if (wait.stale) {
    throw new Error(
      `[live] expected "${args.label}" to demonstrate a missed wake, but the cursor went stale: ${wait.error?.message ?? "unknown error"}`,
    );
  }
  if (wait.touched) {
    throw new Error(
      `[live] expected "${args.label}" to demonstrate a missed wake, but the wait woke instead.`,
    );
  }

  const rerunSnapshot = await captureQuerySnapshot({
    reason: `${args.label} (manual rerun after missed wake)`,
    runCount: args.snapshot.runCount,
    runQuery: args.runQuery,
    formatResult: args.formatResult,
    streamUrl: args.streamUrl,
    subscription: args.snapshot.subscription,
  });

  if (args.resultsEqual(rerunSnapshot.result, args.snapshot.result)) {
    throw new Error(
      `[live] expected "${args.label}" to change the SQL result after the missed wake, but the rerun result was unchanged.`,
    );
  }

  console.log(
    `[live] verified missed wake: "${args.label}" changed the SQL result, but the exact wait stayed quiet.`,
  );

  return rerunSnapshot;
}

async function startLocalStreamsServer(args: {
  name: string;
}): Promise<LocalDurableStreamsServer> {
  const localModule = (await import(
    "@prisma/streams-local"
  )) as {
    startLocalDurableStreamsServer(options: {
      hostname?: string;
      name?: string;
      port?: number;
    }): Promise<LocalDurableStreamsServer>;
  };

  return localModule.startLocalDurableStreamsServer({
    hostname: "127.0.0.1",
    name: args.name,
    port: 0,
  });
}

function restoreLocalDataRoot(previousValue: string | undefined): void {
  if (previousValue === undefined) {
    delete process.env.DS_LOCAL_DATA_ROOT;
    return;
  }

  process.env.DS_LOCAL_DATA_ROOT = previousValue;
}

function withTrailingSlash(url: string): string {
  return url.endsWith("/") ? url : `${url}/`;
}

function createDeferred<T>(): {
  promise: Promise<T>;
  reject(reason?: unknown): void;
  resolve(value?: T | PromiseLike<T>): void;
} {
  let resolve!: (value: T | PromiseLike<T> | undefined) => void;
  let reject!: (reason?: unknown) => void;
  const promise = new Promise<T>((resolvePromise, rejectPromise) => {
    resolve = resolvePromise as (value: T | PromiseLike<T> | undefined) => void;
    reject = rejectPromise;
  });

  return {
    promise,
    reject,
    resolve,
  };
}

function withTimeout<T>(
  promise: Promise<T>,
  timeoutMs: number,
  errorMessage: string,
): Promise<T> {
  return new Promise<T>((resolve, reject) => {
    const timeout = setTimeout(() => {
      reject(new Error(errorMessage));
    }, timeoutMs);

    promise.then(
      (value) => {
        clearTimeout(timeout);
        resolve(value);
      },
      (error: unknown) => {
        clearTimeout(timeout);
        reject(error);
      },
    );
  });
}

function asError(error: unknown): Error {
  return error instanceof Error ? error : new Error(String(error));
}

function xxh3Hex(value: string | Uint8Array): string {
  return Bun.hash.xxHash3(value).toString(16).padStart(16, "0");
}

function utf8(value: string): Uint8Array {
  return new TextEncoder().encode(value);
}

function encodeU64Be(value: bigint): Uint8Array {
  const output = new Uint8Array(8);
  let current = value;

  for (let index = 7; index >= 0; index -= 1) {
    output[index] = Number(current & 0xffn);
    current >>= 8n;
  }

  return output;
}

function concatBytes(parts: Uint8Array[]): Uint8Array {
  let totalLength = 0;
  for (const part of parts) {
    totalLength += part.byteLength;
  }

  const output = new Uint8Array(totalLength);
  let offset = 0;

  for (const part of parts) {
    output.set(part, offset);
    offset += part.byteLength;
  }

  return output;
}
