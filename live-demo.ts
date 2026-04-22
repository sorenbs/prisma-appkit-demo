#!/usr/bin/env bun

import { startPrismaDevServer } from "@prisma/dev";
import type { Sql } from "postgres";
import postgres from "postgres";

type TemplateEncoding = "int64";

interface TemplateFieldDecl {
  encoding: TemplateEncoding;
  name: string;
}

interface TemplateDecl {
  entity: string;
  fields: TemplateFieldDecl[];
}

interface TouchMetaResponse {
  activeTemplates: number;
  cursor: string;
  lagSourceOffsets: number;
  settled?: boolean;
  touchMode: string;
}

interface TouchWaitResponse {
  cursor?: string;
  effectiveWaitKind?: string;
  error?: {
    code: string;
    message: string;
  };
  stale?: boolean;
  touched?: boolean;
}

interface LiveSubscription {
  exact?: boolean;
  interestMode?: "coarse" | "fine";
  keys: string[];
}

interface JoinedChannelMessageRow {
  author: string;
  channelId: number;
  channelName: string;
  createdAt: string;
  messageId: number;
  text: string;
}

interface QuerySnapshot {
  cursor: string;
  rows: JoinedChannelMessageRow[];
  runCount: number;
  subscription: LiveSubscription;
}

interface SeededData {
  otherChannelId: number;
  watchedChannelId: number;
  watchedMessageId: number;
}

const JOINED_QUERY_DESCRIPTION =
  'select channel + messages for one channel id using an inner join';
const QUIET_WAIT_TIMEOUT_MS = 750;
const RELEVANT_WAIT_TIMEOUT_MS = 2_000;
const STREAM_READY_TIMEOUT_MS = 15_000;
const TEMPLATE_INACTIVITY_TTL_MS = 5 * 60_000;

const MESSAGE_BY_CHANNEL_TEMPLATE: TemplateDecl = {
  entity: "public.message",
  fields: [{ name: "channelId", encoding: "int64" }],
};

const CHANNEL_BY_ID_TEMPLATE: TemplateDecl = {
  entity: "public.channel",
  fields: [{ name: "id", encoding: "int64" }],
};

async function main(): Promise<void> {
  const prismaDevServer = await startPrismaDevServer({
    name: `prisma-appkit-live-demo-${process.pid}`,
  });
  const databaseUrl = prismaDevServer.database.connectionString;
  const streamInfo = prismaDevServer.experimental.streams;
  const sql = postgres(databaseUrl, { max: 1 });

  logRuntimeDetails({
    databaseUrl,
    streamName: streamInfo.streamName,
    streamUrl: streamInfo.url,
    streamsServerUrl: streamInfo.serverUrl,
  });

  try {
    await createSchema(sql);
    await waitForLiveSystem(streamInfo.url);

    const seeded = await seedDemoData(sql);
    await activateTemplates(streamInfo.url, [
      MESSAGE_BY_CHANNEL_TEMPLATE,
      CHANNEL_BY_ID_TEMPLATE,
    ]);

    const touchMeta = await getTouchMeta(streamInfo.url);
    console.log(
      `[live] ready: cursor=${touchMeta.cursor} touchMode=${touchMeta.touchMode} activeTemplates=${touchMeta.activeTemplates} lagSourceOffsets=${touchMeta.lagSourceOffsets}`,
    );
    console.log(
      `[live] query subscription watches message.channelId=${seeded.watchedChannelId} and channel.id=${seeded.watchedChannelId}`,
    );
    console.log(
      "[live] wait calls use exact fine watch keys only with wait.exact=true; templateIdsUsed is intentionally omitted to avoid broader template-level fallback wakeups for this precision demo.",
    );
    console.log(
      "[live] snapshot capture preheats the exact keyset with a zero-timeout fine wait, then uses touch/meta?settle=flush so writes during the query still emit precise fine touches.",
    );
    console.log(`[query] ${JOINED_QUERY_DESCRIPTION}`);

    let snapshot = await captureJoinedQuerySnapshot({
      channelId: seeded.watchedChannelId,
      reason: "initial",
      runCount: 0,
      sql,
      streamUrl: streamInfo.url,
    });

    snapshot = await expectNoRelevantChange({
      channelId: seeded.watchedChannelId,
      label: "insert a message into another channel",
      mutate: async () => {
        await sql`
          insert into message ("channelId", text, author)
          values (${seeded.otherChannelId}, 'random chatter', 'bot')
        `;
      },
      snapshot,
      sql,
      streamUrl: streamInfo.url,
    });

    snapshot = await expectRelevantChange({
      channelId: seeded.watchedChannelId,
      label: "insert a message into the watched channel",
      mutate: async () => {
        await sql`
          insert into message ("channelId", text, author)
          values (${seeded.watchedChannelId}, 'hello from live query invalidation', 'alice')
        `;
      },
      snapshot,
      sql,
      streamUrl: streamInfo.url,
    });

    snapshot = await expectNoRelevantChange({
      channelId: seeded.watchedChannelId,
      label: "rename another channel",
      mutate: async () => {
        await sql`
          update channel
          set name = 'offtopic'
          where id = ${seeded.otherChannelId}
        `;
      },
      snapshot,
      sql,
      streamUrl: streamInfo.url,
    });

    snapshot = await expectRelevantChange({
      channelId: seeded.watchedChannelId,
      label: "rename the watched channel",
      mutate: async () => {
        await sql`
          update channel
          set name = 'announcements'
          where id = ${seeded.watchedChannelId}
        `;
      },
      snapshot,
      sql,
      streamUrl: streamInfo.url,
    });

    snapshot = await expectRelevantChange({
      channelId: seeded.watchedChannelId,
      label: "move an existing watched message to another channel",
      mutate: async () => {
        await sql`
          update message
          set "channelId" = ${seeded.otherChannelId}
          where id = ${seeded.watchedMessageId}
        `;
      },
      snapshot,
      sql,
      streamUrl: streamInfo.url,
    });

    console.log("");
    console.log(
      `[demo] complete: joined query executed ${snapshot.runCount} time(s), and the demo only treated the result as changed when the joined rows actually changed.`,
    );
  } finally {
    await cleanupAll([
      () => sql.end({ timeout: 5 }),
      () => prismaDevServer.close(),
    ]);
  }
}

async function createSchema(sql: Sql): Promise<void> {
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

async function seedDemoData(sql: Sql): Promise<SeededData> {
  console.log("[db] seeding demo data");

  const [{ id: watchedChannelId }] = await sql<{ id: number }[]>`
    insert into channel (name)
    values ('general')
    returning id
  `;
  const [{ id: otherChannelId }] = await sql<{ id: number }[]>`
    insert into channel (name)
    values ('random')
    returning id
  `;
  const [{ id: watchedMessageId }] = await sql<{ id: number }[]>`
    insert into message ("channelId", text, author)
    values (${watchedChannelId}, 'welcome to the live join demo', 'system')
    returning id
  `;

  console.log(
    `[db] watchedChannelId=${watchedChannelId} otherChannelId=${otherChannelId} watchedMessageId=${watchedMessageId}`,
  );

  return {
    otherChannelId,
    watchedChannelId,
    watchedMessageId,
  };
}

async function captureJoinedQuerySnapshot(args: {
  channelId: number;
  reason: string;
  runCount: number;
  sql: Sql;
  streamUrl: string;
}): Promise<QuerySnapshot> {
  const subscription = createJoinedQuerySubscription(args.channelId);
  await primeFineHotKeys(args.streamUrl, subscription);
  const touchMeta = await getTouchMeta(args.streamUrl, {
    settle: "flush",
    timeoutMs: STREAM_READY_TIMEOUT_MS,
  });
  const rows = await runJoinedQuery(args.sql, args.channelId);
  const runCount = args.runCount + 1;

  console.log("");
  console.log(
    `[query] run #${runCount} (${args.reason}) -> ${rows.length} row(s)`,
  );
  for (const row of rows) {
    console.log(
      `[query] channel=${row.channelName} message#${row.messageId} author=${row.author} text=${JSON.stringify(row.text)}`,
    );
  }
  if (rows.length === 0) {
    console.log("[query] result set is empty");
  }

  return {
    cursor: touchMeta.cursor,
    rows,
    runCount,
    subscription,
  };
}

async function primeFineHotKeys(
  streamUrl: string,
  subscription: LiveSubscription,
): Promise<void> {
  const response = await waitForTouch(streamUrl, {
    cursor: "now",
    exact: subscription.exact,
    interestMode: subscription.interestMode,
    keys: subscription.keys,
    timeoutMs: 0,
  });

  if (response.stale || response.touched) {
    throw new Error(
      `[live] failed to prime exact fine keys before capturing a snapshot: ${response.error?.message ?? "unexpected wait response"}`,
    );
  }
}

async function runJoinedQuery(
  sql: Sql,
  channelId: number,
): Promise<JoinedChannelMessageRow[]> {
  return sql<JoinedChannelMessageRow[]>`
    select
      c.id as "channelId",
      c.name as "channelName",
      m.id as "messageId",
      m.text,
      m.author,
      m."createdAt"::text as "createdAt"
    from channel c
    join message m on m."channelId" = c.id
    where c.id = ${channelId}
    order by m.id
  `;
}

function createJoinedQuerySubscription(channelId: number): LiveSubscription {
  const messageTemplateId = templateIdFor(
    MESSAGE_BY_CHANNEL_TEMPLATE.entity,
    getSortedFieldNames(MESSAGE_BY_CHANNEL_TEMPLATE.fields),
  );
  const channelTemplateId = templateIdFor(
    CHANNEL_BY_ID_TEMPLATE.entity,
    getSortedFieldNames(CHANNEL_BY_ID_TEMPLATE.fields),
  );
  const encodedChannelId = encodeInt64TemplateArg(channelId);

  // The SQL query joins channel + message. We keep the live keyset precise by
  // watching the single channel row plus the message partition for that channel.
  return {
    exact: true,
    interestMode: "fine",
    keys: [
      watchKeyFor(messageTemplateId, [encodedChannelId]),
      watchKeyFor(channelTemplateId, [encodedChannelId]),
    ],
  };
}

async function expectNoRelevantChange(args: {
  channelId: number;
  label: string;
  mutate(): Promise<void>;
  snapshot: QuerySnapshot;
  sql: Sql;
  streamUrl: string;
}): Promise<QuerySnapshot> {
  console.log("");
  console.log(`[step] ${args.label}`);

  await args.mutate();

  const wait = await waitForTouch(args.streamUrl, {
    cursor: args.snapshot.cursor,
    exact: args.snapshot.subscription.exact,
    interestMode: args.snapshot.subscription.interestMode,
    keys: args.snapshot.subscription.keys,
    timeoutMs: QUIET_WAIT_TIMEOUT_MS,
  });

  if (wait.stale) {
    throw new Error(
      `[live] expected a quiet timeout after "${args.label}", but the cursor went stale: ${wait.error?.message ?? "unknown error"}`,
    );
  }

  const nextCursor = requireTouchCursor(wait, args.snapshot.cursor);

  if (!wait.touched) {
    console.log(
      `[live] ignored "${args.label}" as expected; effectiveWaitKind=${wait.effectiveWaitKind ?? "unknown"} and the query did not rerun.`,
    );

    return {
      ...args.snapshot,
      cursor: nextCursor,
    };
  }

  const rerunSnapshot = await captureJoinedQuerySnapshot({
    channelId: args.channelId,
    reason: `${args.label} (conservative wake)`,
    runCount: args.snapshot.runCount,
    sql: args.sql,
    streamUrl: args.streamUrl,
  });

  if (!rowsEqual(rerunSnapshot.rows, args.snapshot.rows)) {
    throw new Error(
      `[live] expected "${args.label}" to stay irrelevant, but the joined query result actually changed.`,
    );
  }

  console.log(
    `[live] "${args.label}" produced a conservative wake, but the rerun result was unchanged, so the app kept the cached result.`,
  );

  return rerunSnapshot;
}

async function expectRelevantChange(args: {
  channelId: number;
  label: string;
  mutate(): Promise<void>;
  snapshot: QuerySnapshot;
  sql: Sql;
  streamUrl: string;
}): Promise<QuerySnapshot> {
  console.log("");
  console.log(`[step] ${args.label}`);

  await args.mutate();

  let currentSnapshot = args.snapshot;
  const deadline = Date.now() + RELEVANT_WAIT_TIMEOUT_MS;

  while (true) {
    const remainingMs = Math.max(1, deadline - Date.now());
    const wait = await waitForTouch(args.streamUrl, {
      cursor: currentSnapshot.cursor,
      exact: currentSnapshot.subscription.exact,
      interestMode: currentSnapshot.subscription.interestMode,
      keys: currentSnapshot.subscription.keys,
      timeoutMs: remainingMs,
    });

    if (wait.stale) {
      throw new Error(
        `[live] expected "${args.label}" to wake the query, but the cursor went stale: ${wait.error?.message ?? "unknown error"}`,
      );
    }
    if (!wait.touched) {
      throw new Error(
        `[live] expected "${args.label}" to trigger a result change, but the wait timed out instead.`,
      );
    }

    console.log(
      `[live] "${args.label}" woke the join query; effectiveWaitKind=${wait.effectiveWaitKind ?? "unknown"}. Rerunning...`,
    );

    const rerunSnapshot = await captureJoinedQuerySnapshot({
      channelId: args.channelId,
      reason: args.label,
      runCount: currentSnapshot.runCount,
      sql: args.sql,
      streamUrl: args.streamUrl,
    });

    if (!rowsEqual(rerunSnapshot.rows, currentSnapshot.rows)) {
      return rerunSnapshot;
    }

    if (Date.now() >= deadline) {
      throw new Error(
        `[live] "${args.label}" woke the query, but every rerun within the timeout window produced the same joined result.`,
      );
    }

    console.log(
      `[live] "${args.label}" caused a conservative wake with no result diff yet; waiting again.`,
    );
    currentSnapshot = rerunSnapshot;
  }
}

async function waitForLiveSystem(
  streamUrl: string,
  timeoutMs = STREAM_READY_TIMEOUT_MS,
): Promise<void> {
  const startedAt = Date.now();

  while (Date.now() - startedAt < timeoutMs) {
    const response = await fetch(`${streamUrl}/touch/meta`);

    if (response.ok) {
      return;
    }

    await Bun.sleep(250);
  }

  throw new Error(
    `Timed out waiting for live touch endpoints on ${streamUrl}.`,
  );
}

async function activateTemplates(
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

async function getTouchMeta(
  streamUrl: string,
  args?: {
    settle?: "flush";
    timeoutMs?: number;
  },
): Promise<TouchMetaResponse> {
  const url = new URL(`${streamUrl}/touch/meta`);
  if (args?.settle) {
    url.searchParams.set("settle", args.settle);
  }
  if (typeof args?.timeoutMs === "number" && Number.isFinite(args.timeoutMs)) {
    url.searchParams.set("timeoutMs", String(Math.max(0, Math.floor(args.timeoutMs))));
  }

  const response = await fetch(url);

  if (!response.ok) {
    throw new Error(
      `[live] failed to read touch/meta: ${response.status} ${await response.text()}`,
    );
  }

  return (await response.json()) as TouchMetaResponse;
}

async function waitForTouch(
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

function requireTouchCursor(
  wait: TouchWaitResponse,
  fallbackCursor: string,
): string {
  return typeof wait.cursor === "string" && wait.cursor.length > 0
    ? wait.cursor
    : fallbackCursor;
}

function rowsEqual(
  left: JoinedChannelMessageRow[],
  right: JoinedChannelMessageRow[],
): boolean {
  if (left.length !== right.length) {
    return false;
  }

  for (let index = 0; index < left.length; index += 1) {
    if (JSON.stringify(left[index]) !== JSON.stringify(right[index])) {
      return false;
    }
  }

  return true;
}

function getSortedFieldNames(fields: TemplateFieldDecl[]): string[] {
  return [...fields].map((field) => field.name).sort();
}

function encodeInt64TemplateArg(value: number | string | bigint): string {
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

function templateIdFor(entity: string, fieldNamesSorted: string[]): string {
  const parts: Uint8Array[] = [utf8("tpl\0"), utf8(entity), utf8("\0")];

  for (let index = 0; index < fieldNamesSorted.length; index += 1) {
    if (index > 0) {
      parts.push(utf8("\0"));
    }
    parts.push(utf8(fieldNamesSorted[index]));
  }

  return xxh3Hex(concatBytes(parts));
}

function watchKeyFor(templateIdHex16: string, encodedArgs: string[]): string {
  const templateBytes = encodeU64Be(BigInt(`0x${templateIdHex16}`));
  const parts: Uint8Array[] = [utf8("key\0"), templateBytes];

  for (const encodedArg of encodedArgs) {
    parts.push(utf8("\0"));
    parts.push(utf8(encodedArg));
  }

  return xxh3Hex(concatBytes(parts));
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

async function cleanupAll(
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

function logRuntimeDetails(args: {
  databaseUrl: string;
  streamName: string;
  streamUrl: string;
  streamsServerUrl: string;
}): void {
  console.log("[demo] prisma dev runtime is ready");
  console.log(`[demo] postgres url: ${args.databaseUrl}`);
  console.log(`[demo] streams server url: ${args.streamsServerUrl}`);
  console.log(`[demo] live stream name: ${args.streamName}`);
  console.log(`[demo] live stream url: ${args.streamUrl}`);
  console.log("");
}

main().catch((error) => {
  console.error("[demo] fatal error");
  console.error(error);
  process.exitCode = 1;
});
