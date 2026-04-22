#!/usr/bin/env bun

import type { Sql } from "postgres";

import {
  activateTemplates,
  captureQuerySnapshot,
  createSchema,
  encodeInt64TemplateArg,
  expectNoRelevantChange,
  expectRelevantChange,
  getSortedFieldNames,
  getTouchMeta,
  logMirroredRuntimeDetails,
  startMirroredLiveRuntime,
  templateIdFor,
  type TemplateDecl,
  watchKeyFor,
} from "./live-demo-support";

interface MessageRowResult {
  author: string;
  channelId: number;
  createdAt: string;
  id: number;
  text: string;
}

interface SeededData {
  otherMessageId: number;
  watchedMessageId: number;
}

const QUERY_DESCRIPTION =
  "select the full message row for one exact message id";

const MESSAGE_BY_ID_TEMPLATE: TemplateDecl = {
  entity: "public.message",
  fields: [{ name: "id", encoding: "int64" }],
};

async function main(): Promise<void> {
  const runtime = await startMirroredLiveRuntime({
    name: `prisma-appkit-live-demo-row-${process.pid}`,
  });

  logMirroredRuntimeDetails(runtime);

  try {
    await createSchema(runtime.sql);
    const seeded = await seedDemoData(runtime.sql);
    await runtime.walMirror.waitForIdle();

    await activateTemplates(runtime.liveStreamUrl, [MESSAGE_BY_ID_TEMPLATE]);

    const touchMeta = await getTouchMeta(runtime.liveStreamUrl);
    console.log(
      `[live] ready: cursor=${touchMeta.cursor} touchMode=${touchMeta.touchMode} activeTemplates=${touchMeta.activeTemplates} lagSourceOffsets=${touchMeta.lagSourceOffsets}`,
    );
    console.log(
      `[live] query subscription watches message.id=${seeded.watchedMessageId}`,
    );
    console.log(
      "[live] exact fine waits use the single row watch key only; templateIdsUsed is omitted so the demo stays on the narrow exact-key path.",
    );
    console.log(`[query] ${QUERY_DESCRIPTION}`);

    let snapshot = await captureQuerySnapshot({
      reason: "initial",
      runCount: 0,
      runQuery: () =>
        runMessageRowQuery(runtime.sql, seeded.watchedMessageId),
      formatResult: formatMessageRowResult,
      streamUrl: runtime.liveStreamUrl,
      subscription: createMessageRowSubscription(seeded.watchedMessageId),
    });

    snapshot = await expectNoRelevantChange({
      label: "update another message row",
      mutate: async () => {
        await runtime.sql`
          update message
          set text = 'side chatter'
          where id = ${seeded.otherMessageId}
        `;
      },
      expectedMirroredChanges: 1,
      snapshot,
      streamUrl: runtime.liveStreamUrl,
      walMirror: runtime.walMirror,
    });

    snapshot = await expectRelevantChange({
      label: "update the watched message row",
      mutate: async () => {
        await runtime.sql`
          update message
          set text = 'edited in place'
          where id = ${seeded.watchedMessageId}
        `;
      },
      expectedMirroredChanges: 1,
      snapshot,
      streamUrl: runtime.liveStreamUrl,
      walMirror: runtime.walMirror,
      runQuery: () =>
        runMessageRowQuery(runtime.sql, seeded.watchedMessageId),
      formatResult: formatMessageRowResult,
      resultsEqual: sameResult,
    });

    snapshot = await expectRelevantChange({
      label: "delete the watched message row",
      mutate: async () => {
        await runtime.sql`
          delete from message
          where id = ${seeded.watchedMessageId}
        `;
      },
      expectedMirroredChanges: 1,
      snapshot,
      streamUrl: runtime.liveStreamUrl,
      walMirror: runtime.walMirror,
      runQuery: () =>
        runMessageRowQuery(runtime.sql, seeded.watchedMessageId),
      formatResult: formatMessageRowResult,
      resultsEqual: sameResult,
    });

    console.log("");
    console.log(
      `[demo] complete: full-row equality query executed ${snapshot.runCount} time(s), and only exact row-id changes caused reruns.`,
    );
  } finally {
    await runtime.close();
  }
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
    values (${watchedChannelId}, 'hello row query', 'system')
    returning id
  `;
  const [{ id: otherMessageId }] = await sql<{ id: number }[]>`
    insert into message ("channelId", text, author)
    values (${otherChannelId}, 'ignore me', 'bot')
    returning id
  `;

  console.log(
    `[db] watchedMessageId=${watchedMessageId} otherMessageId=${otherMessageId}`,
  );

  return {
    otherMessageId,
    watchedMessageId,
  };
}

async function runMessageRowQuery(
  sql: Sql,
  messageId: number,
): Promise<MessageRowResult | null> {
  const rows = await sql<MessageRowResult[]>`
    select
      id,
      "channelId" as "channelId",
      text,
      author,
      "createdAt"::text as "createdAt"
    from message
    where id = ${messageId}
  `;

  return rows[0] ?? null;
}

function createMessageRowSubscription(messageId: number) {
  const templateId = templateIdFor(
    MESSAGE_BY_ID_TEMPLATE.entity,
    getSortedFieldNames(MESSAGE_BY_ID_TEMPLATE.fields),
  );

  return {
    exact: true as const,
    interestMode: "fine" as const,
    keys: [watchKeyFor(templateId, [encodeInt64TemplateArg(messageId)])],
  };
}

function formatMessageRowResult(result: MessageRowResult | null): string[] {
  if (!result) {
    return ["result row is missing"];
  }

  return [
    `message#${result.id} channel=${result.channelId} author=${result.author} text=${JSON.stringify(result.text)}`,
  ];
}

function sameResult(
  left: MessageRowResult | null,
  right: MessageRowResult | null,
): boolean {
  return JSON.stringify(left) === JSON.stringify(right);
}

main().catch((error) => {
  console.error("[demo] fatal error");
  console.error(error);
  process.exitCode = 1;
});
