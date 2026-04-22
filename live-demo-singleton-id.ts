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
  membershipKeyFor,
  startMirroredLiveRuntime,
  templateIdFor,
  type TemplateDecl,
} from "./live-demo-support";

interface SingletonIdResult {
  id: number | null;
}

interface SeededData {
  otherMessageId: number;
  watchedMessageId: number;
}

const QUERY_DESCRIPTION =
  "select only id for one message row using membership-only invalidation";

const MESSAGE_BY_ID_TEMPLATE: TemplateDecl = {
  entity: "public.message",
  fields: [{ name: "id", encoding: "int64" }],
};

async function main(): Promise<void> {
  const runtime = await startMirroredLiveRuntime({
    name: `prisma-appkit-live-demo-singleton-id-${process.pid}`,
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
      `[live] query subscription watches membership(message.id=${seeded.watchedMessageId})`,
    );
    console.log(
      "[live] this singleton id lookup depends only on membership of one stable row identity, so in-row content updates should stay quiet while deletion should rerun.",
    );
    console.log(`[query] ${QUERY_DESCRIPTION}`);

    let snapshot = await captureQuerySnapshot({
      reason: "initial",
      runCount: 0,
      runQuery: () => runSingletonIdQuery(runtime.sql, seeded.watchedMessageId),
      formatResult: formatSingletonIdResult,
      streamUrl: runtime.liveStreamUrl,
      subscription: createSingletonIdSubscription(seeded.watchedMessageId),
    });

    snapshot = await expectNoRelevantChange({
      label: "update another message row",
      mutate: async () => {
        await runtime.sql`
          update message
          set text = 'other row'
          where id = ${seeded.otherMessageId}
        `;
      },
      expectedMirroredChanges: 1,
      snapshot,
      streamUrl: runtime.liveStreamUrl,
      walMirror: runtime.walMirror,
    });

    snapshot = await expectNoRelevantChange({
      label: "update text on the watched row",
      mutate: async () => {
        await runtime.sql`
          update message
          set text = 'edited body'
          where id = ${seeded.watchedMessageId}
        `;
      },
      expectedMirroredChanges: 1,
      snapshot,
      streamUrl: runtime.liveStreamUrl,
      walMirror: runtime.walMirror,
    });

    snapshot = await expectRelevantChange({
      label: "delete the watched row",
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
      runQuery: () => runSingletonIdQuery(runtime.sql, seeded.watchedMessageId),
      formatResult: formatSingletonIdResult,
      resultsEqual: sameResult,
    });

    console.log("");
    console.log(
      `[demo] complete: singleton membership query executed ${snapshot.runCount} time(s), and only membership changes for the watched id caused reruns.`,
    );
  } finally {
    await runtime.close();
  }
}

async function seedDemoData(sql: Sql): Promise<SeededData> {
  console.log("[db] seeding demo data");

  const [{ id: generalChannelId }] = await sql<{ id: number }[]>`
    insert into channel (name)
    values ('general')
    returning id
  `;
  const [{ id: randomChannelId }] = await sql<{ id: number }[]>`
    insert into channel (name)
    values ('random')
    returning id
  `;
  const [{ id: watchedMessageId }] = await sql<{ id: number }[]>`
    insert into message ("channelId", text, author)
    values (${generalChannelId}, 'singleton watched row', 'system')
    returning id
  `;
  const [{ id: otherMessageId }] = await sql<{ id: number }[]>`
    insert into message ("channelId", text, author)
    values (${randomChannelId}, 'singleton other row', 'bot')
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

async function runSingletonIdQuery(
  sql: Sql,
  messageId: number,
): Promise<SingletonIdResult> {
  const rows = await sql<{ id: number }[]>`
    select id
    from message
    where id = ${messageId}
  `;

  return {
    id: rows[0]?.id ?? null,
  };
}

function createSingletonIdSubscription(messageId: number) {
  const templateId = templateIdFor(
    MESSAGE_BY_ID_TEMPLATE.entity,
    getSortedFieldNames(MESSAGE_BY_ID_TEMPLATE.fields),
  );

  return {
    exact: true as const,
    interestMode: "fine" as const,
    keys: [membershipKeyFor(templateId, [encodeInt64TemplateArg(messageId)])],
  };
}

function formatSingletonIdResult(result: SingletonIdResult): string[] {
  return [`id=${result.id === null ? "null" : result.id}`];
}

function sameResult(
  left: SingletonIdResult,
  right: SingletonIdResult,
): boolean {
  return left.id === right.id;
}

main().catch((error) => {
  console.error("[demo] fatal error");
  console.error(error);
  process.exitCode = 1;
});
