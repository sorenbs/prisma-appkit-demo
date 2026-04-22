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

interface CountResult {
  count: number;
}

interface SeededData {
  otherChannelId: number;
  watchedChannelId: number;
  watchedMessageId: number;
}

const QUERY_DESCRIPTION =
  "count messages in one channel using membership-only invalidation";

const MESSAGE_BY_CHANNEL_TEMPLATE: TemplateDecl = {
  entity: "public.message",
  fields: [{ name: "channelId", encoding: "int64" }],
};

async function main(): Promise<void> {
  const runtime = await startMirroredLiveRuntime({
    name: `prisma-appkit-live-demo-count-${process.pid}`,
  });

  logMirroredRuntimeDetails(runtime);

  try {
    await createSchema(runtime.sql);
    const seeded = await seedDemoData(runtime.sql);
    await runtime.walMirror.waitForIdle();

    await activateTemplates(runtime.liveStreamUrl, [MESSAGE_BY_CHANNEL_TEMPLATE]);

    const touchMeta = await getTouchMeta(runtime.liveStreamUrl);
    console.log(
      `[live] ready: cursor=${touchMeta.cursor} touchMode=${touchMeta.touchMode} activeTemplates=${touchMeta.activeTemplates} lagSourceOffsets=${touchMeta.lagSourceOffsets}`,
    );
    console.log(
      `[live] query subscription watches membership(message.channelId=${seeded.watchedChannelId})`,
    );
    console.log(
      "[live] membership keys should ignore in-partition updates and wake only for inserts, deletes, or partition moves that change the count.",
    );
    console.log(`[query] ${QUERY_DESCRIPTION}`);

    let snapshot = await captureQuerySnapshot({
      reason: "initial",
      runCount: 0,
      runQuery: () =>
        runCountQuery(runtime.sql, seeded.watchedChannelId),
      formatResult: formatCountResult,
      streamUrl: runtime.liveStreamUrl,
      subscription: createCountSubscription(seeded.watchedChannelId),
    });

    snapshot = await expectNoRelevantChange({
      label: "update text inside the watched channel",
      mutate: async () => {
        await runtime.sql`
          update message
          set text = 'edited without changing membership'
          where id = ${seeded.watchedMessageId}
        `;
      },
      expectedMirroredChanges: 1,
      snapshot,
      streamUrl: runtime.liveStreamUrl,
      walMirror: runtime.walMirror,
    });

    snapshot = await expectNoRelevantChange({
      label: "insert a message into another channel",
      mutate: async () => {
        await runtime.sql`
          insert into message ("channelId", text, author)
          values (${seeded.otherChannelId}, 'other room', 'bot')
        `;
      },
      expectedMirroredChanges: 1,
      snapshot,
      streamUrl: runtime.liveStreamUrl,
      walMirror: runtime.walMirror,
    });

    snapshot = await expectRelevantChange({
      label: "insert a message into the watched channel",
      mutate: async () => {
        await runtime.sql`
          insert into message ("channelId", text, author)
          values (${seeded.watchedChannelId}, 'count me', 'alice')
        `;
      },
      expectedMirroredChanges: 1,
      snapshot,
      streamUrl: runtime.liveStreamUrl,
      walMirror: runtime.walMirror,
      runQuery: () =>
        runCountQuery(runtime.sql, seeded.watchedChannelId),
      formatResult: formatCountResult,
      resultsEqual: sameResult,
    });

    snapshot = await expectRelevantChange({
      label: "move a watched message into another channel",
      mutate: async () => {
        await runtime.sql`
          update message
          set "channelId" = ${seeded.otherChannelId}
          where id = ${seeded.watchedMessageId}
        `;
      },
      expectedMirroredChanges: 1,
      snapshot,
      streamUrl: runtime.liveStreamUrl,
      walMirror: runtime.walMirror,
      runQuery: () =>
        runCountQuery(runtime.sql, seeded.watchedChannelId),
      formatResult: formatCountResult,
      resultsEqual: sameResult,
    });

    console.log("");
    console.log(
      `[demo] complete: membership count query executed ${snapshot.runCount} time(s), and only count-changing membership events caused reruns.`,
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
    values (${watchedChannelId}, 'watched count seed', 'system')
    returning id
  `;
  await sql`
    insert into message ("channelId", text, author)
    values (${otherChannelId}, 'other count seed', 'bot')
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

async function runCountQuery(
  sql: Sql,
  channelId: number,
): Promise<CountResult> {
  const [{ count }] = await sql<{ count: number }[]>`
    select count(*)::int as count
    from message
    where "channelId" = ${channelId}
  `;

  return { count };
}

function createCountSubscription(channelId: number) {
  const templateId = templateIdFor(
    MESSAGE_BY_CHANNEL_TEMPLATE.entity,
    getSortedFieldNames(MESSAGE_BY_CHANNEL_TEMPLATE.fields),
  );

  return {
    exact: true as const,
    interestMode: "fine" as const,
    keys: [membershipKeyFor(templateId, [encodeInt64TemplateArg(channelId)])],
  };
}

function formatCountResult(result: CountResult): string[] {
  return [`count=${result.count}`];
}

function sameResult(left: CountResult, right: CountResult): boolean {
  return left.count === right.count;
}

main().catch((error) => {
  console.error("[demo] fatal error");
  console.error(error);
  process.exitCode = 1;
});
