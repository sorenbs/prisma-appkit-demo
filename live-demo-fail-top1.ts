#!/usr/bin/env bun

import type { Sql } from "postgres";

import {
  activateTemplates,
  captureQuerySnapshot,
  createSchema,
  encodeInt64TemplateArg,
  expectFalseWake,
  expectNoRelevantChange,
  getSortedFieldNames,
  getTouchMeta,
  logMirroredRuntimeDetails,
  startMirroredLiveRuntime,
  templateIdFor,
  type TemplateDecl,
  watchKeyFor,
} from "./live-demo-support";

interface TopIdResult {
  id: number | null;
}

interface SeededData {
  otherChannelId: number;
  watchedChannelId: number;
}

const QUERY_DESCRIPTION =
  'select the first message id in one channel with "order by id limit 1"';

const MESSAGE_BY_CHANNEL_TEMPLATE: TemplateDecl = {
  entity: "public.message",
  fields: [{ name: "channelId", encoding: "int64" }],
};

async function main(): Promise<void> {
  const runtime = await startMirroredLiveRuntime({
    name: `prisma-appkit-live-demo-fail-top1-${process.pid}`,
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
      `[live] query subscription watches message.channelId=${seeded.watchedChannelId}`,
    );
    console.log(
      "[live] this shape is not result-exact: inserts inside the watched partition can wake even when the top-1 row stays the same.",
    );
    console.log(`[query] ${QUERY_DESCRIPTION}`);

    let snapshot = await captureQuerySnapshot({
      reason: "initial",
      runCount: 0,
      runQuery: () => runTopIdQuery(runtime.sql, seeded.watchedChannelId),
      formatResult: formatTopIdResult,
      streamUrl: runtime.liveStreamUrl,
      subscription: createTopIdSubscription(seeded.watchedChannelId),
    });

    snapshot = await expectNoRelevantChange({
      label: "insert into another channel",
      mutate: async () => {
        await runtime.sql`
          insert into message ("channelId", text, author)
          values (${seeded.otherChannelId}, 'outside watched partition', 'bot')
        `;
      },
      expectedMirroredChanges: 1,
      snapshot,
      streamUrl: runtime.liveStreamUrl,
      walMirror: runtime.walMirror,
    });

    snapshot = await expectFalseWake({
      label: "insert a later row into the watched channel",
      mutate: async () => {
        await runtime.sql`
          insert into message ("channelId", text, author)
          values (${seeded.watchedChannelId}, 'later row', 'alice')
        `;
      },
      expectedMirroredChanges: 1,
      snapshot,
      streamUrl: runtime.liveStreamUrl,
      walMirror: runtime.walMirror,
      runQuery: () => runTopIdQuery(runtime.sql, seeded.watchedChannelId),
      formatResult: formatTopIdResult,
      resultsEqual: sameResult,
    });

    console.log("");
    console.log(
      `[demo] verified non-exact shape: top-1 query executed ${snapshot.runCount} time(s), and a non-winning insert still forced a rerun.`,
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
  await sql`
    insert into message ("channelId", text, author)
    values (${watchedChannelId}, 'first row', 'system')
  `;

  console.log(
    `[db] watchedChannelId=${watchedChannelId} otherChannelId=${otherChannelId}`,
  );

  return {
    otherChannelId,
    watchedChannelId,
  };
}

async function runTopIdQuery(
  sql: Sql,
  channelId: number,
): Promise<TopIdResult> {
  const rows = await sql<{ id: number }[]>`
    select id
    from message
    where "channelId" = ${channelId}
    order by id
    limit 1
  `;

  return {
    id: rows[0]?.id ?? null,
  };
}

function createTopIdSubscription(channelId: number) {
  const templateId = templateIdFor(
    MESSAGE_BY_CHANNEL_TEMPLATE.entity,
    getSortedFieldNames(MESSAGE_BY_CHANNEL_TEMPLATE.fields),
  );

  return {
    exact: true as const,
    interestMode: "fine" as const,
    keys: [watchKeyFor(templateId, [encodeInt64TemplateArg(channelId)])],
  };
}

function formatTopIdResult(result: TopIdResult): string[] {
  return [`topId=${result.id === null ? "null" : result.id}`];
}

function sameResult(left: TopIdResult, right: TopIdResult): boolean {
  return left.id === right.id;
}

main().catch((error) => {
  console.error("[demo] fatal error");
  console.error(error);
  process.exitCode = 1;
});
