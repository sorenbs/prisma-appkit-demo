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

interface AggregateResult {
  totalTextLength: number;
}

interface SeededData {
  otherChannelId: number;
  watchedChannelId: number;
  watchedMessageId: number;
}

const QUERY_DESCRIPTION =
  'select "sum(char_length(text))" for one channel';

const MESSAGE_BY_CHANNEL_TEMPLATE: TemplateDecl = {
  entity: "public.message",
  fields: [{ name: "channelId", encoding: "int64" }],
};

async function main(): Promise<void> {
  const runtime = await startMirroredLiveRuntime({
    name: `prisma-appkit-live-demo-fail-aggregate-${process.pid}`,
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
      "[live] this shape is not result-exact: the aggregate depends on text values, so the row-partition watch key still wakes on unrelated column updates.",
    );
    console.log(`[query] ${QUERY_DESCRIPTION}`);

    let snapshot = await captureQuerySnapshot({
      reason: "initial",
      runCount: 0,
      runQuery: () =>
        runAggregateQuery(runtime.sql, seeded.watchedChannelId),
      formatResult: formatAggregateResult,
      streamUrl: runtime.liveStreamUrl,
      subscription: createAggregateSubscription(seeded.watchedChannelId),
    });

    snapshot = await expectNoRelevantChange({
      label: "insert into another channel",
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

    snapshot = await expectFalseWake({
      label: "update author on a watched row",
      mutate: async () => {
        await runtime.sql`
          update message
          set author = 'alice'
          where id = ${seeded.watchedMessageId}
        `;
      },
      expectedMirroredChanges: 1,
      snapshot,
      streamUrl: runtime.liveStreamUrl,
      walMirror: runtime.walMirror,
      runQuery: () =>
        runAggregateQuery(runtime.sql, seeded.watchedChannelId),
      formatResult: formatAggregateResult,
      resultsEqual: sameResult,
    });

    console.log("");
    console.log(
      `[demo] verified non-exact shape: aggregate query executed ${snapshot.runCount} time(s), and an unrelated-column update still forced a rerun.`,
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
    values (${watchedChannelId}, 'hello', 'system')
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

async function runAggregateQuery(
  sql: Sql,
  channelId: number,
): Promise<AggregateResult> {
  const [{ totalTextLength }] = await sql<{ totalTextLength: number }[]>`
    select coalesce(sum(char_length(text)), 0)::int as "totalTextLength"
    from message
    where "channelId" = ${channelId}
  `;

  return { totalTextLength };
}

function createAggregateSubscription(channelId: number) {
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

function formatAggregateResult(result: AggregateResult): string[] {
  return [`totalTextLength=${result.totalTextLength}`];
}

function sameResult(left: AggregateResult, right: AggregateResult): boolean {
  return left.totalTextLength === right.totalTextLength;
}

main().catch((error) => {
  console.error("[demo] fatal error");
  console.error(error);
  process.exitCode = 1;
});
