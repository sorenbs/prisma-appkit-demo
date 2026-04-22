#!/usr/bin/env bun

import type { Sql } from "postgres";

import {
  captureQuerySnapshot,
  createSchema,
  expectNoRelevantChange,
  expectRelevantChange,
  getTouchMeta,
  logMirroredRuntimeDetails,
  startMirroredLiveRuntime,
  tableKeyFor,
} from "./live-demo-support";

interface ChannelRowResult {
  id: number;
  name: string;
}

interface SeededData {
  otherChannelId: number;
  otherMessageId: number;
  watchedChannelId: number;
}

const QUERY_DESCRIPTION =
  "select the full channel table with coarse table-level invalidation";

async function main(): Promise<void> {
  const runtime = await startMirroredLiveRuntime({
    name: `prisma-appkit-live-demo-table-${process.pid}`,
  });

  logMirroredRuntimeDetails(runtime);

  try {
    await createSchema(runtime.sql);
    const seeded = await seedDemoData(runtime.sql);
    await runtime.walMirror.waitForIdle();

    const touchMeta = await getTouchMeta(runtime.liveStreamUrl);
    console.log(
      `[live] ready: cursor=${touchMeta.cursor} touchMode=${touchMeta.touchMode} activeTemplates=${touchMeta.activeTemplates} lagSourceOffsets=${touchMeta.lagSourceOffsets}`,
    );
    console.log(
      "[live] query subscription watches table(public.channel) in coarse mode.",
    );
    console.log(
      "[live] whole-table full-row reads should rerun only when a row in that table changes; writes to other tables stay irrelevant.",
    );
    console.log(`[query] ${QUERY_DESCRIPTION}`);

    let snapshot = await captureQuerySnapshot({
      reason: "initial",
      runCount: 0,
      runQuery: () => runChannelTableQuery(runtime.sql),
      formatResult: formatChannelRows,
      streamUrl: runtime.liveStreamUrl,
      subscription: {
        interestMode: "coarse",
        keys: [tableKeyFor("public.channel")],
      },
    });

    snapshot = await expectNoRelevantChange({
      label: "update a message row",
      mutate: async () => {
        await runtime.sql`
          update message
          set text = 'message-only change'
          where id = ${seeded.otherMessageId}
        `;
      },
      expectedMirroredChanges: 1,
      snapshot,
      streamUrl: runtime.liveStreamUrl,
      walMirror: runtime.walMirror,
    });

    snapshot = await expectRelevantChange({
      label: "rename one channel row",
      mutate: async () => {
        await runtime.sql`
          update channel
          set name = 'announcements'
          where id = ${seeded.watchedChannelId}
        `;
      },
      expectedMirroredChanges: 1,
      snapshot,
      streamUrl: runtime.liveStreamUrl,
      walMirror: runtime.walMirror,
      runQuery: () => runChannelTableQuery(runtime.sql),
      formatResult: formatChannelRows,
      resultsEqual: sameResult,
    });

    snapshot = await expectRelevantChange({
      label: "insert a new channel row",
      mutate: async () => {
        await runtime.sql`
          insert into channel (name)
          values ('support')
        `;
      },
      expectedMirroredChanges: 1,
      snapshot,
      streamUrl: runtime.liveStreamUrl,
      walMirror: runtime.walMirror,
      runQuery: () => runChannelTableQuery(runtime.sql),
      formatResult: formatChannelRows,
      resultsEqual: sameResult,
    });

    snapshot = await expectRelevantChange({
      label: "delete another channel row",
      mutate: async () => {
        await runtime.sql`
          delete from channel
          where id = ${seeded.otherChannelId}
        `;
      },
      expectedMirroredChanges: 1,
      snapshot,
      streamUrl: runtime.liveStreamUrl,
      walMirror: runtime.walMirror,
      runQuery: () => runChannelTableQuery(runtime.sql),
      formatResult: formatChannelRows,
      resultsEqual: sameResult,
    });

    console.log("");
    console.log(
      `[demo] complete: whole-table full-row query executed ${snapshot.runCount} time(s), and only channel-table changes caused reruns.`,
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
  const [{ id: otherMessageId }] = await sql<{ id: number }[]>`
    insert into message ("channelId", text, author)
    values (${otherChannelId}, 'channel table should ignore me', 'bot')
    returning id
  `;

  console.log(
    `[db] watchedChannelId=${watchedChannelId} otherChannelId=${otherChannelId} otherMessageId=${otherMessageId}`,
  );

  return {
    otherChannelId,
    otherMessageId,
    watchedChannelId,
  };
}

async function runChannelTableQuery(sql: Sql): Promise<ChannelRowResult[]> {
  return sql<ChannelRowResult[]>`
    select id, name
    from channel
    order by id
  `;
}

function formatChannelRows(result: ChannelRowResult[]): string[] {
  if (result.length === 0) {
    return ["channel table is empty"];
  }

  return result.map((row) => `channel#${row.id} name=${JSON.stringify(row.name)}`);
}

function sameResult(
  left: ChannelRowResult[],
  right: ChannelRowResult[],
): boolean {
  return JSON.stringify(left) === JSON.stringify(right);
}

main().catch((error) => {
  console.error("[demo] fatal error");
  console.error(error);
  process.exitCode = 1;
});
