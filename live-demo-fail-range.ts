#!/usr/bin/env bun

import type { Sql } from "postgres";

import {
  captureQuerySnapshot,
  createSchema,
  expectFalseWake,
  expectNoRelevantChange,
  getTouchMeta,
  logMirroredRuntimeDetails,
  startMirroredLiveRuntime,
  tableKeyFor,
} from "./live-demo-support";

interface RangeResult {
  ids: number[];
}

interface SeededData {
  otherChannelId: number;
  watchedMessageId: number;
}

const QUERY_DESCRIPTION =
  "select ids from message where id >= 1 order by id";

async function main(): Promise<void> {
  const runtime = await startMirroredLiveRuntime({
    name: `prisma-appkit-live-demo-fail-range-${process.pid}`,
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
      "[live] this range predicate is not template-eligible, so the best mapping is the coarse table key for public.message.",
    );
    console.log(
      "[live] row-content updates inside the table can wake even when the returned id set is unchanged.",
    );
    console.log(`[query] ${QUERY_DESCRIPTION}`);

    let snapshot = await captureQuerySnapshot({
      reason: "initial",
      runCount: 0,
      runQuery: () => runRangeQuery(runtime.sql),
      formatResult: formatRangeResult,
      streamUrl: runtime.liveStreamUrl,
      subscription: {
        interestMode: "coarse",
        keys: [tableKeyFor("public.message")],
      },
    });

    snapshot = await expectNoRelevantChange({
      label: "insert into another table",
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
    });

    snapshot = await expectFalseWake({
      label: "update text on an in-range row",
      mutate: async () => {
        await runtime.sql`
          update message
          set text = 'still in the range'
          where id = ${seeded.watchedMessageId}
        `;
      },
      expectedMirroredChanges: 1,
      snapshot,
      streamUrl: runtime.liveStreamUrl,
      walMirror: runtime.walMirror,
      runQuery: () => runRangeQuery(runtime.sql),
      formatResult: formatRangeResult,
      resultsEqual: sameResult,
    });

    console.log("");
    console.log(
      `[demo] verified non-exact shape: range query executed ${snapshot.runCount} time(s), and a row-content update still forced a rerun.`,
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
  const [{ id: otherChannelId }] = await sql<{ id: number }[]>`
    insert into channel (name)
    values ('random')
    returning id
  `;
  const [{ id: watchedMessageId }] = await sql<{ id: number }[]>`
    insert into message ("channelId", text, author)
    values (${generalChannelId}, 'range watched row', 'system')
    returning id
  `;
  await sql`
    insert into message ("channelId", text, author)
    values (${otherChannelId}, 'range other row', 'bot')
  `;

  console.log(
    `[db] watchedMessageId=${watchedMessageId} otherChannelId=${otherChannelId}`,
  );

  return {
    otherChannelId,
    watchedMessageId,
  };
}

async function runRangeQuery(sql: Sql): Promise<RangeResult> {
  const rows = await sql<{ id: number }[]>`
    select id
    from message
    where id >= 1
    order by id
  `;

  return {
    ids: rows.map((row) => row.id),
  };
}

function formatRangeResult(result: RangeResult): string[] {
  return [`ids=[${result.ids.join(", ")}]`];
}

function sameResult(left: RangeResult, right: RangeResult): boolean {
  return JSON.stringify(left.ids) === JSON.stringify(right.ids);
}

main().catch((error) => {
  console.error("[demo] fatal error");
  console.error(error);
  process.exitCode = 1;
});
