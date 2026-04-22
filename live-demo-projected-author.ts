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
  projectedFieldKeyFor,
  startMirroredLiveRuntime,
  templateIdFor,
  type TemplateDecl,
} from "./live-demo-support";

interface ProjectedAuthorResult {
  author: string | null;
}

interface SeededData {
  otherMessageId: number;
  watchedMessageId: number;
}

const QUERY_DESCRIPTION =
  "select author for one exact message row using membership plus projected-field invalidation";

const MESSAGE_BY_ID_TEMPLATE: TemplateDecl = {
  entity: "public.message",
  fields: [{ name: "id", encoding: "int64" }],
};

async function main(): Promise<void> {
  const runtime = await startMirroredLiveRuntime({
    name: `prisma-appkit-live-demo-projected-author-${process.pid}`,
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
      `[live] query subscription watches membership(message.id=${seeded.watchedMessageId}) plus projectedField(message.author)`,
    );
    console.log(
      "[live] same-row text updates should stay quiet, author changes should wake, and delete should wake via membership.",
    );
    console.log(`[query] ${QUERY_DESCRIPTION}`);

    let snapshot = await captureQuerySnapshot({
      reason: "initial",
      runCount: 0,
      runQuery: () => runProjectedAuthorQuery(runtime.sql, seeded.watchedMessageId),
      formatResult: formatProjectedAuthorResult,
      streamUrl: runtime.liveStreamUrl,
      subscription: createProjectedAuthorSubscription(seeded.watchedMessageId),
    });

    snapshot = await expectNoRelevantChange({
      label: "update another message row",
      mutate: async () => {
        await runtime.sql`
          update message
          set author = 'bob'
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
      label: "update author on the watched row",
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
      runQuery: () => runProjectedAuthorQuery(runtime.sql, seeded.watchedMessageId),
      formatResult: formatProjectedAuthorResult,
      resultsEqual: sameResult,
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
      runQuery: () => runProjectedAuthorQuery(runtime.sql, seeded.watchedMessageId),
      formatResult: formatProjectedAuthorResult,
      resultsEqual: sameResult,
    });

    console.log("");
    console.log(
      `[demo] complete: projected scalar-field query executed ${snapshot.runCount} time(s), and only membership or watched-field changes caused reruns.`,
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
    values (${generalChannelId}, 'projected watched row', 'system')
    returning id
  `;
  const [{ id: otherMessageId }] = await sql<{ id: number }[]>`
    insert into message ("channelId", text, author)
    values (${randomChannelId}, 'projected other row', 'bot')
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

async function runProjectedAuthorQuery(
  sql: Sql,
  messageId: number,
): Promise<ProjectedAuthorResult> {
  const rows = await sql<{ author: string }[]>`
    select author
    from message
    where id = ${messageId}
  `;

  return {
    author: rows[0]?.author ?? null,
  };
}

function createProjectedAuthorSubscription(messageId: number) {
  const templateId = templateIdFor(
    MESSAGE_BY_ID_TEMPLATE.entity,
    getSortedFieldNames(MESSAGE_BY_ID_TEMPLATE.fields),
  );
  const encodedMessageId = encodeInt64TemplateArg(messageId);

  return {
    exact: true as const,
    interestMode: "fine" as const,
    keys: [
      membershipKeyFor(templateId, [encodedMessageId]),
      projectedFieldKeyFor(templateId, "author", [encodedMessageId]),
    ],
    templateIdsUsed: [templateId],
  };
}

function formatProjectedAuthorResult(
  result: ProjectedAuthorResult,
): string[] {
  return [`author=${result.author === null ? "null" : JSON.stringify(result.author)}`];
}

function sameResult(
  left: ProjectedAuthorResult,
  right: ProjectedAuthorResult,
): boolean {
  return left.author === right.author;
}

main().catch((error) => {
  console.error("[demo] fatal error");
  console.error(error);
  process.exitCode = 1;
});
