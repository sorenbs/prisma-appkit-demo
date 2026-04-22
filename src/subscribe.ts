import { stream, type JsonBatch } from "@durable-streams/client";
import type { ChangeEvent, ControlEvent } from "@durable-streams/state";

const WAL_STREAM_NAME = "prisma-wal";

// represents database schema as defined by index.createSchema
export interface ChannelRow {
  id: number;
  name: string;
}

export interface MessageRow {
  author: string;
  channelId: number;
  createdAt: string;
  id: number;
  text: string;
}

// Narrow the shared state-protocol event types to the Prisma WAL tables used by this demo.
type PrismaWalChangeOperation = "delete" | "insert" | "update";
type SharedChangeHeaders = ChangeEvent["headers"];

type PrismaWalChangeEvent<
  TType extends string,
  TValue,
> = ChangeEvent<TValue> & {
  headers: Omit<SharedChangeHeaders, "operation"> & {
    operation: PrismaWalChangeOperation;
  };
  type: TType;
};

export type PrismaWalChange =
  | PrismaWalChangeEvent<"public.channel", ChannelRow>
  | PrismaWalChangeEvent<"public.message", MessageRow>;

export type PrismaWalEvent = PrismaWalChange | ControlEvent;
export type WalBatch = JsonBatch<PrismaWalEvent>;

export interface WalSubscription {
  unsubscribe(): void;
  url: string;
}

export async function subscribeToWalStream(args: {
  onBatch(batch: WalBatch): Promise<void> | void;
  streamsServerUrl: string;
}): Promise<WalSubscription> {
  const controller = new AbortController();
  const url = getWalStreamUrl(args.streamsServerUrl);

  const response = await stream<PrismaWalEvent>({
    live: true,
    offset: "-1",
    signal: controller.signal,
    url,
  });

  const unsubscribe = response.subscribeJson(async (batch) => {
    await args.onBatch(batch);
  });

  return {
    unsubscribe() {
      unsubscribe();
      controller.abort();
    },
    url,
  };
}

export function getWalStreamUrl(streamsServerUrl: string): string {
  return new URL(`v1/stream/${WAL_STREAM_NAME}`, withTrailingSlash(streamsServerUrl))
    .toString();
}

export async function waitForWalStream(
  streamsServerUrl: string,
  timeoutMs = 15_000,
): Promise<void> {
  const startedAt = Date.now();
  const url = new URL("v1/streams?limit=1000&offset=0", withTrailingSlash(streamsServerUrl));

  while (Date.now() - startedAt < timeoutMs) {
    const response = await fetch(url);

    if (response.ok) {
      const payload = (await response.json()) as unknown;

      if (
        Array.isArray(payload) &&
        payload.some(
          (streamRecord) =>
            isRecord(streamRecord) && streamRecord.name === WAL_STREAM_NAME,
        )
      ) {
        return;
      }
    }

    await Bun.sleep(250);
  }

  throw new Error(
    `Timed out waiting for ${WAL_STREAM_NAME} on ${streamsServerUrl}.`,
  );
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null;
}

function withTrailingSlash(url: string): string {
  return url.endsWith("/") ? url : `${url}/`;
}

export function isPrismaWalControlEvent(
  event: PrismaWalEvent,
): event is ControlEvent {
  return "control" in event.headers;
}

export function isPrismaWalChangeEvent(
  event: PrismaWalEvent,
): event is PrismaWalChange {
  return "operation" in event.headers;
}
