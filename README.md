# prisma-appkit-demo

Minimal Bun demo that:

- starts a local Prisma Dev Postgres runtime with `@prisma/dev`
- waits for the `prisma-wal` stream on the colocated Streams server
- subscribes to that WAL stream with `@durable-streams/client`
- logs every streamed data event while inserting, updating, and deleting rows
- verifies Prisma Studio-style metadata queries on fresh concurrent connections
- keeps the Prisma Dev runtime alive after the demo mutations so you can connect Prisma Studio

## Run

```sh
bun install
bun run src/index.ts
```

## Live Demo

```sh
bun install
bun run live
```

That example runs a joined SQL query and uses the Streams live `/touch/*`
system with exact fine watch keys, while suppressing unchanged results if the
live layer produces a conservative wakeup.

The app prints:

- a `npx prisma studio --url="..."` command for the Postgres connection after the demo completes
- the Streams base URL
- the full `prisma-wal` stream URL
- a readiness-gated handoff after the app connection and WAL subscriber have remained live

The process stays alive until you stop it with `Ctrl+C`.

## Bundle

```sh
bun run build
```

That writes `dist/bundle/index.js` and copies the `@prisma/streams-local` touch
runtime assets the same way the Studio compute bundle does.
