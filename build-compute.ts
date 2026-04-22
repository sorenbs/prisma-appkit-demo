#!/usr/bin/env bun

import { cp, mkdir, rename, rm } from "node:fs/promises";
import { createRequire } from "node:module";
import { dirname, join, resolve } from "node:path";

const outDir = resolve(process.argv[2] ?? "dist");
const bundleDir = join(outDir, "bundle");

console.log("[build] output dir:", outDir);

await rm(outDir, { force: true, recursive: true });
await mkdir(bundleDir, { recursive: true });

const build = await Bun.build({
  entrypoints: [join(import.meta.dirname, "src/index.ts")],
  minify: false,
  outdir: bundleDir,
  sourcemap: "none",
  target: "bun",
});

if (!build.success) {
  console.error("[build] bundle failed");
  for (const log of build.logs) {
    console.error(log.message);
  }
  process.exit(1);
}

const bundledEntrypoint = build.outputs.find((output) =>
  output.path.endsWith(".js"),
);
const finalEntrypoint = join(bundleDir, "index.js");

if (bundledEntrypoint && bundledEntrypoint.path !== finalEntrypoint) {
  await rename(bundledEntrypoint.path, finalEntrypoint);
}

await copyStreamsTouchRuntimeAssets(outDir);

console.log(`[build] bundle entrypoint: ${finalEntrypoint}`);
console.log("[build] done");

async function copyStreamsTouchRuntimeAssets(outputDir: string): Promise<void> {
  const require = createRequire(import.meta.url);
  const prismaDevPackagePath = require.resolve("@prisma/dev/package.json");
  const prismaDevRequire = createRequire(prismaDevPackagePath);
  const streamsLocalPackagePath = prismaDevRequire.resolve(
    "@prisma/streams-local/package.json",
  );
  const streamsLocalRoot = dirname(streamsLocalPackagePath);
  const betterResultPackagePath = prismaDevRequire.resolve(
    "better-result/package.json",
  );
  const betterResultRoot = dirname(betterResultPackagePath);

  await cp(join(streamsLocalRoot, "dist", "touch"), join(outputDir, "touch"), {
    recursive: true,
  });
  await cp(
    betterResultRoot,
    join(outputDir, "node_modules", "better-result"),
    { recursive: true },
  );

  console.log("[build] copied Prisma Streams touch runtime assets");
}
