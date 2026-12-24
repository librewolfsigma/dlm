import esbuild from "esbuild";
import { cpSync, mkdirSync, rmSync } from "node:fs";
import { join } from "node:path";

const targets = [
  { name: "chromium", manifest: "manifest.chromium.json" },
  { name: "firefox", manifest: "manifest.firefox.json" },
];

for (const target of targets) {
  const outDir = join("dist", target.name);
  rmSync(outDir, { recursive: true, force: true });
  mkdirSync(outDir, { recursive: true });

  await esbuild.build({
    entryPoints: [
      "src/background.ts",
      "src/content/video_panel.ts",
      "src/popup/popup.ts",
    ],
    bundle: true,
    format: "esm",
    target: "es2022",
    outdir: outDir,
    entryNames: "[name]",
    minify: true,
    sourcemap: false,
    logLevel: "warning",
  });

  // Content scripts run cleanly as classic IIFE across both browsers.
  await esbuild.build({
    entryPoints: ["src/content/video_panel.ts"],
    bundle: true,
    format: "iife",
    target: "es2022",
    outfile: join(outDir, "video_panel.js"),
    minify: true,
    logLevel: "warning",
  });

  cpSync(target.manifest, join(outDir, "manifest.json"));
  cpSync("src/popup/popup.html", join(outDir, "popup.html"));
  cpSync("src/popup/popup.css", join(outDir, "popup.css"));
  console.log(`Built extension -> ${outDir}`);
}
