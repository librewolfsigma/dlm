/** Unit tests for the pure media classifier in src/sniffer.ts.
 *  Compiles the module with esbuild (bundling its browser shim) and asserts the
 *  ordered cases: playlists (incl. text/plain disguise), fragments, MP3 size floor,
 *  and the `?orange=1` false-positive guard. */

import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { build } from "esbuild";

// `browser_api.ts` reads the `chrome` global at module scope; stub it for Node.
globalThis.chrome ??= {};

const dir = mkdtempSync(join(tmpdir(), "classify-"));
try {
  await build({
    entryPoints: ["src/sniffer.ts"],
    bundle: true,
    format: "esm",
    target: "es2022",
    outfile: join(dir, "sniffer.mjs"),
    logLevel: "silent",
  });
  // Windows: dynamic import() requires a file:// URL, not a bare absolute path
  // (ERR_UNSUPPORTED_ESM_URL_SCHEME) — pathToFileURL is the portable form.
  const { classifyMedia } = await import(pathToFileURL(join(dir, "sniffer.mjs")).href);

  let passed = 0;
  const failed = [];
  const check = (label, actual, expected) => {
    try {
      assert.equal(actual, expected);
      passed++;
    } catch {
      failed.push(`${label}: expected ${JSON.stringify(expected)}, got ${JSON.stringify(actual)}`);
    }
  };

  // 1. Playlists are `stream` even when served as text/plain.
  check("m3u8 as text/plain", classifyMedia("https://ex.com/hls/index.m3u8", "text/plain"), "stream");
  check("m3u8 vnd.apple.mpegurl", classifyMedia("https://ex.com/a/b.m3u8", "application/vnd.apple.mpegurl"), "stream");
  check("mpd dash+xml", classifyMedia("https://ex.com/dash/manifest.mpd", "application/dash+xml"), "stream");
  check("mpd as octet-stream", classifyMedia("https://ex.com/stream.mpd", "application/octet-stream"), "stream");

  // 2. Raw segments are `fragment`.
  check("m4s", classifyMedia("https://ex.com/v/seg-42.m4s", "video/iso.segment"), "fragment");
  check("ts", classifyMedia("https://ex.com/live/entry0.ts", "video/mp2t"), "fragment");
  check("chunk-03 path", classifyMedia("https://ex.com/media/chunk-03", "video/mp4"), "fragment");
  check("explicit range query", classifyMedia("https://ex.com/a.mp4?range=0-1000", "video/mp4"), "fragment");

  // 3. Full progressive media: 16 KiB floor catches ~39 KB MP3s, drops 4 KB chimes.
  check("39 KB MP3 is media", classifyMedia("https://ex.com/pod/ep1.mp3", "audio/mpeg", 39 * 1024), "media");
  check("4 KB MP3 dropped", classifyMedia("https://ex.com/ui/ding.mp3", "audio/mpeg", 4 * 1024), null);
  check("big MP4 is media", classifyMedia("https://ex.com/movie.mp4", "video/mp4", 734003200), "media");

  // 4. `?orange=1` must NOT falsely match the fragment `range` query check.
  check("orange query not fragment", classifyMedia("https://ex.com/pod/ep1.mp3?orange=1", "audio/mpeg", 39 * 1024), "media");
  check("orange query mp4 not fragment", classifyMedia("https://ex.com/movie.mp4?orange=1", "video/mp4"), "media");

  // 5. Non-media stays out.
  check("html null", classifyMedia("https://ex.com/page.html", "text/html"), null);
  check("invalid url null", classifyMedia("not-a-url", "video/mp4"), null);

  rmSync(dir, { recursive: true, force: true });
  if (failed.length > 0) {
    console.error(`classifyMedia: ${failed.length} FAILED (of ${passed + failed.length}):`);
    for (const f of failed) console.error("  -", f);
    process.exit(1);
  }
  console.log(`classifyMedia: ${passed}/${passed} cases passed`);
} catch (err) {
  rmSync(dir, { recursive: true, force: true });
  console.error("classifyMedia test harness error:", err);
  process.exit(1);
}
