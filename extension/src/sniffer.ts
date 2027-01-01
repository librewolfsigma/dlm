/** Bucketed media sniffer persisted in `storage.session`.
 *  Keeps playlists (`stream`), full progressive files (`media`), and raw chunks (`fragment`)
 *  in separate capped buckets so 40 incoming `.ts`/`.m4s` segments never evict `.m3u8`/`.mpd`. */

import { extApi } from "./browser_api.js";
import { isHttpUrl } from "./rules.js";

export type MediaKind = "stream" | "media" | "fragment";

export interface SniffedMedia {
  url: string;
  mime: string;
  kind: MediaKind;
  size?: number;
  seenAt: number;
}

export interface TabMediaBuckets {
  streams: SniffedMedia[];
  media: SniffedMedia[];
  fragments: SniffedMedia[];
}

const SESSION_KEY = "seaway_sniffed_tabs_v2";
const MAX_STREAMS = 20;
const MAX_MEDIA = 30;
const MAX_FRAGMENTS = 30;
const MAX_TABS = 30;
const MIN_MEDIA_BYTES = 16 * 1024; // keeps tiny UI chimes out while catching ~39 KB MP3 clips

const PLAYLIST_MIMES = [
  "application/vnd.apple.mpegurl",
  "application/x-mpegurl",
  "application/dash+xml",
];
const FRAGMENT_MIMES = ["video/mp2t", "video/iso.segment", "audio/iso.segment"];
const FRAGMENT_EXTS = [".ts", ".m4s", ".cmfv", ".cmfa", ".fmp4", ".m4f"];
const MEDIA_EXTS = [".mp4", ".mkv", ".webm", ".mov", ".m4a", ".mp3", ".ogg", ".opus", ".flac", ".wav"];
const FRAG_PATH_RE = /\/(seg|segment|chunk|frag)[_-]?\d+/i;
const AD_HOST_RE = /(doubleclick\.net|googlesyndication\.com|googleadservices\.com|\/ads\/)/i;

const memCache = new Map<number, TabMediaBuckets>();
let hydrated = false;

function emptyBuckets(): TabMediaBuckets {
  return { streams: [], media: [], fragments: [] };
}

function hasSessionStorage(): boolean {
  return Boolean((extApi.storage as unknown as { session?: chrome.storage.StorageArea }).session);
}

/** Pure classifier (exported for unit tests). */
export function classifyMedia(url: string, mime: string, size?: number): MediaKind | null {
  let pathname = "";
  let hasRangeQuery = false;
  try {
    const parsed = new URL(url);
    pathname = parsed.pathname.toLowerCase();
    hasRangeQuery = parsed.searchParams.has("range") || parsed.searchParams.has("bytestart");
  } catch {
    return null;
  }
  const m = mime.split(";")[0]?.trim().toLowerCase() ?? "";

  if (PLAYLIST_MIMES.includes(m) || pathname.endsWith(".m3u8") || pathname.endsWith(".mpd")) {
    return "stream";
  }
  if (
    FRAGMENT_MIMES.includes(m) ||
    FRAGMENT_EXTS.some((ext) => pathname.endsWith(ext)) ||
    FRAG_PATH_RE.test(pathname) ||
    hasRangeQuery
  ) {
    return "fragment";
  }
  const isMedia =
    m.startsWith("video/") ||
    m.startsWith("audio/") ||
    MEDIA_EXTS.some((ext) => pathname.endsWith(ext));
  if (!isMedia) return null;
  if (size !== undefined && size < MIN_MEDIA_BYTES) return null;
  return "media";
}

function streamRank(url: string): number {
  const low = url.toLowerCase();
  if (low.includes("master") || low.includes("manifest")) return 0;
  if (low.includes("playlist") || low.includes("index")) return 1;
  return 2;
}

function sortBuckets(b: TabMediaBuckets): TabMediaBuckets {
  const streams = [...b.streams].sort((a, c) => {
    const ra = streamRank(a.url) - streamRank(c.url);
    if (ra !== 0) return ra;
    return c.seenAt - a.seenAt;
  });
  const media = [...b.media].sort((a, c) => {
    const adDiff = Number(AD_HOST_RE.test(a.url)) - Number(AD_HOST_RE.test(c.url));
    if (adDiff !== 0) return adDiff;
    const sizeDiff = (c.size ?? -1) - (a.size ?? -1);
    if (sizeDiff !== 0) return sizeDiff;
    return c.seenAt - a.seenAt;
  });
  const fragments = [...b.fragments].sort((a, c) => c.seenAt - a.seenAt);
  return { streams, media, fragments };
}

export function pickBestMedia(buckets: TabMediaBuckets): SniffedMedia | undefined {
  const sorted = sortBuckets(buckets);
  return sorted.streams[0] ?? sorted.media[0];
}

function parseContentRangeTotal(value: string): number | undefined {
  const slash = value.lastIndexOf("/");
  if (slash < 0) return undefined;
  const totalStr = value.slice(slash + 1).trim();
  if (totalStr === "*") return undefined;
  const total = Number.parseInt(totalStr, 10);
  return Number.isFinite(total) && total > 0 ? total : undefined;
}

async function hydrateOnce(): Promise<void> {
  if (hydrated) return;
  hydrated = true;
  if (!hasSessionStorage()) return;
  try {
    const raw = await extApi.storage.session.get(SESSION_KEY);
    const obj = raw[SESSION_KEY] as Record<string, TabMediaBuckets> | undefined;
    if (!obj) return;
    for (const [k, v] of Object.entries(obj)) {
      const id = Number.parseInt(k, 10);
      if (Number.isFinite(id) && v && Array.isArray(v.streams) && Array.isArray(v.media)) {
        memCache.set(id, {
          streams: v.streams.slice(0, MAX_STREAMS),
          media: v.media.slice(0, MAX_MEDIA),
          fragments: Array.isArray(v.fragments) ? v.fragments.slice(0, MAX_FRAGMENTS) : [],
        });
      }
    }
  } catch {
    // Ignore storage unavailability on restricted contexts.
  }
}

async function persist(): Promise<void> {
  if (!hasSessionStorage()) return;
  while (memCache.size > MAX_TABS) {
    const firstKey = memCache.keys().next().value;
    if (firstKey === undefined) break;
    memCache.delete(firstKey);
  }
  const obj: Record<string, TabMediaBuckets> = {};
  for (const [tabId, b] of memCache.entries()) {
    obj[String(tabId)] = b;
  }
  try {
    await extApi.storage.session.set({ [SESSION_KEY]: obj });
  } catch {
    // Keep in-memory cache working even if session quota is hit.
  }
}

export function installMediaSniffer(): void {
  extApi.webRequest.onHeadersReceived.addListener(
    (details): chrome.webRequest.BlockingResponse | undefined => {
      if (details.tabId < 0 || details.statusCode < 200 || details.statusCode >= 300) {
        return undefined;
      }
      if (!isHttpUrl(details.url)) return undefined;

      const hdrs = details.responseHeaders ?? [];
      let contentType = "";
      let contentLength: number | undefined;
      let totalFromRange: number | undefined;
      for (const h of hdrs) {
        const name = h.name.toLowerCase();
        if (name === "content-type" && h.value) {
          contentType = h.value.split(";")[0]?.trim().toLowerCase() ?? "";
        } else if (name === "content-length" && h.value) {
          const parsed = Number.parseInt(h.value, 10);
          if (Number.isFinite(parsed) && parsed > 0) contentLength = parsed;
        } else if (name === "content-range" && h.value) {
          totalFromRange = parseContentRangeTotal(h.value);
        }
      }

      const fullSize = totalFromRange ?? contentLength;
      const kind = classifyMedia(details.url, contentType, fullSize);
      if (!kind) return undefined;

      void hydrateOnce().then(() => {
        const buckets = memCache.get(details.tabId) ?? emptyBuckets();
        const target =
          kind === "stream"
            ? buckets.streams
            : kind === "media"
              ? buckets.media
              : buckets.fragments;
        const maxLen =
          kind === "stream" ? MAX_STREAMS : kind === "media" ? MAX_MEDIA : MAX_FRAGMENTS;

        const existing = target.find((item) => item.url === details.url);
        if (existing) {
          if (fullSize !== undefined && (existing.size === undefined || fullSize > existing.size)) {
            existing.size = fullSize;
            void persist();
          }
          return;
        }

        target.unshift({
          url: details.url,
          mime: contentType,
          kind,
          size: fullSize,
          seenAt: Date.now(),
        });
        if (target.length > maxLen) target.length = maxLen;
        memCache.set(details.tabId, buckets);
        void persist();
      });

      return undefined;
    },
    { urls: ["http://*/*", "https://*/*"] },
    ["responseHeaders"],
  );

  extApi.tabs.onRemoved.addListener((tabId) => {
    void hydrateOnce().then(() => {
      if (memCache.delete(tabId)) {
        void persist();
      }
    });
  });
}

export async function getMediaForTab(tabId: number): Promise<TabMediaBuckets> {
  await hydrateOnce();
  return sortBuckets(memCache.get(tabId) ?? emptyBuckets());
}
