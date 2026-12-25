/** Passive media stream observer persisted in `storage.session` so MV3 worker sleep never loses tabs. */

import { extApi } from "./browser_api.js";
import { isHttpUrl } from "./rules.js";

export interface SniffedMedia {
  url: string;
  mime: string;
  size?: number;
  seenAt: number;
}

const SESSION_KEY = "dlm_sniffed_tabs_v1";
const MAX_ITEMS_PER_TAB = 40;
const MAX_TABS = 30;
const MEDIA_MIME_PREFIXES = ["video/", "audio/"];
const PLAYLIST_MIMES = [
  "application/vnd.apple.mpegurl",
  "application/x-mpegurl",
  "application/dash+xml",
];

const memCache = new Map<number, SniffedMedia[]>();
let hydrated = false;

function hasSessionStorage(): boolean {
  return Boolean((extApi.storage as unknown as { session?: chrome.storage.StorageArea }).session);
}

async function hydrateOnce(): Promise<void> {
  if (hydrated) return;
  hydrated = true;
  if (!hasSessionStorage()) return;
  try {
    const raw = await extApi.storage.session.get(SESSION_KEY);
    const obj = raw[SESSION_KEY] as Record<string, SniffedMedia[]> | undefined;
    if (!obj) return;
    for (const [k, v] of Object.entries(obj)) {
      const id = Number.parseInt(k, 10);
      if (Number.isFinite(id) && Array.isArray(v)) {
        memCache.set(id, v.slice(0, MAX_ITEMS_PER_TAB));
      }
    }
  } catch {
    // Ignore storage unavailability on restricted contexts.
  }
}

async function persist(): Promise<void> {
  if (!hasSessionStorage()) return;
  // Evict oldest tabs if cache grows beyond MAX_TABS.
  while (memCache.size > MAX_TABS) {
    const firstKey = memCache.keys().next().value;
    if (firstKey === undefined) break;
    memCache.delete(firstKey);
  }
  const obj: Record<string, SniffedMedia[]> = {};
  for (const [tabId, list] of memCache.entries()) {
    obj[String(tabId)] = list;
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
      for (const h of hdrs) {
        const name = h.name.toLowerCase();
        if (name === "content-type" && h.value) {
          contentType = h.value.split(";")[0]?.trim().toLowerCase() ?? "";
        } else if (name === "content-length" && h.value) {
          const parsed = Number.parseInt(h.value, 10);
          if (Number.isFinite(parsed) && parsed > 0) contentLength = parsed;
        }
      }

      const isPlaylist = PLAYLIST_MIMES.includes(contentType);
      const isMedia = MEDIA_MIME_PREFIXES.some((p) => contentType.startsWith(p)) || isPlaylist;
      if (!isMedia) return undefined;
      if (contentLength !== undefined && contentLength < 100 * 1024 && !isPlaylist) {
        return undefined;
      }

      void hydrateOnce().then(() => {
        const list = memCache.get(details.tabId) ?? [];
        if (list.some((item) => item.url === details.url)) return;
        list.unshift({
          url: details.url,
          mime: contentType,
          size: contentLength,
          seenAt: Date.now(),
        });
        if (list.length > MAX_ITEMS_PER_TAB) list.length = MAX_ITEMS_PER_TAB;
        memCache.set(details.tabId, list);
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

export async function getMediaForTab(tabId: number): Promise<SniffedMedia[]> {
  await hydrateOnce();
  return memCache.get(tabId) ?? [];
}
