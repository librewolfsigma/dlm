/** Background worker: download capture, context menus, native messaging bridge. */

import { extApi } from "./browser_api.js";
import { collectHeadersForUrl, sendNative } from "./native_client.js";
import {
  hasExcludedExtension,
  isHostExcluded,
  isHttpUrl,
  loadConfig,
  saveConfig,
} from "./rules.js";
import { getMediaForTab, installMediaSniffer, pickBestMedia } from "./sniffer.js";
import type { MediaKind } from "./sniffer.js";

const MENU_DOWNLOAD_LINK = "dlm-download-link";
const MENU_DOWNLOAD_PAGE = "dlm-download-media";
const MENU_ALL_LINKS = "dlm-all-links";

const inFlightIds = new Set<number>();

extApi.runtime.onInstalled.addListener(() => {
  extApi.contextMenus.removeAll(() => {
    extApi.contextMenus.create({
      id: MENU_DOWNLOAD_LINK,
      title: "Download with Seaway",
      contexts: ["link", "video", "audio", "image"],
    });
    extApi.contextMenus.create({
      id: MENU_DOWNLOAD_PAGE,
      title: "Send page media URL to Seaway",
      contexts: ["page"],
    });
    extApi.contextMenus.create({
      id: MENU_ALL_LINKS,
      title: "Send all links on page to Seaway",
      contexts: ["page"],
    });
  });
});

installMediaSniffer();

async function handoffDownload(
  item: chrome.downloads.DownloadItem,
  suggestedName?: string,
  suggest?: () => void,
): Promise<boolean> {
  if (inFlightIds.has(item.id)) return false;
  const cfg = await loadConfig();
  if (!cfg.enabled) return false;

  const url = item.finalUrl || item.url;
  if (!isHttpUrl(url)) return false;
  if (isHostExcluded(url, cfg.excludedHosts)) return false;
  if (item.referrer && isHostExcluded(item.referrer, cfg.excludedHosts)) return false;

  const candidateName = suggestedName || item.filename || url;
  if (hasExcludedExtension(candidateName, cfg.excludedExtensions)) return false;
  if (item.totalBytes > 0 && item.totalBytes < cfg.minBytes) return false;

  inFlightIds.add(item.id);
  try {
    const headers = await collectHeadersForUrl(url, item.referrer);
    const reply = await sendNative({
      op: "add_download",
      url,
      filename: suggestedName ? suggestedName.split(/[\\/]/).pop() : undefined,
      referer: item.referrer || undefined,
      user_agent: navigator.userAgent,
      headers,
      start_immediately: true,
    });

    if (!reply.ok) {
      // Never lose a download if daemon is unavailable — leave it to the browser.
      return false;
    }

    // MV3 race fix: settle the browser's pending filename determination BEFORE
    // cancelling, otherwise `cancel` can race the unresolved determination and
    // surface "download interrupted" noise or a second save prompt.
    suggest?.();
    try {
      await extApi.downloads.cancel(item.id);
      await extApi.downloads.erase({ id: item.id });
    } catch {
      // Browser may already have finished a very small cached download.
    }
    return true;
  } finally {
    inFlightIds.delete(item.id);
  }
}

// Chromium supports `onDeterminingFilename` (gives resolved server filename).
// Firefox MV3 uses `onCreated`.
if (extApi.downloads?.onDeterminingFilename) {
  extApi.downloads.onDeterminingFilename.addListener((item, suggest) => {
    // `suggest` must fire exactly once on every path: right before cancel on
    // success, or from `finally` for the early-outs below.
    let suggested = false;
    const suggestOnce = () => {
      if (!suggested) {
        suggested = true;
        suggest();
      }
    };
    void handoffDownload(item, item.filename, suggestOnce).finally(suggestOnce);
    return true;
  });
} else {
  extApi.downloads.onCreated.addListener((item) => {
    void handoffDownload(item);
  });
}

extApi.contextMenus.onClicked.addListener(async (info, tab) => {
  if (info.menuItemId === MENU_DOWNLOAD_LINK) {
    const url = info.linkUrl || info.srcUrl;
    if (!url || !isHttpUrl(url)) return;
    void (async () => {
      const headers = await collectHeadersForUrl(url, info.pageUrl);
      await sendNative({
        op: "add_download",
        url,
        referer: info.pageUrl || undefined,
        user_agent: navigator.userAgent,
        headers,
        tab_url: tab?.url,
        start_immediately: true,
      });
    })();
  } else if (info.menuItemId === MENU_DOWNLOAD_PAGE && tab?.id !== undefined) {
    const media = pickBestMedia(await getMediaForTab(tab.id));
    if (!media) return;
    void (async () => {
      const headers = await collectHeadersForUrl(media.url, tab.url);
      if (media.kind === "stream") {
        await sendNative({
          op: "add_media",
          url: media.url,
          referer: tab.url,
          user_agent: navigator.userAgent,
          headers,
        });
      } else {
        await sendNative({
          op: "add_download",
          url: media.url,
          referer: tab.url,
          user_agent: navigator.userAgent,
          headers,
          tab_url: tab.url,
          start_immediately: true,
        });
      }
    })();
  } else if (info.menuItemId === MENU_ALL_LINKS && tab?.id !== undefined) {
    void (async () => {
      const results = await extApi.scripting.executeScript({
        target: { tabId: tab.id! },
        func: () => {
          const seen = new Set<string>();
          const out: string[] = [];
          for (const a of Array.from(document.querySelectorAll("a[href]"))) {
            const href = (a as HTMLAnchorElement).href;
            if (!href.startsWith("http://") && !href.startsWith("https://")) continue;
            if (seen.has(href)) continue;
            seen.add(href);
            out.push(href);
            if (out.length >= 500) break;
          }
          return out;
        },
      });
      const urls = results[0]?.result ?? [];
      if (urls.length === 0) return;
      const ref = tab.url;
      const headers = ref ? await collectHeadersForUrl(ref, ref) : [];
      await sendNative({
        op: "add_batch",
        urls,
        referer: ref,
        user_agent: navigator.userAgent,
        headers,
      });
    })();
  }
});

extApi.runtime.onMessage.addListener((msg, sender, sendResponse) => {
  void (async () => {
    const m = msg as {
      type?: string;
      url?: string;
      page_url?: string;
      kind?: MediaKind;
      job_id?: string;
      config?: unknown;
    };
    if (m.type === "dlm_ping") {
      sendResponse(await sendNative({ op: "ping" }));
    } else if (m.type === "dlm_get_config") {
      sendResponse(await loadConfig());
    } else if (m.type === "dlm_set_config" && m.config) {
      await saveConfig(m.config as Awaited<ReturnType<typeof loadConfig>>);
      sendResponse({ ok: true });
    } else if (m.type === "dlm_get_media" && sender.tab?.id !== undefined) {
      sendResponse(await getMediaForTab(sender.tab.id));
    } else if (m.type === "dlm_get_tab_media") {
      const [active] = await extApi.tabs.query({ active: true, currentWindow: true });
      sendResponse(
        active?.id !== undefined
          ? await getMediaForTab(active.id)
          : { streams: [], media: [], fragments: [] },
      );
    } else if (m.type === "dlm_send_url" && typeof m.url === "string" && isHttpUrl(m.url)) {
      const ref =
        typeof m.page_url === "string" && isHttpUrl(m.page_url)
          ? m.page_url
          : sender.tab?.url;
      const headers = await collectHeadersForUrl(m.url, ref);
      if (m.kind === "stream") {
        sendResponse(
          await sendNative({
            op: "add_media",
            url: m.url,
            referer: ref,
            user_agent: navigator.userAgent,
            headers,
          }),
        );
      } else {
        sendResponse(
          await sendNative({
            op: "add_download",
            url: m.url,
            referer: ref,
            user_agent: navigator.userAgent,
            headers,
            tab_url: ref,
            start_immediately: true,
          }),
        );
      }
    } else if (
      m.type === "dlm_refresh_auth" &&
      typeof m.job_id === "string" &&
      typeof m.url === "string" &&
      isHttpUrl(m.url)
    ) {
      // Retry an expired/challenged job with fresh cookies from the current tab.
      const [active] = await extApi.tabs.query({ active: true, currentWindow: true });
      const ref = active?.url;
      const headers = await collectHeadersForUrl(m.url, ref);
      sendResponse(
        await sendNative({
          op: "refresh_auth",
          job_id: m.job_id,
          url: m.url,
          referer: ref,
          user_agent: navigator.userAgent,
          headers,
        }),
      );
    } else {
      sendResponse({ ok: false, error: "unknown message" });
    }
  })();
  return true;
});
