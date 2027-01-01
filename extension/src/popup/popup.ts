import { extApi } from "../browser_api.js";
import type { ExtensionConfig } from "../rules.js";
import type { SniffedMedia, TabMediaBuckets } from "../sniffer.js";

const statusEl = document.getElementById("status") as HTMLSpanElement;
const badgeEl = document.getElementById("ext-badge") as HTMLSpanElement;
const chkEnabled = document.getElementById("chk-enabled") as HTMLInputElement;
const chkVideo = document.getElementById("chk-video") as HTMLInputElement;
const chkPauseSite = document.getElementById("chk-pause-site") as HTMLInputElement;
const mediaList = document.getElementById("media-list") as HTMLUListElement;
const fragDetails = document.getElementById("frag-details") as HTMLDetailsElement;
const fragSummary = document.getElementById("frag-summary") as HTMLElement;
const fragList = document.getElementById("frag-list") as HTMLUListElement;

let currentCfg: ExtensionConfig | null = null;
let currentHost = "";
let currentPageUrl = "";

function renderBadge(enabled: boolean): void {
  badgeEl.textContent = enabled ? "ON" : "OFF";
  badgeEl.className = enabled ? "badge on" : "badge off";
}

function siteHost(url: string): string {
  try {
    return new URL(url).hostname.toLowerCase();
  } catch {
    return "";
  }
}

function isSitePaused(host: string): boolean {
  if (!currentCfg || !host) return false;
  return currentCfg.excludedHosts.some((entry) => {
    const e = entry.trim().toLowerCase();
    return e.length > 0 && (host === e || host.endsWith(`.${e}`));
  });
}

function renderSiteToggle(): void {
  chkPauseSite.disabled = !currentHost;
  chkPauseSite.title = currentHost || "no active tab URL";
  chkPauseSite.checked = isSitePaused(currentHost);
}

async function init(): Promise<void> {
  const ping = (await extApi.runtime.sendMessage({ type: "dlm_ping" })) as {
    ok: boolean;
    daemon_version?: string;
  };
  if (ping?.ok) {
    statusEl.textContent = `Connected (v${ping.daemon_version ?? "?"})`;
    statusEl.className = "status ok";
  } else {
    statusEl.textContent = "Daemon offline";
    statusEl.className = "status err";
  }

  currentCfg = (await extApi.runtime.sendMessage({ type: "dlm_get_config" })) as ExtensionConfig;
  chkEnabled.checked = currentCfg.enabled;
  chkVideo.checked = currentCfg.showVideoButton;
  renderBadge(currentCfg.enabled);

  const [active] = await extApi.tabs.query({ active: true, currentWindow: true });
  currentHost = siteHost(active?.url ?? "");
  currentPageUrl = active?.url ?? "";
  renderSiteToggle();

  const buckets = (await extApi.runtime.sendMessage({
    type: "dlm_get_tab_media",
  })) as TabMediaBuckets;
  renderMedia(buckets ?? { streams: [], media: [], fragments: [] });
}

function formatSize(bytes?: number): string {
  if (!bytes || bytes <= 0) return "";
  if (bytes >= 1024 * 1024) return `${(bytes / (1024 * 1024)).toFixed(1)} MB`;
  return `${Math.round(bytes / 1024)} KB`;
}

function tagFor(item: SniffedMedia): string {
  const low = item.url.toLowerCase();
  if (item.kind === "stream") return low.includes(".mpd") ? "DASH" : "HLS";
  if (item.kind === "fragment") return "CHUNK";
  const ext = low.split("?")[0]?.split(".").pop();
  if (ext && ext.length <= 5) return ext.toUpperCase();
  return item.mime.startsWith("audio/") ? "AUDIO" : "VIDEO";
}

function buildRow(item: SniffedMedia): HTMLLIElement {
  const li = document.createElement("li");
  const tag = document.createElement("span");
  tag.className = item.kind === "stream" ? "kind-tag stream" : item.kind === "fragment" ? "kind-tag frag" : "kind-tag";
  tag.textContent = tagFor(item);

  const name = document.createElement("span");
  name.className = "media-name";
  name.textContent = item.url.split("?")[0]?.split("/").pop() || item.mime;
  name.title = item.url;

  const sizeEl = document.createElement("span");
  sizeEl.className = "media-size";
  sizeEl.textContent = formatSize(item.size);

  const btn = document.createElement("button");
  btn.className = "btn";
  btn.textContent = item.kind === "stream" ? "Stream" : "Get";
  btn.addEventListener("click", () => {
    btn.disabled = true;
    btn.textContent = "...";
    void extApi.runtime
      .sendMessage({
        type: "dlm_send_url",
        url: item.url,
        kind: item.kind,
        page_url: currentPageUrl,
      })
      .then((r) => {
        const rep = r as { ok?: boolean };
        btn.textContent = rep?.ok ? (item.kind === "stream" ? "Queued" : "Sent") : "Err";
      });
  });

  li.append(tag, name, sizeEl, btn);
  return li;
}

function renderMedia(buckets: TabMediaBuckets): void {
  mediaList.replaceChildren();
  const top = [...buckets.streams, ...buckets.media];
  if (top.length === 0) {
    const li = document.createElement("li");
    li.className = "empty";
    li.textContent =
      buckets.fragments.length > 0
        ? "Only raw fragments detected (see below)."
        : "No direct media detected.";
    mediaList.appendChild(li);
  } else {
    for (const item of top) mediaList.appendChild(buildRow(item));
  }

  fragList.replaceChildren();
  if (buckets.fragments.length > 0) {
    fragDetails.hidden = false;
    fragSummary.textContent = `Fragments (${buckets.fragments.length} — raw chunks, may not play alone)`;
    for (const f of buckets.fragments) fragList.appendChild(buildRow(f));
  } else {
    fragDetails.hidden = true;
  }
}

async function persistToggle(): Promise<void> {
  if (!currentCfg) return;
  currentCfg = {
    ...currentCfg,
    enabled: chkEnabled.checked,
    showVideoButton: chkVideo.checked,
  };
  renderBadge(currentCfg.enabled);
  await extApi.runtime.sendMessage({ type: "dlm_set_config", config: currentCfg });
}

// "Pause on this site" toggles the active tab's hostname in excludedHosts.
chkPauseSite.addEventListener("change", () => {
  void (async () => {
    if (!currentCfg || !currentHost) return;
    const set = new Set(currentCfg.excludedHosts);
    if (chkPauseSite.checked) {
      set.add(currentHost);
    } else {
      // Remove the exact host and any wildcard-style duplicates of it.
      for (const entry of Array.from(set)) {
        const e = entry.trim().toLowerCase();
        if (currentHost === e || currentHost.endsWith(`.${e}`) || e.endsWith(`.${currentHost}`)) {
          set.delete(entry);
        }
      }
    }
    currentCfg = { ...currentCfg, excludedHosts: Array.from(set).sort() };
    renderSiteToggle();
    await extApi.runtime.sendMessage({ type: "dlm_set_config", config: currentCfg });
  })();
});

chkEnabled.addEventListener("change", () => void persistToggle());
chkVideo.addEventListener("change", () => void persistToggle());

// Retry an expired / challenge-failed job with fresh cookies from the active tab.
const authJobId = document.getElementById("auth-job-id") as HTMLInputElement;
const btnAuthRetry = document.getElementById("btn-auth-retry") as HTMLButtonElement;
btnAuthRetry.addEventListener("click", () => {
  const jobId = authJobId.value.trim();
  if (!jobId) return;
  btnAuthRetry.disabled = true;
  void (async () => {
    const [active] = await extApi.tabs.query({ active: true, currentWindow: true });
    const url = active?.url ?? "";
    const rep = (await extApi.runtime.sendMessage({
      type: "dlm_refresh_auth",
      job_id: jobId,
      url,
    })) as { ok?: boolean } | undefined;
    btnAuthRetry.textContent = rep?.ok ? "Sent" : "Err";
    btnAuthRetry.disabled = false;
  })();
});

void init();
