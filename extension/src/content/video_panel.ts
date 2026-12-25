/** Minimal classic flat download bar on direct `<video>` elements (closed Shadow DOM, zero blur/slop). */

(() => {
  const api: typeof chrome =
    (globalThis as unknown as { browser?: typeof chrome }).browser ?? chrome;

  let enabled = true;
  const attached = new WeakMap<HTMLVideoElement, HTMLElement>();

  function isDirectHttpSrc(src: string): boolean {
    return src.startsWith("http://") || src.startsWith("https://");
  }

  function makeBar(video: HTMLVideoElement): HTMLElement {
    const host = document.createElement("div");
    host.style.position = "absolute";
    host.style.zIndex = "2147483640";
    host.style.top = "6px";
    host.style.insetInlineEnd = "6px";
    host.style.pointerEvents = "auto";

    const shadow = host.attachShadow({ mode: "closed" });
    const btn = document.createElement("button");
    btn.type = "button";
    btn.textContent = "Download with Seaway";
    btn.style.cssText = [
      "all: initial",
      "font-family: system-ui, -apple-system, 'Segoe UI', sans-serif",
      "font-size: 11px",
      "font-weight: 600",
      "color: #1a1d21",
      "background: #f3f3f3",
      "border: 1px solid #8a94a6",
      "border-radius: 2px",
      "padding: 3px 8px",
      "cursor: pointer",
    ].join(";");

    btn.addEventListener("mouseenter", () => {
      btn.style.background = "#e4ebf5";
      btn.style.borderColor = "#1e62b0";
    });
    btn.addEventListener("mouseleave", () => {
      btn.style.background = "#f3f3f3";
      btn.style.borderColor = "#8a94a6";
    });
    btn.addEventListener("click", (ev) => {
      ev.preventDefault();
      ev.stopPropagation();
      const src = video.currentSrc || video.src;
      if (!isDirectHttpSrc(src)) return;
      btn.textContent = "Sent";
      void api.runtime.sendMessage({ type: "dlm_send_url", url: src }).then(() => {
        setTimeout(() => {
          btn.textContent = "Download with Seaway";
        }, 1200);
      });
    });

    shadow.appendChild(btn);
    return host;
  }

  function scan(): void {
    if (!enabled) return;
    const videos = document.querySelectorAll("video");
    for (const v of videos) {
      if (attached.has(v)) continue;
      const src = v.currentSrc || v.src;
      if (!isDirectHttpSrc(src)) continue;
      const parent = v.parentElement;
      if (!parent) continue;
      if (getComputedStyle(parent).position === "static") {
        parent.style.position = "relative";
      }
      const bar = makeBar(v);
      parent.appendChild(bar);
      attached.set(v, bar);
    }
  }

  void api.runtime.sendMessage({ type: "dlm_get_config" }).then((cfg: unknown) => {
    const c = cfg as { enabled?: boolean; showVideoButton?: boolean } | undefined;
    enabled = Boolean(c?.enabled && c?.showVideoButton);
    if (!enabled) return;
    scan();
    const obs = new MutationObserver(() => scan());
    obs.observe(document.documentElement, { childList: true, subtree: true });
  });
})();
