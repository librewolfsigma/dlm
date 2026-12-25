/** Persistent capture preferences & domain/extension filtering rules. */

import { extApi } from "./browser_api.js";

export interface ExtensionConfig {
  enabled: boolean;
  showVideoButton: boolean;
  minBytes: number;
  excludedHosts: string[];
  excludedExtensions: string[];
}

export const DEFAULT_CONFIG: ExtensionConfig = {
  enabled: true,
  showVideoButton: true,
  minBytes: 64 * 1024, // ignore tiny icons/configs/scripts
  excludedHosts: ["localhost", "127.0.0.1"],
  excludedExtensions: ["html", "htm", "xhtml", "json", "xml", "css", "js", "mjs", "txt"],
};

const STORAGE_KEY = "dlm_config_v1";

export async function loadConfig(): Promise<ExtensionConfig> {
  const raw = await extApi.storage.local.get(STORAGE_KEY);
  const saved = raw[STORAGE_KEY] as Partial<ExtensionConfig> | undefined;
  return {
    enabled: typeof saved?.enabled === "boolean" ? saved.enabled : DEFAULT_CONFIG.enabled,
    showVideoButton:
      typeof saved?.showVideoButton === "boolean"
        ? saved.showVideoButton
        : DEFAULT_CONFIG.showVideoButton,
    minBytes:
      typeof saved?.minBytes === "number" && saved.minBytes >= 0
        ? saved.minBytes
        : DEFAULT_CONFIG.minBytes,
    excludedHosts: Array.isArray(saved?.excludedHosts)
      ? saved.excludedHosts.filter((x): x is string => typeof x === "string")
      : DEFAULT_CONFIG.excludedHosts,
    excludedExtensions: Array.isArray(saved?.excludedExtensions)
      ? saved.excludedExtensions.filter((x): x is string => typeof x === "string")
      : DEFAULT_CONFIG.excludedExtensions,
  };
}

export async function saveConfig(cfg: ExtensionConfig): Promise<void> {
  await extApi.storage.local.set({ [STORAGE_KEY]: cfg });
}

export function isHttpUrl(url: string): boolean {
  try {
    const parsed = new URL(url);
    return parsed.protocol === "http:" || parsed.protocol === "https:";
  } catch {
    return false;
  }
}

export function isHostExcluded(url: string, excludedHosts: string[]): boolean {
  try {
    const host = new URL(url).hostname.toLowerCase();
    return excludedHosts.some((entry) => {
      const e = entry.trim().toLowerCase();
      return e.length > 0 && (host === e || host.endsWith(`.${e}`));
    });
  } catch {
    return true;
  }
}

export function hasExcludedExtension(filenameOrUrl: string, excludedExts: string[]): boolean {
  const clean = filenameOrUrl.split("?")[0]?.split("#")[0] ?? filenameOrUrl;
  const base = clean.split(/[\\/]/).pop() ?? clean;
  const dot = base.lastIndexOf(".");
  if (dot <= 0 || dot === base.length - 1) return false;
  const ext = base.slice(dot + 1).toLowerCase();
  return excludedExts.some((e) => e.trim().toLowerCase() === ext);
}
