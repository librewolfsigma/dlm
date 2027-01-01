/** Typed client for `dlm-native-host` (matches `crates/dlm-native-host/src/schema.ts` 1:1). */

import { NATIVE_HOST_NAME, extApi } from "./browser_api.js";

export interface HeaderEntry {
  name: string;
  value: string;
}

export type NativeRequest =
  | { op: "ping" }
  | {
      op: "probe";
      url: string;
      referer?: string;
      user_agent?: string;
      headers: HeaderEntry[];
    }
  | {
      op: "add_download";
      url: string;
      filename?: string;
      referer?: string;
      user_agent?: string;
      headers: HeaderEntry[];
      tab_url?: string;
      start_immediately: boolean;
    }
  | {
      op: "refresh_auth";
      job_id: string;
      url: string;
      referer?: string;
      user_agent?: string;
      headers: HeaderEntry[];
    }
  | {
      op: "add_batch";
      urls: string[];
      referer?: string;
      user_agent?: string;
      headers: HeaderEntry[];
    }
  | {
      op: "add_media";
      url: string;
      format_selector?: string;
      filename?: string;
      referer?: string;
      user_agent?: string;
      headers: HeaderEntry[];
    };

export interface NativeReply {
  ok: boolean;
  job_id?: string;
  daemon_version?: string;
  filename?: string;
  total_bytes?: number;
  error?: string;
}

export async function sendNative(msg: NativeRequest): Promise<NativeReply> {
  try {
    const reply = (await extApi.runtime.sendNativeMessage(
      NATIVE_HOST_NAME,
      msg,
    )) as NativeReply | undefined;
    if (!reply || typeof reply.ok !== "boolean") {
      return { ok: false, error: "empty reply from native host" };
    }
    return reply;
  } catch (err) {
    return { ok: false, error: err instanceof Error ? err.message : String(err) };
  }
}

export async function collectHeadersForUrl(
  targetUrl: string,
  referer?: string,
): Promise<HeaderEntry[]> {
  const headers: HeaderEntry[] = [];
  try {
    const cookies = await extApi.cookies.getAll({ url: targetUrl });
    if (cookies.length > 0) {
      const cookieStr = cookies.map((c) => `${c.name}=${c.value}`).join("; ");
      headers.push({ name: "Cookie", value: cookieStr });
    }
  } catch {
    // Cookie store may be restricted on some URLs (e.g. incognito without permission).
  }
  if (referer && referer.length > 0) {
    headers.push({ name: "Referer", value: referer });
  }
  return headers;
}
