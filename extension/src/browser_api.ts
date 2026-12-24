/** Minimal cross-browser shim (`browser.*` on Firefox, `chrome.*` on Chromium). */
export const extApi: typeof chrome =
  (globalThis as unknown as { browser?: typeof chrome }).browser ?? chrome;

export const NATIVE_HOST_NAME = "com.dlm.host";
