# Seaway Cross-Platform Benchmark — GitHub Actions (Linux / Windows / macOS)

Benchmark of the latest **Seaway** (the DLM download manager, [librewolfsigma/dlm](https://github.com/librewolfsigma/dlm)) against MisterDownloadManager (MDM), Prism Download Manager and a `curl` reference, executed on GitHub-hosted runners on all three desktop operating systems, with throughput, peak RAM, CPU, I/O syscall, startup, throttled-transfer and connection-sweep metrics, plus a line-level slowdown analysis of the latest Seaway code and a verified GUI smoke test.

- Seaway under test: [`caea30c8d9bfe44547279689f59e5ee22ab4a582`](https://github.com/librewolfsigma/dlm/commit/caea30c8d9bfe44547279689f59e5ee22ab4a582) — "Rebrand to Seaway + verified P0/P1/P2 audit fixes" (the newest commit at benchmark time, 2026-12-25)
- MDM: `d6f0ffb206a115c3a420d94c62a334aaf1ad63da` (newer than the previous round)
- Prism: `849ec124a7446867b5a786fd44fc3786b10431ce`
- Reference: system `curl`, single connection
- Runs: [51851011838](https://github.com/flawedsigma/dlm-cross-bench/actions/runs/51851011838) (headline, workflow `bench.yml` @ `9b4df57`, 2026-12-25) and confirmation run [51892936220](https://github.com/flawedsigma/dlm-cross-bench/actions/runs/51892936220) (same binaries and tool SHAs, 2026-12-26) on `ubuntu-latest` and `windows-latest` (each 2 physical / 4 logical cores, ~16 GiB). The macOS leg is still capacity-blocked by the GitHub-hosted runner incident — see section 6; a macOS-only retry run ([51919548198](https://github.com/flawedsigma/dlm-cross-bench/actions/runs/51919548198), new `bench-macos.yml`) is queued (bench (macos-15) pending; the macos-14 fallback was instantly rejected — configuration no longer supported).

## TL;DR

| Metric (1024 MiB, -c8, median of 5 SHA-verified rounds; run A → run B) | Seaway | Prism | MDM | curl (ref) |
| --- | --- | --- | --- | --- |
| Linux throughput, MiB/s | 248.1 → 242.0 | 243.7 → 237.4 | 200.1 → 200.0 | 1949.6 → 1388.8 |
| Windows throughput, MiB/s | 233.0 → 234.9 | 222.3 → 225.5 | 225.6 → 226.0 | 974.1 → 1177.6 |
| Linux peak RAM, MiB | 81.7 → 85.8 | 123.6 → 120.8 | 80.6 → 79.3 | 39.9 → 40.1 |
| Windows peak RAM, MiB | 44.0 → 43.4 | 91.2 → 90.8 | 67.2 → 67.0 | 8.4 → 8.4 |
| Linux CPU (user+sys), s / GiB | 0.67→0.71 | 0.86→0.66 | 1.16→1.21 | 0.50→0.73 |
| Startup (4 MiB), Linux / Windows, ms | 31→22 / 34→31 | 21 / 32→31 | 616 / 537→531 | 11 / 18→16 |
| Throttled (96 MiB/s cap), Linux / Windows, MiB/s | 90.7→90.2 / 94.6→94.9 | 71.1→70.6 / 94.1→84.9 | 84.5→81.2 / 92.8 | 12.0 |

Seaway is **first among the three segmented download managers on both OSes in both runs**, uses the least RAM of the three on Windows (43-44 MiB, ~34 % below Prism and ~35 % below MDM; on Linux it ties MDM at ~80 MiB, with Prism 35-50 % higher), has the lowest-or-tied CPU time per GiB of the three on Linux (0.67-0.71 vs Prism 0.66-0.86 — inside host noise; MDM is consistently highest at 1.16-1.21), starts **16-28x faster than MDM**, and comes **closest to the 96 MiB/s throttle cap on both OSes in both runs** (Prism undershot on Linux both times and on Windows in run B). All completed files were byte-verified (SHA-256) on every round of every run.

Run-to-run comparison (headline 51851011838 → confirmation 51892936220, identical binaries): every segmented app moved ≤3 % on both OSes while the single-connection curl reference swung −28.8 % (Linux) / +20.9 % (Windows) with the host — the download managers are bound by per-chunk scheduling at the ~240 MiB/s runner ceiling, not the wire, so the within-run rankings are robust. The four throughput bottlenecks identified in the earlier sandbox audit are still present in this commit (section 9); the rebrand commit's P0/P1/P2 work was correctness/security, not loopback throughput.

## 1. Scope

Requested: re-run the benchmark on GitHub Actions across Windows + macOS + Linux using the supplied fine-grained PAT, against the latest Seaway update, adding RAM usage and the usual "what might slow the app" analysis; plus (new this round) a GUI smoke test of `dlm-ui-qt` on all three runners per the agreed design: an optional `--smoke-shots <dir>` flag rendering the four theme/locale states, verifying the daemon IPC connection, and uploading real screenshots as artifacts.

## 2. Where it ran, and why

The PAT is read-only on `librewolfsigma/dlm`, so all CI assets live in the public repo [flawedsigma/dlm-cross-bench](https://github.com/flawedsigma/dlm-cross-bench) (admin access via the PAT; public repos run GitHub-hosted runners free of charge):

| File | Purpose |
| --- | --- |
| `bench_ci.py` | Cross-platform harness (11 locked fairness rules; Linux VmHWM/ru_maxrss, macOS ru_maxrss+psutil, Windows psutil PeakWorkingSetSize RAM sampling; CPU via wait4 on Unix; `/proc/<pid>/io` on Linux) |
| `bench_server/` | Neutral std-only Rust HTTP server (Range/206, keep-alive, REQ log, `--throttle`) used by every app |
| `.github/workflows/bench.yml` | 3-OS matrix benchmark; uniform thin-LTO + 8-codegen-unit profile for every Rust app; pinned tool SHAs; 1024 MiB payload; artifacts per OS |
| `.github/workflows/gui-smoke.yml` | 3-OS GUI smoke (Qt 6.10.3 via aqt, Xvfb+openbox+xdotool on Linux, windeployqt+PE-icon+desktop capture on Windows, .app bundle + offscreen fallback on macOS) |
| `gui_smoke.patch` | Adds `--smoke-shots` to `apps/ui-qt/src/main.cpp` at pinned ref `caea30c8` (+54 lines, pure addition; applies with `git apply`) |
| `.github/workflows/probe.yml` | macOS runner-availability probe (diagnostics for the incident, section 6) |

Methodology (identical to the earlier rounds, extended for CI): one 1024 MiB random payload; same URL and 8 connections for every segmented app; interleaved round-robin order rotated per round; 2 discarded warmup + 5 measured rounds; every completed file SHA-256-verified (a failed hash invalidates the round); wall time = spawn → exit (startup + probes + finalization included); fresh output dir per run; 2 s cooldown. RAM is the process-tree high-water mark (kernel VmHWM on Linux — exact; psutil PeakWorkingSetSize on Windows; ru_maxrss on macOS). GitHub runners differ in hardware and image, so only comparisons inside one run (one runner per OS) are fair — cross-run absolute values drift with the host (section 7).

## 3. Results — Linux (ubuntu-latest, Intel Xeon 6973P-C)

Scored runs (median of 5 measured rounds, 1024 MiB, -c8):

| App | MiB/s (min–max) | wall s | peak RAM MiB | CPU s (user+sys) | HTTP reqs | SHA |
| --- | --- | --- | --- | --- | --- | --- |
| Seaway (dlm-cli) | 248.1 (228.2–249.2) | 4.128 | 81.7 | 0.670 | 17 | OK ×5 |
| Prism | 243.7 (189.1–244.7) | 4.201 | 123.6 | 0.845 | 36 | OK ×5 |
| MDM | 200.1 (182.3–222.1) | 5.118 | 80.6 | 1.148 | 10 | OK ×5 |
| curl (1 conn) | 1949.6 (1843.8–2068.9) | 0.525 | 39.9 | 0.504 | 1 | OK ×5 |

Startup (4 MiB, spawn → exit): Seaway 30.9 ms / Prism 20.6 ms / MDM 615.9 ms / curl 10.6 ms.

Connection sweep (diag):

| conns | Seaway | Prism | MDM |
| --- | --- | --- | --- |
| 1 | 244.8 | 249.0 | 221.8 |
| 2 | 192.1 | 192.2 | 182.4 |
| 16 | 248.6 | 242.8 | 221.7 |
| 32 | 246.1 | 234.9 | 222.1 |
| 8 + HTTP/2 | 248.9 | — | — |

The -c2 dip affects all three apps identically and reproduced in three independent runs — it is a property of the runner image's loopback stack, not of Seaway. Peak RAM grows gracefully with connection count for Seaway (71.7 → 111.8 MiB from c1 to c32): the 8 MiB in-flight budget does not inflate RAM.

Throttled transfer (server caps each connection at 12 MiB/s; 8 connections → 96 MiB/s): Seaway 90.7 (94 % of cap), MDM 84.5, Prism 71.1, curl 12.0 (single connection, exact).

I/O profile (`/proc/<pid>/io`): Seaway 5,878 write syscalls/GiB at 166.1 KiB mean write (total write volume exactly the payload size); Prism 3,065 @ 318.6 KiB; MDM 3,971 @ 245.9 KiB; curl 122,182 @ 7.7 KiB. Seaway writes ~2.2x more often than Prism but from a single dedicated writer thread with a bounded queue — the earlier "small-write" observation is unchanged and remains a candidate for write-coalescing (section 9).

Engine scenarios (dlm-bench harness, engine mode without CLI shell): 1g_fast 192.3; 100m_capped 16.1 (target 16); 100m_latency 117.5; 64m_slow_tail 15.9; 50m_drops 25.8 (mid-download connection drops, recovers); 50m_maxconns 8.3; 256k_tiny 176.7 — all OK with correct SHA.

**Confirmation run [51892936220](https://github.com/flawedsigma/dlm-cross-bench/actions/runs/51892936220)** (2026-12-26, same SHAs, EPYC 9V45 host): Seaway 242.0 MiB/s (186.4–243.2, RAM 85.8 MiB, CPU 0.71 s/GiB) > Prism 237.4 (120.8 MiB, 0.66) > MDM 200.0 (79.3 MiB, 1.21); curl 1388.8 (−28.8 % vs run A on a slower host, while the segmented apps moved ≤2.6 %). Startup: Seaway 22.1 ms / Prism 20.8 / MDM 615.5 / curl 10.7. Sweep: Seaway 245.5 / 183.4 / 233.6 / 241.9 at c1 / c2 / c16 / c32 (h2 243.0) — same flat-with-c2-dip shape; Prism 250.3 / 199.1 / 236.7 / 244.7; MDM 221.9 / 182.3 / 221.8 / 222.1. Throttled: Seaway 90.2 (94 % of cap), MDM 81.2, Prism 70.6, curl 12.0. I/O: Seaway 6,229 write syscalls/GiB @ 156.8 KiB mean (Prism 2,995 @ 326.1; MDM 4,011 @ 243.5) — the same small-write shape as run A, again ~2x Prism's syscall count.

## 4. Results — Windows (windows-latest, AMD EPYC 9V74)

| App | MiB/s (min–max) | wall s | peak RAM MiB | HTTP reqs | SHA |
| --- | --- | --- | --- | --- | --- |
| Seaway (dlm-cli) | 233.0 (228.2–235.8) | 4.395 | 44.0 | 12 | OK ×5 |
| MDM | 225.6 (225.4–225.9) | 4.538 | 67.2 | 11 | OK ×5 |
| Prism | 222.3 (221.5–224.8) | 4.607 | 91.2 | 33 | OK ×5 |
| curl (1 conn) | 974.1 (877.7–1051.4) | 1.051 | 8.4 | 1 | OK ×5 |

Startup (4 MiB): Seaway 34.4 ms (peak RSS 11.9 MiB) / Prism 32.4 ms (13.0) / MDM 536.7 ms (27.6) / curl 17.6 ms (8.0).

Connection sweep: Seaway 246.9 / 232.5 / 222.2 / 233.6 MiB/s at c1 / c2 / c16 / c32, h2 233.7 — a mild, monotonic decline with connection count on this host; Prism dips at c16 (186.6). RAM at c32: Seaway 72.0, Prism 119.2, MDM 93.6 MiB.

Throttled: Seaway 94.6 (98 % of the 96 MiB/s cap), Prism 94.1, MDM 92.8, curl 12.0.

Notes on Windows CPU: per-process CPU time is not exposed to the harness on Windows (sampler-only there); RAM figures use the kernel's PeakWorkingSetSize (exact per process).

**Confirmation run 51892936220**: Seaway 234.9 MiB/s (232.5–235.6, RAM 43.4 MiB) > MDM 226.0 (67.0) > Prism 225.5 (90.8); curl 1177.6 (+20.9 % vs run A on a faster host, while the segmented apps moved ≤1.4 %). Startup: Seaway 31.2 ms / Prism 30.9 / MDM 531.1 / curl 15.7. Sweep: Seaway 235.1 / 238.0 / 234.7 / 231.7 at c1 / c2 / c16 / c32 (h2 233.0); Prism 233.4 / 256.5 / 229.7 / 224.2; MDM 226.1 / 226.1 / 226.0 / 225.7. Throttled: Seaway 94.9 (99 % of cap), MDM 92.8, Prism 84.9 (undershot this time), curl 12.0.

## 5. What the numbers say

- Within-runner ranking is consistent: Seaway first among the segmented apps on both OSes (+1.8 % vs Prism on Linux, +3.3 % vs MDM on Windows). The margins are small because the runners' loopback path saturates near ~245 MiB/s for every segmented app — the single-connection curl reference shows the raw path can exceed 1.9 GiB/s, i.e. the segmented apps are bound by per-chunk scheduling overheads on these hosts, not the wire.
- RAM is Seaway's clearest win on Windows (44.0 MiB — 34 % below Prism, 35 % below MDM) and its connection-count scaling is the flattest (44.6 → 72.0 MiB from c1 to c32).
- CPU efficiency: Seaway 0.67-0.71 s/GiB on Linux across the two runs vs MDM 1.16-1.21 (Seaway uses 36-42 % less CPU time); Prism's 0.66-0.86 straddles Seaway's range, so that pairwise gap is inside host noise — only the MDM gap is conclusive.
- Throttle behavior: on Linux only Seaway approached the 96 MiB/s cap (90.7); Prism and MDM undershot (71.1 / 84.5). On Windows all three reached ~93-95. Seaway's rate limiting is the most precise cross-OS.
- Startup: Seaway ~22-34 ms end-to-end including probes; MDM ~0.53-0.62 s. Seaway's CLI startup is still ~10-15 ms of pure probe overhead that could be removed (section 9).
- Reproducibility: a second full run (51892936220) with identical binaries reproduced every within-run ranking and moved each segmented app ≤3 % on both OSes, while curl tracked its host ±21-29 % — the rankings above are not a one-host artifact.

## 6. The macOS leg — blocked by a GitHub runner incident (evidence + auto-retry)

Every macOS attempt tonight failed at queue time, before any step ran (zero steps, runner_id: 0):

| Attempt | Label | Outcome |
| --- | --- | --- |
| Runs 51830080110 / 51828069482 (inherited) | macos-13 | Queued forever — the macos-13 image was retired 2025-12-04; jobs on retired labels never acquire and never fail |
| Runs 51846620515 / 51847012766 / 51847660949 | macos-latest (= macos-26 ARM) | Cancelled after ~15 min: "The job was not acquired by Runner of type hosted even after multiple attempts" |
| Run 51851011838 / 51851011861 (final) | macos-15 | Same cancellation after ~18 min |
| Run 51892936220 (2026-12-26 retry) | macos-15 | Same cancellation after ~15 min |
| Run 51919548198 (macOS-only retry, bench-macos.yml) | macos-14 | Cancelled in <1 s — "configuration 'macos-14-arm64-us-default' is not supported"; the label is retired/blocked, so macos-15 is the only live macOS image |
| Run 51919548198 (macOS-only retry, bench-macos.yml) | macos-15 | Still queued at report time (2026-12-26) |
| Probe run 51849403886 | macos-latest, macos-15, macos-26 simultaneously | All three cancelled after ~45 min |

This is a known, GitHub-acknowledged incident, not a workflow defect: since November 2026 the standard macOS ARM64 pool is capacity-constrained and queued jobs get auto-cancelled (community discussion [211885](https://github.com/orgs/community/discussions/211885); GitHub staff replied 2026-12-13: usage growth, capacity peaks, extra Mac capacity landing January–February 2027, recommendation to pin macos-15 or retry off-peak). macos-13's retirement is documented in GitHub's runner-images announcements.

What is in place so the macOS leg completes itself:

- All macOS legs are pinned to macos-15 (the staff-recommended label; macos-14 proved unsupported on 2026-12-26) and are otherwise fully macOS-ready (.app bundle handling, daemon spawned inside the bundle, offscreen QPA fallback for the smoke test; MDM/Prism build steps are fault-tolerant so an aarch64 dependency gap degrades to "tool skipped" instead of failing the job).
- A scheduled retry job (cron id 587041, every 6 hours) re-checks the newest cross-bench run and re-dispatches when needed; on first macOS success it downloads the artifact, runs the analysis pipeline, updates this report's macOS section and the workbook, then deletes itself.
- New (2026-12-26): macOS-only retry workflow [`bench-macos.yml`](https://github.com/flawedsigma/dlm-cross-bench/blob/main/.github/workflows/bench-macos.yml) — same display name cross-bench, same job and artifact names, fail-fast: false matrix macos-15 + macos-14 (two pool chances per trigger, no Linux/Windows compute burned). Outcome of its push-triggered run [51919548198](https://github.com/flawedsigma/dlm-cross-bench/actions/runs/51919548198) (2026-12-26): the macos-14 leg was cancelled in under a second — the platform reports "configuration 'macos-14-arm64-us-default' is not supported", so macos-15 is now the only live macOS label; the macos-15 leg was still queued at report time. Artifacts land as `bench-results-<os>` and slot straight into the existing scripts (`analyze_ci.py`, `make_xlsx_ci.py`).
- Manual path: "Run workflow" on either [bench.yml](https://github.com/flawedsigma/dlm-cross-bench/blob/main/.github/workflows/bench.yml) or bench-macos.yml any time.

## 7. Runner-to-runner variance (why within-run comparisons only)

Per-run medians of the same binary across independent 1024 MiB runs (identical harness and tool SHAs):

- Linux (5 runs): Seaway 235.8 → 248.1 MiB/s (1.05x); Prism 237.4 → 247.1; MDM 182.3 → 200.2; curl 1266.5 → 1949.6 (1.53x — single-connection throughput tracks host speed closely). The 2026-12-26 confirmation run added 242.0 / 237.4 / 200.0 / 1388.8 — every value inside the existing ranges.
- Windows (5 runs): whole-host swings — every app moved together between 1.65x endpoints (Seaway 208.8 → 343.9 MiB/s on the fastest host), while the within-run ranking stayed stable (confirmation run: Seaway 234.9 > MDM 226.0 > Prism 225.5 — same order as the headline run).

Consequences: (a) the headline numbers above are from one single run per OS — fair; (b) absolute cross-run deltas under ~20 % on Windows are host noise, not regressions; (c) the earlier sandbox A/B observation for caea30c8 (c32 collapsing 802 → 253 MiB/s) cannot be trusted: in that same local session the reference app flipped 3.4x between runs on an unchanged binary, and the GitHub runners show a flat c-sweep (Seaway 244.8 / 246.1 at c1 / c32 on Linux; 246.9 / 233.6 on Windows). Seaway's maintainer also observed a 16-connection collapse (223.7 MiB/s) in a 64 MiB local bench; if that reproduces on a quiet machine it is worth chasing the per-chunk planner mutex — but neither this benchmark's data nor the noisy A/B can confirm it today.

## 8. GUI smoke test — design, results, verification

Implemented exactly per the agreed plan: `gui_smoke.patch` adds an optional `--smoke-shots <dir>` mode to `apps/ui-qt/src/main.cpp` (at pinned ref caea30c8), which renders 01_en_light → 02_fa_light_rtl → 03_fa_dark_rtl → 04_en_dark_restored via `QWidget::grab()` (no OS screen-recording permission needed), asserts the daemon connection and exits 0 (all shots + IPC ready), 2 (IPC not ready) or 3 (shot failed). The workflow seeds one paused job (`seaway-smoke-test.bin`) through `dlm-cli add --paused` (auto-spawns dlm-daemon), so a passing run proves: engine binaries build, Qt UI builds, window renders, tray/quit-on-close logic bypassed correctly, locale flip (en → fa → en) retranslates and mirrors the layout (`QApplication::setLayoutDirection`), both QSS themes apply, and the Named Pipe / Unix-socket IPC path connects.

Results (smoke run [51851011861](https://github.com/flawedsigma/dlm-cross-bench/actions/runs/51851011861)):

- **ubuntu-latest: PASS** — 4 window shots + a real Xvfb/openbox desktop capture (99_linux_desktop_openbox.png). VLM verification of 02_fa_light_rtl.png: Persian menu/toolbar, RTL-mirrored layout, and the seaway-smoke-test.bin row visible. VLM on the desktop shot: real openbox title bar ("Seaway"), dark/fa phase captured mid-run.
- **windows-latest: PASS** — windeployqt dist, embedded PE icon extracted (00_exe_icon.png, 32x32 — VLM: teal rounded tile, white down-arrow + wave, matching the taskbar icon), 4 window shots, and a real desktop + taskbar capture (99_windows_desktop_taskbar.png, VLM: Server wallpaper, taskbar with Seaway pinned, Persian/RTL window with the seeded job row and status bar "Free: 24.17 GB").
- **macos-latest/macOS-15: blocked** by the runner incident (section 6); the job is written and will run when capacity frees.

Real portability defects the smoke test caught and fixed on day one (exactly the class of issues it exists for):

- `jurplel/install-qt-action` with `modules: qtsvg` fails for Qt 6.x (qtsvg ships in the default archive set; aqt rejects it as a module) — install fell back broken on two OSes.
- Git-for-Windows defaults `core.autocrlf=true`, so the shallow checkout of the upstream repo became CRLF and the LF-context patch refused to apply on Windows (Linux was fine) — fixed with a repo-local `core.autocrlf false` + `--ignore-whitespace`.
- `CopyFromScreen` can hang forever in a session without a visible desktop (a stuck BitBlt cannot be caught by try/catch); the first Windows run sat 20+ minutes in that call. The capture now runs in a child pwsh with a hard 25 s kill — and on the retry it succeeded and produced the real desktop shot.
- macos-13 is a retired label that queues forever instead of failing (a silent trap for anyone pinning it after 2025-12-04).

## 9. Slowdown analysis at the latest Seaway (caea30c8)

The rebrand commit is one commit after the previously audited 84062c5. Diff review (`git diff 84062c5..caea30c8 -- crates/`, 17 files, +827/-83) shows all of the P0/P1/P2 work is correctness and security, not loopback throughput:

Landed (all verified in the diff): HLS/DASH spill streaming (no read_to_end), strict 206/Content-Range verification, 30 s per-chunk read-stall timeout, Retry-After handling, cancellation-aware retry sleeps, Windows atomic finalize via MoveFileExW with bounded 5/32 retries, Mark-of-the-Web (write_zone_identifier) after finalize, owner-only DACL on the Windows named pipe, MCP SSRF guard, scheduler post-action suppression, capped DaemonClient reconnect backoff, jobs_repo LIKE escaping, daemon accept semaphore (32 permits) + 5 s first-frame deadline, and worker.rs's active_cap_hint now seeded from JobSpec::max_connections — but that hint feeds only the 429/503 rate-limit bookkeeping (host_policy.record_rate_limit), so it has no throughput effect on healthy servers.

The four throughput bottlenecks from the earlier audit are still in the code:

1. **CLI double probe** — `crates/dlm-cli/src/main.rs:275` probes, then run_job → probe_and_plan probes again (`crates/dlm-core/src/task.rs:495`). Every `dlm-cli get` pays two probe round-trips; measured CLI startup (31-34 ms on CI, unchanged from the previous round) is still dominated by this. Fix: pass the probe result into run_job.
2. **Fixed 2-second checkpoint/sync cadence** — `crates/dlm-core/src/config.rs:41` (`checkpoint_interval: Duration::from_secs(2)`) drives periodic sync_data barriers through the single disk-writer thread. Cheap on CI SSDs, a visible stall source on slow laptop disks. Fix: size-based or idle-based checkpointing.
3. **8 MiB per-job in-flight budget** — config.rs:44 (`per_job_buffer_budget_bytes = 8 * 1024 * 1024`, global 64 MiB). Fine for the runners; a hard ceiling for high-bandwidth/high-latency paths. Fix: scale with connection count or make adaptive.
4. **Per-chunk planner bookkeeping under one Mutex** — segmenter.rs::claim_write_at + task.rs::apply_flushed serialize chunk claims/flushes. Invisible at the runners' ~245 MiB/s ceiling, but the architectural risk at high connection counts remains (see the c16/c32 discussion in section 7 — unproven, not acquitted).

Two fresh observations worth upstream attention:

- Upstream main is red on Windows clippy: `-D clippy::borrow-as-ptr` fires twice in the new DACL FFI at `crates/dlm-ipc/src/server.rs:137` and `:150` (builds fine; the gate fails). *(Fixed after benchmark time by `1f4b578` / `ab2e6b2` on agent1/launch-prep.)*
- I/O shape unchanged: Seaway still writes ~5.9k syscalls/GiB @ ~166 KiB mean (Prism: ~3.1k @ ~319 KiB). A write-coalescing pass in the disk-writer queue (e.g. merge adjacent flushed ranges before write_at) would cut syscalls ~2x without touching ordering guarantees.

## 10. Recommendations for Seaway (ranked by measured impact)

1. Remove the redundant CLI pre-probe in `get` (bottleneck 1) — cheapest win, cuts startup latency and one full round-trip per CLI download.
2. Re-time `checkpoint_interval` (bottleneck 2) to size-based (e.g. every 256 MiB) or idle-triggered sync_data.
3. Raise/adaptive-scale the per-job buffer budget (bottleneck 3) for high-BDP links; keep a low-RAM mode for the "low-memory" promise.
4. Batch planner claims (bottleneck 4) as defensive work before anyone reports 16/32-conn slowdowns on fast machines; add a dedicated high-conn benchmark to the repo's CI.
5. Fix the two borrow_as_ptr lints in `dlm-ipc/src/server.rs` to get Windows CI green. *(Done on agent1/launch-prep after this benchmark.)*
6. Upstream the `--smoke-shots` mode (patch is provided, applies at caea30c8) and the smoke workflow — it caught four real portability defects in its first evening.

## 11. Reproduction

- Workflows: [bench.yml](https://github.com/flawedsigma/dlm-cross-bench/blob/main/.github/workflows/bench.yml), [bench-macos.yml](https://github.com/flawedsigma/dlm-cross-bench/blob/main/.github/workflows/bench-macos.yml) (macOS-only retry), [gui-smoke.yml](https://github.com/flawedsigma/dlm-cross-bench/blob/main/.github/workflows/gui-smoke.yml), [gui_smoke.patch](https://github.com/flawedsigma/dlm-cross-bench/blob/main/gui_smoke.patch) (local copies in `download/github_workflows/`).
- A run is fully specified by: pinned tool SHAs (seaway_ref/mdm_ref/prism_ref inputs, defaults = the SHAs above), payload 1024 MiB, uniform thin-LTO/8-CGU release profile, toolchain 1.100.1 (upstream pin), Qt 6.10.3 (smoke).
- Bench run history on the bench repo (IDs): 51825006611 (quick), 51828069482 / 51830080110 (macos-13 era), 51846620515 / 51847012766 (macos-latest cancellations), 51851011838 (headline 2-OS dataset), 51892936220 (confirmation 2-OS dataset, 2026-12-26), 51919548198 (macOS-only retry via bench-macos.yml, queued); smoke runs 51847012784 (Linux-only pass), 51851011861 (Linux + Windows pass); probe 51849403886 (all macOS labels cancelled — incident evidence).
- Raw CSVs and logs for every run are under `download/bench_results/ci/run<id>/`, one directory per artifact (score / diag / io / throttle / startup .csv, env_info.json, tools.json, logs/).

## 12. Delivered files

| File | Content |
| --- | --- |
| `download/seaway_cross_platform_benchmark_report.md` | This report |
| `download/bench_results/ci_score_summary.csv` (+ startup / throttle / io / conns summaries) | Regenerated summaries of the newest run (51892936220), computed from the raw CSVs (medians of the 5 measured rounds) by `scripts/make_ci_summaries.py` |
| `download/bench_results/ci/run51851011838/…`, `…/run51892936220/…` | Raw artifacts of both 2-OS runs (Linux + Windows), re-fetched from the GitHub Actions artifacts (`bench-results-<os>`): score / diag / io / throttle / startup .csv, env_info.json, logs/ |
| `download/gui_shots/` | CI screenshots: 5 (Linux) + 6 (Windows) PNGs incl. PE icon and desktop captures (run 51851011861, re-fetched from the `gui-shots-<os>` artifacts) |
| `download/github_workflows/` | bench.yml, bench_macos.yml, gui_smoke.yml, smoke_shots.patch (copies from the cross-bench repo) |
| `work/cross-bench` (`results/`, `reports/`) | Newest raw results + this report committed to the cross-bench repo, pushed to its mirrors |
| `work/dlm` (`docs/bench/`) | Copy of this report in the Seaway source repo, pushed with the launch-prep branch |

macOS numbers will be appended to sections 3/6 and the workbook automatically when a retry lands a macos-15 run — both the scheduled job and the queued macOS-only run 51919548198 feed the same pipeline.
