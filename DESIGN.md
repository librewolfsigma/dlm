# Seaway UI Design Contract (Zero AI Slop, RTL-First)

## Reference Spirit
Timeless, dense, honest desktop utility in the lineage of **IDM 6.x** and **qBittorrent**:
fast to scan, zero visual noise, crisp native controls, sharp HiDPI SVGs, proper Light & neutral Dark themes.

## Hard Forbidden List
- NO purple/indigo/neon gradients or glow effects.
- NO `backdrop-filter: blur(...)`, translucent frosted panels, or glassmorphism.
- NO floating cards with oversized outer padding or drop shadows.
- NO pill badges (`BETA`, `NEW`, `PRO`), `Ctrl K` search pills, or giant empty-state hero illustrations.
- NO pulsing animations, bouncing buttons, or 60 fps animated gradients.
- NO border-radius > `4px` on controls, panels, or dialogs (use `0px` for table/split panes, `2px–3px` for buttons/inputs).

## Required 4-Zone Geometry
1. **Menu Bar** (native `QMenuBar`, standard 1-row height).
2. **Labeled Icon Toolbar** (crisp `24x24` SVG icons with concise 1–2 word labels beneath or compact mode toggle):
   `Add URL` | `Resume` `Stop` `Stop All` | `Delete` `Delete Completed` | `Options` `Scheduler` | `Start Queue` `Stop Queue`
3. **Split Pane** (`QSplitter`, 1px structural divider):
   - Start side (`180–230px`): Tree view (`All Downloads`, `Unfinished`, `Finished`, `Categories`, `Queues`).
   - Main pane: Compact sortable table (`QTableView` + `QAbstractTableModel`), **row height `22–24px`**, alternating subtle row tint, crisp column dividers, inline progress bar painted by `ProgressDelegate`.
4. **Status Bar** (1-row fixed height): Active/Queued counts, live total speed, global limit toggle, free disk space.

## Color Tokens
### Classic Light
- Window / Toolbar: `#F3F3F3`
- Content / Table: `#FFFFFF` (alt row `#F7F8FA`)
- Structural Border: `#D0D4DA`
- Text Primary: `#1A1D21` | Secondary: `#5A6270`
- Selection / Accent: `#1E62B0` (muted classic steel blue, text `#FFFFFF`)
- Progress Fill: `#2A7D4F` (downloading), `#B8860B` (paused), `#B42318` (failed)

### Neutral Dark (Charcoal, NOT Navy/Purple)
- Window / Toolbar: `#202124`
- Content / Table: `#18191B` (alt row `#1E2023`)
- Structural Border: `#35383E`
- Text Primary: `#E4E6EB` | Secondary: `#9AA0A6`
- Selection / Accent: `#3B82C4` (muted steel blue)
- Progress Fill: `#3A9A63` (downloading), `#D4A017` (paused), `#D9483B` (failed)

## Typography & RTL / BiDi Rules (Mandatory from Commit 1)
- Font: System UI font (`Segoe UI` / `San Francisco` / `Noto Sans`). For `fa` (Persian): `Vazirmatn` with system fallback.
- Never hardcode `left` / `right` layout positioning; always use `start` / `end` via Qt's `Qt::RightToLeft`.
- **BiDi Isolation:** Wrap every filename, URL, file path, byte size, speed, ETA, and checksum in Unicode First Strong Isolate (`\u{2068}` ... `\u{2069}`) so `Qwen3-4B-Q4_K_M.gguf` and `50.24 MB` never scramble inside Persian rows.
- All dialogs (`Add URL`, `Progress`, `Options`, `Scheduler`, `Batch Grabber`) set `Qt::WA_DeleteOnClose` so closed dialogs hold `0` bytes of RAM.
- Classic single-download `ProgressDialog` MUST include the segmented live bar (`SegmentBarWidget`) showing active chunk progress across `[0, total_bytes)`.
