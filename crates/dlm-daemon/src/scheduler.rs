//! Timed queue scheduler supporting daytime (`09:00..17:00`) and overnight (`23:00..06:00`)
//! windows with edge-triggered start/stop so manual overrides inside a window are respected.

use crate::app::DaemonApp;
use dlm_proto::QueueId;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

pub fn parse_hhmm(raw: &str) -> Option<u16> {
    let (h_s, m_s) = raw.trim().split_once(':')?;
    let h: u16 = h_s.parse().ok()?;
    let m: u16 = m_s.parse().ok()?;
    (h < 24 && m < 60).then_some(h * 60 + m)
}

/// Evaluates whether `now_min` falls inside `[start_min, stop_min)` (handles overnight wraps).
pub const fn in_window(now_min: u16, start_min: u16, stop_min: u16) -> bool {
    if start_min == stop_min {
        false
    } else if start_min < stop_min {
        now_min >= start_min && now_min < stop_min
    } else {
        now_min >= start_min || now_min < stop_min
    }
}

pub fn spawn_queue_scheduler(app: Arc<DaemonApp>) {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(15));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut prev_in_window: HashMap<QueueId, bool> = HashMap::new();
        // Per-queue "actually ran work" tracker for post-action firing: an
        // EMPTY idle queue must never shut down the PC — only a queue that had
        // active downloads and drained to 0 active / 0 queued may fire.
        let mut had_active: HashMap<QueueId, bool> = HashMap::new();
        // Per-queue baseline of failed/needs_browser_auth jobs recorded when
        // the queue became active; post-actions are suppressed when the count
        // grew during the run (jobs failed or hit auth walls this run).
        let mut had_failure: HashMap<QueueId, u64> = HashMap::new();
        let mut shutdown = app.shutdown_tx.subscribe();

        loop {
            tokio::select! {
                _ = tick.tick() => {
                    let Some(now_min) = current_local_minute() else {
                        continue;
                    };
                    let Ok(queues) = app.db.call(|s| s.list_queues()).await else {
                        continue;
                    };
                    for q in queues {
                        // Post-action drain detection runs for every queue with an action.
                        if q.post_action != dlm_proto::PostAction::None {
                            let qid = q.id.clone();
                            let counts = app
                                .db
                                .call(move |s| {
                                    Ok((s.active_count_for_queue(&qid)?, s.queued_count_for_queue(&qid)?))
                                })
                                .await;
                            if let Ok((active_n, queued_n)) = counts {
                                if active_n > 0 {
                                    had_active.insert(q.id.clone(), true);
                                    if !had_failure.contains_key(&q.id) {
                                        let qid = q.id.clone();
                                        let baseline = app
                                            .db
                                            .call(move |s| s.failed_or_auth_count_for_queue(qid.as_str()))
                                            .await
                                            .unwrap_or(0);
                                        had_failure.insert(q.id.clone(), baseline);
                                    }
                                } else if had_active.remove(&q.id).unwrap_or(false) && queued_n == 0 {
                                    let qid = q.id.clone();
                                    let current_failed = app
                                        .db
                                        .call(move |s| s.failed_or_auth_count_for_queue(qid.as_str()))
                                        .await
                                        .unwrap_or(0);
                                    let baseline = had_failure.remove(&q.id).unwrap_or(0);
                                    if current_failed > baseline {
                                        tracing::warn!(
                                            queue = %q.id,
                                            failed_jobs = current_failed - baseline,
                                            "post-action suppressed: queue finished with failed/auth jobs"
                                        );
                                    } else {
                                        crate::post_action::execute_post_action(
                                            q.post_action,
                                            &app.shutdown_tx,
                                        );
                                    }
                                }
                            }
                        }

                        let Some(start) = q.start_time.as_deref().and_then(parse_hhmm) else {
                            continue;
                        };
                        let stop = q
                            .stop_time
                            .as_deref()
                            .and_then(parse_hhmm)
                            .unwrap_or(start);
                        let active_now = in_window(now_min, start, stop);
                        let was_active = prev_in_window.insert(q.id.clone(), active_now).unwrap_or(false);

                        if active_now && !was_active {
                            let qid = q.id.clone();
                            let _ = app.db.call(move |s| s.set_queue_running(&qid, true)).await;
                            app.pump_scheduler().await;
                        } else if !active_now && was_active && start != stop {
                            let qid = q.id.clone();
                            let _ = app.db.call(move |s| s.set_queue_running(&qid, false)).await;
                            // Scheduled window exited: pause in-flight and queued
                            // jobs of this queue so nothing runs outside the window.
                            app.pause_queue_jobs(q.id.as_str()).await;
                        }
                    }
                }
                _ = shutdown.changed() => break,
            }
        }
    });
}

#[cfg(unix)]
fn current_local_minute() -> Option<u16> {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()?
        .as_secs() as libc::time_t;
    let mut tm = std::mem::MaybeUninit::<libc::tm>::zeroed();
    #[allow(unsafe_code)]
    // SAFETY: `now` and `tm` are valid pointers; `localtime_r` is thread-safe.
    let ptr = unsafe { libc::localtime_r(&raw const now, tm.as_mut_ptr()) };
    if ptr.is_null() {
        return None;
    }
    #[allow(unsafe_code)]
    // SAFETY: `localtime_r` returned non-null, initializing `tm`.
    let t = unsafe { tm.assume_init() };
    let h = u16::try_from(t.tm_hour).ok()?;
    let m = u16::try_from(t.tm_min).ok()?;
    (h < 24 && m < 60).then_some(h * 60 + m)
}

#[cfg(windows)]
fn current_local_minute() -> Option<u16> {
    // windows-sys 0.61: GetLocalTime stays in SystemInformation; SYSTEMTIME moved to Foundation.
    use windows_sys::Win32::Foundation::SYSTEMTIME;
    use windows_sys::Win32::System::SystemInformation::GetLocalTime;
    let mut st = SYSTEMTIME {
        wYear: 0,
        wMonth: 0,
        wDayOfWeek: 0,
        wDay: 0,
        wHour: 0,
        wMinute: 0,
        wSecond: 0,
        wMilliseconds: 0,
    };
    #[allow(unsafe_code)]
    // SAFETY: `st` is a fully initialized, properly sized out-param struct.
    unsafe {
        GetLocalTime(&raw mut st);
    }
    let (h, m) = (st.wHour, st.wMinute);
    (h < 24 && m < 60).then_some(h * 60 + m)
}

#[cfg(not(any(unix, windows)))]
fn current_local_minute() -> Option<u16> {
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_and_validates_hhmm() {
        assert_eq!(parse_hhmm("09:30"), Some(570));
        assert_eq!(parse_hhmm("23:59"), Some(1439));
        assert_eq!(parse_hhmm("24:00"), None);
        assert_eq!(parse_hhmm("09:60"), None);
        assert_eq!(parse_hhmm("garbage"), None);
    }

    #[test]
    fn window_logic_includes_overnight_wrap() {
        // Daytime window 09:00..17:00.
        assert!(in_window(600, 540, 1020));
        assert!(!in_window(500, 540, 1020));
        // Overnight window 23:00..06:00 wraps midnight.
        assert!(in_window(1380, 1380, 360));
        assert!(in_window(120, 1380, 360));
        assert!(!in_window(600, 1380, 360));
        // Empty window never matches.
        assert!(!in_window(600, 600, 600));
    }
}
