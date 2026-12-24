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
                    let mut had_active: HashMap<QueueId, bool> = HashMap::new();
                    for q in queues {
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
                        }

                        // Post-queue actions: only a queue that actually ran work and
                        // drained to 0 active / 0 queued may shut down or suspend the PC.
                        if q.post_action != dlm_proto::PostAction::None {
                            let qid = q.id.clone();
                            let counts = app
                                .db
                                .call(move |s| {
                                    Ok((
                                        s.active_count_for_queue(&qid)?,
                                        s.queued_count_for_queue(&qid)?,
                                    ))
                                })
                                .await;
                            if let Ok((active_n, queued_n)) = counts {
                                if active_n > 0 {
                                    had_active.insert(q.id.clone(), true);
                                } else if had_active.remove(&q.id).unwrap_or(false) && queued_n == 0 {
                                    crate::post_action::execute_post_action(q.post_action, &app.shutdown_tx);
                                }
                            }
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
    use windows_sys::Win32::Foundation::SYSTEMTIME;
    use windows_sys::Win32::System::SystemInformation::GetLocalTime;

    let mut st = std::mem::MaybeUninit::<SYSTEMTIME>::zeroed();
    #[allow(unsafe_code)]
    // SAFETY: `st` points to writable SYSTEMTIME storage.
    unsafe {
        GetLocalTime(st.as_mut_ptr());
    }
    #[allow(unsafe_code)]
    // SAFETY: GetLocalTime initializes all fields unconditionally.
    let t = unsafe { st.assume_init() };
    (t.wHour < 24 && t.wMinute < 60).then_some(t.wHour * 60 + t.wMinute)
}
