//! Per-host policy smoke tests: 429/503 adaptive back-off, manual cap
//! overrides (`current_cap_override`), restart re-seeding (`seed_host_cap`),
//! and the persistence snapshot (`snapshot_active_caps`).

#![allow(clippy::panic)]

use dlm_core::HostPolicyRegistry;

#[test]
fn unknown_host_is_uncapped() {
    let reg = HostPolicyRegistry::new();
    assert_eq!(reg.effective_connections("example.org", 16), 16);
}

#[test]
fn rate_limit_backoff_halves_cap_and_recovers_after_cooldown() {
    let reg = HostPolicyRegistry::new();
    let cap = reg.record_rate_limit("limited.example", 16);
    assert_eq!(cap, 8, "one 429 halves 16 -> 8");
    assert_eq!(reg.effective_connections("limited.example", 16), 8);

    let cap = reg.record_rate_limit("limited.example", 8);
    assert_eq!(cap, 4, "second 429 halves 8 -> 4");
    assert_eq!(reg.effective_connections("limited.example", 32), 4);
}

#[test]
fn manual_override_beats_learned_cap_and_survives_cooldown() {
    let reg = HostPolicyRegistry::new();
    reg.record_rate_limit("host.example", 16); // learned cap 8

    reg.current_cap_override("host.example", Some(2));
    assert_eq!(reg.effective_connections("host.example", 32), 2);

    // Override clamps to the architectural bound [1, 32].
    reg.current_cap_override("host.example", Some(200));
    assert_eq!(reg.effective_connections("host.example", 32), 32);
    reg.current_cap_override("host.example", Some(0));
    assert_eq!(reg.effective_connections("host.example", 32), 1);

    // Clearing restores the learned (still cooling-down) cap of 8.
    reg.current_cap_override("host.example", None);
    assert_eq!(reg.effective_connections("host.example", 32), 8);
}

#[test]
fn snapshot_contains_only_active_entries() {
    let reg = HostPolicyRegistry::new();
    reg.record_rate_limit("capped.example", 16);
    reg.current_cap_override("manual.example", Some(4));

    let snap = reg.snapshot_active_caps();
    assert!(snap.contains(&("capped.example".to_owned(), 8)));
    assert!(snap.contains(&("manual.example".to_owned(), 4)));
    assert!(!snap.contains(&("unknown.example".to_owned(), 8)));
}

#[test]
fn seed_host_cap_restores_persisted_cap() {
    let reg = HostPolicyRegistry::new();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(i64::MAX, |d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX));

    // Fresh 429 inside the cooldown window must throttle after restart.
    reg.seed_host_cap("restored.example", 6, Some(now));
    assert_eq!(reg.effective_connections("restored.example", 32), 6);

    // Stale 429 (older than the 120 s cooldown) must NOT throttle a restart.
    reg.seed_host_cap("stale.example", 6, Some(now - 600));
    assert_eq!(reg.effective_connections("stale.example", 32), 32);
}

#[test]
fn effective_cap_never_exceeds_request_or_32() {
    let reg = HostPolicyRegistry::new();
    reg.current_cap_override("wide.example", Some(32));
    assert_eq!(reg.effective_connections("wide.example", 4), 4);
    assert_eq!(reg.effective_connections("wide.example", 8), 8);
}
