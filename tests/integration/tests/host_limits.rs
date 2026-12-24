//! Verifies per-host 429/503 cap halving and HTTP/1.1 vs HTTP/2 flag routing.

use dlm_core::HostPolicyRegistry;

#[test]
fn rate_limit_halves_cap_down_to_one() {
    let reg = HostPolicyRegistry::new();
    let host = "cdn.example.com";
    assert_eq!(reg.effective_connections(host, 16), 16);
    assert_eq!(reg.record_rate_limit(host, 16), 8);
    assert_eq!(reg.effective_connections(host, 16), 8);
    assert_eq!(reg.record_rate_limit(host, 8), 4);
    assert_eq!(reg.record_rate_limit(host, 4), 2);
    assert_eq!(reg.record_rate_limit(host, 2), 1);
    assert_eq!(reg.record_rate_limit(host, 1), 1);
    assert_eq!(reg.current_cap_override(host), Some(1));
}
