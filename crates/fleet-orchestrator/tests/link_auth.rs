//! Handshake proofs. No test prints key bytes, nonces or proofs, except the fixed vector.

use fleet_orchestrator::link::auth::{LinkKey, Role, nonce, proof, verify};

const KEY: &str = "0123456789abcdef0123456789abcdef";
const OTHER: &str = "fedcba9876543210fedcba9876543210";
const WORKER: [u8; 32] = [0x11; 32];
const HUB: [u8; 32] = [0x22; 32];

fn key(s: &str) -> LinkKey {
    LinkKey::from_secret(s).unwrap()
}

fn worker_proof(k: &LinkKey) -> [u8; 32] {
    proof(k, Role::Worker, "vm", &WORKER, &HUB)
}

fn check(k: &LinkKey, got: &[u8]) -> Option<usize> {
    verify(
        std::slice::from_ref(k),
        Role::Worker,
        "vm",
        &WORKER,
        &HUB,
        got,
    )
}

#[test]
fn proof_known_vector() {
    // { printf 'fleet-hub-v1|worker|vm|'; head -c32 /dev/zero | tr '\0' '\021';
    //   head -c32 /dev/zero | tr '\0' '\042'; } |
    //   openssl dgst -sha256 -hmac 0123456789abcdef0123456789abcdef
    assert_eq!(
        hex::encode(worker_proof(&key(KEY))),
        "a6f2966f57a2a9dff4006f473e5441637addfefc1aac7b4c001dc0b5cb433be8"
    );
}

#[test]
fn secret_is_trimmed() {
    let padded = key(&format!("  {KEY}\n"));
    assert_eq!(check(&key(KEY), &worker_proof(&padded)), Some(0));
}

#[test]
fn role_is_bound() {
    let k = key(KEY);
    let p = worker_proof(&k);
    assert_eq!(check(&k, &p), Some(0));
    let keys = [k];
    assert_eq!(
        verify(&keys, Role::Coordinator, "vm", &WORKER, &HUB, &p),
        None
    );
}

#[test]
fn host_is_bound() {
    let keys = [key(KEY)];
    let p = worker_proof(&keys[0]);
    assert_eq!(verify(&keys, Role::Worker, "vn", &WORKER, &HUB, &p), None);
}

#[test]
fn each_nonce_is_bound() {
    let keys = [key(KEY)];
    let p = worker_proof(&keys[0]);
    for bit in 0..256 {
        let (mut w, mut h) = (WORKER, HUB);
        w[bit / 8] ^= 1 << (bit % 8);
        h[bit / 8] ^= 1 << (bit % 8);
        assert_eq!(verify(&keys, Role::Worker, "vm", &w, &HUB, &p), None);
        assert_eq!(verify(&keys, Role::Worker, "vm", &WORKER, &h, &p), None);
    }
}

#[test]
fn replayed_proof_fails() {
    let keys = [key(KEY)];
    let first = nonce().unwrap();
    let recorded = proof(&keys[0], Role::Worker, "vm", &WORKER, &first);
    let fresh = nonce().unwrap();
    assert!(first != fresh);
    assert_eq!(
        verify(&keys, Role::Worker, "vm", &WORKER, &fresh, &recorded),
        None
    );
}

#[test]
fn wrong_key_fails() {
    assert_eq!(check(&key(KEY), &worker_proof(&key(OTHER))), None);
}

#[test]
fn short_key_is_refused() {
    let short = &KEY[..31];
    for s in [short.to_string(), format!("  {short}  \n")] {
        let err = LinkKey::from_secret(&s).unwrap_err();
        let text = format!("{err} {err:?}");
        assert!(!text.contains(short));
        assert!(!text.contains(&hex::encode(short)));
    }
}

#[test]
fn wrong_length_proof_fails() {
    let k = key(KEY);
    let p = worker_proof(&k);
    let mut long = p.to_vec();
    long.push(0);
    for got in [&[][..], &p[..31], &long] {
        assert_eq!(check(&k, got), None);
    }
}

#[test]
fn next_key_is_accepted() {
    let both = [key(KEY), key(OTHER)];
    let p = worker_proof(&both[1]);
    assert_eq!(
        verify(&both, Role::Worker, "vm", &WORKER, &HUB, &p),
        Some(1)
    );
    assert_eq!(check(&both[0], &p), None);
    assert_eq!(verify(&[], Role::Worker, "vm", &WORKER, &HUB, &p), None);
}

#[test]
fn duplicate_keys_give_the_first_index() {
    let keys = [key(OTHER), key(KEY), key(KEY)];
    let p = worker_proof(&keys[1]);
    assert_eq!(
        verify(&keys, Role::Worker, "vm", &WORKER, &HUB, &p),
        Some(1)
    );
}

#[test]
fn verify_uses_constant_time_eq() {
    let code: String = include_str!("../src/link/auth.rs")
        .lines()
        .filter(|l| !l.trim_start().starts_with("//"))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(code.contains(".ct_eq("));
    // no short-circuiting comparison anywhere in the module
    for op in ["==", "!=", ".eq(", ".ne(", "starts_with"] {
        assert!(!code.contains(op), "auth.rs uses {op}");
    }
}

#[test]
fn key_never_prints() {
    #[derive(Debug)]
    #[allow(dead_code)]
    struct Holder {
        key: LinkKey,
        err: fleet_orchestrator::Error,
    }
    let err = || LinkKey::from_secret(&KEY[..31]).unwrap_err();
    let holder = Holder {
        key: key(KEY),
        err: err(),
    };
    let text = format!(
        "{:?} {:?} {} {holder:?} {holder:#?}",
        holder.key,
        err(),
        err()
    );
    assert!(text.contains("LinkKey(..)"));
    for leak in [
        KEY.to_string(),
        KEY[..31].to_string(),
        hex::encode(KEY),
        hex::encode(&KEY[..31]),
        format!("{:?}", &KEY.as_bytes()[..4])
            .trim_matches(['[', ']'])
            .to_string(),
    ] {
        assert!(!text.contains(&leak));
    }
}
