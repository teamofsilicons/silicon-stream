//! Shows (and checks) how tests mint Silicon Accounts access tokens without a real Accounts
//! server: an Ed25519 key, a JWKS with its public half, and an EdDSA JWT with `aud = silicon-stream`.
//! A fake Accounts serves the JWKS at `/.well-known/jwks.json`.
//!
//! Note: the issuer (DESIGN §3, the one Accounts publishes) is always checked: it belongs to the
//! key set, or is named with `VerifyOptions::for_app("silicon-stream").with_issuer(..)`.

// Helper functions in integration tests are not covered by clippy.toml's allow-unwrap-in-tests.
#![allow(clippy::unwrap_used)]

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use ed25519_dalek::SigningKey;
use ed25519_dalek::pkcs8::EncodePrivateKey;
use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};
use silicon_accounts_client::{AccountKind, Jwk, Jwks, VerifyOptions, verify_access_token};

const ISSUER: &str = "http://127.0.0.1:8590";
const ALICE: &str = "550e8400-e29b-41d4-a716-446655440000";

fn keypair(seed: u8, kid: &str) -> (EncodingKey, Jwk) {
    let signing = SigningKey::from_bytes(&[seed; 32]);
    let der = signing.to_pkcs8_der().unwrap();
    let x = URL_SAFE_NO_PAD.encode(signing.verifying_key().as_bytes());
    (
        EncodingKey::from_ed_der(der.as_bytes()),
        Jwk::ed25519(kid, x),
    )
}

fn claims_for(aud: &str, exp_in: i64) -> serde_json::Value {
    let now = time::OffsetDateTime::now_utc().unix_timestamp();
    serde_json::json!({
        "iss": ISSUER, "sub": ALICE, "aud": aud, "exp": now + exp_in, "iat": now, "nbf": now,
        "kind": "silicon", "id": "si:alice", "mid": format!("{aud}:{ALICE}"), "fid": "f1",
    })
}

fn mint(key: &EncodingKey, kid: &str, aud: &str, exp_in: i64) -> String {
    sign(key, kid, &claims_for(aud, exp_in))
}

fn sign(key: &EncodingKey, kid: &str, claims: &serde_json::Value) -> String {
    let mut header = Header::new(Algorithm::EdDSA);
    header.kid = Some(kid.to_owned());
    encode(&header, claims, key).unwrap()
}

#[test]
fn minted_tokens_verify_like_real_ones() {
    let (key, jwk) = keypair(7, "k1");
    let jwks = Jwks::new(ISSUER, vec![jwk]);
    let options = VerifyOptions::for_app(silicon_stream_proto::APP_ID).with_issuer(ISSUER);

    let claims =
        verify_access_token(&jwks, &mint(&key, "k1", "silicon-stream", 600), &options).unwrap();
    assert_eq!(claims.sub, ALICE);
    assert_eq!(claims.id.as_deref(), Some("si:alice"));
    assert_eq!(claims.kind, Some(AccountKind::Silicon));

    // wrong audience, expired (beyond the 30 s leeway), unknown key
    assert!(verify_access_token(&jwks, &mint(&key, "k1", "calc", 600), &options).is_err());
    assert!(
        verify_access_token(&jwks, &mint(&key, "k1", "silicon-stream", -120), &options).is_err()
    );
    let (other, _) = keypair(9, "k2");
    assert!(
        verify_access_token(&jwks, &mint(&other, "k2", "silicon-stream", 600), &options).is_err()
    );

    // Signed with the same key, but by another Accounts.
    let mut elsewhere = claims_for("silicon-stream", 600);
    elsewhere["iss"] = "https://accounts.example".into();
    assert!(verify_access_token(&jwks, &sign(&key, "k1", &elsewhere), &options).is_err());

    // An OIDC `id_token` has the same key and audience but no `mid` or `fid`.
    for missing in ["mid", "fid"] {
        let mut claims = claims_for("silicon-stream", 600);
        claims.as_object_mut().unwrap().remove(missing);
        let err = verify_access_token(&jwks, &sign(&key, "k1", &claims), &options).unwrap_err();
        assert_eq!(err.code(), "token_missing_claim", "{missing}");
    }
}
