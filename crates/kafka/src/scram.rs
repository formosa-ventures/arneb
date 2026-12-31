//! The client side of SCRAM (RFC 5802) without channel binding, as Kafka
//! uses it.

use std::num::NonZeroU32;

use aws_lc_rs::{constant_time, digest, hmac, pbkdf2, rand};
use base64::prelude::{Engine, BASE64_STANDARD};

use crate::config::SaslMechanism;

/// RFC 7677 asks for at least 4096; Kafka refuses to store fewer.
const MIN_ITERATIONS: u32 = 4096;
/// More than this is no plausible setting, only work for this node.
const MAX_ITERATIONS: u32 = 1_000_000;

/// The algorithms of one SCRAM mechanism.
struct Hash {
    digest: &'static digest::Algorithm,
    hmac: hmac::Algorithm,
    pbkdf2: pbkdf2::Algorithm,
}

/// One authentication, between its first and its last message.
pub(crate) struct Scram {
    hash: Hash,
    password: String,
    nonce: String,
    /// The first message without its `n,,` header.
    first_bare: String,
}

/// What the server's last message must prove.
#[derive(Debug)]
pub(crate) struct ServerProof(Vec<u8>);

impl Scram {
    /// `None` for a mechanism that is not SCRAM.
    pub(crate) fn new(mechanism: SaslMechanism, user: &str, password: &str) -> Option<Self> {
        let mut nonce = [0u8; 24];
        rand::fill(&mut nonce).expect("the system has random numbers");
        Self::with_nonce(mechanism, user, password, BASE64_STANDARD.encode(nonce))
    }

    fn with_nonce(
        mechanism: SaslMechanism,
        user: &str,
        password: &str,
        nonce: String,
    ) -> Option<Self> {
        let hash = match mechanism {
            SaslMechanism::Plain => return None,
            SaslMechanism::ScramSha256 => Hash {
                digest: &digest::SHA256,
                hmac: hmac::HMAC_SHA256,
                pbkdf2: pbkdf2::PBKDF2_HMAC_SHA256,
            },
            SaslMechanism::ScramSha512 => Hash {
                digest: &digest::SHA512,
                hmac: hmac::HMAC_SHA512,
                pbkdf2: pbkdf2::PBKDF2_HMAC_SHA512,
            },
        };
        let user = user.replace('=', "=3D").replace(',', "=2C");
        Some(Self {
            hash,
            password: password.to_string(),
            first_bare: format!("n={user},r={nonce}"),
            nonce,
        })
    }

    pub(crate) fn first_message(&self) -> String {
        format!("n,,{}", self.first_bare)
    }

    /// The last message, in answer to the server's first one.
    pub(crate) fn final_message(
        &self,
        server_first: &[u8],
    ) -> Result<(String, ServerProof), String> {
        let bad = || "unexpected SCRAM challenge from the broker".to_string();
        let server_first = std::str::from_utf8(server_first).map_err(|_| bad())?;
        let field = |key: &str| {
            server_first
                .split(',')
                .find_map(|f| f.strip_prefix(key)?.strip_prefix('='))
        };
        let nonce = field("r").ok_or_else(bad)?;
        if !nonce.starts_with(&self.nonce) || nonce.len() == self.nonce.len() {
            return Err(bad());
        }
        let salt = BASE64_STANDARD
            .decode(field("s").ok_or_else(bad)?)
            .map_err(|_| bad())?;
        let iterations: u32 = field("i").and_then(|i| i.parse().ok()).ok_or_else(bad)?;
        if !(MIN_ITERATIONS..=MAX_ITERATIONS).contains(&iterations) {
            return Err(format!("refusing a SCRAM iteration count of {iterations}"));
        }

        let mut salted = vec![0u8; self.hash.digest.output_len()];
        pbkdf2::derive(
            self.hash.pbkdf2,
            NonZeroU32::new(iterations).ok_or_else(bad)?,
            &salt,
            self.password.as_bytes(),
            &mut salted,
        );
        let sign = |key: &[u8], data: &str| {
            let key = hmac::Key::new(self.hash.hmac, key);
            hmac::sign(&key, data.as_bytes()).as_ref().to_vec()
        };
        let client_key = sign(&salted, "Client Key");
        let stored_key = digest::digest(self.hash.digest, &client_key);
        // `biws` is the base64 of the header `n,,`.
        let without_proof = format!("c=biws,r={nonce}");
        let auth_message = format!("{},{server_first},{without_proof}", self.first_bare);
        let signature = sign(stored_key.as_ref(), &auth_message);
        let proof: Vec<u8> = client_key
            .iter()
            .zip(&signature)
            .map(|(k, s)| k ^ s)
            .collect();
        let server_key = sign(&salted, "Server Key");
        Ok((
            format!("{without_proof},p={}", BASE64_STANDARD.encode(proof)),
            ServerProof(sign(&server_key, &auth_message)),
        ))
    }
}

impl ServerProof {
    /// Checks that the server knows the password too.
    pub(crate) fn verify(&self, server_final: &[u8]) -> Result<(), String> {
        std::str::from_utf8(server_final)
            .ok()
            .and_then(|m| m.split(',').find_map(|f| f.strip_prefix("v=")))
            .and_then(|v| BASE64_STANDARD.decode(v).ok())
            .filter(|v| constant_time::verify_slices_are_equal(v, &self.0).is_ok())
            .map(|_| ())
            .ok_or_else(|| "the broker did not prove that it knows the password".into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The example of RFC 7677, section 3.
    #[test]
    fn rfc_7677_example() {
        let scram = Scram::with_nonce(
            SaslMechanism::ScramSha256,
            "user",
            "pencil",
            "rOprNGfwEbeRWgbNEkqO".into(),
        )
        .unwrap();
        assert_eq!(scram.first_message(), "n,,n=user,r=rOprNGfwEbeRWgbNEkqO");
        let (message, proof) = scram
            .final_message(
                b"r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,\
                  s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096",
            )
            .unwrap();
        assert_eq!(
            message,
            "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,\
             p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ="
        );
        proof
            .verify(b"v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=")
            .unwrap();
        assert!(proof.verify(b"v=AAAA").is_err());
        assert!(proof.verify(b"e=other-error").is_err());
    }

    #[test]
    fn a_bad_challenge_is_refused() {
        let scram = Scram::with_nonce(SaslMechanism::ScramSha512, "a=b,c", "pw", "abc".into());
        let scram = scram.unwrap();
        assert_eq!(scram.first_message(), "n,,n=a=3Db=2Cc,r=abc");
        for challenge in [
            "r=xyz123,s=AAAA,i=4096",
            "r=abc,s=AAAA,i=4096",
            "r=abc1,s=?,i=4096",
            "r=abc1,s=AAAA,i=1",
            "r=abc1,s=AAAA,i=4000000000",
            "r=abc1,s=AAAA",
            "",
        ] {
            assert!(
                scram.final_message(challenge.as_bytes()).is_err(),
                "{challenge}"
            );
        }
        assert!(Scram::new(SaslMechanism::Plain, "u", "p").is_none());
    }
}
