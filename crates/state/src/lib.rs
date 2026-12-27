//! Durable coordinator state (users, API tokens, worker cordons, access
//! rules, catalog definitions, runtime settings) kept in one atomic, versioned JSON file, and the
//! audit log next to it. Only the coordinator / standalone server opens them.

mod audit;
mod catalogs;
mod cordons;
mod file;
mod reseed;
mod rules;
mod settings;
mod tokens;
mod users;

pub use audit::{
    ActionInFlight, AuditAppendError, AuditEntry, AuditLog, AuditOutcome, AuditPage, AuditQuery,
    AuditRecord, AuditSettings,
};
pub use catalogs::{CatalogRecord, CatalogSeedReport};
pub use cordons::{CordonKind, CordonRecord};
pub use file::{StateError, StateStore};
pub use reseed::ReseedOutcome;
pub use rules::{rules_fingerprint, RulesSeed, Seeded, StoredRules};
pub use settings::AdmissionLimits;
pub use tokens::{now_ms, IssuedToken, TokenId, TokenInfo, MAX_TOKENS_PER_USER};
pub use users::{PasswordChange, SeedReport, UserDeletion, UserInfo};

use arneb_protocol::{
    decoy_verifier, is_token_shaped, CredentialSource, ScramCredential, ScramVerifier, TokenGrant,
};

impl file::StateData {
    fn password_verifier(&self, user: &str) -> Option<ScramVerifier> {
        let record = self
            .users
            .iter()
            .find(|u: &&file::UserRecord| u.name == user)?;
        record
            .scram
            .parse()
            .inspect_err(|_: &arneb_protocol::AuthConfigError| {
                tracing::warn!(user = %user, "stored SCRAM verifier is invalid; refusing the user");
            })
            .ok()
    }
}

/// Users and live API tokens for pgwire, Trino, Web and Flight SQL.
/// Plaintext passwords and tokens are never logged or stored.
impl CredentialSource for StateStore {
    fn password_verifier(&self, user: &str) -> Option<ScramVerifier> {
        self.snapshot().password_verifier(user)
    }

    fn scram_verifiers(&self, user: &str) -> Vec<ScramCredential> {
        let now = tokens::now_ms();
        let guard = self.snapshot();
        let Some(password) = guard.password_verifier(user) else {
            return Vec::new();
        };

        // Token verifiers were derived with the user's salt and iterations;
        // a mismatch (e.g. a corrupt record) could never verify, so skip it.
        let live_tokens = guard
            .tokens
            .iter()
            .filter(|t| t.user == user && tokens::is_live(t, now))
            .filter_map(|t| {
                Some(ScramCredential {
                    verifier: t.scram.parse().ok()?,
                    read_only: t.read_only,
                })
            })
            .filter(|c| {
                c.verifier.salt() == password.salt()
                    && c.verifier.iterations() == password.iterations()
            })
            .collect::<Vec<_>>();
        std::iter::once(password.into())
            .chain(live_tokens)
            .collect()
    }

    fn verify_password(&self, user: &str, password: &str) -> bool {
        if is_token_shaped(password) {
            return self.verify_token(password).is_some_and(|t| t.user == user);
        }

        let stored = self.password_verifier(user);
        let known = stored.is_some();
        let verifier = stored.unwrap_or_else(|| decoy_verifier(user));
        let ok = verifier.verify_password(password);
        ok && known
    }

    fn verify_token(&self, token: &str) -> Option<TokenGrant> {
        self.check_token(token).map(|info| TokenGrant {
            user: info.user,
            read_only: info.read_only,
        })
    }

    fn user_count(&self) -> usize {
        self.snapshot().users.len()
    }
}

#[cfg(test)]
pub(crate) mod test_log {
    use std::io;
    use std::sync::{Arc, Mutex, Once};

    #[derive(Clone, Default)]
    struct Buf(Arc<Mutex<Vec<u8>>>);
    impl io::Write for Buf {
        fn write(&mut self, b: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(b);
            Ok(b.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    /// Runs `f` and returns what it logged.
    pub(crate) fn capture<R>(f: impl FnOnce() -> R) -> (R, String) {
        // A global subscriber that is interested in everything (and discards
        // it), so a test on another thread can never cache a callsite as
        // disabled while this thread's scoped subscriber is installed.
        static GLOBAL: Once = Once::new();
        GLOBAL.call_once(|| {
            let _ = tracing::subscriber::set_global_default(
                tracing_subscriber::fmt()
                    .with_writer(io::sink)
                    .with_max_level(tracing::Level::TRACE)
                    .finish(),
            );
        });
        let buf = Buf::default();
        let sink = buf.clone();
        let sub = tracing_subscriber::fmt()
            .with_writer(move || sink.clone())
            .with_ansi(false)
            .with_max_level(tracing::Level::TRACE)
            .finish();
        let r = tracing::subscriber::with_default(sub, f);
        let out = String::from_utf8(buf.0.lock().unwrap().clone()).unwrap();
        (r, out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arneb_protocol::{CredentialSource, ScramVerifier};

    fn store_with_alice() -> StateStore {
        let store = StateStore::open(None).unwrap();
        let v = ScramVerifier::from_password("pw", b"0123456789abcdef", 4096);
        store.seed_users(&[("alice".into(), v)], false).unwrap();
        store
    }

    #[test]
    fn password_lookup_ignores_tokens_and_tracks_account_changes() {
        let store = store_with_alice();

        assert!(store.password_verifier("unknown").is_none());

        let original = store.password_verifier("alice").unwrap();

        assert!(original.verify_password("pw"));

        for _ in 0..2 {
            store.issue_token("alice", None, None).unwrap();
        }

        assert_eq!(store.scram_verifiers("alice").len(), 3);
        assert_eq!(store.password_verifier("alice"), Some(original));

        let next = ScramVerifier::generate("new-password").unwrap();
        store.set_user_password("alice", next.clone()).unwrap();
        assert_eq!(store.password_verifier("alice"), Some(next));

        store.delete_user("alice").unwrap();
        assert!(store.password_verifier("alice").is_none());
    }

    #[test]
    fn expired_token_is_not_live() {
        let store = store_with_alice();
        let expired = store.issue_token("alice", None, Some(1)).unwrap();
        let live = store.issue_token("alice", None, Some(u64::MAX)).unwrap();

        assert_eq!(store.verify_token(&expired.token), None);
        assert!(!store.verify_password("alice", &expired.token));
        assert_eq!(store.verify_token(&live.token).unwrap().user, "alice");
        assert!(store.verify_password("alice", &live.token));

        // Password first, then only the live token.
        let verifiers = store.scram_verifiers("alice");
        assert_eq!(verifiers.len(), 2);
        assert!(verifiers[0].verifier.verify_password("pw"));
        assert!(verifiers[1].verifier.verify_password(&live.token));
    }

    #[test]
    fn auth_reads_do_not_wait_for_a_write_in_progress() {
        use std::sync::{mpsc, Arc};
        use std::time::Duration;
        let store = Arc::new(store_with_alice());
        let token = store.issue_token("alice", None, None).unwrap().token;
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let writer = std::thread::spawn({
            let store = Arc::clone(&store);
            move || {
                store
                    .mutate(|d| {
                        entered_tx.send(()).unwrap();
                        // Stand-in for a slow PBKDF2 / fsync under the writer lock.
                        release_rx.recv().unwrap();
                        d.tokens.clear();
                        Ok(())
                    })
                    .unwrap();
            }
        });
        entered_rx.recv().unwrap();
        let (done_tx, done_rx) = mpsc::channel();
        std::thread::spawn({
            let store = Arc::clone(&store);
            let token = token.clone();
            move || {
                done_tx
                    .send((
                        store.verify_token(&token).map(|t| t.user),
                        store.scram_verifiers("alice").len(),
                        store.list_tokens("alice").len(),
                        store.user_count(),
                    ))
                    .unwrap();
            }
        });
        let seen = done_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("auth reads must not block on a write in progress");
        assert_eq!(seen, (Some("alice".to_string()), 2, 1, 1));
        release_tx.send(()).unwrap();
        writer.join().unwrap();
        // The write is visible once it lands.
        assert_eq!(store.verify_token(&token), None);
    }
}
