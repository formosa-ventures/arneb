//! API tokens: issue, list, revoke and (crate-internal) verify.

use arneb_protocol::{sha256, ScramVerifier};
use aws_lc_rs::rand;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;

use crate::file::{StateError, StateStore, TokenRecord};

/// Public facts about a token; never contains the secret.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TokenInfo {
    /// 16 lowercase hex characters; also the middle segment of the token.
    pub id: String,
    /// The user the token authenticates as.
    pub user: String,
    /// Optional human-readable label.
    pub name: Option<String>,
    /// Creation time, milliseconds since the Unix epoch.
    pub created_ms: u64,
    /// Expiry time, milliseconds since the Unix epoch; `None` never expires.
    pub expires_ms: Option<u64>,
    /// The token may read what its user may, and change nothing.
    pub read_only: bool,
}

/// The id of a token about to be issued, generated before issuance so that
/// a caller can name it first (an audit intent entry, say) and then pass it
/// to [`StateStore::issue_token_as`]. 16 lowercase hex characters.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TokenId(String);

impl TokenId {
    /// A fresh random id (64 bits).
    pub fn generate() -> Result<Self, StateError> {
        let mut id_bytes = [0u8; 8];
        rand::fill(&mut id_bytes).map_err(|_| StateError::Random)?;
        Ok(Self(id_bytes.iter().map(|b| format!("{b:02x}")).collect()))
    }

    /// The id as it appears in the token and in [`TokenInfo::id`].
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for TokenId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// Live tokens one user may hold; issuing more fails with
/// [`StateError::TooManyTokens`].
pub const MAX_TOKENS_PER_USER: usize = 100;

/// How long an expired token record is kept (so `GET /tokens` still shows
/// recently expired ones) before a write prunes it.
const EXPIRED_TOKEN_GRACE_MS: u64 = 24 * 60 * 60 * 1000;

/// Drops token records that expired more than the grace period before `now`.
fn prune_expired(data: &mut crate::file::StateData, now: u64) {
    data.tokens.retain(|t| {
        t.expires_ms
            .is_none_or(|e| now < e.saturating_add(EXPIRED_TOKEN_GRACE_MS))
    });
}

/// A freshly issued token. `token` is shown once and never stored.
#[derive(Clone)]
pub struct IssuedToken {
    /// Public facts about the token.
    pub info: TokenInfo,
    /// The full `arneb_<id>_<secret>` string.
    pub token: String,
}

impl std::fmt::Debug for IssuedToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IssuedToken")
            .field("info", &self.info)
            .field("token", &"<redacted>")
            .finish()
    }
}

impl StateStore {
    /// Issues a token for `user`, optionally named and expiring at
    /// `expires_at_ms`. The returned plaintext is the only copy.
    pub fn issue_token(
        &self,
        user: &str,
        name: Option<String>,
        expires_at_ms: Option<u64>,
    ) -> Result<IssuedToken, StateError> {
        self.issue_token_as(TokenId::generate()?, user, name, expires_at_ms, false)
    }

    /// As [`Self::issue_token`], with the id `id` generated beforehand by
    /// [`TokenId::generate`].
    pub fn issue_token_as(
        &self,
        id: TokenId,
        user: &str,
        name: Option<String>,
        expires_at_ms: Option<u64>,
        read_only: bool,
    ) -> Result<IssuedToken, StateError> {
        let limits = (expires_at_ms, read_only);
        self.issue_token_with_id(id, user, name, limits, MAX_TOKENS_PER_USER, now_ms())
    }

    /// The cheap refusals `issue_token` would make before any PBKDF2: an
    /// unknown user, or one already at the live-token cap. Callers that queue
    /// for a PBKDF2 slot run this first, so a refused request never waits for
    /// one. Advisory: `issue_token` rechecks authoritatively.
    pub fn check_can_issue(&self, user: &str) -> Result<(), StateError> {
        self.issue_precheck(user, MAX_TOKENS_PER_USER, now_ms())
            .map(|_| ())
    }

    /// Snapshot pre-check shared by [`Self::check_can_issue`] and issuance;
    /// returns the user's current verifier string.
    fn issue_precheck(
        &self,
        user: &str,
        max_tokens: usize,
        now: u64,
    ) -> Result<String, StateError> {
        let snapshot = self.snapshot();
        let user_scram = snapshot
            .users
            .iter()
            .find(|u| u.name == user)
            .map(|u| u.scram.clone())
            .ok_or_else(|| StateError::UnknownUser(user.to_string()))?;
        if live_token_count(&snapshot, user, now) >= max_tokens {
            return Err(StateError::TooManyTokens {
                user: user.to_string(),
                limit: max_tokens,
            });
        }
        Ok(user_scram)
    }

    #[cfg(test)]
    fn issue_token_capped(
        &self,
        user: &str,
        name: Option<String>,
        expires_at_ms: Option<u64>,
        max_tokens: usize,
        now: u64,
    ) -> Result<IssuedToken, StateError> {
        let id = TokenId::generate()?;
        self.issue_token_with_id(id, user, name, (expires_at_ms, false), max_tokens, now)
    }

    fn issue_token_with_id(
        &self,
        TokenId(id): TokenId,
        user: &str,
        name: Option<String>,
        (expires_at_ms, read_only): (Option<u64>, bool),
        max_tokens: usize,
        now: u64,
    ) -> Result<IssuedToken, StateError> {
        let mut secret_bytes = [0u8; 32];
        rand::fill(&mut secret_bytes).map_err(|_| StateError::Random)?;
        let secret = URL_SAFE_NO_PAD.encode(secret_bytes);
        let token = format!("arneb_{id}_{secret}");
        let secret_sha256 = sha256(secret.as_bytes());
        let info = TokenInfo {
            id,
            user: user.to_string(),
            name,
            created_ms: now,
            expires_ms: expires_at_ms,
            read_only,
        };
        let path = self.path().map(|p| p.to_path_buf()).unwrap_or_default();
        // PBKDF2 runs outside the writer lock, against the user's verifier
        // from a snapshot. If that verifier changed before the write (e.g. a
        // reseed), derive again once from the new one.
        let too_many = || StateError::TooManyTokens {
            user: user.to_string(),
            limit: max_tokens,
        };
        for attempt in 0..2 {
            // Cheap pre-checks on the snapshot, so a refused request never
            // pays for PBKDF2. The checks inside `mutate` stay authoritative.
            let user_scram = self.issue_precheck(user, max_tokens, now)?;
            let verifier: ScramVerifier = user_scram.parse().map_err(|e| StateError::Corrupt {
                path: path.clone(),
                message: format!("user {user:?} has an invalid verifier: {e}"),
            })?;
            #[cfg(test)]
            DERIVATIONS.with(|d| d.set(d.get() + 1));
            let scram =
                ScramVerifier::from_password(&token, verifier.salt(), verifier.iterations())
                    .to_string();
            let written = self.mutate(|data| {
                match data.users.iter().find(|u| u.name == user) {
                    None => return Err(StateError::UnknownUser(user.to_string())),
                    Some(u) if u.scram != user_scram => return Ok(false),
                    Some(_) => {}
                }
                prune_expired(data, now);
                if live_token_count(data, user, now) >= max_tokens {
                    return Err(too_many());
                }
                // 64 random bits: a collision is practically impossible, but
                // never let one shadow an existing token.
                if data.tokens.iter().any(|t| t.id == info.id) {
                    return Err(StateError::Random);
                }
                data.tokens.push(TokenRecord {
                    id: info.id.clone(),
                    user: info.user.clone(),
                    name: info.name.clone(),
                    created_ms: info.created_ms,
                    expires_ms: info.expires_ms,
                    read_only: info.read_only,
                    secret_sha256,
                    scram: scram.clone(),
                });
                Ok(true)
            })?;
            if written {
                return Ok(IssuedToken { info, token });
            }
            tracing::debug!(user = %user, attempt, "user verifier changed while issuing a token; retrying");
        }
        Err(StateError::UnknownUser(user.to_string()))
    }

    /// The tokens owned by `user`, oldest first. Never includes secrets.
    pub fn list_tokens(&self, user: &str) -> Vec<TokenInfo> {
        self.snapshot()
            .tokens
            .iter()
            .filter(|t| t.user == user)
            .map(info_of)
            .collect()
    }

    /// Revokes `token_id` if it belongs to `user`; otherwise (unknown id, or
    /// another user's token) fails with [`StateError::TokenNotFound`].
    pub fn revoke_token(&self, user: &str, token_id: &str) -> Result<(), StateError> {
        self.revoke_token_at(user, token_id, now_ms())
    }

    fn revoke_token_at(&self, user: &str, token_id: &str, now: u64) -> Result<(), StateError> {
        self.mutate(|data| {
            let before = data.tokens.len();
            data.tokens
                .retain(|t| !(t.id == token_id && t.user == user));
            if data.tokens.len() == before {
                return Err(StateError::TokenNotFound(token_id.to_string()));
            }
            prune_expired(data, now);
            Ok(())
        })
    }

    /// Looks up `token` and checks its secret against the stored hash in
    /// constant time. Returns the token's facts only when it is live at
    /// `now_ms` (not expired). An unknown id still runs the comparison,
    /// against a fixed dummy hash.
    pub(crate) fn check_token_at(&self, token: &str, now_ms: u64) -> Option<TokenInfo> {
        if !arneb_protocol::is_token_shaped(token) {
            return None;
        }
        let (id, secret) = token["arneb_".len()..].split_once('_')?;
        let presented = sha256(secret.as_bytes());
        let guard = self.snapshot();
        let record = guard.tokens.iter().find(|t| t.id == id);
        let expected = record.map_or(&DUMMY_SECRET_SHA256, |r| &r.secret_sha256);
        let matches =
            aws_lc_rs::constant_time::verify_slices_are_equal(&presented, expected).is_ok();
        let record = record.filter(|r| matches && is_live(r, now_ms))?;
        // A token never outlives its user.
        guard
            .users
            .iter()
            .any(|u| u.name == record.user)
            .then(|| info_of(record))
    }

    /// [`StateStore::check_token_at`] at the current time.
    pub(crate) fn check_token(&self, token: &str) -> Option<TokenInfo> {
        self.check_token_at(token, now_ms())
    }
}

/// Compared against when a token id is unknown, so a miss costs the same
/// as a hit. No secret hashes to it in practice.
const DUMMY_SECRET_SHA256: [u8; 32] = [0u8; 32];

/// Live (unexpired at `now`) tokens held by `user`.
pub(crate) fn live_token_count(data: &crate::file::StateData, user: &str, now: u64) -> usize {
    data.tokens
        .iter()
        .filter(|t| t.user == user && is_live(t, now))
        .count()
}

#[cfg(test)]
thread_local! {
    /// Test hook: PBKDF2 derivations run by `issue_token_capped` on this thread.
    static DERIVATIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Whether `t` has not expired at `now_ms`.
pub(crate) fn is_live(t: &TokenRecord, now_ms: u64) -> bool {
    t.expires_ms.is_none_or(|e| now_ms < e)
}

fn info_of(t: &TokenRecord) -> TokenInfo {
    TokenInfo {
        id: t.id.clone(),
        user: t.user.clone(),
        name: t.name.clone(),
        created_ms: t.created_ms,
        expires_ms: t.expires_ms,
        read_only: t.read_only,
    }
}

/// The current time in milliseconds since the Unix epoch (saturating; 0 if
/// the clock is before the epoch). The clock behind every token timestamp.
pub fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arneb_protocol::is_token_shaped;

    fn store_with_alice() -> StateStore {
        let store = StateStore::open(None).unwrap();
        let v = ScramVerifier::from_password("pw", b"0123456789abcdef", 4096);
        store.seed_users(&[("alice".into(), v)], false).unwrap();
        store
    }

    /// A token issued with a pre-generated id carries exactly that id, in
    /// its info and as the token's middle segment.
    #[test]
    fn issue_token_as_uses_the_given_id() {
        let store = store_with_alice();
        let id = TokenId::generate().unwrap();
        assert_eq!(id.as_str().len(), 16);
        let issued = store
            .issue_token_as(id.clone(), "alice", None, None, false)
            .unwrap();
        assert_eq!(issued.info.id, id.as_str());
        assert!(issued.token.starts_with(&format!("arneb_{id}_")));
        assert_eq!(store.check_token(&issued.token).unwrap().id, id.as_str());
    }

    #[test]
    fn issuing_past_the_cap_is_refused_and_revoking_frees_a_slot() {
        let store = store_with_alice();
        let first = store
            .issue_token_capped("alice", None, None, 2, now_ms())
            .unwrap();
        store
            .issue_token_capped("alice", None, None, 2, now_ms())
            .unwrap();
        assert!(matches!(
            store.issue_token_capped("alice", None, None, 2, now_ms()),
            Err(StateError::TooManyTokens { limit: 2, .. })
        ));
        store.revoke_token("alice", &first.info.id).unwrap();
        store
            .issue_token_capped("alice", None, None, 2, now_ms())
            .unwrap();
    }

    #[test]
    fn a_capped_or_unknown_user_is_refused_before_pbkdf2() {
        let store = store_with_alice();
        let start = DERIVATIONS.with(|d| d.get());
        store
            .issue_token_capped("alice", None, None, 1, now_ms())
            .unwrap();
        let before = DERIVATIONS.with(|d| d.get());
        assert_eq!(before, start + 1, "the counter sees a real issuance");
        assert!(matches!(
            store.issue_token_capped("alice", None, None, 1, now_ms()),
            Err(StateError::TooManyTokens { limit: 1, .. })
        ));
        assert!(matches!(
            store.issue_token("nobody", None, None),
            Err(StateError::UnknownUser(_))
        ));
        assert_eq!(DERIVATIONS.with(|d| d.get()), before, "no PBKDF2 ran");
    }

    #[test]
    fn expired_tokens_are_pruned_after_the_grace_period() {
        let store = store_with_alice();
        let day = EXPIRED_TOKEN_GRACE_MS;
        let mut now = 1_000_000_000_000u64;
        // Mint-and-expire loop: each token lives one minute; a day passes
        // between iterations. The stored record count must stay bounded.
        for _ in 0..50 {
            store
                .issue_token_capped("alice", None, Some(now + 60_000), 100, now)
                .unwrap();
            now += day + 120_000;
            assert!(
                store.snapshot().tokens.len() <= 2,
                "{}",
                store.snapshot().tokens.len()
            );
        }
        // Recently expired (within grace) is kept; a revoke prunes the old.
        let keep = store
            .issue_token_capped("alice", None, Some(now + 1_000), 100, now)
            .unwrap();
        let now2 = now + 2_000;
        let other = store
            .issue_token_capped("alice", None, None, 100, now2)
            .unwrap();
        assert!(store
            .list_tokens("alice")
            .iter()
            .any(|t| t.id == keep.info.id));
        store
            .revoke_token_at("alice", &other.info.id, now2 + day + 1_000_000)
            .unwrap();
        assert!(!store
            .list_tokens("alice")
            .iter()
            .any(|t| t.id == keep.info.id));
    }

    #[test]
    fn issued_token_has_the_documented_shape() {
        let store = store_with_alice();
        let t = store.issue_token("alice", Some("ci".into()), None).unwrap();
        assert!(is_token_shaped(&t.token), "{}", t.token);
        let (id, secret) = t.token["arneb_".len()..].split_once('_').unwrap();
        assert_eq!(id.len(), 16);
        assert!(id
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase()));
        assert_eq!(secret.len(), 43);
        assert_eq!(t.info.id, id);
        assert_eq!(t.info.user, "alice");
        assert_eq!(t.info.name.as_deref(), Some("ci"));
        assert!(t.info.created_ms > 0);
        assert_eq!(t.info.expires_ms, None);
        let u = store.issue_token("alice", None, Some(5)).unwrap();
        assert_ne!(u.token, t.token);
        assert_eq!(u.info.expires_ms, Some(5));
    }

    #[test]
    fn debug_output_redacts_the_token() {
        let store = store_with_alice();
        let t = store.issue_token("alice", None, None).unwrap();
        let (_, secret) = t.token["arneb_".len()..].split_once('_').unwrap();
        let dbg = format!("{t:?}");
        assert!(!dbg.contains(&t.token) && !dbg.contains(secret), "{dbg}");
        assert!(dbg.contains(&t.info.id));
    }

    #[test]
    fn token_survives_reopen() {
        let tmp = tempfile::tempdir().unwrap();
        let p = tmp.path().join("state.json");
        let store = StateStore::open(Some(&p)).unwrap();
        let v = ScramVerifier::from_password("pw", b"0123456789abcdef", 4096);
        store.seed_users(&[("alice".into(), v)], false).unwrap();
        let t = store.issue_token("alice", None, None).unwrap();
        drop(store);
        let store = StateStore::open(Some(&p)).unwrap();
        assert_eq!(store.list_tokens("alice"), vec![t.info.clone()]);
        assert_eq!(store.check_token(&t.token), Some(t.info));
    }

    #[test]
    fn plaintext_token_is_not_in_the_state_file() {
        let tmp = tempfile::tempdir().unwrap();
        let p = tmp.path().join("state.json");
        let store = StateStore::open(Some(&p)).unwrap();
        let v = ScramVerifier::from_password("pw", b"0123456789abcdef", 4096);
        store.seed_users(&[("alice".into(), v)], false).unwrap();
        let t = store.issue_token("alice", None, None).unwrap();
        let (_, secret) = t.token["arneb_".len()..].split_once('_').unwrap();
        let bytes = std::fs::read(&p).unwrap();
        let text = String::from_utf8_lossy(&bytes);
        assert!(!text.contains(secret));
        assert!(!text.contains(&t.token));
        assert!(text.contains(&t.info.id));
    }

    #[test]
    fn revoke_removes_only_that_token() {
        let store = store_with_alice();
        let a = store.issue_token("alice", None, None).unwrap();
        let b = store.issue_token("alice", None, None).unwrap();
        store.revoke_token("alice", &a.info.id).unwrap();
        assert_eq!(store.list_tokens("alice"), vec![b.info.clone()]);
        assert_eq!(store.check_token(&a.token), None);
        assert_eq!(store.check_token(&b.token), Some(b.info));
        assert!(matches!(
            store.revoke_token("alice", &a.info.id),
            Err(StateError::TokenNotFound(_))
        ));
    }

    #[test]
    fn revoking_someone_elses_token_is_not_found() {
        let store = StateStore::open(None).unwrap();
        let alice = ScramVerifier::from_password("pw", b"0123456789abcdef", 4096);
        let bob = ScramVerifier::from_password("pw", b"fedcba9876543210", 4096);
        store
            .seed_users(&[("alice".into(), alice), ("bob".into(), bob)], false)
            .unwrap();
        let t = store.issue_token("alice", None, None).unwrap();
        assert!(matches!(
            store.revoke_token("bob", &t.info.id),
            Err(StateError::TokenNotFound(_))
        ));
        assert_eq!(store.list_tokens("alice").len(), 1);
        assert!(store.list_tokens("bob").is_empty());
    }

    #[test]
    fn issuing_for_an_unknown_user_fails() {
        let store = store_with_alice();
        assert!(matches!(
            store.issue_token("nobody", None, None),
            Err(StateError::UnknownUser(u)) if u == "nobody"
        ));
    }

    #[test]
    fn token_scram_verifier_shares_the_users_salt() {
        let store = store_with_alice();
        let t = store.issue_token("alice", None, None).unwrap();
        let (user_v, tok_v) = store
            .mutate(|d| {
                Ok((
                    d.users[0].scram.parse::<ScramVerifier>().unwrap(),
                    d.tokens[0].scram.parse::<ScramVerifier>().unwrap(),
                ))
            })
            .unwrap();
        assert_eq!(user_v.salt(), tok_v.salt());
        assert_eq!(user_v.iterations(), tok_v.iterations());
        assert!(tok_v.verify_password(&t.token));
        assert!(!user_v.verify_password(&t.token));
    }

    #[test]
    fn check_token_rejects_a_wrong_secret() {
        let store = store_with_alice();
        let t = store.issue_token("alice", None, None).unwrap();
        let mut bad = t.token.clone();
        let last = bad.pop().unwrap();
        bad.push(if last == 'A' { 'B' } else { 'A' });
        assert_eq!(store.check_token(&bad), None);
        assert_eq!(store.check_token("garbage"), None);
    }

    #[test]
    fn read_only_survives_reopen_and_reaches_every_check() {
        use arneb_protocol::CredentialSource as _;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.json");
        let store = StateStore::open(Some(&path)).unwrap();
        let v = ScramVerifier::from_password("pw", b"0123456789abcdef", 4096);
        store.seed_users(&[("alice".into(), v)], false).unwrap();
        let issue = |read_only| {
            store
                .issue_token_as(TokenId::generate().unwrap(), "alice", None, None, read_only)
                .unwrap()
        };
        let (full, limited) = (issue(false), issue(true));
        drop(store);
        // Absent for a full token: files from before the field read the same.
        let text = std::fs::read_to_string(&path).unwrap();
        assert_eq!(text.matches("read_only").count(), 1);

        let store = StateStore::open(Some(&path)).unwrap();
        for (issued, read_only) in [(&full, false), (&limited, true)] {
            let grant = store.verify_token(&issued.token).unwrap();
            assert_eq!(grant.read_only, read_only);
            let matched = store
                .scram_verifiers("alice")
                .into_iter()
                .find(|c| c.verifier.verify_password(&issued.token))
                .unwrap();
            assert_eq!(matched.read_only, read_only);
        }
        assert!(!store.scram_verifiers("alice")[0].read_only);
    }
}
