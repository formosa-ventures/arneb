//! Password verification shared by Web, Trino and Flight SQL.
//! Each listener has its own queue of distinct misses. Successful checks
//! share a bounded cache and the process-wide PBKDF2 limit. Cache hits
//! never extend the TTL. Account changes invalidate cached entries.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use tokio::sync::{OnceCell, Semaphore};

use super::{hmac_sha256, is_token_shaped, AuthConfigError, CredentialSource, ScramVerifier};

const CACHE_TTL: Duration = Duration::from_secs(300);
const CACHE_CAPACITY: usize = 1024;

/// PBKDF2 verifications (cache misses) allowed to run at once; further
/// misses wait for a slot. Cache hits never wait.
const MAX_CONCURRENT_VERIFICATIONS: usize = 4;

/// Each listener may queue this many distinct misses beyond the active slots.
/// Identical requests on the same listener share one verification.
const MAX_QUEUED_VERIFICATIONS: usize = 64;

/// Token issuances (and runtime password hashes) allowed to wait for a
/// PBKDF2 slot, a budget separate from the verification queues; past that
/// they are refused as overloaded. The shared limiter is a FIFO
/// semaphore, so queued issuances do sit ahead of Basic verifications that
/// arrive later: this bound caps that, it does not prevent it.
const MAX_QUEUED_ISSUANCES: usize = 16;

/// `(user, HMAC(cache_key, password))`: never holds the password itself.
type CredKey = (String, [u8; 32]);

/// One shared result per credential. Count joins and departures under the
/// queue lock so concurrent cancellations cannot leave an orphaned entry.
struct Verification {
    cell: Arc<OnceCell<bool>>,
    participants: usize,
}

type InFlight = HashMap<CredKey, Verification>;

#[derive(Default)]
struct VerifyCache {
    entries: HashMap<CredKey, Instant>,
    // Invalidation reaches every listener without keeping a stopped listener alive.
    queues: Vec<Weak<Mutex<InFlight>>>,
}

impl VerifyCache {
    fn new_queue(&mut self) -> Arc<Mutex<InFlight>> {
        let queue = Arc::new(Mutex::new(HashMap::new()));

        self.queues
            .retain(|q: &Weak<Mutex<InFlight>>| q.strong_count() > 0);
        self.queues.push(Arc::downgrade(&queue));
        queue
    }
}

/// Outcome of [`BasicAuthenticator::check`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BasicVerdict {
    /// The credentials are valid.
    Valid { read_only: bool },
    /// Wrong password, unknown user, or a dead token.
    Invalid,
    /// The verification queue is full; the client should retry.
    Overloaded,
}

/// Basic credential checker with a success cache, a PBKDF2 limiter and a
/// single-flight map in front of a [`CredentialSource`]. Cheap to clone.
#[derive(Clone)]
pub struct BasicAuthenticator {
    creds: Arc<dyn CredentialSource>,
    cache_key: [u8; 32],
    cache: Arc<Mutex<VerifyCache>>,
    /// Number of full (PBKDF2) verifications; read by tests.
    pub(crate) verifications: Arc<AtomicU64>,
    /// Slots for concurrent PBKDF2 verifications.
    limiter: Arc<Semaphore>,
    /// Single-flight map; its size bounds the verification queue.
    in_flight: Arc<Mutex<InFlight>>,
    /// Issuances waiting for a slot via [`Self::acquire_pbkdf2_slot`].
    slot_waiters: Arc<AtomicUsize>,
}

/// Why [`BasicAuthenticator::acquire_pbkdf2_slot`] gave no slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SlotError {
    /// The issuance wait queue is full; the caller should retry later.
    Overloaded,
    /// The limiter is closed.
    Closed,
}

/// One request's membership in an in-flight verification. On drop it
/// removes the map entry once the result is known, or when it is the last
/// participant (a cancelled request must not leave a slot behind).
struct VerificationGuard<'a> {
    in_flight: &'a Mutex<InFlight>,
    key: &'a CredKey,
    cell: Arc<OnceCell<bool>>,
}

impl VerificationGuard<'_> {
    fn current<'a>(&self, map: &'a mut InFlight) -> Option<&'a mut Verification> {
        map.get_mut(self.key)
            .filter(|entry: &&mut Verification| Arc::ptr_eq(&entry.cell, &self.cell))
    }
}

impl Drop for VerificationGuard<'_> {
    fn drop(&mut self) {
        let mut map = self
            .in_flight
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);

        let Some(entry) = self.current(&mut map) else {
            return;
        };

        entry.participants -= 1;

        if entry.participants == 0 || self.cell.initialized() {
            map.remove(self.key);
        }
    }
}

impl BasicAuthenticator {
    /// Validate a direct bearer token against the live credential source.
    pub(crate) fn token_owner(&self, token: &str) -> Option<String> {
        self.creds
            .verify_token(token)
            .map(|grant: super::TokenGrant| grant.user)
    }

    /// Identify the current password without caching the password itself.
    pub(crate) fn password_verifier(&self, user: &str) -> Option<ScramVerifier> {
        self.creds.password_verifier(user)
    }

    /// Build an authenticator over `creds`.
    pub fn new(creds: Arc<dyn CredentialSource>) -> Result<Self, AuthConfigError> {
        let mut key = [0u8; 32];
        aws_lc_rs::rand::fill(&mut key)
            .map_err(|_: aws_lc_rs::error::Unspecified| AuthConfigError::Random)?;

        let mut cache = VerifyCache::default();
        let in_flight = cache.new_queue();

        Ok(Self {
            creds,
            cache_key: key,
            cache: Arc::new(Mutex::new(cache)),
            verifications: Arc::new(AtomicU64::new(0)),
            limiter: Arc::new(Semaphore::new(MAX_CONCURRENT_VERIFICATIONS)),
            in_flight,
            slot_waiters: Arc::new(AtomicUsize::new(0)),
        })
    }

    /// Create a listener with its own verification queue. All listeners
    /// share the PBKDF2 limiter, success cache and verification counter.
    #[must_use]
    pub fn sibling(&self) -> Self {
        let in_flight = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .new_queue();

        Self {
            in_flight,
            slot_waiters: Arc::new(AtomicUsize::new(0)),
            ..self.clone()
        }
    }

    /// Takes one PBKDF2 slot from the shared limiter, for other work that
    /// derives a PBKDF2 key on this process's behalf (API token issuance).
    /// At most `MAX_QUEUED_ISSUANCES` callers wait at once (a budget apart
    /// from the verification queue); more get [`SlotError::Overloaded`].
    /// Move the permit into the blocking task so the slot is held for as
    /// long as the derivation runs.
    pub async fn acquire_pbkdf2_slot(
        &self,
    ) -> Result<tokio::sync::OwnedSemaphorePermit, SlotError> {
        struct Waiting<'a>(&'a AtomicUsize);

        impl Drop for Waiting<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::Relaxed);
            }
        }

        if self.slot_waiters.fetch_add(1, Ordering::Relaxed) >= MAX_QUEUED_ISSUANCES {
            self.slot_waiters.fetch_sub(1, Ordering::Relaxed);

            return Err(SlotError::Overloaded);
        }

        let _waiting = Waiting(&self.slot_waiters);
        Arc::clone(&self.limiter)
            .acquire_owned()
            .await
            .map_err(|_: tokio::sync::AcquireError| SlotError::Closed)
    }

    /// Size of the PBKDF2 limiter; test hook.
    #[doc(hidden)]
    pub fn pbkdf2_slot_count() -> usize {
        MAX_CONCURRENT_VERIFICATIONS
    }

    /// Issuance wait-queue bound; test hook.
    #[doc(hidden)]
    pub fn max_queued_issuances() -> usize {
        MAX_QUEUED_ISSUANCES
    }

    /// Callers of [`Self::acquire_pbkdf2_slot`] waiting for a slot now;
    /// test hook.
    #[doc(hidden)]
    pub fn issuance_waiters(&self) -> usize {
        self.slot_waiters.load(Ordering::Relaxed)
    }

    /// Drop every cached verification of `user`, and detach their
    /// verifications in flight from new requests, so the next request with
    /// their old password is checked against the credential source again.
    /// Call it after the user's password changed or they were deleted.
    /// Other users' entries are kept. API tokens are never cached, so they
    /// need nothing here.
    pub fn forget_user(&self, user: &str) {
        let mut cache = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        cache
            .entries
            .retain(|(u, _): &CredKey, _: &mut Instant| u != user);

        // Always take the cache lock before a queue lock, including on completion.
        for queue in cache.queues.iter().filter_map(Weak::upgrade) {
            let mut map = queue
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            map.retain(|(u, _): &CredKey, _: &mut Verification| u != user);
        }
    }

    fn is_cached(&self, key: &CredKey, now: Instant) -> bool {
        let cache = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        cache
            .entries
            .get(key)
            .is_some_and(|at: &Instant| now.duration_since(*at) < CACHE_TTL)
    }

    /// Check `user:password`. A cache hit answers at once and never queues;
    /// otherwise identical concurrent misses share one PBKDF2 derivation on
    /// the blocking pool, at most `MAX_CONCURRENT_VERIFICATIONS` at a time
    /// with at most `MAX_QUEUED_VERIFICATIONS` more waiting, so a flood of
    /// bad credentials can neither stall the async workers, use more than a
    /// few cores, nor build an unbounded queue.
    ///
    /// A token-shaped password skips all of that: it is checked directly
    /// (one SHA-256 compare) and never cached, so revocation is immediate.
    pub async fn check(&self, user: &str, password: &str) -> BasicVerdict {
        if is_token_shaped(password) {
            return match self.creds.verify_token(password) {
                Some(grant) if grant.user == user => BasicVerdict::Valid {
                    read_only: grant.read_only,
                },
                _ => BasicVerdict::Invalid,
            };
        }

        let digest = hmac_sha256(&self.cache_key, password.as_bytes());
        let key = (user.to_owned(), digest);

        if self.is_cached(&key, Instant::now()) {
            return BasicVerdict::Valid { read_only: false };
        }

        let cell = {
            let mut map = self
                .in_flight
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);

            match map.get_mut(&key) {
                Some(entry) => {
                    entry.participants += 1;
                    Arc::clone(&entry.cell)
                }
                None => {
                    if map.len() >= MAX_CONCURRENT_VERIFICATIONS + MAX_QUEUED_VERIFICATIONS {
                        return BasicVerdict::Overloaded;
                    }

                    let cell = Arc::new(OnceCell::new());
                    map.insert(
                        key.clone(),
                        Verification {
                            cell: Arc::clone(&cell),
                            participants: 1,
                        },
                    );
                    cell
                }
            }
        };

        let guard = VerificationGuard {
            in_flight: &self.in_flight,
            key: &key,
            cell,
        };

        // If the request running the verification is dropped, another
        // participant's `get_or_init` takes over.
        let ok = *guard
            .cell
            .get_or_init(|| self.verify_uncached(&guard, password))
            .await;
        drop(guard);

        if ok {
            BasicVerdict::Valid { read_only: false }
        } else {
            BasicVerdict::Invalid
        }
    }

    /// Recheck the cache after waiting for a slot. A sibling listener may
    /// have verified the same credentials in the meantime.
    async fn verify_uncached(&self, guard: &VerificationGuard<'_>, password: &str) -> bool {
        let key = guard.key;
        let Ok(permit) = Arc::clone(&self.limiter).acquire_owned().await else {
            return false;
        };

        if self.is_cached(key, Instant::now()) {
            return true;
        }

        self.verifications.fetch_add(1, Ordering::Relaxed);
        let creds = Arc::clone(&self.creds);
        let (user, password) = (key.0.clone(), password.to_owned());

        // The permit moves into the blocking task, so a request dropped
        // mid-verification still holds its slot until PBKDF2 finishes.
        let ok = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            creds.verify_password(&user, &password)
        })
        .await
        .unwrap_or(false);

        if !ok {
            return false;
        }

        let now = Instant::now();
        let mut shared = self
            .cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);

        // A detached check can finish for its original waiters, but cannot
        // populate the cache after a password change or account removal.
        if guard
            .current(
                &mut guard
                    .in_flight
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner),
            )
            .is_none()
        {
            return true;
        }

        let cache = &mut shared.entries;

        if cache.len() >= CACHE_CAPACITY {
            cache.retain(|_: &CredKey, at: &mut Instant| now.duration_since(*at) < CACHE_TTL);

            if cache.len() >= CACHE_CAPACITY {
                if let Some(oldest) = cache
                    .iter()
                    .min_by_key(|(_, at): &(&CredKey, &Instant)| **at)
                    .map(|(k, _): (&CredKey, &Instant)| k.clone())
                {
                    cache.remove(&oldest);
                }
            }
        }

        cache.insert(key.clone(), now);
        true
    }
}

/// `user:password` from an `Authorization: Basic` header.
/// The caller selects the Base64 padding policy for its protocol.
pub(crate) fn decode_basic(
    value: &str,
    encoding: &impl base64::Engine,
) -> Option<(String, String)> {
    let (scheme, encoded) = value.trim().split_once(' ')?;

    if !scheme.eq_ignore_ascii_case("basic") {
        return None;
    }

    let decoded = encoding.decode(encoded.trim()).ok()?;
    let decoded = String::from_utf8(decoded).ok()?;
    let (user, password) = decoded.split_once(':')?;

    Some((user.to_owned(), password.to_owned()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::UserCredentials;
    use futures::FutureExt;

    fn authenticator() -> (BasicAuthenticator, Arc<AtomicU64>) {
        let users = [("alice", "alice-pw"), ("bob", "bob-pw")];
        let creds = UserCredentials::new(users.map(|(user, password): (&str, &str)| {
            (user.to_owned(), ScramVerifier::generate(password).unwrap())
        }))
        .unwrap();

        let auth = BasicAuthenticator::new(Arc::new(creds)).unwrap();
        let counter = Arc::clone(&auth.verifications);
        (auth, counter)
    }

    fn hold_all_slots(auth: &BasicAuthenticator) -> tokio::sync::OwnedSemaphorePermit {
        Arc::clone(&auth.limiter)
            .try_acquire_many_owned(MAX_CONCURRENT_VERIFICATIONS as u32)
            .unwrap()
    }

    fn in_flight_len(auth: &BasicAuthenticator) -> usize {
        auth.in_flight.lock().unwrap().len()
    }

    // Poll each check once while all PBKDF2 slots are held. This places every
    // request in the queue before the test releases or cancels any of them.
    async fn queue_checks(
        auth: &BasicAuthenticator,
        passwords: impl IntoIterator<Item = String>,
    ) -> Vec<futures::future::BoxFuture<'_, BasicVerdict>> {
        let mut checks = Vec::new();

        for password in passwords {
            let mut check = async move { auth.check("alice", &password).await }.boxed();

            assert!(futures::poll!(&mut check).is_pending());
            checks.push(check);
        }

        checks
    }

    #[tokio::test]
    async fn cache_misses_wait_for_a_verification_slot() {
        let (auth, counter) = authenticator();
        let held = hold_all_slots(&auth);
        let pending = auth.check("alice", "wrong");
        tokio::pin!(pending);

        assert!(futures::poll!(&mut pending).is_pending());
        assert_eq!(counter.load(Ordering::Relaxed), 0);

        drop(held);

        assert_eq!(pending.await, BasicVerdict::Invalid);
        assert_eq!(counter.load(Ordering::Relaxed), 1);
        assert_eq!(
            auth.limiter.available_permits(),
            MAX_CONCURRENT_VERIFICATIONS
        );
    }

    #[tokio::test]
    async fn cache_hits_skip_the_limiter() {
        let (auth, counter) = authenticator();

        assert_eq!(
            auth.check("alice", "alice-pw").await,
            BasicVerdict::Valid { read_only: false }
        );

        let _held = hold_all_slots(&auth);

        assert_eq!(
            auth.check("alice", "alice-pw").now_or_never(),
            Some(BasicVerdict::Valid { read_only: false })
        );
        assert_eq!(counter.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn identical_concurrent_misses_verify_once() {
        for (password, expected) in [
            ("alice-pw", BasicVerdict::Valid { read_only: false }),
            ("wrong", BasicVerdict::Invalid),
        ] {
            let (auth, counter) = authenticator();
            let held = hold_all_slots(&auth);
            let checks = queue_checks(
                &auth,
                vec![password.to_owned(); MAX_CONCURRENT_VERIFICATIONS * 4],
            )
            .await;

            assert_eq!(in_flight_len(&auth), 1);

            drop(held);

            for result in futures::future::join_all(checks).await {
                assert_eq!(result, expected);
            }

            assert_eq!(counter.load(Ordering::Relaxed), 1);
            assert_eq!(in_flight_len(&auth), 0);
        }
    }

    #[tokio::test]
    async fn concurrent_cancellations_release_the_shared_queue_entry() {
        let (auth, counter) = authenticator();
        let held = hold_all_slots(&auth);
        let checks = queue_checks(&auth, vec!["alice-pw".to_owned(); 4]).await;

        assert_eq!(in_flight_len(&auth), 1);

        let barrier = std::sync::Barrier::new(checks.len());
        std::thread::scope(|scope: &std::thread::Scope<'_, '_>| {
            for check in checks {
                let barrier = &barrier;
                scope.spawn(move || {
                    barrier.wait();
                    drop(check);
                });
            }
        });

        assert_eq!(in_flight_len(&auth), 0);
        assert_eq!(counter.load(Ordering::Relaxed), 0);

        drop(held);

        assert_eq!(
            auth.check("alice", "alice-pw").await,
            BasicVerdict::Valid { read_only: false }
        );
        assert_eq!(counter.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn remaining_waiter_takes_over_a_cancelled_verification() {
        let (auth, counter) = authenticator();
        let held = hold_all_slots(&auth);
        let mut checks = queue_checks(&auth, vec!["alice-pw".to_owned(); 2]).await;

        drop(checks.remove(0));

        assert_eq!(in_flight_len(&auth), 1);

        drop(held);

        assert_eq!(
            checks.pop().unwrap().await,
            BasicVerdict::Valid { read_only: false }
        );
        assert_eq!(counter.load(Ordering::Relaxed), 1);
        assert_eq!(in_flight_len(&auth), 0);
    }

    #[tokio::test]
    async fn full_queue_rejects_new_misses_but_not_hits_or_joins() {
        let (auth, counter) = authenticator();

        assert_eq!(
            auth.check("alice", "alice-pw").await,
            BasicVerdict::Valid { read_only: false }
        );

        let held = hold_all_slots(&auth);
        let bound = MAX_CONCURRENT_VERIFICATIONS + MAX_QUEUED_VERIFICATIONS;
        let checks = queue_checks(&auth, (0..bound).map(|i: usize| format!("bad-{i}"))).await;

        assert_eq!(in_flight_len(&auth), bound);

        assert_eq!(
            auth.check("alice", "bad-new").now_or_never(),
            Some(BasicVerdict::Overloaded)
        );
        assert_eq!(
            auth.check("alice", "alice-pw").now_or_never(),
            Some(BasicVerdict::Valid { read_only: false })
        );

        let join = auth.check("alice", "bad-0");
        tokio::pin!(join);
        assert!(futures::poll!(&mut join).is_pending());

        drop(held);

        for result in futures::future::join_all(checks).await {
            assert_eq!(result, BasicVerdict::Invalid);
        }

        assert_eq!(join.await, BasicVerdict::Invalid);
        assert_eq!(counter.load(Ordering::Relaxed), 1 + bound as u64);
        assert_eq!(in_flight_len(&auth), 0);
    }

    #[tokio::test]
    async fn sibling_has_its_own_queue_but_shares_the_limiter_and_cache() {
        let (auth, counter) = authenticator();
        let other = auth.sibling();
        let held = hold_all_slots(&auth);
        let bound = MAX_CONCURRENT_VERIFICATIONS + MAX_QUEUED_VERIFICATIONS;
        let checks = queue_checks(&auth, (0..bound).map(|i: usize| format!("bad-{i}"))).await;

        assert_eq!(in_flight_len(&auth), bound);
        assert_eq!(in_flight_len(&other), 0);

        let queued = other.check("alice", "alice-pw");
        tokio::pin!(queued);
        assert!(futures::poll!(&mut queued).is_pending());
        assert_eq!(in_flight_len(&other), 1);

        drop(checks);
        drop(held);

        assert_eq!(queued.await, BasicVerdict::Valid { read_only: false });
        assert_eq!(
            auth.check("alice", "alice-pw").await,
            BasicVerdict::Valid { read_only: false }
        );
        assert_eq!(counter.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn forget_user_drops_only_that_users_entries() {
        let (auth, counter) = authenticator();

        assert_eq!(
            auth.check("alice", "alice-pw").await,
            BasicVerdict::Valid { read_only: false }
        );
        assert_eq!(
            auth.check("bob", "bob-pw").await,
            BasicVerdict::Valid { read_only: false }
        );
        assert_eq!(counter.load(Ordering::Relaxed), 2);

        auth.forget_user("alice");
        // alice verifies again (PBKDF2); bob is still a cache hit.
        assert_eq!(
            auth.check("bob", "bob-pw").await,
            BasicVerdict::Valid { read_only: false }
        );
        assert_eq!(counter.load(Ordering::Relaxed), 2);

        assert_eq!(
            auth.check("alice", "alice-pw").await,
            BasicVerdict::Valid { read_only: false }
        );
        assert_eq!(counter.load(Ordering::Relaxed), 3);
        assert_eq!(
            auth.check("alice", "alice-pw").await,
            BasicVerdict::Valid { read_only: false }
        );
        assert_eq!(counter.load(Ordering::Relaxed), 3, "cached again");

        auth.forget_user("nobody");
        assert_eq!(
            auth.check("alice", "alice-pw").await,
            BasicVerdict::Valid { read_only: false }
        );
        assert_eq!(counter.load(Ordering::Relaxed), 3);
    }

    #[tokio::test]
    async fn forget_user_detaches_only_that_users_checks_on_every_listener() {
        let (web, counter) = authenticator();
        let trino = web.sibling();
        let flight = web.sibling();
        let held = hold_all_slots(&web);

        let first = trino.check("alice", "alice-pw");
        let second = flight.check("alice", "alice-pw");
        let other = flight.check("bob", "bob-pw");
        tokio::pin!(first, second, other);

        assert!(futures::poll!(&mut first).is_pending());
        assert!(futures::poll!(&mut second).is_pending());
        assert!(futures::poll!(&mut other).is_pending());

        web.forget_user("alice");
        assert_eq!(in_flight_len(&trino), 0);
        assert_eq!(in_flight_len(&flight), 1);

        // Dropping an old check must not remove its replacement.
        let replacement = flight.check("alice", "alice-pw");
        tokio::pin!(replacement);
        assert!(futures::poll!(&mut replacement).is_pending());
        assert_eq!(in_flight_len(&flight), 2);

        drop(held);

        assert_eq!(first.await, BasicVerdict::Valid { read_only: false });
        assert_eq!(second.await, BasicVerdict::Valid { read_only: false });
        assert_eq!(in_flight_len(&flight), 2);
        assert_eq!(other.await, BasicVerdict::Valid { read_only: false });
        assert_eq!(replacement.await, BasicVerdict::Valid { read_only: false });
        assert_eq!(in_flight_len(&flight), 0);
        assert_eq!(
            counter.load(Ordering::Relaxed),
            4,
            "the replacement must verify again"
        );

        assert_eq!(
            web.check("alice", "alice-pw").await,
            BasicVerdict::Valid { read_only: false }
        );
        assert_eq!(
            web.check("bob", "bob-pw").await,
            BasicVerdict::Valid { read_only: false }
        );
        assert_eq!(
            counter.load(Ordering::Relaxed),
            4,
            "both cache entries are current"
        );
    }

    #[tokio::test]
    async fn verification_running_across_forget_user_is_not_cached() {
        let (auth, counter) = authenticator();
        let held = hold_all_slots(&auth);

        let task = auth.check("alice", "alice-pw");
        tokio::pin!(task);
        assert!(futures::poll!(&mut task).is_pending());
        assert_eq!(in_flight_len(&auth), 1);

        auth.forget_user("alice");
        assert_eq!(
            in_flight_len(&auth),
            0,
            "a new request starts a new verification"
        );

        drop(held);

        assert_eq!(task.await, BasicVerdict::Valid { read_only: false });
        assert_eq!(counter.load(Ordering::Relaxed), 1);

        assert_eq!(
            auth.check("alice", "alice-pw").await,
            BasicVerdict::Valid { read_only: false }
        );
        assert_eq!(
            counter.load(Ordering::Relaxed),
            2,
            "not served from the cache"
        );
    }
}
