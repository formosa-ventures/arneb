//! Privilege layers for the Web API and MCP: the observe and manage layers
//! on top of the query rules (manage-api D1, D2, D12).
//!
//! - **Observe** (cluster, workers, admission, audit views) is open under
//!   `[auth] type = "none"` and, under password auth, open unless a
//!   `system_information` rules section exists and does not allow the user
//!   `read`. A manager can always observe.
//! - **Manage** (changing system state) needs password auth and either the
//!   user in `[access_control] admin_users` or a `system_information` rule
//!   allowing `write`. Nothing grants it by default.

use arneb_catalog::{AccessRules, RulesHandle};

use super::auth::Identity;
use super::error::{ApiError, ErrorCode};

/// A privilege layer above the query rules.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Layer {
    /// Read cluster, worker, admission and audit state.
    Observe,
    /// Change system state.
    Manage,
}

/// Proof that [`Authorizer::check`] (or [`Authorizer::check_kill`]) passed.
/// Only this module can build one, so a manage function that takes a
/// `Grant` cannot be called without an authorization decision.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Grant(());

/// Why a kill was allowed (manage-api D2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KillGrant {
    /// The caller owns the query.
    Owner,
    /// An explicit `queries` rule allows it.
    Rule,
    /// The caller has the manage privilege.
    Manage,
}

impl KillGrant {
    /// The proof value for this grant.
    pub fn grant(self) -> Grant {
        Grant(())
    }

    /// Whether the caller killed their own query.
    pub fn is_owner(&self) -> bool {
        matches!(self, Self::Owner)
    }
}

/// Decides the observe and manage layers and the kill rule, against the
/// live access rules: every decision reads [`RulesHandle::current`] once.
#[derive(Clone)]
pub struct Authorizer {
    rules: RulesHandle,
    admin_users: Vec<String>,
    password_auth: bool,
}

impl Authorizer {
    /// An authorizer over the live `rules`, the `[access_control]
    /// admin_users` and whether `[auth] type = "password"` is on.
    pub fn new(rules: RulesHandle, admin_users: Vec<String>, password_auth: bool) -> Self {
        Self {
            rules,
            admin_users,
            password_auth,
        }
    }

    /// Whether `who` would hold manage under `rules` (`None`: no rules) —
    /// the lockout check for a candidate rule set (runtime-config D3). A
    /// user in `admin_users` always would; nobody does under `none` auth.
    /// A read-only token never manages.
    pub fn would_manage(&self, who: &Identity, rules: Option<&AccessRules>) -> bool {
        self.password_auth
            && !who.read_only()
            && (self.admin_users.contains(&who.user)
                || rules.is_some_and(|r| r.system_information_write(&who.user)))
    }

    fn observes(&self, who: &Identity, rules: Option<&AccessRules>) -> bool {
        // A read-only token observes whenever its user does, also when that
        // comes from being a manager.
        let user = Identity {
            read_only_token: None,
            ..who.clone()
        };
        !self.password_auth
            || self.would_manage(&user, rules)
            || rules.is_none_or(|r| r.system_information_read(&who.user))
    }

    /// Whether `who` holds `layer` under the current rules.
    pub fn allows(&self, who: &Identity, layer: Layer) -> bool {
        let rules = self.rules.current();
        match layer {
            Layer::Observe => self.observes(who, rules.as_deref()),
            Layer::Manage => self.would_manage(who, rules.as_deref()),
        }
    }

    /// `Ok(Grant)` when `who` holds `layer`; otherwise `forbidden` with a
    /// hint naming what would grant it, or `manage_requires_auth` for a
    /// manage call under `[auth] type = "none"`.
    pub fn check(&self, who: &Identity, layer: Layer) -> Result<Grant, ApiError> {
        if self.allows(who, layer) {
            return Ok(Grant(()));
        }
        let user = &who.user;
        Err(match layer {
            Layer::Manage if !self.password_auth => manage_requires_auth(),
            Layer::Manage if who.read_only() => read_only_token("use the manage actions"),
            Layer::Manage => {
                ApiError::new(ErrorCode::Forbidden, "you do not have the manage privilege")
                    .with_hint(format!(
                        "needs a system_information rule that allows write for user {user}, \
                 or {user} in [access_control] admin_users"
                    ))
            }
            Layer::Observe => ApiError::new(
                ErrorCode::Forbidden,
                "you do not have the observe privilege",
            )
            .with_hint(format!(
                "needs a system_information rule that allows read for user {user}"
            )),
        })
    }

    /// The kill rule for a query of `owner` (`None`: a query with no user,
    /// owner `""`), in this order: the owner may always kill (any auth
    /// mode); otherwise `none` auth refuses; otherwise an explicit `queries`
    /// rule allowing `kill`; otherwise manage; otherwise `forbidden`.
    ///
    /// Unlike Trino's file-based ACL, a missing `queries` section (or no
    /// rules file) grants no kill of another user's query: with a manage
    /// layer (`admin_users`) in place, killing others is a manage action
    /// unless the rules say otherwise.
    pub fn check_kill(&self, who: &Identity, owner: Option<&str>) -> Result<KillGrant, ApiError> {
        let owner = owner.unwrap_or_default();
        if who.user == owner {
            return Ok(KillGrant::Owner);
        }
        if !self.password_auth {
            return Err(manage_requires_auth());
        }
        if who.read_only() {
            return Err(read_only_token("cancel another user's query"));
        }
        let rules = self.rules.current();
        if rules
            .as_deref()
            .is_some_and(|r| r.has_query_rules() && r.can_kill_query(&who.user, owner))
        {
            return Ok(KillGrant::Rule);
        }
        if self.would_manage(who, rules.as_deref()) {
            return Ok(KillGrant::Manage);
        }
        Err(ApiError::new(
            ErrorCode::Forbidden,
            "the access rules do not allow you to kill this query",
        )
        .with_hint(format!(
            "cancelling a query of {owner} needs a queries rule that allows kill for \
             queryOwner {owner}, or the manage privilege"
        )))
    }
}

/// `forbidden` for a request made with a read-only API token.
pub(super) fn read_only_token(action: &str) -> ApiError {
    ApiError::new(
        ErrorCode::Forbidden,
        format!("a read-only token cannot {action}"),
    )
    .with_hint("use a password or a token issued without read_only")
}

fn manage_requires_auth() -> ApiError {
    ApiError::new(
        ErrorCode::ManageRequiresAuth,
        "manage actions need an authenticated user; this server runs with [auth] type = \"none\"",
    )
    .with_hint("set [auth] type = \"password\" and add your user to [access_control] admin_users")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::web::auth::AuthVia;

    fn who(user: &str, password: bool) -> Identity {
        Identity {
            user: user.into(),
            via: if password {
                AuthVia::Basic
            } else {
                AuthVia::Unauthenticated
            },
            oauth_expires_ms: None,
            read_only_token: None,
        }
    }

    fn rules(json: &str) -> RulesHandle {
        RulesHandle::new(Some(std::sync::Arc::new(
            AccessRules::from_json(json).unwrap(),
        )))
    }

    fn code(r: Result<impl std::fmt::Debug, ApiError>) -> (ErrorCode, String) {
        let e = r.unwrap_err();
        (e.code, e.hint.unwrap_or_default())
    }

    #[test]
    fn observe_defaults_open_and_follows_the_section() {
        let alice = who("alice", true);
        assert!(Authorizer::new(RulesHandle::default(), vec![], true)
            .check(&alice, Layer::Observe)
            .is_ok());
        let sect = rules(r#"{"system_information":[{"user":"ops","allow":["read"]}]}"#);
        let a = Authorizer::new(sect.clone(), vec![], true);
        let (c, hint) = code(a.check(&alice, Layer::Observe));
        assert_eq!(c, ErrorCode::Forbidden);
        assert_eq!(
            hint,
            "needs a system_information rule that allows read for user alice"
        );
        assert!(a.check(&who("ops", true), Layer::Observe).is_ok());
        let a = Authorizer::new(sect.clone(), vec!["alice".into()], true);
        assert!(a.check(&alice, Layer::Observe).is_ok(), "admin observes");
        let a = Authorizer::new(sect, vec![], false);
        assert!(a.check(&who("alice", false), Layer::Observe).is_ok());
        // A write-only rule in an existing section: manage implies observe.
        let w = rules(
            r#"{"system_information":[{"user":"ops","allow":["write"]},
                {"user":"viewer","allow":["read"]}]}"#,
        );
        let a = Authorizer::new(w, vec![], true);
        assert!(a.check(&who("ops", true), Layer::Observe).is_ok());
        assert!(a.check(&alice, Layer::Observe).is_err());
    }

    #[test]
    fn manage_is_denied_unless_granted() {
        let alice = who("alice", true);
        let (c, hint) = code(
            Authorizer::new(RulesHandle::default(), vec![], true).check(&alice, Layer::Manage),
        );
        assert_eq!(c, ErrorCode::Forbidden);
        assert_eq!(
            hint,
            "needs a system_information rule that allows write for user alice, \
             or alice in [access_control] admin_users"
        );
        let a = Authorizer::new(RulesHandle::default(), vec!["root".into()], true);
        assert!(a.check(&who("root", true), Layer::Manage).is_ok());
        assert!(a.check(&alice, Layer::Manage).is_err());
        let a = Authorizer::new(
            rules(r#"{"system_information":[{"user":"ops","allow":["write"]}]}"#),
            vec![],
            true,
        );
        assert!(a.check(&who("ops", true), Layer::Manage).is_ok());
        // Under none, even an admin_users name is refused.
        let a = Authorizer::new(RulesHandle::default(), vec!["root".into()], false);
        let e = a.check(&who("root", false), Layer::Manage).unwrap_err();
        assert_eq!(e.code, ErrorCode::ManageRequiresAuth);
        assert_eq!(
            e.message,
            "manage actions need an authenticated user; this server runs with [auth] type = \"none\""
        );
        assert_eq!(
            e.hint.as_deref(),
            Some(
                "set [auth] type = \"password\" and add your user to [access_control] admin_users"
            )
        );
    }

    #[test]
    fn kill_rule_order() {
        // 1. The owner, in any auth mode.
        let none = Authorizer::new(RulesHandle::default(), vec![], false);
        let k = none.check_kill(&who("bob", false), Some("bob")).unwrap();
        assert!(k.is_owner());
        // A query with no user is owned by "".
        assert_eq!(
            none.check_kill(&who("", false), None).unwrap(),
            KillGrant::Owner
        );
        // 2. Not the owner under none.
        let e = none
            .check_kill(&who("alice", false), Some("bob"))
            .unwrap_err();
        assert_eq!(e.code, ErrorCode::ManageRequiresAuth);
        // 3. No rules, or no queries section: only the owner or manage.
        let open = Authorizer::new(RulesHandle::default(), vec!["root".into()], true);
        let (c, _) = code(open.check_kill(&who("alice", true), Some("bob")));
        assert_eq!(c, ErrorCode::Forbidden, "alice cannot kill bob's query");
        assert!(open
            .check_kill(&who("bob", true), Some("bob"))
            .unwrap()
            .is_owner());
        assert_eq!(
            open.check_kill(&who("root", true), Some("bob")).unwrap(),
            KillGrant::Manage
        );
        // 3b. A rules file without a queries section behaves the same.
        let sys_only = Authorizer::new(
            rules(r#"{"system_information":[{"user":"ops","allow":["read"]}]}"#),
            vec![],
            true,
        );
        let (c, _) = code(sys_only.check_kill(&who("alice", true), Some("bob")));
        assert_eq!(c, ErrorCode::Forbidden);
        // 3c. An explicit rule grants kill, also a catch-all one.
        let all = Authorizer::new(
            rules(r#"{"queries":[{"allow":["execute","view","kill"]}]}"#),
            vec![],
            true,
        );
        assert_eq!(
            all.check_kill(&who("alice", true), Some("bob")).unwrap(),
            KillGrant::Rule
        );
        let r = rules(
            r#"{"queries":[{"user":"ops","queryOwner":"bob","allow":["kill"]},
                {"allow":["execute"]}]}"#,
        );
        let a = Authorizer::new(r, vec!["root".into()], true);
        assert_eq!(
            a.check_kill(&who("ops", true), Some("bob")).unwrap(),
            KillGrant::Rule
        );
        // 5. A rules file that does not allow it.
        let (c, hint) = code(a.check_kill(&who("ops", true), Some("carol")));
        assert_eq!(c, ErrorCode::Forbidden);
        assert_eq!(
            hint,
            "cancelling a query of carol needs a queries rule that allows kill for \
             queryOwner carol, or the manage privilege"
        );
        // 4. Manage.
        assert_eq!(
            a.check_kill(&who("root", true), Some("carol")).unwrap(),
            KillGrant::Manage
        );
    }
}
