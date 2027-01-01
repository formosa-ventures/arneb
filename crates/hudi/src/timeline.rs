//! Which commits of a table completed.
//!
//! Every action on a table has an instant, the time it was requested, and
//! files in the timeline's directory named by it: one when it is requested,
//! one when it starts and one, with its metadata, when it completes. Old
//! actions are archived: their files are gone.

use std::collections::{BTreeMap, BTreeSet};

/// The actions that write data files, by the names of their completed files.
const COMMITS: [&str; 3] = ["commit", "replacecommit", "deltacommit"];
/// Those that only are pending under these names.
const PENDING_COMMITS: [&str; 3] = ["compaction", "logcompaction", "clustering"];
/// The actions that remove data files.
const REMOVALS: [&str; 3] = ["clean", "rollback", "restore"];

/// The actions that write data files, and where the archive ends.
#[derive(Debug, Default, Clone, PartialEq)]
pub(crate) struct Timeline {
    /// Names of the files of completed commits, by instant.
    pub completed: BTreeMap<String, String>,
    pending: BTreeSet<String>,
    savepoints: BTreeSet<String>,
    /// Names of files of actions that remove data files.
    pub removals: BTreeSet<String>,
}

/// The state of a table that a query reads: its commits up to one, without
/// those that had not completed when the query was planned.
#[derive(Debug, Default, Clone, PartialEq)]
pub(crate) struct ReadPoint {
    /// The last commit; empty if the table has none.
    pub instant: String,
    /// The commits before it that had not completed.
    pub pending: BTreeSet<String>,
}

fn is_instant(text: &str) -> bool {
    !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit())
}

impl Timeline {
    /// Reads the names of the files in the timeline's directory. With
    /// `completion_times`, those of completed actions have that time too.
    pub(crate) fn new<'a>(
        names: impl IntoIterator<Item = &'a str>,
        completion_times: bool,
    ) -> Self {
        let mut timeline = Self::default();
        for name in names {
            let Some((instant, rest)) = name.split_once('.') else {
                continue;
            };
            let (action, state) = match rest.split_once('.') {
                // A commit that started, in layout 1 and from some writers.
                None if rest == "inflight" => ("commit", Some(rest)),
                None => (rest, None),
                Some((action, state)) => (action, Some(state)),
            };
            let completed = state.is_none();
            let instant = match instant.split_once('_') {
                Some((instant, at)) if completed && completion_times && is_instant(at) => instant,
                // Not a file of this layout.
                None if completed && completion_times => continue,
                _ => instant,
            };
            if !is_instant(instant) || state.is_some_and(|s| s != "requested" && s != "inflight") {
                continue;
            }
            let instant = instant.to_string();
            if REMOVALS.contains(&action) {
                timeline.removals.insert(name.to_string());
            } else if completed && action == "savepoint" {
                timeline.savepoints.insert(instant);
            } else if completed && COMMITS.contains(&action) {
                timeline.completed.insert(instant, name.to_string());
            } else if !completed && (COMMITS.contains(&action) || PENDING_COMMITS.contains(&action))
            {
                timeline.pending.insert(instant);
            }
        }
        let completed = &timeline.completed;
        timeline.pending.retain(|i| !completed.contains_key(i));
        timeline
    }

    /// The latest state of the table.
    pub(crate) fn latest(&self) -> ReadPoint {
        let instant = self.completed.keys().next_back().cloned();
        let instant = instant.unwrap_or_default();
        ReadPoint {
            pending: self.pending.range(..instant.clone()).cloned().collect(),
            instant,
        }
    }

    /// Whether what the commit at `instant` wrote is there at `point`.
    pub(crate) fn has(&self, instant: &str, point: &ReadPoint) -> bool {
        if instant > point.instant.as_str() || point.pending.contains(instant) {
            return false;
        }
        self.completed.contains_key(instant)
            || (!self.pending.contains(instant) && self.is_archived(instant))
    }

    /// Whether the commit at `instant`, which has no files here, was archived.
    /// A commit is only once it completed, and one that failed is rolled back
    /// first, which removes its data files.
    fn is_archived(&self, instant: &str) -> bool {
        // Commits after one with a savepoint may be archived before it.
        let mut commits = self.completed.keys();
        let first = commits
            .find(|i| !self.savepoints.contains(*i))
            .or_else(|| self.completed.keys().next());
        first.is_some_and(|first| instant < first.as_str())
    }

    /// The commits there are at `point`, latest first, by their files' names.
    pub(crate) fn commits_at<'a>(
        &'a self,
        point: &'a ReadPoint,
    ) -> impl Iterator<Item = (&'a str, &'a str)> {
        let commits = self.completed.iter().rev();
        commits
            .filter(|(instant, _)| self.has(instant, point))
            .map(|(instant, name)| (instant.as_str(), name.as_str()))
    }
}

/// Whether the completed commit whose file is `name` can take out file groups.
pub(crate) fn replaces(name: &str) -> bool {
    name.ends_with(".replacecommit")
}

#[cfg(test)]
mod tests {
    use super::*;

    const LAYOUT_1: [&str; 15] = [
        "hoodie.properties",
        "10.commit.requested",
        "10.inflight",
        "10.commit",
        "10.savepoint",
        "20.commit",
        "25.commit.requested",
        "25.inflight",
        "30.replacecommit.requested",
        "30.replacecommit.inflight",
        "30.replacecommit",
        "35.clean.requested",
        "40.replacecommit.requested",
        ".10.commit.crc",
        "archived",
    ];

    #[test]
    fn states_are_told_apart() {
        let timeline = Timeline::new(LAYOUT_1, false);
        let completed: Vec<&str> = timeline.completed.values().map(String::as_str).collect();
        assert_eq!(completed, ["10.commit", "20.commit", "30.replacecommit"]);
        assert_eq!(timeline.removals.len(), 1);
        let point = timeline.latest();
        assert_eq!(point.instant, "30");
        // Not 40, which is later than what is read anyway.
        assert_eq!(point.pending, BTreeSet::from(["25".to_string()]));
    }

    #[test]
    fn a_commit_that_is_not_in_the_timeline_was_archived_or_failed() {
        let timeline = Timeline::new(LAYOUT_1, false);
        let point = timeline.latest();
        let has = |instant: &str| timeline.has(instant, &point);
        assert!(has("10") && has("20") && has("30"));
        // Archived: before the first commit, or between it and the next,
        // because it has a savepoint.
        assert!(has("05") && has("15"));
        // Failed, pending, and too late.
        assert!(!has("22") && !has("25") && !has("40"));
        let old = Timeline::new(["05.commit.requested", "10.commit"], false);
        assert!(!old.has("05", &old.latest()));
    }

    #[test]
    fn what_completes_after_planning_is_not_read() {
        let point = Timeline::new(LAYOUT_1, false).latest();
        let later: Vec<&str> = LAYOUT_1
            .into_iter()
            .chain(["25.commit", "40.replacecommit"])
            .collect();
        let later = Timeline::new(later, false);
        assert_eq!(later.latest().instant, "40");
        let commits: Vec<&str> = later.commits_at(&point).map(|(i, _)| i).collect();
        assert_eq!(commits, ["30", "20", "10"]);
    }

    #[test]
    fn layout_2_has_completion_times() {
        let names = [
            "10.commit.requested",
            "10.commit.inflight",
            "10_12.commit",
            "20.inflight",
            "30.clustering.requested",
            "30.clustering.inflight",
            "30_33.replacecommit",
            "40.commit",
            "history",
        ];
        let timeline = Timeline::new(names, true);
        let completed: Vec<&str> = timeline.completed.values().map(String::as_str).collect();
        assert_eq!(completed, ["10_12.commit", "30_33.replacecommit"]);
        assert_eq!(
            timeline.latest().pending,
            BTreeSet::from(["20".to_string()])
        );
    }

    #[test]
    fn a_table_without_commits() {
        let timeline = Timeline::new(["10.commit.requested", "10.inflight"], false);
        let point = timeline.latest();
        assert_eq!(point, ReadPoint::default());
        assert!(!timeline.has("05", &point) && !timeline.has("10", &point));
    }
}
