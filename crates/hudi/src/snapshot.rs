//! What a table has at one point of its timeline: columns and data files.

use std::collections::hash_map::DefaultHasher;
use std::collections::{HashMap, HashSet};
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use futures::{StreamExt, TryStreamExt};
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};

use arneb_common::error::ConnectorError;

use crate::commit::Commit;
use crate::config::TableConfig;
use crate::schema::{columns, HudiColumn};
use crate::timeline::{replaces, ReadPoint, Timeline};

/// Commits whose metadata is read at the same time.
const CONCURRENT_READS: usize = 16;
/// How often the files are listed when some are removed meanwhile.
const LISTINGS: usize = 3;

/// The directory of a table.
#[derive(Clone)]
pub(crate) struct Directory {
    pub store: Arc<dyn ObjectStore>,
    pub root: ObjectPath,
    /// As it was given, for messages.
    pub name: String,
}

/// A table's properties and timeline as they are now.
pub(crate) struct Current {
    pub config: TableConfig,
    pub timeline: Timeline,
}

/// What a query reads.
pub(crate) struct Snapshot {
    pub config: TableConfig,
    pub point: ReadPoint,
    pub columns: Vec<HudiColumn>,
    /// Columns of types Arneb does not have.
    pub skipped: Vec<String>,
    /// In an order that every node gives them.
    pub files: Vec<DataFile>,
    /// Another for other columns or files.
    pub fingerprint: String,
}

/// A data file.
#[derive(Debug, Hash)]
pub(crate) struct DataFile {
    /// Its path, for errors.
    pub name: String,
    pub path: ObjectPath,
    /// Its directory, as a path in the table.
    pub partition: String,
    /// The commit that wrote it.
    instant: String,
    /// The files of a group are versions of the same rows.
    group: String,
    pub size: u64,
}

/// The metadata of commits that was read before, by the names of their
/// files, which never change.
pub(crate) type Commits = HashMap<String, Arc<Commit>>;

impl Directory {
    fn path(&self, below: &str) -> ObjectPath {
        let names = below.split('/').filter(|n| !n.is_empty());
        names.fold(self.root.clone(), |path, name| path.join(name))
    }

    async fn read(&self, path: &ObjectPath) -> Result<Option<Vec<u8>>, ConnectorError> {
        let read = async { self.store.get(path).await?.bytes().await };
        match read.await {
            Ok(bytes) => Ok(Some(bytes.to_vec())),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(self.error(format!("reading '{path}': {e}"))),
        }
    }

    fn error(&self, what: impl std::fmt::Display) -> ConnectorError {
        ConnectorError::ReadError(format!("Hudi table at '{}': {what}", self.name))
    }

    /// The table was changed in a way that what was planned is gone.
    pub(crate) fn changed(&self) -> ConnectorError {
        self.error("it was changed while the query was planned; run it again")
    }

    pub(crate) async fn current(&self) -> Result<Current, ConnectorError> {
        let properties = self.path(".hoodie/hoodie.properties");
        let mut text = self.read(&properties).await?;
        if text.is_none() {
            // Hudi has this one while it writes the other.
            let backup = self.path(".hoodie/hoodie.properties.backup");
            text = self.read(&backup).await?;
        }
        let text = text
            .ok_or_else(|| self.error(format!("there is none, '{properties}' does not exist")))?;
        let config = TableConfig::parse(&String::from_utf8_lossy(&text))?;
        let timeline = self.timeline(&config).await?;
        Ok(Current { config, timeline })
    }

    async fn timeline(&self, config: &TableConfig) -> Result<Timeline, ConnectorError> {
        let directory = self.path(&config.timeline);
        let listed = self.store.list_with_delimiter(Some(&directory)).await;
        let listed = listed.map_err(|e| self.error(format!("listing its timeline: {e}")))?;
        let names = listed.objects.iter().filter_map(|o| o.location.filename());
        Ok(Timeline::new(names, config.completion_times))
    }

    /// Every data file in the directory, whichever commit it is from.
    async fn data_files(&self) -> Result<Vec<DataFile>, ConnectorError> {
        let root = self.root.as_ref();
        let mut files = Vec::new();
        let mut listed = self.store.list(Some(&self.root));
        while let Some(object) = listed.next().await {
            let object = object.map_err(|e| self.error(format!("listing its files: {e}")))?;
            let below = object.location.as_ref().strip_prefix(root);
            let Some(below) = below.map(|p| p.trim_start_matches('/')) else {
                continue;
            };
            let (partition, name) = below.rsplit_once('/').unwrap_or(("", below));
            if partition == ".hoodie" || partition.starts_with(".hoodie/") {
                continue;
            }
            let Some((group, instant)) = file_name_parts(name) else {
                if name.ends_with("_hudiext") {
                    return Err(ConnectorError::UnsupportedOperation(format!(
                        "Hudi table at '{}': it has files that another format wrote, which \
                         cannot be read: '{below}'",
                        self.name
                    )));
                }
                continue;
            };
            files.push(DataFile {
                name: format!("{}/{below}", self.name.trim_end_matches('/')),
                partition: partition.to_string(),
                instant: instant.to_string(),
                group: group.to_string(),
                size: object.size,
                path: object.location,
            });
        }
        Ok(files)
    }

    /// Reads the metadata of the commits whose files are `names`, unless
    /// `commits` has it.
    async fn read_commits(
        &self,
        config: &TableConfig,
        names: HashSet<&str>,
        commits: &mut Commits,
    ) -> Result<(), ConnectorError> {
        let missing: Vec<String> = names
            .into_iter()
            .filter(|name| !commits.contains_key(*name))
            .map(str::to_string)
            .collect();
        let read = futures::stream::iter(missing.into_iter().map(|name| async move {
            let path = self.path(&format!("{}/{name}", config.timeline));
            let bytes = self.read(&path).await?.ok_or_else(|| self.changed())?;
            let commit = Commit::parse(&bytes)
                .map_err(|e| self.error(format!("bad commit '{path}': {e}")))?;
            Ok::<_, ConnectorError>((name, Arc::new(commit)))
        }));
        let read: Vec<_> = read
            .buffer_unordered(CONCURRENT_READS)
            .try_collect()
            .await?;
        commits.extend(read);
        Ok(())
    }

    /// What the table has at `point`, or at its latest.
    pub(crate) async fn snapshot(
        &self,
        current: Current,
        planned: Option<ReadPoint>,
        commits: &mut Commits,
    ) -> Result<Snapshot, ConnectorError> {
        let Current {
            config,
            mut timeline,
        } = current;
        // Files that are removed between the two listings would be missed
        // without a trace.
        let mut listings = 0;
        let files = loop {
            let files = self.data_files().await?;
            let now = self.timeline(&config).await?;
            listings += 1;
            if now.removals == timeline.removals {
                break files;
            }
            if listings == LISTINGS {
                return Err(self.changed());
            }
            timeline = now;
        };
        commits.retain(|name, _| timeline.completed.values().any(|n| n == name));
        let point = match planned {
            // Rolled back, or another table.
            Some(point) if timeline.completed.contains_key(&point.instant) => point,
            Some(point) if point.instant.is_empty() => point,
            Some(_) => return Err(self.changed()),
            None => timeline.latest(),
        };

        let names = timeline.commits_at(&point).map(|(_, name)| name);
        let replacing: HashSet<&str> = names.filter(|name| replaces(name)).collect();
        self.read_commits(&config, replacing.clone(), commits)
            .await?;
        let replaced: HashSet<(&str, &str)> = replacing
            .iter()
            .flat_map(|name| &commits[*name].replaced)
            .map(|(partition, group)| (partition.as_str(), group.as_str()))
            .collect();
        let files = latest_files(files, |file| {
            timeline.has(&file.instant, &point)
                && !replaced.contains(&(file.partition.as_str(), file.group.as_str()))
        });

        let mut schema = None;
        for (_, name) in timeline.commits_at(&point) {
            self.read_commits(&config, HashSet::from([name]), commits)
                .await?;
            let commit = &commits[name];
            if commit.keeps_schema_history {
                return Err(ConnectorError::UnsupportedOperation(format!(
                    "Hudi table at '{}': tables with a schema history \
                     (hoodie.schema.on.read.enable) cannot be read",
                    self.name
                )));
            }
            if commit.schema.is_some() {
                schema = commit.schema.clone();
                break;
            }
        }
        let (columns, skipped) = columns(&config, schema.as_deref())?;
        Ok(Snapshot {
            fingerprint: fingerprint(&columns, &files),
            config,
            point,
            columns,
            skipped,
            files,
        })
    }

    /// About how many rows `snapshot` has: what the commits that wrote its
    /// files say, and as many per byte for files whose commits are archived.
    pub(crate) async fn row_count(
        &self,
        snapshot: &Snapshot,
        timeline: &Timeline,
        commits: &mut Commits,
    ) -> Result<Option<u64>, ConnectorError> {
        let name_of = |file: &DataFile| timeline.completed.get(&file.instant).map(String::as_str);
        let names = snapshot.files.iter().filter_map(name_of).collect();
        self.read_commits(&snapshot.config, names, commits).await?;
        let (mut rows, mut counted, mut bytes) = (0u64, 0u64, 0u64);
        for file in &snapshot.files {
            bytes += file.size;
            let commit = name_of(file).and_then(|name| commits.get(name));
            if let Some(count) = commit.and_then(|c| c.rows.get(&file.path_in_table())) {
                rows += count;
                counted += file.size;
            }
        }
        if counted == bytes {
            return Ok(Some(rows));
        }
        let scaled = u128::from(rows) * u128::from(bytes) / u128::from(counted.max(1));
        Ok((counted > 0).then(|| u64::try_from(scaled).unwrap_or(u64::MAX)))
    }
}

impl DataFile {
    fn path_in_table(&self) -> String {
        let name = self.path.filename().unwrap_or_default();
        if self.partition.is_empty() {
            return name.to_string();
        }
        format!("{}/{name}", self.partition)
    }
}

/// The file group and the commit in the name of a data file,
/// `<group>_<write token>_<instant>.parquet`.
fn file_name_parts(name: &str) -> Option<(&str, &str)> {
    let stem = name.strip_suffix(".parquet")?;
    let mut parts = stem.rsplitn(3, '_');
    let (instant, _token, group) = (parts.next()?, parts.next()?, parts.next()?);
    let is_file = !group.starts_with('.') && instant.bytes().all(|b| b.is_ascii_digit());
    (is_file && !instant.is_empty()).then_some((group, instant))
}

/// The last file of each group, of those that are `there`, by path.
fn latest_files(files: Vec<DataFile>, there: impl Fn(&DataFile) -> bool) -> Vec<DataFile> {
    let mut files: Vec<DataFile> = files.into_iter().filter(there).collect();
    fn group(file: &DataFile) -> (&str, &str) {
        (&file.partition, &file.group)
    }
    files.sort_by(|a, b| (group(a), &b.instant, &b.path).cmp(&(group(b), &a.instant, &a.path)));
    files.dedup_by(|later, first| group(later) == group(first));
    files
}

fn fingerprint(columns: &[HudiColumn], files: &[DataFile]) -> String {
    // The same on every node: they all run the same version of Arneb.
    let mut hasher = DefaultHasher::new();
    for column in columns {
        format!("{column:?}").hash(&mut hasher);
    }
    for file in files {
        file.path_in_table().hash(&mut hasher);
    }
    format!("{}-{:016x}", files.len(), hasher.finish())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_of_data_files() {
        assert_eq!(
            file_name_parts("0a-1b-0_0-12-13_20270101032654428.parquet"),
            Some(("0a-1b-0", "20270101032654428"))
        );
        assert_eq!(
            file_name_parts("a_b_1-0-1_001.parquet"),
            Some(("a_b", "001"))
        );
        for other in [
            "part-0000.parquet",
            "a_b_c.parquet",
            ".a_0-1-1_001.parquet",
            "a_0-1-1_001.orc",
            "a_0-1-1_.parquet",
        ] {
            assert_eq!(file_name_parts(other), None, "{other}");
        }
    }

    #[test]
    fn the_last_version_of_each_group_is_kept() {
        let file = |partition: &str, group: &str, instant: &str| DataFile {
            name: String::new(),
            path: ObjectPath::from(format!("{partition}/{group}_0_{instant}.parquet")),
            partition: partition.to_string(),
            instant: instant.to_string(),
            group: group.to_string(),
            size: 1,
        };
        let files = vec![
            file("q", "a", "10"),
            file("p", "a", "10"),
            file("p", "b", "20"),
            file("p", "a", "30"),
            file("p", "a", "20"),
        ];
        let kept = latest_files(files, |f| f.instant != "30");
        let kept: Vec<String> = kept.iter().map(|f| f.path.to_string()).collect();
        assert_eq!(
            kept,
            ["p/a_0_20.parquet", "p/b_0_20.parquet", "q/a_0_10.parquet"]
        );
    }
}
