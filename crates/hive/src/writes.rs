//! Commits to the Iceberg tables of a Hive Metastore.
//!
//! HMS only keeps the location of a table's metadata file, so Arneb writes
//! the next file itself and then points the table to it. Other writers are
//! kept out in both ways that Trino and Iceberg's Java library know: the
//! table's exclusive lock, which both take by default, and an
//! `alter_table` that requires the location the commit was built on, which
//! is all that they use where a table's `engine.hive.lock-enabled` is
//! `false`. HMS versions without HIVE-26882 ignore that requirement.

use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arneb_common::error::ConnectorError;
use arneb_connectors::storage::StorageRegistry;
use arneb_iceberg::catalog::METADATA_LOCATION_PARAM;
use arneb_iceberg::commit::TableState;
use arneb_iceberg::is_iceberg_table;
use arneb_iceberg::metadata_file::{MetadataFile, NextMetadataFile};
use arneb_iceberg::table_catalog::{CommitAnswer, TableCatalog};
use async_trait::async_trait;
use hive_metastore::{
    CheckLockRequest, DataOperationType, EnvironmentContext, LockComponent, LockLevel, LockRequest,
    LockResponse, LockState, LockType, Table, UnlockRequest,
};
use pilota::FastStr;
use serde_json::Value;
use tracing::{debug, warn};
use volo_thrift::{ClientError, MaybeException};

use crate::catalog::HmsClient;

/// Table parameter that turns the lock off, for Trino and Iceberg, too.
const LOCK_ENABLED: &str = "engine.hive.lock-enabled";
/// Table parameter with the metadata file before the current one.
const PREVIOUS_METADATA_LOCATION: &str = "previous_metadata_location";

/// Time allowed for one answer of HMS.
const ANSWER_TIMEOUT: Duration = Duration::from_secs(30);
/// Time to wait for other writers' locks.
const LOCK_TIMEOUT: Duration = Duration::from_secs(60);
/// Time between two looks at a lock that others hold. HMS takes each as a
/// sign of life.
const LOCK_CHECK_INTERVAL: Duration = Duration::from_millis(100);
/// Time for the next metadata file. HMS gives up a lock after five minutes
/// (`hive.txn.timeout`), and the table must not be altered after that.
const PREPARE_TIMEOUT: Duration = Duration::from_secs(120);

/// The Iceberg tables of a Hive Metastore, to write to.
#[derive(Debug)]
pub(crate) struct HiveIcebergTables {
    client: Arc<HmsClient>,
    storage: Arc<StorageRegistry>,
}

/// An answer of HMS, or why there is none.
async fn answered<T, E: std::fmt::Debug>(
    call: &str,
    request: impl Future<Output = Result<MaybeException<T, E>, ClientError>>,
) -> Result<MaybeException<T, String>, String> {
    match tokio::time::timeout(ANSWER_TIMEOUT, request).await {
        Ok(Ok(MaybeException::Ok(answer))) => Ok(MaybeException::Ok(answer)),
        Ok(Ok(MaybeException::Exception(e))) => {
            Ok(MaybeException::Exception(format!("HMS {call}: {e:?}")))
        }
        Ok(Err(e)) => Err(format!("HMS {call} failed: {e}")),
        Err(_) => Err(format!("HMS {call}: no answer")),
    }
}

/// The table parameter `name`.
fn parameter<'a>(table: &'a Table, name: &str) -> Option<&'a str> {
    Some(table.parameters.as_ref()?.get(name)?.as_str())
}

/// Whether writers of `table` take its lock.
fn takes_lock(table: &Table, file: &MetadataFile) -> bool {
    parameter(table, LOCK_ENABLED)
        .or_else(|| file.property(LOCK_ENABLED))
        .is_none_or(|v| !v.trim().eq_ignore_ascii_case("false"))
}

/// `table` at the metadata file `next`.
fn pointed_to(mut table: Table, base: &str, next: &NextMetadataFile) -> Table {
    let parameters = table.parameters.get_or_insert_default();
    let changed = [
        (METADATA_LOCATION_PARAM, next.location().to_owned()),
        (PREVIOUS_METADATA_LOCATION, base.to_owned()),
    ];
    for (name, value) in next.parameters().into_iter().chain(changed) {
        parameters.insert(FastStr::from_static_str(name), value.into());
    }
    table
}

impl HiveIcebergTables {
    pub(crate) fn new(client: Arc<HmsClient>, storage: Arc<StorageRegistry>) -> Self {
        Self { client, storage }
    }

    /// The table as HMS stores it, and where its metadata file is;
    /// `Ok(None)` when it does not exist.
    async fn current(
        &self,
        db: &str,
        table: &str,
    ) -> Result<Option<(Table, String)>, ConnectorError> {
        let fetched = tokio::time::timeout(ANSWER_TIMEOUT, self.client.fetch_table(db, table));
        let stored = match fetched.await {
            Ok(Ok(stored)) => stored,
            Ok(Err(ConnectorError::TableNotFound(_))) => return Ok(None),
            Ok(Err(e)) => return Err(e),
            Err(_) => {
                return Err(ConnectorError::ConnectionFailed(format!(
                    "HMS get_table_req({db}.{table}): no answer"
                )))
            }
        };
        let parameters: HashMap<String, String> = stored
            .parameters
            .iter()
            .flatten()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        if !is_iceberg_table(&parameters) {
            return Err(ConnectorError::UnsupportedOperation(format!(
                "cannot write to '{db}.{table}': of the tables in a Hive catalog, only Iceberg \
                 tables can be written"
            )));
        }
        let location = parameters
            .get(METADATA_LOCATION_PARAM)
            .cloned()
            .ok_or_else(|| {
                ConnectorError::ReadError(format!(
                    "Iceberg table {db}.{table} has no {METADATA_LOCATION_PARAM} parameter"
                ))
            })?;
        Ok(Some((stored, location)))
    }

    /// Takes the exclusive lock of the table and returns its ID.
    async fn lock(&self, db: &FastStr, table: &FastStr) -> Result<i64, CommitAnswer> {
        let hostname = std::env::var("HOSTNAME").unwrap_or_else(|_| "unknown".to_owned());
        let request = LockRequest {
            component: vec![LockComponent {
                r#type: LockType::EXCLUSIVE,
                level: LockLevel::TABLE,
                dbname: db.clone(),
                tablename: Some(table.clone()),
                partitionname: None,
                operation_type: Some(DataOperationType::UNSET),
                is_transactional: Some(false),
                is_dynamic_partition_write: Some(false),
            }],
            txnid: None,
            user: FastStr::from_static_str("arneb"),
            hostname: hostname.into(),
            agent_info: Some(FastStr::from_static_str("arneb")),
            zero_wait_read_enabled: Some(false),
            exclusive_ctas: Some(false),
            lockless_reads_enabled: Some(false),
        };
        let begun = Instant::now();
        // A lock whose ID is lost with the answer is held until HMS gives
        // it up.
        let mut answer = answered("lock", self.client.client.lock(request))
            .await
            .map_err(CommitAnswer::NotProcessed)?;
        loop {
            let LockResponse { lockid, state, .. } = match answer {
                MaybeException::Ok(lock) => lock,
                MaybeException::Exception(e) => return Err(CommitAnswer::Rejected(e)),
            };
            if state == LockState::ACQUIRED {
                return Ok(lockid);
            }
            let failed = if state != LockState::WAITING {
                Some(format!("HMS did not give the lock on '{db}.{table}'"))
            } else if begun.elapsed() > LOCK_TIMEOUT {
                Some(format!(
                    "another writer has held the lock on '{db}.{table}' for {} seconds",
                    LOCK_TIMEOUT.as_secs()
                ))
            } else {
                None
            };
            if let Some(reason) = failed {
                self.unlock(lockid).await;
                return Err(CommitAnswer::Rejected(reason));
            }
            tokio::time::sleep(LOCK_CHECK_INTERVAL).await;
            let check = CheckLockRequest {
                lockid,
                txnid: None,
                elapsed_ms: None,
            };
            answer = match answered("check_lock", self.client.client.check_lock(check)).await {
                Ok(answer) => answer,
                Err(e) => {
                    self.unlock(lockid).await;
                    return Err(CommitAnswer::NotProcessed(e));
                }
            };
        }
    }

    async fn unlock(&self, lockid: i64) {
        let unlock = || async {
            let request = UnlockRequest { lockid };
            match answered("unlock", self.client.client.unlock(request)).await? {
                MaybeException::Ok(()) => Ok(()),
                MaybeException::Exception(e) => Err(e),
            }
        };
        let unlocked = match unlock().await {
            Ok(()) => Ok(()),
            Err(_) => unlock().await,
        };
        if let Err(error) = unlocked {
            warn!(
                lockid,
                error, "cannot release a lock in HMS; others wait until HMS gives it up"
            );
        }
    }

    /// Points the table to the metadata after `request`. The caller holds
    /// the lock, if the table is one to lock.
    async fn swap(&self, db: &str, table: &str, request: &Value) -> CommitAnswer {
        let prepared = tokio::time::timeout(PREPARE_TIMEOUT, async {
            let not_processed = |e: ConnectorError| CommitAnswer::NotProcessed(e.to_string());
            let (stored, base) = self
                .current(db, table)
                .await
                .map_err(not_processed)?
                .ok_or_else(|| CommitAnswer::Conflict("the table is gone".to_owned()))?;
            let file = MetadataFile::read(&self.storage, &base)
                .await
                .map_err(not_processed)?;
            let next = file.next(request)?;
            next.write(&self.storage).await.map_err(not_processed)?;
            Ok((stored, base, next))
        });
        let (stored, base, next) = match prepared.await {
            Ok(Ok(prepared)) => prepared,
            Ok(Err(answer)) => return answer,
            Err(_) => {
                return CommitAnswer::NotProcessed(
                    "the metadata file was not written in time".to_owned(),
                )
            }
        };
        let context = [
            ("expected_parameter_key", METADATA_LOCATION_PARAM),
            ("expected_parameter_value", &base),
            // They would be taken from a listing of the table's directory.
            ("DO_NOT_UPDATE_STATS", "true"),
        ];
        let context = context.map(|(k, v)| (k.into(), FastStr::from(v.to_owned())));
        let altered = self.client.client.alter_table_with_environment_context(
            db.to_owned().into(),
            table.to_owned().into(),
            pointed_to(stored, &base, &next),
            EnvironmentContext {
                properties: Some(context.into_iter().collect()),
            },
        );
        let answer = match answered("alter_table", altered).await {
            Ok(MaybeException::Ok(())) => CommitAnswer::Applied,
            Err(reason) => CommitAnswer::Unknown(reason),
            Ok(MaybeException::Exception(reason)) => {
                self.look(db, table, &base, &next, reason).await
            }
        };
        debug!(db, table, location = next.location(), ?answer, "HMS commit");
        match answer {
            CommitAnswer::Applied => next.delete_expired(&self.storage).await,
            CommitAnswer::Unknown(_) => {}
            _ => next.discard(&self.storage).await,
        }
        answer
    }

    /// What has come of an `alter_table` that HMS answered with the
    /// exception `reason`. HMS tries again on its own when its database
    /// fails, and may then refuse what it has already done.
    async fn look(
        &self,
        db: &str,
        table: &str,
        base: &str,
        next: &NextMetadataFile,
        reason: String,
    ) -> CommitAnswer {
        let now = match self.current(db, table).await {
            Ok(Some((_, now))) => now,
            Ok(None) => return CommitAnswer::Unknown(reason),
            Err(e) => return CommitAnswer::Unknown(format!("{reason}; {e}")),
        };
        if now == base {
            return CommitAnswer::NotProcessed(reason);
        }
        if now == next.location() {
            return CommitAnswer::Applied;
        }
        // Others may have built on it since.
        match MetadataFile::read(&self.storage, &now).await {
            Ok(file) if file.follows(next.location()) => CommitAnswer::Applied,
            Ok(_) => CommitAnswer::Conflict(reason),
            Err(e) => CommitAnswer::Unknown(format!("{reason}; {e}")),
        }
    }
}

#[async_trait]
impl TableCatalog for HiveIcebergTables {
    async fn load(
        &self,
        namespace: &str,
        table: &str,
    ) -> Result<Option<TableState>, ConnectorError> {
        let Some((_, location)) = self.current(namespace, table).await? else {
            return Ok(None);
        };
        let file = MetadataFile::read(&self.storage, &location).await?;
        file.state().map(Some)
    }

    async fn commit(&self, namespace: &str, table: &str, request: &Value) -> CommitAnswer {
        let (stored, location) = match self.current(namespace, table).await {
            Ok(Some(current)) => current,
            Ok(None) => return CommitAnswer::Conflict("the table is gone".to_owned()),
            Err(e) => return CommitAnswer::NotProcessed(e.to_string()),
        };
        let file = match MetadataFile::read(&self.storage, &location).await {
            Ok(file) => file,
            Err(e) => return CommitAnswer::NotProcessed(e.to_string()),
        };
        if !takes_lock(&stored, &file) {
            return self.swap(namespace, table, request).await;
        }
        // The names as HMS stores them: other spellings may be other locks.
        let named = |name: &Option<FastStr>, asked: &str| match name {
            Some(name) => name.clone(),
            None => asked.to_lowercase().into(),
        };
        let db = named(&stored.db_name, namespace);
        let name = named(&stored.table_name, table);
        let lockid = match self.lock(&db, &name).await {
            Ok(lockid) => lockid,
            Err(answer) => return answer,
        };
        let answer = self.swap(namespace, table, request).await;
        self.unlock(lockid).await;
        answer
    }

    async fn stage_create(
        &self,
        namespace: &str,
        table: &str,
        _schema: &Value,
    ) -> Result<TableState, ConnectorError> {
        Err(ConnectorError::UnsupportedOperation(format!(
            "cannot create table '{namespace}.{table}': a Hive catalog takes only INSERT, into \
             Iceberg tables"
        )))
    }

    async fn drop_table(&self, namespace: &str, table: &str) -> Result<(), ConnectorError> {
        Err(ConnectorError::UnsupportedOperation(format!(
            "cannot drop table '{namespace}.{table}': a Hive catalog takes only INSERT, into \
             Iceberg tables"
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table(parameters: &[(&'static str, &'static str)]) -> Table {
        let parameters = parameters.iter().map(|(k, v)| ((*k).into(), (*v).into()));
        Table {
            parameters: Some(parameters.collect()),
            ..Default::default()
        }
    }

    async fn file(properties: Value) -> MetadataFile {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("00000-a.metadata.json");
        let content = serde_json::json!({"location": "/t", "properties": properties});
        std::fs::write(&path, content.to_string()).unwrap();
        MetadataFile::read(&StorageRegistry::new(), path.to_str().unwrap())
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn the_table_says_whether_it_is_locked() {
        let unset = file(serde_json::json!({})).await;
        let off = file(serde_json::json!({ LOCK_ENABLED: "false" })).await;
        assert!(takes_lock(&table(&[]), &unset));
        assert!(!takes_lock(&table(&[]), &off));
        assert!(!takes_lock(&table(&[(LOCK_ENABLED, "FALSE")]), &unset));
        assert!(takes_lock(&table(&[(LOCK_ENABLED, "true")]), &off));
    }

    #[tokio::test]
    async fn only_parameters_about_the_metadata_change() {
        let next = file(serde_json::json!({})).await;
        let next = next.next(&serde_json::json!({})).unwrap();
        let mut stored = table(&[
            (METADATA_LOCATION_PARAM, "old"),
            (PREVIOUS_METADATA_LOCATION, "older"),
            ("comment", "kept"),
        ]);
        stored.owner = Some("somebody".into());
        let changed = pointed_to(stored.clone(), "old", &next);
        let of = |name| parameter(&changed, name);
        assert_eq!(of(METADATA_LOCATION_PARAM), Some(next.location()));
        assert_eq!(of(PREVIOUS_METADATA_LOCATION), Some("old"));
        assert_eq!(of("comment"), Some("kept"));
        stored.parameters = None;
        let rest = Table {
            parameters: None,
            ..changed
        };
        assert_eq!(rest, stored);
    }

    /// `docker compose up -d hive-metastore`, then
    /// `cargo test -p arneb-hive waits_for -- --ignored`.
    #[tokio::test]
    #[ignore]
    async fn waits_for_the_lock_of_another_writer() {
        let client = Arc::new(HmsClient::new("127.0.0.1:9083").await.unwrap());
        let tables = Arc::new(HiveIcebergTables::new(
            client,
            Arc::new(StorageRegistry::new()),
        ));
        let name = FastStr::from(format!("t{}", std::process::id()));
        let lock = |tables: Arc<HiveIcebergTables>| {
            let name = name.clone();
            async move { tables.lock(&"default".into(), &name).await.unwrap() }
        };
        let first = lock(tables.clone()).await;
        let second = tokio::spawn(lock(tables.clone()));
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(!second.is_finished());
        tables.unlock(first).await;
        let second = tokio::time::timeout(Duration::from_secs(10), second).await;
        tables.unlock(second.unwrap().unwrap()).await;
    }
}
