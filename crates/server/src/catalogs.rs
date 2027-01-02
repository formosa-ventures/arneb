//! The external catalogs (`hive`, `postgresql`, `mysql`, ...) a node serves, kept live so
//! they can change at runtime (runtime-config D6, D8). The `memory` and
//! `file` catalogs are not managed here: they are startup-only.
//!
//! [`LiveCatalogs`] builds a catalog's provider and connector from its spec,
//! installs both into the shared [`CatalogManager`] and [`ConnectorRegistry`],
//! and remembers the installed specs plus the catalog generation they belong
//! to. A statement pins the providers and connectors together when it
//! starts ([`ConnectorRegistry::pinned`]; each change here, with the
//! `(epoch, generation)` tag it moves the registry to, is one
//! [`ConnectorRegistry::swap`]), so a change never disturbs a running
//! statement on the coordinator. Its distributed tasks carry the tag it
//! was planned at, and a worker runs a task only against that same set
//! (pulling once when it differs), so one query never mixes catalog
//! versions.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use arneb_catalog::{CatalogManager, CatalogProvider};
use arneb_connectors::{ConnectorFactory, ConnectorRegistry, StorageRegistry};
use arneb_hive::catalog::{HiveCatalogProvider, HmsClient, Metastore};
use arneb_hive::glue::{GlueClient, GlueConfig};

use crate::config::{CatalogConfig, RedactedString, StorageConfig};

/// How long [`LiveCatalogs::build`] waits for a metastore or database.
const BUILD_TIMEOUT: Duration = Duration::from_secs(10);

/// The value that replaces a secret in [`redacted_spec`].
pub const REDACTED: &str = "<redacted>";

/// Catalog names a spec may not take: the startup-only catalogs and the
/// metadata namespaces.
const RESERVED_NAMES: [&str; 5] = [
    "memory",
    "file",
    "system",
    "information_schema",
    "pg_catalog",
];

/// A catalog's provider and connector, built but not yet installed.
#[derive(Clone)]
pub struct BuiltCatalog {
    /// What planning resolves schemas and tables through.
    pub provider: Arc<dyn CatalogProvider>,
    /// What execution creates data sources through.
    pub connector: Arc<dyn ConnectorFactory>,
}

impl std::fmt::Debug for BuiltCatalog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BuiltCatalog")
            .field("connector", &self.connector.name())
            .finish_non_exhaustive()
    }
}

/// Why a catalog could not be built. Messages never carry a secret.
#[derive(Debug, thiserror::Error)]
pub enum CatalogBuildError {
    /// The spec is incomplete or has a bad value.
    #[error("invalid catalog: {0}")]
    Invalid(String),
    /// The metastore or database could not be reached.
    #[error("unreachable: {0}")]
    Unreachable(String),
    /// The metastore or database did not answer within 10 s.
    #[error("no answer within {} s", BUILD_TIMEOUT.as_secs())]
    Timeout,
}

/// What [`LiveCatalogs::apply_set`] did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ApplyReport {
    /// False when the set's generation was not newer than the one held, so
    /// nothing changed.
    pub applied: bool,
    /// True when the set was refused because it came from another epoch
    /// than the coordinator's current one ([`LiveCatalogs::current_epoch`]):
    /// an old coordinator's delayed push or pull. Nothing changed, and the
    /// worker is not in sync with the sender.
    pub stale_epoch: bool,
    /// `(catalog, error)` for each new or changed catalog that failed to
    /// build and was skipped.
    pub failed: Vec<(String, String)>,
}

/// What an applied set commits besides its installs and removes.
struct SetCommit {
    /// The set's catalogs that failed to build (Ruling R8).
    failed: std::collections::BTreeSet<String>,
    /// The fingerprint of each of the set's catalogs, as its sender serves
    /// it; recorded for the installed ones, changed or not.
    fingerprints: BTreeMap<String, u64>,
    /// The coordinator's default catalog and schema, when the set carries
    /// them (Ruling R12).
    defaults: Option<(String, String)>,
}

/// One caller's hold on an apply flight. Dropped (the apply finished, or
/// its caller was cancelled), it removes the flight from the map once no
/// other caller holds it, so a cancelled apply never leaves its entry.
struct FlightGuard<'a> {
    flights: &'a std::sync::Mutex<BTreeMap<(Option<u64>, u64), ApplyFlight>>,
    key: (Option<u64>, u64),
    flight: Option<ApplyFlight>,
}

impl Drop for FlightGuard<'_> {
    fn drop(&mut self) {
        let mut flights = self.flights.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(flight) = self.flight.take() {
            // Two holders left: the map and this caller. Dropped under the
            // lock, so concurrent callers count each other right.
            let last = Arc::strong_count(&flight) == 2;
            if last
                && flights
                    .get(&self.key)
                    .is_some_and(|f| Arc::ptr_eq(f, &flight))
            {
                flights.remove(&self.key);
            }
            drop(flight);
        }
    }
}

/// The fingerprint of a served spec's JSON.
fn value_fingerprint(value: &serde_json::Value) -> u64 {
    arneb_common::spec_fingerprint(&value.to_string())
}

impl ApplyReport {
    fn stale() -> Self {
        Self {
            stale_epoch: true,
            ..Self::default()
        }
    }
}

/// The node's live external catalogs. Share as `Arc<LiveCatalogs>`.
pub struct LiveCatalogs {
    manager: Arc<CatalogManager>,
    connectors: Arc<ConnectorRegistry>,
    global_storage: StorageConfig,
    /// The installed specs, by name.
    specs: RwLock<BTreeMap<String, CatalogConfig>>,
    /// The fingerprint of each installed spec as the coordinator serves it
    /// ([`arneb_common::spec_fingerprint`] of its effective spec's JSON):
    /// on a worker the coordinator's own, so both sides agree. Part of the
    /// registry's version tag; a task scans a catalog only at the
    /// fingerprint its query was planned with.
    fingerprints: RwLock<BTreeMap<String, u64>>,
    generation: AtomicU64,
    /// On a coordinator, its own epoch (ordered by start time); on a worker, the
    /// epoch of the coordinator its set came from (0 before the first).
    /// Ruling R6.
    epoch: AtomicU64,
    /// Catalogs of the applied set that failed to build (Ruling R8): a set
    /// with the same epoch and generation rebuilds them instead of being
    /// rejected as stale.
    failed: RwLock<std::collections::BTreeSet<String>>,
    /// On a worker, the coordinator's default catalog and schema from the
    /// last applied set (Ruling R12); `None` until a set that carries them
    /// arrives, and on a coordinator.
    pushed_defaults: RwLock<Option<(String, String)>>,
    /// The coordinator serves its set over Flight `get_catalogs` without a
    /// `[cluster] secret`, so no served spec may carry a secret
    /// ([`exposure_check`](Self::exposure_check)).
    unauthenticated_flight: std::sync::atomic::AtomicBool,
    /// Serializes the swap step of [`apply_set`](Self::apply_set) calls.
    /// Builds run before it is taken, so an unreachable metastore never
    /// holds up another push or pull.
    applying: tokio::sync::Mutex<()>,
    /// On a worker, the epoch named by the answer to the latest-sent
    /// request to the coordinator's address (a heartbeat or a pull), with
    /// when that request was sent; `None` before any. Whoever answers there
    /// is the live coordinator, so it moves down as well as up, but an
    /// answer to a request sent before the one recorded never moves it. A
    /// set from any other epoch is stale and never applies (a slow build of
    /// a set fetched before the coordinator restarted, a delayed push from
    /// the old one).
    observed_epoch: std::sync::Mutex<Option<(tokio::time::Instant, u64)>>,
    /// On a worker, the largest epoch a push or pull named; the current
    /// epoch only until a heartbeat names one.
    seen_epoch: AtomicU64,
    /// One apply per `(epoch, generation)` at a time: a push and a pull of
    /// the same set share one build of each changed catalog.
    apply_flights: std::sync::Mutex<BTreeMap<(Option<u64>, u64), ApplyFlight>>,
    /// Tests replace [`build`](Self::build) with this.
    #[cfg(test)]
    test_builder: Option<TestBuilder>,
    /// How long a test build of a catalog takes, by name.
    #[cfg(test)]
    test_build_delay: std::sync::Mutex<BTreeMap<String, Duration>>,
}

type ApplyFlight = Arc<tokio::sync::OnceCell<ApplyReport>>;

#[cfg(test)]
pub(crate) type TestBuilder =
    Box<dyn Fn(&CatalogConfig) -> Result<BuiltCatalog, CatalogBuildError> + Send + Sync>;

impl std::fmt::Debug for LiveCatalogs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LiveCatalogs")
            .field("generation", &self.generation())
            .field("catalogs", &self.read_specs().keys().collect::<Vec<_>>())
            .finish_non_exhaustive()
    }
}

impl LiveCatalogs {
    /// An empty set at generation 0, installing into `manager` and
    /// `connectors`. `global_storage` is the `[storage]` a catalog's own
    /// `storage` is merged over.
    pub fn new(
        manager: Arc<CatalogManager>,
        connectors: Arc<ConnectorRegistry>,
        global_storage: StorageConfig,
    ) -> Arc<Self> {
        Arc::new(Self {
            manager,
            connectors,
            global_storage,
            specs: RwLock::new(BTreeMap::new()),
            fingerprints: RwLock::new(BTreeMap::new()),
            generation: AtomicU64::new(0),
            epoch: AtomicU64::new(0),
            failed: RwLock::new(Default::default()),
            pushed_defaults: RwLock::new(None),
            unauthenticated_flight: std::sync::atomic::AtomicBool::new(false),
            applying: tokio::sync::Mutex::new(()),
            observed_epoch: std::sync::Mutex::new(None),
            seen_epoch: AtomicU64::new(0),
            apply_flights: Default::default(),
            #[cfg(test)]
            test_builder: None,
            #[cfg(test)]
            test_build_delay: Default::default(),
        })
    }

    /// [`new`](Self::new) whose [`build`](Self::build) is `builder`.
    #[cfg(test)]
    pub(crate) fn with_test_builder(
        manager: Arc<CatalogManager>,
        connectors: Arc<ConnectorRegistry>,
        builder: TestBuilder,
    ) -> Arc<Self> {
        Self::with_test_builder_and_storage(manager, connectors, StorageConfig::default(), builder)
    }

    /// [`with_test_builder`](Self::with_test_builder) over `global_storage`.
    #[cfg(test)]
    pub(crate) fn with_test_builder_and_storage(
        manager: Arc<CatalogManager>,
        connectors: Arc<ConnectorRegistry>,
        global_storage: StorageConfig,
        builder: TestBuilder,
    ) -> Arc<Self> {
        let mut live =
            Arc::into_inner(Self::new(manager, connectors, global_storage)).expect("fresh Arc");
        live.test_builder = Some(builder);
        Arc::new(live)
    }

    /// Whether a catalog of the applied set failed to build (Ruling R8).
    pub fn has_failed_builds(&self) -> bool {
        !self
            .failed
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .is_empty()
    }

    /// The catalogs of the applied set that failed to build here, by name.
    pub fn failed_builds(&self) -> Vec<String> {
        self.failed
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .cloned()
            .collect()
    }

    /// Whether catalog `name` of the applied set failed to build here.
    pub fn failed_to_build(&self, name: &str) -> bool {
        self.failed
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .contains(name)
    }

    /// The catalog generation the installed set belongs to.
    pub fn generation(&self) -> u64 {
        self.generation.load(Ordering::SeqCst)
    }

    /// The coordinator epoch: this coordinator's own, or on a worker the one
    /// its set came from (Ruling R6).
    pub fn epoch(&self) -> u64 {
        self.epoch.load(Ordering::SeqCst)
    }

    /// Sets this coordinator's epoch, once at startup before it serves.
    pub fn set_epoch(&self, epoch: u64) {
        self.connectors
            .swap(|| self.store_version(Some(epoch), self.generation()));
    }

    /// Sets the catalog generation (and moves the registry tag). Tests only:
    /// a real change commits its catalogs and generation together with
    /// [`commit`](Self::commit).
    #[cfg(test)]
    pub(crate) fn set_generation(&self, g: u64) {
        self.connectors.swap(|| self.store_version(None, g));
    }

    /// Moves to `generation` (and `epoch`, when given) and tags the
    /// registry with both, each catalog's fingerprint and the scan
    /// defaults. Only inside a [`ConnectorRegistry::swap`], after the
    /// catalogs, fingerprints and defaults changed. Generation before
    /// epoch: a reader seeing the new epoch also sees the generation that
    /// goes with it.
    fn store_version(&self, epoch: Option<u64>, generation: u64) {
        self.generation.store(generation, Ordering::SeqCst);
        if let Some(e) = epoch {
            self.epoch.store(e, Ordering::SeqCst);
        }
        let (default_catalog, default_schema) = self.scan_defaults();
        self.connectors
            .set_version(Some(arneb_common::CatalogVersion {
                epoch: self.epoch(),
                generation: self.generation(),
                catalogs: self
                    .fingerprints
                    .read()
                    .unwrap_or_else(|p| p.into_inner())
                    .clone(),
                default_catalog,
                default_schema,
            }));
    }

    /// `spec` as served to workers ([`snapshot`](Self::snapshot)): its
    /// effective spec as JSON.
    fn served_value(&self, spec: &CatalogConfig) -> Option<serde_json::Value> {
        serde_json::to_value(self.effective_spec(spec)).ok()
    }

    /// The fingerprint of `spec` as this node serves it.
    fn fingerprint(&self, spec: &CatalogConfig) -> u64 {
        value_fingerprint(&self.served_value(spec).unwrap_or_default())
    }

    /// The `(epoch, generation)` a [`ConnectorRegistry::pinned`] copy of
    /// this node's registry is tagged with when taken now.
    pub fn version(&self) -> (u64, u64) {
        (self.epoch(), self.generation())
    }

    /// Records an epoch a push or pull named. Until a heartbeat or pull
    /// answer names the coordinator's epoch
    /// ([`observe_epoch`](Self::observe_epoch)), the largest seen is taken
    /// as current (epochs grow with each coordinator start; 0 is ignored);
    /// after that a push never moves it, so an old coordinator's delayed
    /// push cannot lock out the live one.
    pub fn note_coordinator_epoch(&self, epoch: u64) {
        if epoch != 0 {
            self.seen_epoch.fetch_max(epoch, Ordering::SeqCst);
        }
    }

    /// Records the epoch a heartbeat reply named, as answered now; see
    /// [`observe_epoch`](Self::observe_epoch).
    pub fn heartbeat_epoch(&self, epoch: u64) {
        self.observe_epoch(epoch, tokio::time::Instant::now());
    }

    /// Records the epoch named by the answer to a request this worker sent
    /// to the coordinator's address at `sent_at` (a heartbeat or a pull).
    /// Only the live coordinator answers there, so its epoch is taken as
    /// is, even when smaller (a coordinator host whose clock went back): a
    /// worker never refuses the coordinator it is talking to. A restarted
    /// coordinator is followed from the first answer of its own, a pull
    /// as much as a heartbeat. An answer to a request sent before the one
    /// recorded is ignored, so a fetch that left before a restart cannot
    /// bring the old epoch back. 0 is ignored.
    pub fn observe_epoch(&self, epoch: u64, sent_at: tokio::time::Instant) {
        if epoch == 0 {
            return;
        }
        let mut observed = self
            .observed_epoch
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if observed.is_none_or(|(at, _)| sent_at >= at) {
            *observed = Some((sent_at, epoch));
        }
    }

    /// The epoch of the coordinator this worker follows: the one named by
    /// the answer to its latest-sent heartbeat or pull, else the largest a
    /// push named (0 before any). A set from another epoch is refused.
    pub fn current_epoch(&self) -> u64 {
        match *self
            .observed_epoch
            .lock()
            .unwrap_or_else(|p| p.into_inner())
        {
            Some((_, e)) => e,
            None => self.seen_epoch.load(Ordering::SeqCst),
        }
    }

    /// The default catalog's name (unqualified table names resolve in it).
    pub fn default_catalog(&self) -> String {
        self.manager.default_catalog().to_owned()
    }

    /// The installed specs, in name order (raw secrets included).
    pub fn specs(&self) -> Vec<CatalogConfig> {
        self.read_specs().values().cloned().collect()
    }

    /// The default catalog and schema a scan that names none resolves in:
    /// on a worker the coordinator's, once a set carrying them was applied
    /// (Ruling R12); otherwise this node's own.
    pub fn scan_defaults(&self) -> (String, String) {
        self.pushed_defaults
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
            .unwrap_or_else(|| {
                (
                    self.manager.default_catalog().to_owned(),
                    self.manager.default_schema().to_owned(),
                )
            })
    }

    /// Whether a set carrying the coordinator's defaults was applied here.
    pub fn has_pushed_defaults(&self) -> bool {
        self.pushed_defaults
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .is_some()
    }

    /// The storage a hive or iceberg catalog of `spec` reads through: its own
    /// `storage` merged over this node's global `[storage]`.
    fn storage_for(&self, spec: &CatalogConfig) -> StorageConfig {
        StorageConfig::merge(&self.global_storage, spec.storage.as_ref())
    }

    /// `spec` as a worker must build it (Ruling R12): a hive or iceberg spec carries
    /// the global `[storage]` merged in, so the worker needs none of its
    /// own. Other types read no object storage and are unchanged.
    fn effective_spec(&self, spec: &CatalogConfig) -> CatalogConfig {
        effective_spec(&self.global_storage, spec)
    }

    /// Marks this coordinator as serving its set over Flight without a
    /// `[cluster] secret`: from then on [`exposure_check`](Self::exposure_check)
    /// refuses a spec that would serve a secret.
    pub fn set_unauthenticated_flight(&self, on: bool) {
        self.unauthenticated_flight.store(on, Ordering::SeqCst);
    }

    /// Whether `spec` may be served: always with a `[cluster] secret`;
    /// without one only when its effective spec carries no secret (Flight
    /// `get_catalogs` would hand it to any peer). `Err` names the secret
    /// fields.
    pub fn exposure_check(&self, spec: &CatalogConfig) -> Result<(), Vec<&'static str>> {
        if !self.unauthenticated_flight.load(Ordering::SeqCst) {
            return Ok(());
        }
        let fields = secret_fields(&self.effective_spec(spec));
        if fields.is_empty() {
            Ok(())
        } else {
            Err(fields)
        }
    }

    /// The epoch, generation, installed specs (as effective specs, Ruling
    /// R12) and this node's default catalog and schema, for a worker to
    /// apply. The version and specs are read together outside any
    /// [`commit`](Self::commit) (under the registry's swap lock), so a
    /// served set is never tagged with another set's version: a worker
    /// that installed it under that tag would pass the task pin check
    /// with the wrong specs.
    pub fn snapshot(&self) -> arneb_rpc::CatalogSet {
        let (epoch, generation, specs) = self
            .connectors
            .consistent(|| (self.epoch(), self.generation(), self.specs()));
        let catalogs = specs
            .iter()
            .filter_map(|spec| self.served_value(spec))
            .collect();
        arneb_rpc::CatalogSet {
            epoch,
            generation,
            catalogs,
            default_catalog: Some(self.manager.default_catalog().to_owned()),
            default_schema: Some(self.manager.default_schema().to_owned()),
        }
    }

    /// Applies a set from the coordinator (a push or a pull). Within the
    /// epoch held, only a newer generation applies, so a stale push loses;
    /// a set from another epoch (a restarted coordinator) applies and
    /// replaces the whole set, even at a lower generation (Ruling R6), but
    /// only when it is the coordinator's current epoch: the set's epoch is
    /// noted first ([`note_coordinator_epoch`](Self::note_coordinator_epoch)),
    /// and one older than the latest known is refused, so neither a slow
    /// build of a set fetched before a restart nor a delayed push from the
    /// old coordinator overwrites a newer set.
    /// A spec that does not decode is skipped with a WARN and listed as
    /// failed.
    pub async fn apply_remote(&self, set: arneb_rpc::CatalogSet) -> ApplyReport {
        self.note_coordinator_epoch(set.epoch);
        let mut specs = Vec::with_capacity(set.catalogs.len());
        let mut undecodable = Vec::new();
        for value in set.catalogs {
            let name = value
                .get("name")
                .and_then(|n| n.as_str())
                .unwrap_or("<unnamed>")
                .to_owned();
            // The coordinator's fingerprint: of the JSON it served, which
            // is what it tagged its own registry with.
            let fingerprint = value_fingerprint(&value);
            match serde_json::from_value::<CatalogConfig>(value) {
                Ok(spec) => specs.push((spec, fingerprint)),
                Err(e) => {
                    // Only the error's category: its text may quote a value.
                    tracing::warn!(
                        catalog = %name,
                        error = ?e.classify(),
                        "catalog definition from the coordinator is invalid, skipping"
                    );
                    undecodable.push((name, "invalid catalog definition".to_owned()));
                }
            }
        }
        // The defaults go in with the catalogs, under the same tag.
        let defaults = set.default_catalog.zip(set.default_schema);
        let mut report = self
            .apply(Some(set.epoch), set.generation, specs, defaults)
            .await;
        if report.applied {
            report.failed.extend(undecodable);
        }
        report
    }

    fn read_specs(&self) -> std::sync::RwLockReadGuard<'_, BTreeMap<String, CatalogConfig>> {
        self.specs.read().unwrap_or_else(|p| p.into_inner())
    }

    fn write_specs(&self) -> std::sync::RwLockWriteGuard<'_, BTreeMap<String, CatalogConfig>> {
        self.specs.write().unwrap_or_else(|p| p.into_inner())
    }

    /// Builds the catalog `spec` describes (connects to its metastore or
    /// database) without installing it. Gives up after 10 s.
    pub async fn build(&self, spec: &CatalogConfig) -> Result<BuiltCatalog, CatalogBuildError> {
        #[cfg(test)]
        if let Some(builder) = &self.test_builder {
            let delay = self
                .test_build_delay
                .lock()
                .unwrap()
                .get(&spec.name)
                .copied();
            if let Some(delay) = delay {
                tokio::time::sleep(delay).await;
            }
            return builder(spec);
        }
        match tokio::time::timeout(BUILD_TIMEOUT, self.build_inner(spec)).await {
            Ok(r) => r,
            Err(_) => Err(CatalogBuildError::Timeout),
        }
    }

    async fn build_inner(&self, spec: &CatalogConfig) -> Result<BuiltCatalog, CatalogBuildError> {
        spec.check_type_settings()
            .map_err(|e| CatalogBuildError::Invalid(e.to_string()))?;
        match spec.catalog_type.as_str() {
            "hive" => self.build_hive(spec).await,
            "iceberg" => self.build_iceberg(spec).await,
            "postgresql" => build_postgresql(spec).await,
            "mysql" => build_mysql(spec).await,
            "clickhouse" => build_clickhouse(spec).await,
            "sqlserver" => build_sqlserver(spec).await,
            "oracle" => build_oracle(spec).await,
            "kafka" => build_kafka(spec).await,
            "mongodb" => build_mongodb(spec).await,
            "elasticsearch" | "opensearch" => build_elasticsearch(spec).await,
            other => Err(CatalogBuildError::Invalid(format!(
                "unsupported catalog type '{other}'"
            ))),
        }
    }

    /// Hive (Iceberg, Delta and Hudi tables in the same metastore are redirected to
    /// their readers by the Hive catalog).
    async fn build_hive(&self, spec: &CatalogConfig) -> Result<BuiltCatalog, CatalogBuildError> {
        let config = self.storage_for(spec).to_cloud_config();

        let (client, writer): (Arc<dyn Metastore>, Option<Arc<HmsClient>>) =
            match hive_metastore(spec).map_err(CatalogBuildError::Invalid)? {
                HiveMetastore::Hms(uri) => {
                    let hms = Arc::new(HmsClient::new(uri).await.map_err(
                        |e: arneb_common::error::ConnectorError| {
                            CatalogBuildError::Unreachable(format!("{uri}: {e}"))
                        },
                    )?);
                    let writer = spec.writes_enabled().then(|| Arc::clone(&hms));

                    (hms, writer)
                }
                HiveMetastore::Glue(glue) => {
                    let client =
                        GlueClient::new(glue, &config).map_err(CatalogBuildError::Invalid)?;

                    (Arc::new(client), None)
                }
            };

        let storage = Arc::new(StorageRegistry::with_config(config));
        let provider = HiveCatalogProvider::new(client, storage);
        let mut connector = provider.connector_factory();
        if let Some(hms) = writer {
            connector = connector.with_writes(hms);
        }

        tracing::info!(
            catalog = %spec.name,
            metastore = spec.metastore.as_deref().unwrap_or("hms"),
            writes_enabled = spec.writes_enabled(),
            "configured hive metastore"
        );

        Ok(BuiltCatalog {
            provider: Arc::new(provider),
            connector: Arc::new(connector),
        })
    }

    /// An Iceberg REST catalog. A bad config is `Invalid`; a failed
    /// connection `Unreachable` (the client's errors never carry the
    /// credential).
    async fn build_iceberg(&self, spec: &CatalogConfig) -> Result<BuiltCatalog, CatalogBuildError> {
        let config = spec
            .iceberg_config()
            .map_err(|e| CatalogBuildError::Invalid(e.to_string()))?;
        let storage = Arc::new(StorageRegistry::with_config(
            self.storage_for(spec).to_cloud_config(),
        ));
        let auth = match (&config.client_id, &config.secret) {
            (Some(_), _) => "oauth2",
            (None, Some(_)) => "token",
            (None, None) => "none",
        };
        tracing::debug!(catalog = %spec.name, ?config, "connecting to iceberg rest catalog");
        let uri = config.uri.clone();
        let client = arneb_iceberg::RestClient::connect(config)
            .await
            .map_err(|e| CatalogBuildError::Unreachable(e.to_string()))?;
        let client = Arc::new(client);
        tracing::info!(
            catalog = %spec.name,
            %uri,
            warehouse = spec.warehouse.as_deref().unwrap_or_default(),
            auth,
            writes_enabled = spec.writes_enabled(),
            "connected to iceberg rest catalog"
        );
        let mut connector = arneb_iceberg::IcebergConnectorFactory::new(storage.clone());
        if spec.writes_enabled() {
            connector = connector.with_writes(Arc::clone(&client));
        }
        Ok(BuiltCatalog {
            provider: Arc::new(arneb_iceberg::IcebergRestCatalog::new(client, storage)),
            connector: Arc::new(connector),
        })
    }

    /// Installs a built catalog under `spec.name`, replacing one of the same
    /// name. The connector goes in first, so a statement planned against
    /// the new provider always finds it.
    ///
    /// Tests only: it leaves the registry's version tag as it was, so a
    /// real change uses [`commit`](Self::commit).
    #[cfg(test)]
    pub(crate) fn install(&self, spec: CatalogConfig, built: BuiltCatalog) {
        // One swap: a statement pins both halves or neither.
        self.connectors.swap(|| self.install_unswapped(spec, built));
    }

    /// Removes the installed catalog `name`. False when no such catalog is
    /// installed here (the startup-only catalogs are never touched). Tests
    /// only, like [`install`](Self::install).
    #[cfg(test)]
    pub(crate) fn remove(&self, name: &str) -> bool {
        self.connectors.swap(|| self.remove_unswapped(name))
    }

    /// Installs `installs`, removes `removes` and moves to `generation`, all
    /// in one [`ConnectorRegistry::swap`]: a statement pins either the whole
    /// previous set and its tag or the whole new one. What a coordinator's
    /// runtime change and re-seed commit with.
    pub fn commit(
        &self,
        generation: u64,
        installs: Vec<(CatalogConfig, BuiltCatalog)>,
        removes: &[String],
    ) {
        self.commit_at(None, generation, installs, removes, None);
    }

    /// [`commit`](Self::commit) that also moves to `epoch` (when given) and
    /// commits what `set` adds when given (an applied set).
    fn commit_at(
        &self,
        epoch: Option<u64>,
        generation: u64,
        installs: Vec<(CatalogConfig, BuiltCatalog)>,
        removes: &[String],
        set: Option<SetCommit>,
    ) {
        self.connectors.swap(|| {
            for (spec, built) in installs {
                self.install_unswapped(spec, built);
            }
            for name in removes {
                self.remove_unswapped(name);
            }
            if let Some(set) = set {
                *self.failed.write().unwrap_or_else(|p| p.into_inner()) = set.failed;
                let installed = self.read_specs();
                let mut fingerprints = self.fingerprints.write().unwrap_or_else(|p| p.into_inner());
                for (name, fingerprint) in set.fingerprints {
                    if installed.contains_key(&name) {
                        fingerprints.insert(name, fingerprint);
                    }
                }
                drop((installed, fingerprints));
                if let Some(defaults) = set.defaults {
                    *self
                        .pushed_defaults
                        .write()
                        .unwrap_or_else(|p| p.into_inner()) = Some(defaults);
                }
            }
            self.store_version(epoch, generation);
        });
    }

    fn install_unswapped(&self, spec: CatalogConfig, built: BuiltCatalog) {
        let name = spec.name.clone();
        self.connectors.register(name.clone(), built.connector);
        self.manager.register_catalog(name.clone(), built.provider);
        self.failed
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&name);
        let fingerprint = self.fingerprint(&spec);
        self.fingerprints
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .insert(name.clone(), fingerprint);
        self.write_specs().insert(name, spec);
    }

    fn remove_unswapped(&self, name: &str) -> bool {
        if self.write_specs().remove(name).is_none() {
            return false;
        }
        self.fingerprints
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .remove(name);
        self.manager.deregister_catalog(name);
        self.connectors.deregister(name);
        true
    }

    /// Makes the installed set equal `specs` at `generation`, unless that
    /// generation is not newer than the one held (then nothing changes).
    /// Every new or changed catalog is built first; then they are swapped
    /// in and the catalogs not in the set are removed. A catalog that fails
    /// to build is skipped with a WARN and listed in the report; a changed
    /// one is removed rather than left at its previous version, so nothing
    /// tagged with the new generation serves the old spec (a task finds it
    /// missing, retries the build once and otherwise fails). The rest
    /// still apply and the generation still advances.
    pub async fn apply_set(&self, generation: u64, specs: Vec<CatalogConfig>) -> ApplyReport {
        let specs = specs
            .into_iter()
            .map(|spec| {
                let fingerprint = self.fingerprint(&spec);
                (spec, fingerprint)
            })
            .collect();
        self.apply(None, generation, specs, None).await
    }

    /// [`apply_set`](Self::apply_set), except that a set from `epoch` other
    /// than the one held applies whatever its generation (when `epoch` is
    /// the coordinator's current one, see [`applies`](Self::applies)), and
    /// then records `epoch`. `None` checks the generation only and keeps
    /// the epoch.
    ///
    /// The new and changed catalogs are built in parallel without any
    /// lock; `applying` is held only to re-check the generation and swap.
    /// A set overtaken by a newer one while it was building changes
    /// nothing. When another apply swapped in between, a catalog this set
    /// skipped as unchanged may now differ: it is built (again outside the
    /// lock) before the swap.
    ///
    /// Concurrent applies of the same `(epoch, generation)` (a push and a
    /// heartbeat-triggered pull of one change) share one run and its
    /// report, so each changed catalog is built once.
    ///
    /// Each spec comes with its fingerprint as the coordinator serves it,
    /// and `defaults` (the coordinator's default catalog and schema) are
    /// committed with the catalogs when given.
    async fn apply(
        &self,
        epoch: Option<u64>,
        generation: u64,
        specs: Vec<(CatalogConfig, u64)>,
        defaults: Option<(String, String)>,
    ) -> ApplyReport {
        let key = (epoch, generation);
        let flight = self
            .apply_flights
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .entry(key)
            .or_default()
            .clone();
        // Leaves the map when its last caller does, finished or cancelled.
        let guard = FlightGuard {
            flights: &self.apply_flights,
            key,
            flight: Some(flight),
        };
        let flight = guard.flight.as_ref().expect("set above");
        flight
            .get_or_init(|| self.apply_once(epoch, generation, specs, defaults))
            .await
            .clone()
    }

    async fn apply_once(
        &self,
        epoch: Option<u64>,
        generation: u64,
        specs: Vec<(CatalogConfig, u64)>,
        defaults: Option<(String, String)>,
    ) -> ApplyReport {
        let fingerprints: BTreeMap<String, u64> = specs
            .iter()
            .map(|(spec, fingerprint)| (spec.name.clone(), *fingerprint))
            .collect();
        let specs: Vec<CatalogConfig> = specs.into_iter().map(|(spec, _)| spec).collect();
        if self.stale_epoch(epoch) {
            return ApplyReport::stale();
        }
        if !self.applies(epoch, generation) {
            return ApplyReport::default();
        }
        let wanted: std::collections::BTreeSet<String> =
            specs.iter().map(|s| s.name.clone()).collect();
        let mut built: BTreeMap<String, (CatalogConfig, BuiltCatalog)> = BTreeMap::new();
        let mut failed: BTreeMap<String, String> = BTreeMap::new();
        let mut installed = self.read_specs().clone();
        loop {
            let todo: Vec<&CatalogConfig> = specs
                .iter()
                .filter(|spec| {
                    !built.contains_key(&spec.name)
                        && !failed.contains_key(&spec.name)
                        && !installed
                            .get(&spec.name)
                            .is_some_and(|current| same_spec(current, spec))
                })
                .collect();
            let results = futures::future::join_all(
                todo.into_iter()
                    .map(|spec| async move { (spec, self.build(spec).await) }),
            )
            .await;
            for (spec, result) in results {
                match result {
                    Ok(b) => {
                        built.insert(spec.name.clone(), (spec.clone(), b));
                    }
                    Err(e) => {
                        tracing::warn!(
                            catalog = %spec.name,
                            catalog_type = %spec.catalog_type,
                            error = %e,
                            "failed to build catalog, skipping"
                        );
                        failed.insert(spec.name.clone(), e.to_string());
                    }
                }
            }
            let _applying = self.applying.lock().await;
            // A newer set may have been applied, or a heartbeat named
            // another epoch, while this one was building.
            if self.stale_epoch(epoch) {
                return ApplyReport::stale();
            }
            if !self.applies(epoch, generation) {
                return ApplyReport::default();
            }
            let now = self.read_specs().clone();
            let stale = specs.iter().any(|spec| {
                !built.contains_key(&spec.name)
                    && !failed.contains_key(&spec.name)
                    && !now
                        .get(&spec.name)
                        .is_some_and(|current| same_spec(current, spec))
            });
            if stale {
                // Another apply swapped in between: build what now differs.
                installed = now;
                continue;
            }
            let installs: Vec<_> = std::mem::take(&mut built).into_values().collect();
            for (spec, _) in &installs {
                tracing::info!(
                    catalog = %spec.name,
                    catalog_type = %spec.catalog_type,
                    generation,
                    "registered catalog"
                );
            }
            // A changed catalog whose build failed goes too: the registry is
            // about to be tagged with this generation, which must never pair
            // with the previous spec.
            let removes: Vec<String> = now
                .keys()
                .filter(|n| !wanted.contains(*n) || failed.contains_key(*n))
                .cloned()
                .collect();
            for name in &removes {
                tracing::info!(catalog = %name, generation, "removed catalog");
            }
            self.commit_at(
                epoch,
                generation,
                installs,
                &removes,
                Some(SetCommit {
                    failed: failed.keys().cloned().collect(),
                    fingerprints,
                    defaults,
                }),
            );
            return ApplyReport {
                applied: true,
                failed: failed.into_iter().collect(),
                stale_epoch: false,
            };
        }
    }

    /// Whether a set from `epoch` comes from another coordinator than the
    /// current one ([`current_epoch`](Self::current_epoch)); any is
    /// current before one is known.
    fn stale_epoch(&self, epoch: Option<u64>) -> bool {
        let current = self.current_epoch();
        epoch.is_some_and(|e| current != 0 && e != current)
    }

    /// Whether a set at `(epoch, generation)` that is not
    /// [stale](Self::stale_epoch) applies now: a newer generation within
    /// the epoch held, a set from another epoch, or the set already held
    /// while some of it failed to build (Ruling R8).
    fn applies(&self, epoch: Option<u64>, generation: u64) -> bool {
        let same_epoch = epoch.is_none_or(|e| e == self.epoch());
        let retry = same_epoch && generation == self.generation() && self.has_failed_builds();
        !same_epoch || generation > self.generation() || retry
    }
}

/// Why a set from coordinator `epoch` was refused by a worker following
/// `current`.
pub fn stale_epoch_error(epoch: u64, current: u64) -> String {
    format!(
        "catalog set from coordinator epoch {epoch} refused: this worker follows epoch \
         {current} (the coordinator its latest heartbeat or pull reached)"
    )
}

/// How a worker pulls its catalogs from the coordinator (runtime-config
/// D8). Cloneable; the heartbeat loop and the task manager share one, and
/// concurrent [`pull`](Self::pull)s share a single fetch.
#[derive(Clone)]
pub struct CatalogPuller {
    inner: Arc<PullerInner>,
}

type PullFuture = futures::future::Shared<futures::future::BoxFuture<'static, Result<(), String>>>;

struct PullerInner {
    live: Arc<LiveCatalogs>,
    pull: Box<dyn Fn() -> futures::future::BoxFuture<'static, Result<(), String>> + Send + Sync>,
    in_flight: std::sync::Mutex<Option<PullFuture>>,
    /// When the last fetch started; rate-limits the heartbeat's retry of
    /// failed builds (Ruling R8).
    last_pull: std::sync::Mutex<Option<tokio::time::Instant>>,
}

/// One caller's hold on the shared fetch of [`CatalogPuller::pull_joined`]:
/// `waiting` is the clone it polls, `handle` an unpolled one to compare
/// with the slot (a `Shared` polled to completion compares unequal). On
/// drop, finished or cancelled, it clears the slot when the fetch is done
/// or nobody else holds it, as [`FlightGuard`] does for applies.
struct PullGuard<'a> {
    slot: &'a std::sync::Mutex<Option<PullFuture>>,
    waiting: Option<PullFuture>,
    handle: Option<PullFuture>,
}

impl Drop for PullGuard<'_> {
    fn drop(&mut self) {
        let mut slot = self.slot.lock().unwrap_or_else(|p| p.into_inner());
        // Both clones are dropped under the lock, so concurrent callers
        // count each other right.
        drop(self.waiting.take());
        if let Some(handle) = self.handle.take() {
            let done = handle.peek().is_some();
            // Two holders left: the slot and this handle.
            let last = handle.strong_count().is_some_and(|n| n <= 2);
            if (done || last) && slot.as_ref().is_some_and(|f| f.ptr_eq(&handle)) {
                *slot = None;
            }
            drop(handle);
        }
    }
}

/// The least time between two heartbeat-triggered retries of catalogs that
/// failed to build (Ruling R8).
pub const FAILED_BUILD_RETRY: Duration = Duration::from_secs(30);

impl CatalogPuller {
    /// A puller whose fetch-and-apply is `pull`; `live` is the set whose
    /// generation a heartbeat reply is compared with.
    pub fn new(
        live: Arc<LiveCatalogs>,
        pull: impl Fn() -> futures::future::BoxFuture<'static, Result<(), String>>
            + Send
            + Sync
            + 'static,
    ) -> Self {
        Self {
            inner: Arc::new(PullerInner {
                live,
                pull: Box::new(pull),
                in_flight: std::sync::Mutex::new(None),
                last_pull: std::sync::Mutex::new(None),
            }),
        }
    }

    /// Pulls with `get_catalogs` from `coordinator` (under the installed
    /// cluster security) and applies the set to `live`.
    pub fn from_coordinator(coordinator: String, live: Arc<LiveCatalogs>) -> Self {
        let target = live.clone();
        Self::new(live, move || {
            let (coordinator, live) = (coordinator.clone(), target.clone());
            Box::pin(async move {
                let sent_at = tokio::time::Instant::now();
                let set =
                    arneb_rpc::fetch_catalogs(&coordinator, arneb_rpc::cluster_security()).await?;
                let (epoch, generation) = (set.epoch, set.generation);
                // The coordinator's address answered: its epoch is the live
                // one, as a heartbeat's would be.
                live.observe_epoch(epoch, sent_at);
                let report = live.apply_remote(set).await;
                if report.stale_epoch {
                    return Err(stale_epoch_error(epoch, live.current_epoch()));
                }
                if report.applied {
                    tracing::info!(
                        target: "arneb::cluster",
                        generation,
                        catalogs = live.specs().len(),
                        failed = report.failed.len(),
                        "catalogs pulled from the coordinator"
                    );
                }
                Ok(())
            })
        })
    }

    /// The live set this puller applies to.
    pub fn live(&self) -> &Arc<LiveCatalogs> {
        &self.inner.live
    }

    /// Fetches the coordinator's set and applies it. A pull already running
    /// is joined instead of starting another.
    pub async fn pull(&self) -> Result<(), String> {
        self.pull_joined().await.0
    }

    /// [`pull`](Self::pull) for a task missing catalog `found` checks: when
    /// it joined a pull that was already running (whose fetch may predate
    /// the catalog) and the catalog is still missing, it starts one fresh
    /// pull.
    pub async fn pull_until(&self, found: impl Fn() -> bool) -> Result<(), String> {
        let (result, joined) = self.pull_joined().await;
        if joined && !found() {
            return self.pull_joined().await.0;
        }
        result
    }

    /// The pull's result, and whether it joined one already running. The
    /// shared fetch leaves `in_flight` once it finished or its last caller
    /// is gone, cancelled or not, so a later pull never joins a fetch
    /// nobody awaits any more (it would return a set fetched before the
    /// change that triggered the pull).
    async fn pull_joined(&self) -> (Result<(), String>, bool) {
        use futures::FutureExt;
        let (fut, joined) = {
            let mut slot = self
                .inner
                .in_flight
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            match slot.as_ref() {
                Some(f) => (f.clone(), true),
                None => {
                    *self
                        .inner
                        .last_pull
                        .lock()
                        .unwrap_or_else(|p| p.into_inner()) = Some(tokio::time::Instant::now());
                    let f = (self.inner.pull)().shared();
                    *slot = Some(f.clone());
                    (f, false)
                }
            }
        };
        let mut guard = PullGuard {
            slot: &self.inner.in_flight,
            waiting: Some(fut.clone()),
            handle: Some(fut),
        };
        let result = guard.waiting.as_mut().expect("set above").await;
        (result, joined)
    }

    /// After a heartbeat: pulls when the reply names another catalog
    /// generation or coordinator epoch than the applied ones (Ruling R6),
    /// or, while catalogs of the applied set failed to build, at most once
    /// per [`FAILED_BUILD_RETRY`] since the last fetch (Ruling R8). True
    /// when it pulled.
    pub async fn after_heartbeat(&self, reply: &arneb_rpc::HeartbeatReply) -> bool {
        self.after_heartbeat_sent(reply, tokio::time::Instant::now())
            .await
    }

    /// [`after_heartbeat`](Self::after_heartbeat) for a heartbeat sent at
    /// `sent_at` (see [`LiveCatalogs::observe_epoch`]).
    pub async fn after_heartbeat_sent(
        &self,
        reply: &arneb_rpc::HeartbeatReply,
        sent_at: tokio::time::Instant,
    ) -> bool {
        let Some(generation) = reply.catalog_generation else {
            return false;
        };
        let live = &self.inner.live;
        if let Some(epoch) = reply.catalog_epoch {
            live.observe_epoch(epoch, sent_at);
        }
        let (applied, applied_epoch) = (live.generation(), live.epoch());
        let epoch_differs = reply.catalog_epoch.is_some_and(|e| e != applied_epoch);
        if generation == applied && !epoch_differs {
            if !live.has_failed_builds() || !self.retry_due() {
                return false;
            }
            tracing::debug!(
                target: "arneb::cluster",
                "retrying catalogs that failed to build"
            );
            if let Err(e) = self.pull().await {
                tracing::warn!(target: "arneb::cluster", error = %e, "catalog pull failed");
            }
            return true;
        }
        tracing::debug!(
            target: "arneb::cluster",
            coordinator_generation = generation,
            applied_generation = applied,
            epoch_differs,
            "catalog generation or epoch differs from the coordinator's, pulling"
        );
        if let Err(e) = self.pull().await {
            tracing::warn!(target: "arneb::cluster", error = %e, "catalog pull failed");
        }
        true
    }
}

impl CatalogPuller {
    fn retry_due(&self) -> bool {
        self.inner
            .last_pull
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_none_or(|at| at.elapsed() >= FAILED_BUILD_RETRY)
    }
}

/// PostgreSQL. A bad config is `Invalid`; a failed connection
/// `Unreachable` (the connector's errors never carry the password).
async fn build_postgresql(spec: &CatalogConfig) -> Result<BuiltCatalog, CatalogBuildError> {
    let pg_config = spec
        .postgres_config()
        .map_err(|e| CatalogBuildError::Invalid(e.to_string()))?;
    let target = pg_config.display_target();
    let catalog = arneb_postgresql::PostgresCatalog::connect(&spec.name, pg_config)
        .await
        .map_err(|e| CatalogBuildError::Unreachable(e.to_string()))?;
    let c = catalog.config();
    tracing::info!(
        catalog = %spec.name,
        target = %target,
        max_connections = c.max_connections,
        split_min_rows = c.split_min_rows,
        max_splits = c.max_splits,
        aggregation_pushdown_enabled = c.aggregation_pushdown_enabled,
        topn_pushdown_enabled = c.topn_pushdown_enabled,
        join_pushdown_enabled = c.join_pushdown_enabled,
        unconstrained_numeric_scale = c.unconstrained_numeric_scale,
        ssl_mode = %c.effective_ssl_mode(),
        encrypted = ?catalog.encrypted(),
        connect_timeout_secs = c.connect_timeout_secs,
        pool_wait_timeout_secs = c.pool_wait_timeout_secs,
        domain_compaction_threshold = c.domain_compaction_threshold,
        "connected to postgresql"
    );
    let connector = Arc::new(catalog.connector_factory());
    Ok(BuiltCatalog {
        provider: Arc::new(catalog),
        connector,
    })
}

/// MySQL. A bad config is `Invalid`; a failed connection `Unreachable`
/// (the connector's errors never carry the password).
async fn build_mysql(spec: &CatalogConfig) -> Result<BuiltCatalog, CatalogBuildError> {
    let config = spec
        .mysql_config()
        .map_err(|e| CatalogBuildError::Invalid(e.to_string()))?;
    let target = config.display_target();
    let catalog = arneb_mysql::MysqlCatalog::connect(&spec.name, config)
        .await
        .map_err(|e| CatalogBuildError::Unreachable(e.to_string()))?;
    let c = catalog.config();
    tracing::info!(
        catalog = %spec.name,
        target = %target,
        max_connections = c.max_connections,
        split_min_rows = c.split_min_rows,
        max_splits = c.max_splits,
        connect_timeout_secs = c.connect_timeout_secs,
        pool_wait_timeout_secs = c.pool_wait_timeout_secs,
        domain_compaction_threshold = c.domain_compaction_threshold,
        aggregation_pushdown_enabled = c.aggregation_pushdown_enabled,
        topn_pushdown_enabled = c.topn_pushdown_enabled,
        join_pushdown_enabled = c.join_pushdown_enabled,
        ssl_mode = %c.ssl_mode,
        encrypted = catalog.encrypted(),
        "connected to mysql"
    );
    let connector = Arc::new(catalog.connector_factory());
    Ok(BuiltCatalog {
        provider: Arc::new(catalog),
        connector,
    })
}

/// ClickHouse. A bad config is `Invalid`; a failed connection `Unreachable`
/// (the connector's errors never carry the password).
async fn build_clickhouse(spec: &CatalogConfig) -> Result<BuiltCatalog, CatalogBuildError> {
    let config = spec
        .clickhouse_config()
        .map_err(|e| CatalogBuildError::Invalid(e.to_string()))?;
    let target = config.display_target();
    let catalog = arneb_clickhouse::ClickhouseCatalog::connect(&spec.name, config)
        .await
        .map_err(|e| CatalogBuildError::Unreachable(e.to_string()))?;
    let c = catalog.config();
    tracing::info!(
        catalog = %spec.name,
        target = %target,
        max_connections = c.max_connections,
        connect_timeout_secs = c.connect_timeout_secs,
        pool_wait_timeout_secs = c.pool_wait_timeout_secs,
        domain_compaction_threshold = c.domain_compaction_threshold,
        aggregation_pushdown_enabled = c.aggregation_pushdown_enabled,
        topn_pushdown_enabled = c.topn_pushdown_enabled,
        "connected to clickhouse"
    );
    let connector = Arc::new(catalog.connector_factory());
    Ok(BuiltCatalog {
        provider: Arc::new(catalog),
        connector,
    })
}

/// MongoDB. A bad config is `Invalid`; a failed connection `Unreachable`
/// (the connector's errors never carry the password).
async fn build_mongodb(spec: &CatalogConfig) -> Result<BuiltCatalog, CatalogBuildError> {
    let config = spec
        .mongodb_config()
        .map_err(|e| CatalogBuildError::Invalid(e.to_string()))?;
    let target = config.display_target();
    let catalog = arneb_mongodb::MongodbCatalog::connect(&spec.name, config)
        .await
        .map_err(|e| CatalogBuildError::Unreachable(e.to_string()))?;
    let c = catalog.config();
    tracing::info!(
        catalog = %spec.name,
        target = %target,
        max_connections = c.max_connections,
        connect_timeout_secs = c.connect_timeout_secs,
        split_min_rows = c.split_min_rows,
        max_splits = c.max_splits,
        domain_compaction_threshold = c.domain_compaction_threshold,
        schema_sample_size = c.schema_sample_size,
        "connected to mongodb"
    );
    let connector = Arc::new(catalog.connector_factory());
    Ok(BuiltCatalog {
        provider: Arc::new(catalog),
        connector,
    })
}

/// Kafka. A bad config is `Invalid`; a failed connection `Unreachable`
/// (the connector's errors never carry the password).
async fn build_kafka(spec: &CatalogConfig) -> Result<BuiltCatalog, CatalogBuildError> {
    let config = spec
        .kafka_config()
        .map_err(|e| CatalogBuildError::Invalid(e.to_string()))?;
    let target = config.display_target();
    let catalog = arneb_kafka::KafkaCatalog::connect(&spec.name, config)
        .await
        .map_err(|e| CatalogBuildError::Unreachable(e.to_string()))?;
    let c = catalog.config();
    tracing::info!(
        catalog = %spec.name,
        target = %target,
        max_connections = c.max_connections,
        split_min_rows = c.split_min_rows,
        max_splits = c.max_splits,
        connect_timeout_secs = c.connect_timeout_secs,
        pool_wait_timeout_secs = c.pool_wait_timeout_secs,
        ssl_mode = %c.ssl_mode,
        sasl_mechanism = c.sasl_mechanism.map_or("none", |m| m.as_str()),
        // Validation has refused one with credentials.
        schema_registry = c.schema_registry_url.as_deref().unwrap_or("none"),
        "connected to kafka"
    );
    let connector = Arc::new(catalog.connector_factory());
    Ok(BuiltCatalog {
        provider: Arc::new(catalog),
        connector,
    })
}

/// SQL Server. A bad config is `Invalid`; a failed connection `Unreachable`
/// (the connector's errors never carry the password).
async fn build_sqlserver(spec: &CatalogConfig) -> Result<BuiltCatalog, CatalogBuildError> {
    let config = spec
        .sqlserver_config()
        .map_err(|e| CatalogBuildError::Invalid(e.to_string()))?;
    let target = config.display_target();
    let catalog = arneb_sqlserver::SqlServerCatalog::connect(&spec.name, config)
        .await
        .map_err(|e| CatalogBuildError::Unreachable(e.to_string()))?;
    let c = catalog.config();
    tracing::info!(
        catalog = %spec.name,
        target = %target,
        server_version = catalog.server_version(),
        max_connections = c.max_connections,
        split_min_rows = c.split_min_rows,
        max_splits = c.max_splits,
        connect_timeout_secs = c.connect_timeout_secs,
        pool_wait_timeout_secs = c.pool_wait_timeout_secs,
        domain_compaction_threshold = c.domain_compaction_threshold,
        snapshot_isolation = catalog.snapshot_isolation(),
        ssl_mode = %c.ssl_mode,
        encrypted = catalog.encrypted(),
        "connected to sqlserver"
    );
    let connector = Arc::new(catalog.connector_factory());
    Ok(BuiltCatalog {
        provider: Arc::new(catalog),
        connector,
    })
}

/// Oracle. A bad config is `Invalid`; a failed connection `Unreachable`
/// (the connector's errors never carry the password).
async fn build_oracle(spec: &CatalogConfig) -> Result<BuiltCatalog, CatalogBuildError> {
    let config = spec
        .oracle_config()
        .map_err(|e| CatalogBuildError::Invalid(e.to_string()))?;
    let target = config.display_target();
    let catalog = arneb_oracle::OracleCatalog::connect(&spec.name, config)
        .await
        .map_err(|e| CatalogBuildError::Unreachable(e.to_string()))?;
    let c = catalog.config();
    tracing::info!(
        catalog = %spec.name,
        target = %target,
        server_version = catalog.server_version(),
        max_connections = c.max_connections,
        split_min_rows = c.split_min_rows,
        max_splits = c.max_splits,
        connect_timeout_secs = c.connect_timeout_secs,
        pool_wait_timeout_secs = c.pool_wait_timeout_secs,
        domain_compaction_threshold = c.domain_compaction_threshold,
        unconstrained_numeric_scale = c.unconstrained_numeric_scale,
        ssl_mode = %c.ssl_mode,
        "connected to oracle"
    );
    let connector = Arc::new(catalog.connector_factory());
    Ok(BuiltCatalog {
        provider: Arc::new(catalog),
        connector,
    })
}

/// Elasticsearch or OpenSearch. A bad config is `Invalid`; a failed connection
/// `Unreachable` (the connector's errors never carry the password).
async fn build_elasticsearch(spec: &CatalogConfig) -> Result<BuiltCatalog, CatalogBuildError> {
    let config = spec
        .elasticsearch_config()
        .map_err(|e| CatalogBuildError::Invalid(e.to_string()))?;
    let target = config.display_target();
    let catalog = arneb_elasticsearch::ElasticsearchCatalog::connect(&spec.name, config)
        .await
        .map_err(|e| CatalogBuildError::Unreachable(e.to_string()))?;
    let c = catalog.config();
    tracing::info!(
        catalog = %spec.name,
        target = %target,
        max_connections = c.max_connections,
        connect_timeout_secs = c.connect_timeout_secs,
        pool_wait_timeout_secs = c.pool_wait_timeout_secs,
        split_min_rows = c.split_min_rows,
        max_splits = c.max_splits,
        domain_compaction_threshold = c.domain_compaction_threshold,
        aggregation_pushdown_enabled = c.aggregation_pushdown_enabled,
        topn_pushdown_enabled = c.topn_pushdown_enabled,
        "connected to {}", spec.catalog_type
    );
    let connector = Arc::new(catalog.connector_factory());
    Ok(BuiltCatalog {
        provider: Arc::new(catalog),
        connector,
    })
}

/// Whether `a` and `b` serialize the same (raw secrets included).
pub(crate) fn same_spec(a: &CatalogConfig, b: &CatalogConfig) -> bool {
    match (serde_json::to_value(a), serde_json::to_value(b)) {
        (Ok(a), Ok(b)) => a == b,
        _ => false,
    }
}

/// Checks a runtime catalog spec (D6): the name is 1–63 characters of
/// `[a-z0-9_]` starting with a letter and not reserved; the type is `hive`
/// (HMS or Glue), `iceberg` (with a valid `uri`), `postgresql`, `mysql`,
/// `clickhouse`, `sqlserver`, `oracle`, `kafka`, `mongodb`, `elasticsearch` or `opensearch` (with a valid `connection_url` and settings). The message never carries a secret. Only a create checks
/// the name: an update or drop of an existing catalog uses
/// [`validate_spec_fields`], since config-seeded catalogs (such as
/// `pg-prod`) were never held to the name rule.
pub fn validate_spec(spec: &CatalogConfig) -> Result<(), String> {
    let name = spec.name.as_str();
    let well_formed = (1..=63).contains(&name.len())
        && name.starts_with(|c: char| c.is_ascii_lowercase())
        && name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
    if !well_formed {
        return Err(format!(
            "catalog name {name:?} must be 1-63 characters of [a-z0-9_], starting with a letter"
        ));
    }
    if RESERVED_NAMES.contains(&name) {
        return Err(format!("catalog name {name:?} is reserved"));
    }
    validate_spec_fields(spec)
}

enum HiveMetastore<'a> {
    Hms(&'a str),
    Glue(GlueConfig),
}

fn hive_metastore(spec: &CatalogConfig) -> Result<HiveMetastore<'_>, String> {
    let name = &spec.name;

    match spec.metastore.as_deref().unwrap_or("hms") {
        "hms" => {
            if spec.region.is_some() || spec.catalog_id.is_some() || spec.endpoint.is_some() {
                return Err(format!(
                    "hive catalog '{name}' requires metastore = 'glue' for region, catalog_id or endpoint"
                ));
            }

            spec.metastore_uri
                .as_deref()
                .filter(|uri: &&str| !uri.trim().is_empty())
                .map(HiveMetastore::Hms)
                .ok_or_else(|| format!("hive catalog '{name}' requires metastore_uri"))
        }
        "glue" => {
            if spec.metastore_uri.is_some() {
                return Err(format!("Glue catalog '{name}' cannot set metastore_uri"));
            }

            GlueConfig::new(
                spec.region.as_deref().unwrap_or_default(),
                spec.catalog_id.as_deref(),
                spec.endpoint.as_deref(),
            )
            .map(HiveMetastore::Glue)
        }
        _ => Err(format!(
            "hive catalog '{name}' requires metastore 'hms' or 'glue'"
        )),
    }
}

/// [`validate_spec`] without the name rule: the type and its settings, for
/// an update of a catalog that already exists under its name.
pub fn validate_spec_fields(spec: &CatalogConfig) -> Result<(), String> {
    let name = spec.name.as_str();
    spec.check_type_settings().map_err(|e| e.to_string())?;
    match spec.catalog_type.as_str() {
        "hive" => {
            hive_metastore(spec)?;
        }
        "iceberg" => {
            spec.iceberg_config().map_err(|e| e.to_string())?;
        }
        "postgresql" => {
            let pg = spec.postgres_config().map_err(|e| e.to_string())?;
            // Also refuses a `password` parameter set twice (only the last
            // parameter may be one), which a GET → PUT round trip could not
            // tell apart once redacted.
            pg.validate_url()
                .map_err(|e| format!("catalog '{name}': {e}"))?;
        }
        "mysql" => {
            let my = spec.mysql_config().map_err(|e| e.to_string())?;
            my.validate_url()
                .map_err(|e| format!("catalog '{name}': {e}"))?;
        }
        "clickhouse" => {
            let ch = spec.clickhouse_config().map_err(|e| e.to_string())?;
            ch.validate_url()
                .map_err(|e| format!("catalog '{name}': {e}"))?;
        }
        "kafka" => {
            let kafka = spec.kafka_config().map_err(|e| e.to_string())?;
            kafka
                .validate_url()
                .map_err(|e| format!("catalog '{name}': {e}"))?;
        }
        "mongodb" => {
            let mongo = spec.mongodb_config().map_err(|e| e.to_string())?;
            mongo
                .validate()
                .map_err(|e| format!("catalog '{name}': {e}"))?;
        }
        "sqlserver" => {
            let ms = spec.sqlserver_config().map_err(|e| e.to_string())?;
            ms.validate_url()
                .map_err(|e| format!("catalog '{name}': {e}"))?;
        }
        "oracle" => {
            let ora = spec.oracle_config().map_err(|e| e.to_string())?;
            ora.validate_url()
                .map_err(|e| format!("catalog '{name}': {e}"))?;
        }
        "elasticsearch" | "opensearch" => {
            let es = spec.elasticsearch_config().map_err(|e| e.to_string())?;
            es.validate()
                .map_err(|e| format!("catalog '{name}': {e}"))?;
        }
        other => {
            return Err(format!(
                "unsupported catalog type '{other}' (expected hive, iceberg, postgresql, mysql, \
                 clickhouse, sqlserver, oracle, kafka, mongodb, elasticsearch or opensearch)"
            ))
        }
    }
    Ok(())
}

/// The spec as JSON with every secret replaced by `"<redacted>"`: the
/// `password` and `schema_registry_password`, a `schema_registry_url` or an Iceberg `uri` or `oauth2_server_uri` with credentials in it
/// (such a spec is refused), the password inside `connection_url` (all of it after a
/// leading `postgresql://` when the URL fails validation, or the whole
/// value when it starts with no such scheme), and the storage
/// `secret_access_key`, `service_account_path` and Azure `access_key`.
/// Every API response, MCP result and audit entry uses this form.
pub fn redacted_spec(spec: &CatalogConfig) -> serde_json::Value {
    let mut spec = spec.clone();
    let redact = |v: &mut Option<String>| {
        if v.is_some() {
            *v = Some(REDACTED.to_owned());
        }
    };
    if spec.password.is_some() {
        spec.password = Some(RedactedString(REDACTED.to_owned()));
    }
    if spec.schema_registry_password.is_some() {
        spec.schema_registry_password = Some(RedactedString(REDACTED.to_owned()));
    }
    // Validation refuses credentials in it, but a config file may hold some.
    if let Some(url) = &mut spec.schema_registry_url {
        if url.0.contains('@') {
            url.0 = REDACTED.to_owned();
        }
    }
    let catalog_type = spec.catalog_type.clone();
    if let Some(url) = spec
        .connection_url
        .as_mut()
        .filter(|u| !url_validates(&catalog_type, &u.0))
    {
        // Where the driver ends the password of a URL that validation
        // refuses (it may be stored: config-file catalogs, older states)
        // is no guide to what is secret: hide everything after a leading
        // `postgresql://` or `postgres://`, and the whole value otherwise
        // (a libpq keyword string `host=db password=x sslrootcert=file:///…`,
        // a mistyped `postgresql:/db?password=x`): a `://` further in may
        // sit inside a parameter or the password itself.
        match scheme_len(&catalog_type, &url.0) {
            Some(scheme) => url.0.replace_range(scheme.., REDACTED),
            None => url.0 = REDACTED.to_owned(),
        }
    } else if let Some(url) = &mut spec.connection_url {
        let mut ranges: Vec<_> = url_query_passwords(&url.0)
            .into_iter()
            .map(|(_, value)| value)
            .chain(url_password_range(&url.0))
            .collect();
        // Also any `password=` after the first `?`, wherever the driver's
        // userinfo heuristic ends (a URL with an unencoded `@` in a query
        // value; refused by validation, but it may be stored).
        let loose: Vec<_> = url_loose_query_passwords(&url.0)
            .into_iter()
            .filter(|l| !ranges.iter().any(|r| r.start < l.end && l.start < r.end))
            .collect();
        ranges.extend(loose);
        // Replace from the end so the earlier ranges stay valid.
        ranges.sort_by_key(|r| std::cmp::Reverse(r.start));
        for range in ranges {
            url.0.replace_range(range, REDACTED);
        }
    }
    // Validation refuses credentials in these, but a config file may hold
    // one that is only refused when the catalog is built.
    for url in [&mut spec.uri, &mut spec.oauth2_server_uri] {
        if url.as_ref().is_some_and(|u| u.contains('@')) {
            redact(url);
        }
    }
    if let Some(storage) = &mut spec.storage {
        if let Some(s3) = &mut storage.s3 {
            redact(&mut s3.secret_access_key);
        }
        if let Some(gcs) = &mut storage.gcs {
            redact(&mut gcs.service_account_path);
        }
        if let Some(azure) = &mut storage.azure {
            redact(&mut azure.access_key);
        }
    }
    serde_json::to_value(&spec).unwrap_or(serde_json::Value::Null)
}

/// Fills every secret of `new` that is exactly `"<redacted>"` from
/// `stored`, so a spec read through the API can be sent back unchanged
/// (D6). A secret `stored` lacks is cleared.
pub fn fill_redacted(new: &mut CatalogConfig, stored: &CatalogConfig) {
    let is_redacted = |v: &Option<String>| v.as_deref() == Some(REDACTED);
    if new.password.as_ref().is_some_and(|p| p.0 == REDACTED) {
        new.password = stored.password.clone();
    }
    if new
        .schema_registry_password
        .as_ref()
        .is_some_and(|p| p.0 == REDACTED)
    {
        new.schema_registry_password = stored.schema_registry_password.clone();
    }
    if let Some(url) = &mut new.connection_url {
        // The query comes after the userinfo, so fill it first: that keeps
        // the userinfo range valid.
        let stored_query_password = stored.connection_url.as_ref().and_then(|s| {
            url_query_passwords(&s.0)
                .first()
                .map(|(_, value)| s.0[value.clone()].to_owned())
        });
        for (segment, value) in url_query_passwords(&url.0).into_iter().rev() {
            if url.0[value.clone()] != *REDACTED {
                continue;
            }
            match &stored_query_password {
                Some(p) => url.0.replace_range(value, p),
                // No stored password: drop the parameter and one separator.
                None => {
                    let drop = if url.0[..segment.start].ends_with('&') {
                        segment.start - 1..segment.end
                    } else if url.0[segment.end..].starts_with('&') {
                        segment.start..segment.end + 1
                    } else {
                        segment.start - 1..segment.end
                    };
                    url.0.replace_range(drop, "");
                }
            }
        }
        if let Some(range) = url_password_range(&url.0) {
            if &url.0[range.clone()] == REDACTED {
                let stored_password = stored
                    .connection_url
                    .as_ref()
                    .and_then(|s| url_password_range(&s.0).map(|r| s.0[r].to_owned()));
                match stored_password {
                    Some(p) => url.0.replace_range(range, &p),
                    // No stored password: drop the `:<redacted>` part.
                    None => url.0.replace_range(range.start - 1..range.end, ""),
                }
            }
        }
    }
    let stored_storage = stored.storage.as_ref();
    if let Some(storage) = &mut new.storage {
        if let Some(s3) = &mut storage.s3 {
            if is_redacted(&s3.secret_access_key) {
                s3.secret_access_key = stored_storage
                    .and_then(|s| s.s3.as_ref())
                    .and_then(|s| s.secret_access_key.clone());
            }
        }
        if let Some(gcs) = &mut storage.gcs {
            if is_redacted(&gcs.service_account_path) {
                gcs.service_account_path = stored_storage
                    .and_then(|s| s.gcs.as_ref())
                    .and_then(|s| s.service_account_path.clone());
            }
        }
        if let Some(azure) = &mut storage.azure {
            if is_redacted(&azure.access_key) {
                azure.access_key = stored_storage
                    .and_then(|s| s.azure.as_ref())
                    .and_then(|s| s.access_key.clone());
            }
        }
    }
}

/// The secret fields of `spec` that are exactly `"<redacted>"` (the
/// placeholder of [`redacted_spec`]), by name. A spec that still has one
/// after [`fill_redacted`] would store and push the placeholder as a
/// real secret.
pub fn redacted_secrets(spec: &CatalogConfig) -> Vec<&'static str> {
    let is_redacted = |v: &Option<String>| v.as_deref() == Some(REDACTED);
    let mut found = Vec::new();
    let is_placeholder = |v: &Option<RedactedString>| v.as_ref().is_some_and(|v| v.0 == REDACTED);
    if is_placeholder(&spec.password) {
        found.push("password");
    }
    if is_placeholder(&spec.schema_registry_password) {
        found.push("schema_registry_password");
    }
    if is_placeholder(&spec.schema_registry_url) {
        found.push("schema_registry_url credentials");
    }
    if let Some(url) = &spec.connection_url {
        let whole = url.0 == REDACTED
            || scheme_len(&spec.catalog_type, &url.0)
                .is_some_and(|scheme| url.0[scheme..] == *REDACTED);
        let userinfo = url_password_range(&url.0).is_some_and(|r| &url.0[r] == REDACTED);
        let query = url_query_passwords(&url.0)
            .into_iter()
            .any(|(_, value)| &url.0[value] == REDACTED);
        if whole || userinfo || query {
            found.push("connection_url password");
        }
    }
    if is_redacted(&spec.uri) || is_redacted(&spec.oauth2_server_uri) {
        found.push("uri credentials");
    }
    if let Some(storage) = &spec.storage {
        if storage
            .s3
            .as_ref()
            .is_some_and(|s3| is_redacted(&s3.secret_access_key))
        {
            found.push("storage.s3.secret_access_key");
        }
        if storage
            .gcs
            .as_ref()
            .is_some_and(|gcs| is_redacted(&gcs.service_account_path))
        {
            found.push("storage.gcs.service_account_path");
        }
        if storage
            .azure
            .as_ref()
            .is_some_and(|azure| is_redacted(&azure.access_key))
        {
            found.push("storage.azure.access_key");
        }
    }
    found
}

/// `spec` as a node whose global `[storage]` is `global` serves it (Ruling
/// R12): a hive or iceberg spec with the global storage merged in.
fn effective_spec(global: &StorageConfig, spec: &CatalogConfig) -> CatalogConfig {
    let mut effective = spec.clone();
    if matches!(spec.catalog_type.as_str(), "hive" | "iceberg") {
        let storage = StorageConfig::merge(global, spec.storage.as_ref());
        let empty = storage.s3.is_none() && storage.gcs.is_none() && storage.azure.is_none();
        effective.storage = (!empty).then_some(storage);
    }
    effective
}

/// The secrets `specs` would serve from a node whose global `[storage]` is
/// `global`, as `catalog 'x': field` (effective specs, so the global keys
/// merged into a hive or iceberg spec count).
pub fn effective_secrets(global: &StorageConfig, specs: &[CatalogConfig]) -> Vec<String> {
    specs
        .iter()
        .flat_map(|spec| {
            secret_fields(&effective_spec(global, spec))
                .into_iter()
                .map(|field| format!("catalog '{}': {field}", spec.name))
        })
        .collect()
}

/// The secrets `spec` carries, by field: `password`,
/// `schema_registry_password`, credentials in `schema_registry_url`, a password in
/// `connection_url` (userinfo or query parameter; for a URL that fails
/// validation, anything that may be one, see [`refused_url_may_hold_password`]),
/// credentials in an Iceberg `uri` or `oauth2_server_uri`,
/// `storage.s3.secret_access_key` and `storage.azure.access_key`. A GCS
/// `service_account_path` is a path on the node, not the key itself, so it
/// is not listed. A refused URL with no password is not a secret: its
/// validation error is reported where the spec is checked or built.
pub fn secret_fields(spec: &CatalogConfig) -> Vec<&'static str> {
    let mut found = Vec::new();
    if spec.password.is_some() {
        found.push("password");
    }
    if spec.schema_registry_password.is_some() {
        found.push("schema_registry_password");
    }
    if spec
        .schema_registry_url
        .as_ref()
        .is_some_and(|u| u.0.contains('@'))
    {
        found.push("schema_registry_url credentials");
    }
    if let Some(url) = &spec.connection_url {
        // A URL validation accepts splits as the driver splits it; a
        // refused one (a libpq keyword string, a mis-split URL, or one on
        // a spec of another type that nothing validates) is read with the
        // stricter rules of `refused_url_may_hold_password`, since the
        // driver-faithful finders misplace its parts (`?user=a@b` makes
        // `db:5432/x?user=a` the userinfo).
        let valid = url_validates(&spec.catalog_type, &url.0);
        let holds = if valid {
            url_password_range(&url.0).is_some()
                || !url_query_passwords(&url.0).is_empty()
                || !url_loose_query_passwords(&url.0).is_empty()
        } else {
            refused_url_may_hold_password(&url.0)
        };
        if holds {
            found.push("connection_url password");
        }
    }
    if [&spec.uri, &spec.oauth2_server_uri]
        .into_iter()
        .flatten()
        .any(|u| u.contains('@'))
    {
        found.push("uri credentials");
    }
    if let Some(storage) = &spec.storage {
        if storage
            .s3
            .as_ref()
            .is_some_and(|s3| s3.secret_access_key.is_some())
        {
            found.push("storage.s3.secret_access_key");
        }
        if storage
            .azure
            .as_ref()
            .is_some_and(|azure| azure.access_key.is_some())
        {
            found.push("storage.azure.access_key");
        }
    }
    found
}

/// Whether a `connection_url` that fails validation may hold a password.
/// It fails closed: a missed password would be served to peers, while a
/// false positive only refuses the spec (or startup without a cluster
/// secret) with a clear message. With a `scheme://`:
/// - the text before its first `@` (the userinfo, as the driver ends it)
///   has a `:` outside a bracketed IPv6 host (`u:p@db`, `u:p/w@db`,
///   `app:1234/56@db`), unless that `@` plainly sits in a query value, see
///   [`at_in_query_value`] (`db:5432/x?user=a@b`,
///   `?application_name=a:b@c`);
/// - or the text after the first `?` or `#` (query keys, values and the
///   fragment), percent-decoded, contains `password` in any case
///   (`?sslmode&password=x`, `?PASSWORD=x`, `?sslpassword=x`,
///   `?sslmode=require password=x`, `?sslmode=bad#password=x`). A value
///   that only names the word (`?note=password`) is the same small false
///   positive the keyword-string rule accepts.
///
/// Without a leading `scheme://` (a libpq keyword string `host=db
/// password=x`, even one with a `file:///` parameter, a mistyped
/// `postgresql:/u:p@db`) where its parts end is unknown: an `@`
/// with a `:` before it, or `password` anywhere once percent-decoded, in
/// any case. A typo such as `postgresql://db/x?sslmod=require` or an
/// uppercase scheme holds none.
fn refused_url_may_hold_password(url: &str) -> bool {
    let has_password = |text: &str| {
        String::from_utf8_lossy(&arneb_postgresql::percent_decode(text))
            .to_ascii_lowercase()
            .contains("password")
    };
    // Only a leading scheme name counts: a `://` further in may sit in a
    // keyword string's parameter (`sslrootcert=file:///ca.crt`).
    let scheme_end = url.find("://").filter(|&i| {
        i > 0
            && url[..i]
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.'))
    });
    let Some(scheme_end) = scheme_end.map(|i| i + 3) else {
        let userinfo = url.find('@').is_some_and(|at| url[..at].contains(':'));
        return userinfo || has_password(url);
    };
    let rest = &url[scheme_end..];
    let userinfo = rest.find('@').is_some_and(|at| {
        let host_start = ipv6_host_len(rest);
        rest[host_start..at].contains(':') && !at_in_query_value(rest, at)
    });
    // Everything after the first `?` or `#`, keys, values and fragment
    // alike, is read as the keyword-string branch reads its whole text:
    // `?sslmode=require password=x` and `?sslmode=bad#password=x` hide a
    // password in a value or the fragment, where no key holds it.
    let query = rest
        .find(['?', '#'])
        .is_some_and(|q| has_password(&rest[q + 1..]));
    userinfo || query
}

/// The length of the bracketed IPv6 host `rest` starts with (`[::1]`), or
/// 0: only hex digits, `:` and `.` inside, and no `@` right after, count
/// as one, so a `[` in a userinfo (`[u:p@db`, `[ab:cd]@db`) leaves its
/// `:` counted.
fn ipv6_host_len(rest: &str) -> usize {
    rest.strip_prefix('[')
        .and_then(|r| r.find(']'))
        .filter(|&end| {
            rest[1..1 + end]
                .bytes()
                .all(|b| b.is_ascii_hexdigit() || b == b':' || b == b'.')
                && !rest[end + 2..].starts_with('@')
        })
        .map_or(0, |end| end + 2)
}

/// Whether the `@` at byte `at` of `rest` (a URL after its `scheme://`)
/// plainly sits in a query value rather than ending a userinfo: before it
/// come a `host[:port]` (an all-digit port), a path with no `:` and a `?`,
/// and its own parameter has a key the driver knows (`user=a@b`); after it
/// no `/`, `:` or `?` comes before the next `&` (so `app:12?user=x@db/x`,
/// which the driver would read as user `app` with a password, still
/// counts). `u:<digits>/x?user=v@h` is the shape no rule can tell from
/// `db:5432/x?user=a@b`; it is read as the latter.
fn at_in_query_value(rest: &str, at: usize) -> bool {
    const KNOWN_KEYS: &[&str] = &[
        "user",
        "dbname",
        "options",
        "application_name",
        "sslmode",
        "sslnegotiation",
        "sslcert",
        "sslkey",
        "sslrootcert",
        "host",
        "hostaddr",
        "port",
        "connect_timeout",
        "tcp_user_timeout",
        "keepalives",
        "keepalives_idle",
        "keepalives_interval",
        "keepalives_retries",
        "target_session_attrs",
        "channel_binding",
        "load_balance_hosts",
    ];
    let before = &rest[..at];
    let Some(q) = before.find('?') else {
        return false;
    };
    let (pre, query) = (&before[..q], &before[q + 1..]);
    let authority_end = pre.find('/').unwrap_or(pre.len());
    let (authority, path) = pre.split_at(authority_end);
    let host_start = ipv6_host_len(authority);
    let port_ok = match authority[host_start..].split_once(':') {
        None => true,
        Some((_, port)) => !port.is_empty() && port.bytes().all(|b| b.is_ascii_digit()),
    };
    let known_key = query
        .rsplit('&')
        .next()
        .and_then(|segment| segment.split_once('='))
        .is_some_and(|(key, _)| {
            let key = String::from_utf8_lossy(&arneb_postgresql::percent_decode(key))
                .to_ascii_lowercase();
            KNOWN_KEYS.contains(&key.as_str())
        });
    let after = &rest[at + 1..];
    let tail = &after[..after.find('&').unwrap_or(after.len())];
    port_ok
        && !pre.contains('#')
        && !path.contains(':')
        && known_key
        && !tail.contains(['/', ':', '?'])
}

/// Whether `a` and `b` send their secrets to the same places (Ruling R10):
/// the same `connection_url` apart from its passwords (host, port,
/// database, user, parameters) and TLS settings, `metastore_uri`, Glue destination, `uri`, the
/// OAuth2 token endpoint, the schema registry with its user and CA, S3 `endpoint` and `region`, and Azure `storage_account`.
pub fn same_destination(a: &CatalogConfig, b: &CatalogConfig) -> bool {
    fn destinations(spec: &CatalogConfig) -> serde_json::Value {
        let redacted = redacted_spec(spec);
        let storage = spec.storage.as_ref();
        let s3 = storage.and_then(|s| s.s3.as_ref());
        serde_json::json!({
            "connection_url": redacted["connection_url"],
            // Without the checks these ask for, another server could answer.
            "ssl_mode": spec.ssl_mode,
            "ssl_root_cert": spec.ssl_root_cert,
            // PLAIN shows the server the password, SCRAM does not.
            "sasl_mechanism": spec.sasl_mechanism,
            "schema_registry_url": spec.schema_registry_url,
            "schema_registry_user": spec.schema_registry_user,
            "schema_registry_ssl_root_cert": spec.schema_registry_ssl_root_cert,
            "metastore_uri": spec.metastore_uri,
            "metastore": spec.metastore,
            "region": spec.region,
            "catalog_id": spec.catalog_id,
            "endpoint": spec.endpoint,
            "uri": spec.uri,
            "oauth2_server_uri": spec.oauth2_server_uri,
            "s3_endpoint": s3.and_then(|s| s.endpoint.as_deref()),
            "s3_region": s3.and_then(|s| s.region.as_deref()),
            "azure_account": storage
                .and_then(|s| s.azure.as_ref())
                .and_then(|a| a.storage_account.as_deref()),
        })
    }
    destinations(a) == destinations(b)
}

/// Whether a catalog of `catalog_type` accepts `url` as its
/// `connection_url`. A `mysql`, `clickhouse`, `sqlserver`, `oracle`, `kafka`, `mongodb`,
/// `elasticsearch` or `opensearch` URL that validates carries no password (the
/// connector refuses one); any other type is read as
/// PostgreSQL's.
fn url_validates(catalog_type: &str, url: &str) -> bool {
    match catalog_type {
        "mysql" => arneb_mysql::MysqlConfig::new(url).validate_url().is_ok(),
        "clickhouse" => arneb_clickhouse::ClickhouseConfig::new(url)
            .validate_url()
            .is_ok(),
        "kafka" => arneb_kafka::KafkaConfig::new(url).validate_url().is_ok(),
        "mongodb" => arneb_mongodb::MongodbConfig::new(url)
            .validate_url()
            .is_ok(),
        "sqlserver" => arneb_sqlserver::SqlServerConfig::new(url)
            .validate_url()
            .is_ok(),
        "oracle" => arneb_oracle::OracleConfig::new(url).validate_url().is_ok(),
        "elasticsearch" | "opensearch" => arneb_elasticsearch::ElasticsearchConfig::new(url)
            .validate()
            .is_ok(),
        _ => arneb_postgresql::PostgresConfig::new(url)
            .validate_url()
            .is_ok(),
    }
}

/// The scheme prefix a refused URL of `catalog_type` keeps when redacted:
/// `mysql://` (any case) for a `mysql` catalog, `http://` or `https://` for a
/// `clickhouse`, `elasticsearch` or `opensearch` one, `sqlserver://` for a `sqlserver` one, `oracle://` for an `oracle` one,
/// `kafka://` for a `kafka` one, `mongodb://` or `mongodb+srv://` for a `mongodb` one, `postgresql://` or `postgres://` otherwise.
fn scheme_len(catalog_type: &str, url: &str) -> Option<usize> {
    let schemes: &[&str] = match catalog_type {
        "mysql" => &["mysql://"],
        "clickhouse" | "elasticsearch" | "opensearch" => &["http://", "https://"],
        "sqlserver" => &["sqlserver://"],
        "oracle" => &["oracle://"],
        "kafka" => &["kafka://"],
        "mongodb" => &["mongodb://", "mongodb+srv://"],
        _ => return pg_scheme_len(url),
    };
    schemes
        .iter()
        .find(|scheme| {
            url.get(..scheme.len())
                .is_some_and(|p| p.eq_ignore_ascii_case(scheme))
        })
        .map(|scheme| scheme.len())
}

/// The length of the `postgresql://` or `postgres://` (any case) that
/// `url` starts with: the only prefix a refused URL keeps when redacted.
fn pg_scheme_len(url: &str) -> Option<usize> {
    ["postgresql://", "postgres://"]
        .into_iter()
        .find(|scheme| {
            url.get(..scheme.len())
                .is_some_and(|p| p.eq_ignore_ascii_case(scheme))
        })
        .map(str::len)
}

/// Where the credentials of `scheme://user:password@host/...` end, found
/// the way tokio-postgres finds them: everything after the scheme up to
/// the first `@` anywhere is the userinfo, so an unencoded `/`, `?` or `#`
/// in the password still belongs to it. `(after_scheme, at)`, with `at`
/// `None` when the URL has no `@` (no credentials).
fn url_userinfo(url: &str) -> Option<(usize, Option<usize>)> {
    let after_scheme = url.find("://")? + 3;
    let at = url[after_scheme..].find('@').map(|i| after_scheme + i);
    Some((after_scheme, at))
}

/// The byte range of the password in `scheme://user:password@host/...`,
/// if the URL's userinfo has one (the text after the userinfo's first `:`,
/// as tokio-postgres splits it).
fn url_password_range(url: &str) -> Option<std::ops::Range<usize>> {
    let (start, at) = url_userinfo(url)?;
    let at = at?;
    let colon = url[start..at].find(':')?;
    Some(start + colon + 1..at)
}

/// `(parameter, value)` byte ranges of every query parameter whose key is
/// `password` once percent-decoded (libpq URIs accept the password there
/// too).
fn url_query_passwords(url: &str) -> Vec<(std::ops::Range<usize>, std::ops::Range<usize>)> {
    // As in tokio-postgres: the query starts at the first `?` after the
    // userinfo (a `?` inside the password is not one), and runs to the end
    // (a `#` is part of a value, not a fragment).
    let Some((start, at)) = url_userinfo(url) else {
        return Vec::new();
    };
    let host = at.map_or(start, |at| at + 1);
    query_passwords_from(url, host)
}

/// The value ranges of every `password` query parameter (key
/// percent-decoded) after the first `?` past the scheme, ignoring the
/// userinfo: the redaction and secret checks use these on top of the
/// driver-faithful ranges, so a URL the driver misreads still hides them.
fn url_loose_query_passwords(url: &str) -> Vec<std::ops::Range<usize>> {
    let Some(scheme_end) = url.find("://") else {
        return Vec::new();
    };
    query_passwords_from(url, scheme_end)
        .into_iter()
        .map(|(_, value)| value)
        .collect()
}

/// `(parameter, value)` ranges of the `password` parameters of the query
/// that starts at the first `?` at or after byte `from`, read with the
/// connector's own query scanner (the one validation uses).
fn query_passwords_from(
    url: &str,
    from: usize,
) -> Vec<(std::ops::Range<usize>, std::ops::Range<usize>)> {
    arneb_postgresql::query_params_from(url, from)
        .into_iter()
        .filter(|p| arneb_postgresql::is_password_key(&url[p.key.clone()]))
        .map(|p| (p.segment, p.value))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use arneb_connectors::memory::{MemoryCatalog, MemoryConnectorFactory};

    /// A registry tag's `(epoch, generation)`.
    pub(crate) fn eg(tag: Option<Arc<arneb_common::CatalogVersion>>) -> Option<(u64, u64)> {
        tag.map(|t| (t.epoch, t.generation))
    }

    fn spec(json: serde_json::Value) -> CatalogConfig {
        serde_json::from_value(json).unwrap()
    }

    #[test]
    fn hive_metastore_settings_must_agree() {
        let mut lake = spec(serde_json::json!({
            "name": "lake", "type": "hive", "metastore": "glue"
        }));
        assert!(validate_spec(&lake).unwrap_err().contains("region"));

        lake.region = Some("us-east-1".into());
        validate_spec(&lake).unwrap();

        lake.writes_enabled = Some(true);
        assert!(validate_spec(&lake).unwrap_err().contains("writes_enabled"));
        lake.writes_enabled = None;

        lake.metastore_uri = Some("localhost:9083".into());
        assert!(validate_spec(&lake).unwrap_err().contains("metastore_uri"));

        lake.metastore = Some("hms".into());
        assert!(validate_spec(&lake).unwrap_err().contains("region"));

        lake.region = None;
        validate_spec(&lake).unwrap();

        lake.metastore = Some("unknown".into());
        assert!(validate_spec(&lake).is_err());
    }

    #[test]
    fn changing_glue_destination_requires_fresh_credentials() {
        let original = spec(serde_json::json!({
            "name": "lake", "type": "hive", "metastore": "glue", "region": "us-east-1"
        }));
        assert!(same_destination(&original, &original));

        for (key, value) in [
            ("catalog_id", "123456789012"),
            ("region", "us-west-1"),
            ("endpoint", "http://127.0.0.1:5000"),
        ] {
            let mut changed = serde_json::to_value(&original).unwrap();
            changed[key] = serde_json::json!(value);
            let changed = spec(changed);

            validate_spec(&changed).unwrap();
            assert!(!same_destination(&original, &changed), "{key}");
        }
    }

    fn hive(name: &str) -> CatalogConfig {
        spec(serde_json::json!({"name": name, "type": "hive", "metastore_uri": "127.0.0.1:9083"}))
    }

    fn live() -> (
        Arc<LiveCatalogs>,
        Arc<CatalogManager>,
        Arc<ConnectorRegistry>,
    ) {
        let manager = Arc::new(CatalogManager::new("memory", "default"));
        let connectors = Arc::new(ConnectorRegistry::new());
        let live = LiveCatalogs::new(
            manager.clone(),
            connectors.clone(),
            StorageConfig::default(),
        );
        (live, manager, connectors)
    }

    /// Concurrent pulls share one fetch; a later pull fetches again.
    #[tokio::test]
    async fn concurrent_pulls_share_one_fetch() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let (live, _, _) = live();
        let fetches = Arc::new(AtomicUsize::new(0));
        let (n, gate) = (fetches.clone(), Arc::new(tokio::sync::Notify::new()));
        let g = gate.clone();
        let puller = CatalogPuller::new(live, move || {
            n.fetch_add(1, Ordering::SeqCst);
            let g = g.clone();
            Box::pin(async move {
                g.notified().await;
                Ok(())
            })
        });
        let (a, b) = (puller.clone(), puller.clone());
        let ta = tokio::spawn(async move { a.pull().await });
        let tb = tokio::spawn(async move { b.pull().await });
        tokio::time::sleep(Duration::from_millis(50)).await;
        gate.notify_one();
        ta.await.unwrap().unwrap();
        tb.await.unwrap().unwrap();
        assert_eq!(fetches.load(Ordering::SeqCst), 1);
        gate.notify_one();
        puller.pull().await.unwrap();
        assert_eq!(fetches.load(Ordering::SeqCst), 2);
    }

    /// A set from the coordinator: an undecodable spec is skipped and
    /// reported, the generation advances, and a stale set changes nothing.
    #[tokio::test]
    async fn apply_remote_skips_undecodable_specs() {
        let (live, _, _) = live();
        let set = arneb_rpc::CatalogSet {
            epoch: 0,
            generation: 4,
            catalogs: vec![serde_json::json!({"name": "bad", "type": 7})],
            ..Default::default()
        };
        let report = live.apply_remote(set.clone()).await;
        assert!(report.applied);
        assert_eq!(report.failed.len(), 1);
        assert_eq!(report.failed[0].0, "bad");
        assert_eq!(live.generation(), 4);
        assert!(!live.apply_remote(set).await.applied, "not newer");
        let snap = live.snapshot();
        assert_eq!((snap.generation, snap.catalogs.len()), (4, 0));
    }

    /// Ruling R12: the coordinator pushes each hive spec with its global
    /// `[storage]` merged in, plus its defaults; a worker with no storage
    /// of its own builds that spec with the coordinator's storage, and the
    /// pushed secret stays out of `Debug`.
    #[tokio::test]
    async fn pushed_hive_spec_builds_with_the_coordinators_storage() {
        let coordinator_storage: StorageConfig = toml::from_str(
            r#"
            [s3]
            endpoint = "http://rustfs:9000"
            region = "us-east-1"
            access_key_id = "coordkey"
            secret_access_key = "coordsecret"
            "#,
        )
        .unwrap();
        let coordinator = LiveCatalogs::with_test_builder_and_storage(
            Arc::new(CatalogManager::new("lake", "tpch")),
            Arc::new(ConnectorRegistry::new()),
            coordinator_storage,
            Box::new(|_| Ok(fake_built())),
        );
        coordinator.set_epoch(5);
        coordinator.set_generation(2);
        coordinator.install(hive("lake"), fake_built());
        coordinator.install(
            spec(serde_json::json!({"name": "pg", "type": "postgresql", "connection_url": "postgresql://db/x"})),
            fake_built(),
        );
        let set = coordinator.snapshot();
        assert_eq!(set.default_catalog.as_deref(), Some("lake"));
        assert_eq!(set.default_schema.as_deref(), Some("tpch"));
        assert!(!format!("{set:?}").contains("coordsecret"));
        // Only the hive spec carries storage.
        assert!(set
            .catalogs
            .iter()
            .any(|c| c["name"] == "pg" && c["storage"].is_null()));

        let seen: Arc<std::sync::Mutex<Vec<CatalogConfig>>> = Default::default();
        let s = seen.clone();
        let worker = LiveCatalogs::with_test_builder_and_storage(
            Arc::new(CatalogManager::new("memory", "default")),
            Arc::new(ConnectorRegistry::new()),
            StorageConfig::default(),
            Box::new(move |spec| {
                s.lock().unwrap().push(spec.clone());
                Ok(fake_built())
            }),
        );
        let report = worker.apply_remote(set).await;
        assert!(report.applied && report.failed.is_empty(), "{report:?}");
        let lake = seen
            .lock()
            .unwrap()
            .iter()
            .find(|c| c.name == "lake")
            .cloned()
            .unwrap();
        let s3 = worker.storage_for(&lake).s3.expect("coordinator's s3");
        assert_eq!(s3.endpoint.as_deref(), Some("http://rustfs:9000"));
        assert_eq!(s3.secret_access_key.as_deref(), Some("coordsecret"));
        assert_eq!(
            worker.scan_defaults(),
            ("lake".to_owned(), "tpch".to_owned())
        );
    }

    fn fake_built() -> BuiltCatalog {
        let catalog = Arc::new(MemoryCatalog::new());
        BuiltCatalog {
            provider: catalog.clone(),
            connector: Arc::new(MemoryConnectorFactory::new(catalog, "default")),
        }
    }

    fn set(epoch: u64, generation: u64, catalogs: Vec<serde_json::Value>) -> arneb_rpc::CatalogSet {
        arneb_rpc::CatalogSet {
            epoch,
            generation,
            catalogs,
            ..Default::default()
        }
    }

    /// Ruling R6: within one coordinator epoch only a newer generation
    /// applies (a stale push loses); a set from another epoch replaces the
    /// whole set, even at a lower or equal generation.
    #[tokio::test]
    async fn apply_remote_follows_the_coordinator_epoch() {
        let (live, _, connectors) = live();
        live.install(hive("old"), fake_built());
        assert!(
            live.apply_remote(set(11, 5, vec![serde_json::to_value(hive("old")).unwrap()]))
                .await
                .applied
        );
        assert_eq!((live.epoch(), live.generation()), (11, 5));
        // Same epoch, older generation: ignored.
        assert!(!live.apply_remote(set(11, 3, vec![])).await.applied);
        assert_eq!(live.specs().len(), 1);
        // A restarted coordinator (new epoch) with a lower generation wins.
        let report = live.apply_remote(set(22, 2, vec![])).await;
        assert!(report.applied);
        assert_eq!((live.epoch(), live.generation()), (22, 2));
        // The old coordinator's epoch is now older: refused (M1).
        assert!(!live.apply_remote(set(11, 9, vec![])).await.applied);
        assert!(live.specs().is_empty());
        assert!(connectors.get("old").is_none());
        // A no-store coordinator restarted with a changed config: new epoch,
        // generation 1 again; the changed set is applied.
        let mysql = serde_json::json!({"name": "changed", "type": "mysql"});
        let report = live.apply_remote(set(33, 2, vec![mysql])).await;
        assert!(report.applied);
        assert_eq!(
            report.failed.len(),
            1,
            "the new spec was built (and failed)"
        );
        assert_eq!((live.epoch(), live.generation()), (33, 2));
        // Same epoch, older generation: stale even with failed builds.
        assert!(!live.apply_remote(set(33, 1, vec![])).await.applied);
        // Ruling R8: the same (epoch, generation) retries the failed build.
        let mysql = serde_json::json!({"name": "changed", "type": "mysql"});
        let report = live.apply_remote(set(33, 2, vec![mysql])).await;
        assert!(report.applied, "retry while a build failed");
        assert_eq!(report.failed.len(), 1);
        // Once nothing failed, the same (epoch, generation) is stale.
        assert!(live.apply_remote(set(33, 2, vec![])).await.applied, "retry");
        assert!(!live.has_failed_builds());
        assert!(!live.apply_remote(set(33, 2, vec![])).await.applied);
        // The coordinator's own path (no epoch) keeps the epoch.
        assert!(live.apply_set(3, vec![]).await.applied);
        assert_eq!(live.epoch(), 33);
    }

    /// Ruling R8: while a catalog of the applied set failed to build, a
    /// matching heartbeat retries the pull at most once per 30 s since the
    /// last fetch; once nothing failed, it stops.
    #[tokio::test(start_paused = true)]
    async fn heartbeat_retries_failed_builds_at_most_every_30s() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        let reachable = Arc::new(AtomicBool::new(false));
        let r = reachable.clone();
        let live = LiveCatalogs::with_test_builder(
            Arc::new(CatalogManager::new("memory", "default")),
            Arc::new(ConnectorRegistry::new()),
            Box::new(move |_| {
                if r.load(Ordering::SeqCst) {
                    Ok(fake_built())
                } else {
                    Err(CatalogBuildError::Unreachable("down".into()))
                }
            }),
        );
        let held = set(9, 4, vec![serde_json::to_value(hive("lake")).unwrap()]);
        let fetches = Arc::new(AtomicUsize::new(0));
        let (n, l, s) = (fetches.clone(), live.clone(), held.clone());
        let puller = CatalogPuller::new(live.clone(), move || {
            n.fetch_add(1, Ordering::SeqCst);
            let (l, s) = (l.clone(), s.clone());
            Box::pin(async move {
                l.apply_remote(s).await;
                Ok(())
            })
        });
        let reply = arneb_rpc::HeartbeatReply {
            catalog_generation: Some(4),
            catalog_epoch: Some(9),
        };
        // The first heartbeat pulls (generation differs); lake fails.
        assert!(puller.after_heartbeat(&reply).await);
        assert!(live.has_failed_builds());
        assert_eq!(live.generation(), 4, "the generation still advances");
        // In sync, but lake failed: no retry before 30 s.
        assert!(!puller.after_heartbeat(&reply).await);
        tokio::time::advance(Duration::from_secs(29)).await;
        assert!(!puller.after_heartbeat(&reply).await);
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(puller.after_heartbeat(&reply).await, "retry due");
        assert_eq!(fetches.load(Ordering::SeqCst), 2);
        assert!(live.has_failed_builds(), "still down");
        // Reachable now: the next due retry installs it, then no more.
        reachable.store(true, Ordering::SeqCst);
        tokio::time::advance(Duration::from_secs(30)).await;
        assert!(puller.after_heartbeat(&reply).await);
        assert!(!live.has_failed_builds());
        assert_eq!(live.specs().len(), 1);
        tokio::time::advance(Duration::from_secs(60)).await;
        assert!(!puller.after_heartbeat(&reply).await);
        assert_eq!(fetches.load(Ordering::SeqCst), 3);
    }

    /// A coordinator that accepts connections and never answers: the pull
    /// fails within the 10 s fetch timeout instead of hanging, so later
    /// pulls (which would join it) do not hang either.
    #[tokio::test(start_paused = true)]
    async fn a_black_holed_coordinator_fails_the_pull_in_time() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((socket, _)) = listener.accept().await {
                held.push(socket);
            }
        });
        let (live, _, _) = live();
        let puller = CatalogPuller::from_coordinator(addr, live);
        let started = tokio::time::Instant::now();
        let err = puller.pull().await.unwrap_err();
        assert!(err.contains("timed out"), "{err}");
        assert!(started.elapsed() <= arneb_rpc::FETCH_CATALOGS_TIMEOUT + Duration::from_secs(1));
        let err = puller.pull().await.unwrap_err();
        assert!(err.contains("timed out"), "{err}");
    }

    /// A TCP port with nothing listening on it.
    fn closed_port() -> u16 {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().port()
    }

    #[test]
    fn validate_spec_rejects_reserved_and_bad_names() {
        assert_eq!(validate_spec(&hive("lake_1")), Ok(()));
        for bad in ["memory", "File", "1x", &"a".repeat(64), "", "pg-prod"] {
            assert!(
                validate_spec(&hive(bad)).is_err(),
                "{bad:?} must be refused"
            );
        }
        assert!(validate_spec(&hive(&"a".repeat(63))).is_ok());
        for reserved in ["file", "system", "information_schema", "pg_catalog"] {
            let e = validate_spec(&hive(reserved)).unwrap_err();
            assert!(e.contains("reserved"), "{e}");
        }
        let mysql = spec(serde_json::json!({"name": "m", "type": "mysql"}));
        assert!(validate_spec(&mysql).unwrap_err().contains("mysql"));
        let no_uri = spec(serde_json::json!({"name": "h", "type": "hive"}));
        assert!(validate_spec(&no_uri)
            .unwrap_err()
            .contains("metastore_uri"));
        let no_url = spec(serde_json::json!({"name": "p", "type": "postgresql"}));
        assert!(validate_spec(&no_url)
            .unwrap_err()
            .contains("connection_url"));
        let pg = spec(serde_json::json!({
            "name": "p", "type": "postgresql", "connection_url": "postgresql://h:5432/db"
        }));
        assert_eq!(validate_spec(&pg), Ok(()));
    }

    fn secret_spec() -> CatalogConfig {
        spec(serde_json::json!({
            "name": "p",
            "type": "postgresql",
            "connection_url": "postgresql://bob:url-secret-1@db.internal:5432/sales",
            "user": "bob",
            "password": "pw-secret-2",
            "storage": {
                "s3": {"region": "us-east-1", "access_key_id": "AKIA", "secret_access_key": "s3-secret-3"},
                "gcs": {"service_account_path": "/keys/gcs-secret-4.json"},
                "azure": {"storage_account": "acct", "access_key": "az-secret-5"}
            }
        }))
    }

    #[test]
    fn redacted_spec_hides_every_secret() {
        let v = redacted_spec(&secret_spec());
        let text = v.to_string();
        for raw in [
            "url-secret-1",
            "pw-secret-2",
            "s3-secret-3",
            "gcs-secret-4",
            "az-secret-5",
        ] {
            assert!(
                !text.contains(raw),
                "a secret leaked into the redacted spec"
            );
        }
        assert_eq!(
            v["connection_url"],
            "postgresql://bob:<redacted>@db.internal:5432/sales"
        );
        assert_eq!(v["password"], REDACTED);
        assert_eq!(v["storage"]["s3"]["secret_access_key"], REDACTED);
        assert_eq!(v["storage"]["s3"]["access_key_id"], "AKIA");
        assert_eq!(v["storage"]["gcs"]["service_account_path"], REDACTED);
        assert_eq!(v["storage"]["azure"]["access_key"], REDACTED);
        assert_eq!(v["user"], "bob");
        // No secret: nothing to hide, and no placeholder appears.
        let plain = redacted_spec(&spec(serde_json::json!({
            "name": "p", "type": "postgresql", "connection_url": "postgresql://bob@h/db"
        })));
        assert_eq!(plain["connection_url"], "postgresql://bob@h/db");
        assert!(plain["password"].is_null());
        // libpq URIs also take the password as a query parameter.
        let query = redacted_spec(&spec(serde_json::json!({
            "name": "p", "type": "postgresql",
            "connection_url":
                "postgresql://bob:ui-secret-7@db/sales?sslmode=disable&application_name=x&password=q-secret-6"
        })));
        let text = query.to_string();
        assert!(!text.contains("q-secret-6") && !text.contains("ui-secret-7"));
        assert_eq!(
            query["connection_url"],
            "postgresql://bob:<redacted>@db/sales?sslmode=disable&application_name=x&password=<redacted>"
        );
        let only = redacted_spec(&spec(serde_json::json!({
            "name": "p", "type": "postgresql",
            "connection_url": "postgresql://bob@db/sales?password=q-secret-6"
        })));
        assert_eq!(
            only["connection_url"],
            "postgresql://bob@db/sales?password=<redacted>"
        );
    }

    /// tokio-postgres percent-decodes query keys, so `pass%77ord=` is a
    /// working password: it is redacted, found as a placeholder, filled
    /// back from the stored spec, and ignored by the destination check.
    #[test]
    fn percent_encoded_password_key_is_a_secret() {
        let stored = spec(serde_json::json!({
            "name": "p", "type": "postgresql",
            "connection_url": "postgresql://bob@db/sales?sslmode=disable&pass%77ord=enc-secret-8"
        }));
        let redacted = redacted_spec(&stored);
        assert!(!redacted.to_string().contains("enc-secret-8"));
        assert_eq!(
            redacted["connection_url"],
            "postgresql://bob@db/sales?sslmode=disable&pass%77ord=<redacted>"
        );
        // Keys are case-sensitive, as in tokio-postgres, which refuses the
        // unknown `PASSWORD`: a URL it refuses is hidden whole.
        let upper = redacted_spec(&spec(serde_json::json!({
            "name": "p", "type": "postgresql",
            "connection_url": "postgresql://bob@db/sales?pass%77ord=enc-secret-8&PASS%57ORD=x"
        })));
        assert_eq!(upper["connection_url"], "postgresql://<redacted>");
        let mut round_trip: CatalogConfig = serde_json::from_value(redacted).unwrap();
        assert_eq!(
            redacted_secrets(&round_trip),
            vec!["connection_url password"]
        );
        assert!(same_destination(&round_trip, &stored));
        fill_redacted(&mut round_trip, &stored);
        assert!(redacted_secrets(&round_trip).is_empty());
        assert_eq!(
            round_trip.connection_url.as_ref().unwrap().0,
            stored.connection_url.as_ref().unwrap().0
        );
        assert!(arneb_postgresql::is_password_key(
            "%70%61%73%73%77%6F%72%64"
        ));
        assert!(!arneb_postgresql::is_password_key("password%"));
        assert!(!arneb_postgresql::is_password_key("passwor"));
    }

    /// tokio-postgres takes the credentials up to the first `@`, so an
    /// unencoded `/`, `?` or `#` in the password is still the password
    /// (and a `#` in a query value is part of it). Such a userinfo puts
    /// the `@` past the authority, so the whole URL after the scheme is
    /// hidden (validation refuses it); a `#` in a query value is redacted
    /// in place and round-trips.
    #[test]
    fn password_with_url_delimiters_is_redacted() {
        use std::str::FromStr;
        for (url, redacted) in [
            (
                "postgresql://app:pa/ss@db:5432/x",
                "postgresql://<redacted>",
            ),
            (
                "postgresql://app:pa?ss@db:5432/x",
                "postgresql://<redacted>",
            ),
            (
                "postgresql://app:pa#ss@db:5432/x",
                "postgresql://<redacted>",
            ),
            (
                "postgres://app:a/b?c#d:e@db/x?sslmode=disable",
                "postgres://<redacted>",
            ),
            (
                "postgresql://app@db/x?sslmode=disable&password=pa#ss",
                "postgresql://app@db/x?sslmode=disable&password=<redacted>",
            ),
            (
                "postgresql://app:pa?password=no@db/x?password=q/s#t",
                "postgresql://<redacted>",
            ),
        ] {
            let driver = tokio_postgres::Config::from_str(url).unwrap();
            let password = String::from_utf8(driver.get_password().unwrap().to_vec()).unwrap();
            let stored = spec(serde_json::json!({
                "name": "p", "type": "postgresql", "connection_url": url
            }));
            let shown = redacted_spec(&stored);
            assert_eq!(shown["connection_url"], redacted, "{url}");
            assert!(
                !shown.to_string().contains(&password),
                "the driver's password leaked for {url}"
            );
            let mut back: CatalogConfig = serde_json::from_value(shown).unwrap();
            assert_eq!(redacted_secrets(&back), vec!["connection_url password"]);
            if redacted.ends_with("://<redacted>") {
                assert!(validate_spec(&stored).is_err(), "{url}");
                continue;
            }
            assert!(same_destination(&back, &stored));
            fill_redacted(&mut back, &stored);
            assert_eq!(back.connection_url.as_ref().unwrap().0, url);
        }
    }

    /// Without a cluster secret no served spec may carry a secret, the
    /// global `[storage]` keys a hive spec is served with included.
    #[test]
    fn exposure_check_refuses_secrets_over_unauthenticated_flight() {
        let manager = Arc::new(CatalogManager::new("memory", "default"));
        let storage: StorageConfig = serde_json::from_value(serde_json::json!({
            "s3": {"region": "us-east-1", "secret_access_key": "global-s3-secret"}
        }))
        .unwrap();
        let live = LiveCatalogs::with_test_builder_and_storage(
            manager,
            Arc::new(ConnectorRegistry::new()),
            storage,
            Box::new(|_| Ok(fake_built())),
        );
        let pg = spec(serde_json::json!({
            "name": "p", "type": "postgresql", "connection_url": "postgresql://u@h/db"
        }));
        let mut pg_pw = pg.clone();
        pg_pw.password = Some(RedactedString("pw".into()));
        let pg_url = spec(serde_json::json!({
            "name": "p", "type": "postgresql", "connection_url": "postgresql://u:p/w@h/db"
        }));
        // With a cluster secret everything may be served.
        for s in [&pg, &pg_pw, &pg_url, &hive("lake")] {
            assert_eq!(live.exposure_check(s), Ok(()));
        }
        live.set_unauthenticated_flight(true);
        assert_eq!(live.exposure_check(&pg), Ok(()));
        assert_eq!(live.exposure_check(&pg_pw), Err(vec!["password"]));
        assert_eq!(
            live.exposure_check(&pg_url),
            Err(vec!["connection_url password"])
        );
        assert_eq!(
            live.exposure_check(&hive("lake")),
            Err(vec!["storage.s3.secret_access_key"]),
            "the global [storage] key is served with every hive spec"
        );
        // Round 4 follow-up: a URL that fails validation counts as a
        // secret whole, even on a hive spec, where nothing validates it.
        for stray in [
            serde_json::json!({"name": "k", "type": "postgresql",
                "connection_url": "host=db password=kw-secret"}),
            serde_json::json!({"name": "h", "type": "hive", "metastore_uri": "h:9083",
                "connection_url": "host=db password=kw-secret"}),
        ] {
            let stray = spec(stray);
            assert_eq!(secret_fields(&stray), vec!["connection_url password"]);
        }
        let gcs_only = spec(serde_json::json!({
            "name": "g", "type": "postgresql", "connection_url": "postgresql://u@h/db",
            "storage": {"gcs": {"service_account_path": "/keys/sa.json"}}
        }));
        assert_eq!(live.exposure_check(&gcs_only), Ok(()));

        let (lake, pg) = (hive("lake"), pg_pw);
        assert_eq!(
            effective_secrets(&live.global_storage, &[lake, pg]),
            vec![
                "catalog 'lake': storage.s3.secret_access_key",
                "catalog 'p': password"
            ]
        );
        assert_eq!(secret_fields(&secret_spec()).len(), 4);
    }

    /// Round 5: a URL that fails validation counts as a secret only when
    /// it may hold a password; a typo, an uppercase scheme or a stray `&`
    /// with no password is a validation failure, not a secret. Either way
    /// the refused URL is still redacted whole.
    #[test]
    fn a_refused_url_is_a_secret_only_when_it_may_hold_a_password() {
        let pg = |url: &str| {
            spec(serde_json::json!({"name": "p", "type": "postgresql", "connection_url": url}))
        };
        for url in [
            "postgresql://db/x?sslmod=require",
            "POSTGRESQL://db/x",
            "postgresql://db/x?sslmode=require&&",
            "postgresql://u@db/x?sslmod=require",
            // Round 5 follow-up: an `@` in a query value is no userinfo,
            // whether a port or another `:` comes before it.
            "postgresql://db:5432/x?user=a@b",
            "postgresql://db/x?sslmod=require&application_name=a:b@c",
            "postgresql://[::1]:5432/x?user=a@b",
        ] {
            let s = pg(url);
            assert!(validate_spec(&s).is_err(), "{url}");
            assert!(secret_fields(&s).is_empty(), "{url}");
            let shown = redacted_spec(&s)["connection_url"]
                .as_str()
                .unwrap()
                .to_owned();
            assert!(
                shown.eq_ignore_ascii_case("postgresql://<redacted>"),
                "{shown}"
            );
        }
        for url in [
            "host=db password=kw-secret",
            "host=db PASSWORD=kw-secret",
            "host=db sslrootcert=file:///ca.crt password=kw-secret",
            "postgresql://db/x?sslmod=require&pass%77ord=Qz7",
            "postgresql://db/x?sslmod=require&password=Qz7",
            "postgresql://u:Qz7@db/x?sslmod=require",
            "postgresql://u:p@Qz7@db/x",
            "postgresql:/u:Qz7@db/x",
            "postgresql://u:p@db/x?sslmod=bad",
            "postgresql://db/x?sslmod=bad&password=x",
            "postgresql://u:p/w@db/x",
            "user:pass@host/db",
            // Round 6: a valueless parameter before the password, an
            // all-digit password with a raw `/`, an uppercase key.
            "postgresql://db/x?sslmode&password=hunter2",
            "postgresql://app:1234/56@db/x",
            "postgresql://db/x?PASSWORD=hunter2",
            "postgresql://db/x?sslmode=require&sslpassword=hunter2",
            "postgresql://app:1234?56@db/x",
            "postgresql://app:12?user=x@db/x",
            "postgresql://app:12/x?y=z@db",
            "postgresql://[ab:cd]@db/x?sslmod=bad",
            // Round 7: `password` inside a query value or in the fragment.
            // The driver would not send it, but it is plainly meant as one,
            // so the whole text after `?` or `#` is read the way a keyword
            // string is; a value that merely says `password` costs the same
            // small false positive as there.
            "postgresql://db/x?sslmode=require password=hunter2",
            "postgresql://db/x?sslmode=bad#password=hunter2",
            "postgresql://db/x?sslmod=require&note=password",
        ] {
            let s = pg(url);
            assert!(validate_spec(&s).is_err(), "{url}");
            assert_eq!(secret_fields(&s), vec!["connection_url password"], "{url}");
            // Logged or served, the refused URL keeps only its scheme.
            let shown = if url.starts_with("postgresql://") {
                "postgresql://<redacted>"
            } else {
                REDACTED
            };
            assert_eq!(redacted_spec(&s)["connection_url"], shown, "{url}");
        }
    }

    /// M2: an unencoded `@` in a query value makes the driver read the
    /// rest as the host; the query password is still redacted and found as
    /// a secret, and validation refuses the URL without echoing it.
    #[test]
    fn query_password_after_an_unencoded_at_is_redacted_and_refused() {
        for (url, parts) in [
            (
                "postgresql://db.internal:5432/sales?user=admin@srv&password=S3cret",
                &["S3cret"][..],
            ),
            (
                "postgresql://db/sales?user=admin@srv&password=S3cret",
                &["S3cret"],
            ),
            // A port or an IPv6 host: the driver would take `9zK` as the
            // host (round 3).
            (
                "postgresql://db.internal:5432/sales?user=app&password=Xy@9zK",
                &["Xy", "9zK"],
            ),
            ("postgresql://[::1]:5432/db?password=Xy@9zK", &["Xy", "9zK"]),
            // An unencoded `@` inside the authority: the driver's host holds
            // the password's tail (round 3, I3).
            ("postgresql://u:p@Qz7@db/x", &["Qz7"]),
            ("postgresql://u:p@Qz7,h2@db/x", &["Qz7"]),
        ] {
            let s = spec(serde_json::json!({
                "name": "p", "type": "postgresql", "connection_url": url
            }));
            let shown = redacted_spec(&s);
            assert_eq!(shown["connection_url"], "postgresql://<redacted>", "{url}");
            assert_eq!(secret_fields(&s), vec!["connection_url password"]);
            let e = validate_spec(&s).unwrap_err();
            assert!(e.contains("%40"), "{e}");
            // A GET → PUT round trip of the redacted form is refused.
            let back: CatalogConfig = serde_json::from_value(shown.clone()).unwrap();
            assert_eq!(redacted_secrets(&back), vec!["connection_url password"]);
            let pg = s.postgres_config().unwrap();
            assert_eq!(pg.display_target(), "<invalid connection_url>");
            // Nor does building it log or return any part of the password.
            let live = LiveCatalogs::new(
                Arc::new(CatalogManager::new("memory", "default")),
                Arc::new(ConnectorRegistry::new()),
                StorageConfig::default(),
            );
            let (err, logs) = capture_logs(|| {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap()
                    .block_on(live.build(&s))
                    .unwrap_err()
            });
            for part in parts {
                for shown in [
                    &e,
                    &shown.to_string(),
                    &format!("{pg:?}"),
                    &format!("{s:?}"),
                    &err.to_string(),
                    &logs,
                ] {
                    assert!(!shown.contains(part), "{url}: {part} in {shown}");
                }
            }
        }
    }

    /// Runs `f` and returns what it logged.
    fn capture_logs<R>(f: impl FnOnce() -> R) -> (R, String) {
        #[derive(Clone, Default)]
        struct Buf(Arc<std::sync::Mutex<Vec<u8>>>);
        impl std::io::Write for Buf {
            fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(b);
                Ok(b.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        // A global subscriber interested in everything, so a callsite is
        // never cached as disabled by a test on another thread.
        static GLOBAL: std::sync::Once = std::sync::Once::new();
        GLOBAL.call_once(|| {
            let _ = tracing::subscriber::set_global_default(
                tracing_subscriber::fmt()
                    .with_writer(std::io::sink)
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

    /// M6: a URL that sets `password=` twice is refused, so a GET → PUT
    /// round trip cannot change which one the driver uses. Since round 4
    /// the password must be the last parameter, which covers it, and the
    /// refused URL is hidden whole.
    #[test]
    fn duplicate_query_passwords_are_refused() {
        let s = spec(serde_json::json!({
            "name": "p", "type": "postgresql",
            "connection_url": "postgresql://u@db/x?password=a1&sslmode=disable&pass%77ord=b2"
        }));
        let e = validate_spec(&s).unwrap_err();
        assert!(e.contains("last one") && !e.contains("a1"), "{e}");
        let shown = redacted_spec(&s);
        assert_eq!(shown["connection_url"], "postgresql://<redacted>");
    }

    /// Round 4: a raw `&` in a query password would turn its tail into a
    /// real driver parameter (a host sent to DNS). Such a URL is refused,
    /// and shown with nothing after the scheme.
    #[test]
    fn a_query_password_with_a_raw_ampersand_is_refused_and_hidden() {
        for url in [
            "postgresql://db/x?password=Xy&host=9zK",
            "postgresql://db/x?sslmode=disable&password=Xy&dbname=9zK",
            "postgresql://u@db/x?pass%77ord=Xy&options=9zK",
        ] {
            let s = spec(serde_json::json!({
                "name": "p", "type": "postgresql", "connection_url": url
            }));
            let e = validate_spec(&s).unwrap_err();
            assert!(!e.contains("Xy") && !e.contains("9zK"), "{e}");
            let shown = redacted_spec(&s);
            assert_eq!(shown["connection_url"], "postgresql://<redacted>", "{url}");
            assert!(!shown.to_string().contains("9zK"), "{shown}");
        }
        let encoded = spec(serde_json::json!({
            "name": "p", "type": "postgresql",
            "connection_url": "postgresql://db/x?sslmode=disable&password=Xy%26host%3D9zK"
        }));
        validate_spec(&encoded).unwrap();
        assert_eq!(
            redacted_spec(&encoded)["connection_url"],
            "postgresql://db/x?sslmode=disable&password=<redacted>"
        );
    }

    #[test]
    fn catalog_config_debug_hides_every_secret() {
        let mut s = secret_spec();
        s.connection_url = None; // `RedactedString` already hides the URL
        let shown = format!("{s:?}");
        for raw in ["pw-secret-2", "s3-secret-3", "gcs-secret-4", "az-secret-5"] {
            assert!(!shown.contains(raw), "a secret leaked into Debug");
        }
        let shown = format!("{:?}", secret_spec());
        assert!(!shown.contains("url-secret-1"));
        assert!(shown.contains("AKIA"), "non-secret fields still show");
    }

    #[test]
    fn fill_redacted_restores_stored_secrets() {
        let stored = secret_spec();
        let mut round_trip: CatalogConfig = serde_json::from_value(redacted_spec(&stored)).unwrap();
        fill_redacted(&mut round_trip, &stored);
        assert_eq!(
            serde_json::to_value(&round_trip).unwrap(),
            serde_json::to_value(&stored).unwrap(),
            "a GET body sent back unchanged keeps every stored secret"
        );

        // A new secret wins; a redacted one the stored spec lacks is cleared.
        let mut changed: CatalogConfig = serde_json::from_value(serde_json::json!({
            "name": "p",
            "type": "postgresql",
            "connection_url": "postgresql://bob:<redacted>@other:5432/sales",
            "password": "new-password"
        }))
        .unwrap();
        fill_redacted(&mut changed, &stored);
        assert_eq!(
            changed.connection_url.as_ref().unwrap().0,
            "postgresql://bob:url-secret-1@other:5432/sales"
        );
        assert_eq!(changed.password.as_ref().unwrap().0, "new-password");
        let mut orphan: CatalogConfig = serde_json::from_value(serde_json::json!({
            "name": "p", "type": "postgresql",
            "connection_url": "postgresql://bob:<redacted>@h/db",
            "password": "<redacted>"
        }))
        .unwrap();
        let bare = spec(serde_json::json!({
            "name": "p", "type": "postgresql", "connection_url": "postgresql://bob@h/db"
        }));
        fill_redacted(&mut orphan, &bare);
        assert_eq!(
            orphan.connection_url.as_ref().unwrap().0,
            "postgresql://bob@h/db"
        );
        assert!(orphan.password.is_none());

        // A query-parameter password round-trips, and a redacted one the
        // stored spec lacks is dropped with its separator.
        let stored_q = spec(serde_json::json!({
            "name": "p", "type": "postgresql",
            "connection_url": "postgresql://bob:ui-secret-7@db/sales?sslmode=disable&password=q-secret-6"
        }));
        let mut back: CatalogConfig = serde_json::from_value(redacted_spec(&stored_q)).unwrap();
        fill_redacted(&mut back, &stored_q);
        assert_eq!(
            back.connection_url.as_ref().unwrap().0,
            stored_q.connection_url.as_ref().unwrap().0
        );
        for (sent, kept) in [
            (
                "postgresql://bob@h/db?password=<redacted>",
                "postgresql://bob@h/db",
            ),
            (
                "postgresql://bob@h/db?password=<redacted>&sslmode=disable",
                "postgresql://bob@h/db?sslmode=disable",
            ),
            (
                "postgresql://bob@h/db?sslmode=disable&password=<redacted>",
                "postgresql://bob@h/db?sslmode=disable",
            ),
        ] {
            let mut new = spec(serde_json::json!({
                "name": "p", "type": "postgresql", "connection_url": sent
            }));
            fill_redacted(&mut new, &bare);
            assert_eq!(new.connection_url.as_ref().unwrap().0, kept);
        }
    }

    /// [`live`] whose builds succeed after the per-name delays in
    /// `delays`.
    fn slow_live(delays: &[(&str, u64)]) -> Arc<LiveCatalogs> {
        let live = LiveCatalogs::with_test_builder(
            Arc::new(CatalogManager::new("memory", "default")),
            Arc::new(ConnectorRegistry::new()),
            Box::new(|_| Ok(fake_built())),
        );
        let mut delay = live.test_build_delay.lock().unwrap();
        for (name, secs) in delays {
            delay.insert((*name).to_owned(), Duration::from_secs(*secs));
        }
        drop(delay);
        live
    }

    /// The new catalogs of a set build in parallel, and the apply lock is
    /// not held while they do.
    #[tokio::test(start_paused = true)]
    async fn builds_run_in_parallel_outside_the_apply_lock() {
        let live = slow_live(&[("a", 10), ("b", 10), ("c", 10)]);
        let started = tokio::time::Instant::now();
        let applying = tokio::spawn({
            let live = live.clone();
            async move {
                live.apply_set(1, vec![hive("a"), hive("b"), hive("c")])
                    .await
            }
        });
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert!(!applying.is_finished());
        assert!(
            live.applying.try_lock().is_ok(),
            "the apply lock is free while the catalogs build"
        );
        let report = applying.await.unwrap();
        assert!(report.applied && report.failed.is_empty());
        let took = started.elapsed();
        assert!(
            took < Duration::from_secs(15),
            "three 10 s builds took {took:?}: they did not run in parallel"
        );
        assert_eq!(live.specs().len(), 3);
        assert_eq!(live.generation(), 1);
    }

    /// A newer set is not held up behind an older set's slow build, and the
    /// older set, overtaken while it built, changes nothing.
    #[tokio::test(start_paused = true)]
    async fn a_slow_build_does_not_hold_up_a_newer_set() {
        let live = slow_live(&[("slow", 60)]);
        let older = tokio::spawn({
            let live = live.clone();
            async move { live.apply_set(1, vec![hive("slow")]).await }
        });
        tokio::time::sleep(Duration::from_secs(1)).await;
        let newer = tokio::time::timeout(
            Duration::from_secs(5),
            live.apply_set(2, vec![hive("fast")]),
        )
        .await
        .expect("the newer set applies while the older one still builds");
        assert!(newer.applied);
        assert!(!older.is_finished());
        let older = older.await.unwrap();
        assert_eq!(older, ApplyReport::default(), "overtaken: nothing applied");
        assert_eq!(live.generation(), 2);
        let names: Vec<String> = live.specs().into_iter().map(|s| s.name).collect();
        assert_eq!(names, vec!["fast"]);
    }

    /// Round 3: a pull fetched epoch 1's set just before the coordinator
    /// restarted, and its slow build finishes after the new coordinator's
    /// (epoch 2) push installed: the stale set changes nothing.
    #[tokio::test(start_paused = true)]
    async fn a_slow_set_from_an_older_epoch_never_overwrites_a_newer_one() {
        let live = slow_live(&[("slow", 10)]);
        live.note_coordinator_epoch(1);
        assert!(live.apply_remote(set(1, 4, vec![])).await.applied);
        let stale = tokio::spawn({
            let live = live.clone();
            async move {
                let slow = serde_json::to_value(hive("slow")).unwrap();
                live.apply_remote(set(1, 5, vec![slow])).await
            }
        });
        tokio::time::sleep(Duration::from_secs(1)).await;
        // The restarted coordinator pushes.
        let fast = serde_json::to_value(hive("fast")).unwrap();
        assert!(live.apply_remote(set(2, 1, vec![fast])).await.applied);
        assert_eq!(stale.await.unwrap(), ApplyReport::stale());
        assert_eq!((live.epoch(), live.generation()), (2, 1));
        let names: Vec<String> = live.specs().into_iter().map(|s| s.name).collect();
        assert_eq!(names, vec!["fast"]);
        // And a late set from the old epoch is refused outright.
        assert!(!live.apply_remote(set(1, 9, vec![])).await.applied);
    }

    /// Round 3 (M1): a push from the old coordinator delivered after the
    /// new one's heartbeat or push is refused and leaves the newer epoch in
    /// place; a heartbeat names the live coordinator's epoch as is, so a
    /// coordinator whose clock went back is still followed.
    #[tokio::test]
    async fn a_delayed_push_from_an_older_epoch_is_refused() {
        let (live, _, _) = live();
        assert!(live.apply_remote(set(200, 3, vec![])).await.applied);
        live.heartbeat_epoch(300);
        let fast = serde_json::to_value(hive("fast")).unwrap();
        assert!(live.apply_remote(set(300, 1, vec![fast])).await.applied);
        let old = serde_json::to_value(hive("old")).unwrap();
        let report = live.apply_remote(set(200, 4, vec![old])).await;
        assert!(!report.applied && report.stale_epoch);
        assert_eq!((live.epoch(), live.generation()), (300, 1));
        assert_eq!(live.specs()[0].name, "fast");
        // A later pull from the same old epoch is refused too.
        assert!(live.apply_remote(set(200, 5, vec![])).await.stale_epoch);
        // The live coordinator restarted with a clock that went back.
        live.heartbeat_epoch(250);
        assert!(live.apply_remote(set(250, 1, vec![])).await.applied);
        assert_eq!(live.epoch(), 250);
    }

    /// Round 5: the answer to a pull is followed like a heartbeat's, so a
    /// restarted coordinator's set applies before its heartbeat was
    /// processed; an answer to a request sent before the latest one
    /// recorded (a fetch that left before the restart) never brings the
    /// old epoch back.
    #[tokio::test(start_paused = true)]
    async fn a_pull_answer_is_followed_unless_sent_before_the_latest() {
        let (live, _, _) = live();
        let before_restart = tokio::time::Instant::now();
        tokio::time::advance(Duration::from_secs(1)).await;
        live.heartbeat_epoch(100);
        assert!(live.apply_remote(set(100, 4, vec![])).await.applied);
        // Restarted at the same address; a task's pull reaches it first.
        tokio::time::advance(Duration::from_secs(1)).await;
        live.observe_epoch(200, tokio::time::Instant::now());
        assert!(live.apply_remote(set(200, 1, vec![])).await.applied);
        assert_eq!(live.version(), (200, 1));
        // The answer to a fetch sent before the restart arrives late.
        live.observe_epoch(100, before_restart);
        assert_eq!(live.current_epoch(), 200);
        let report = live.apply_remote(set(100, 5, vec![])).await;
        assert!(report.stale_epoch && !report.applied);
        assert_eq!(live.version(), (200, 1));
    }

    /// Round 4: once a heartbeat lowered the epoch (the coordinator moved to
    /// a host whose clock is behind), a delayed push from the old, larger
    /// epoch neither applies nor raises the epoch back, so pulls from the
    /// live coordinator keep applying.
    #[tokio::test]
    async fn a_push_from_a_larger_old_epoch_cannot_undo_a_heartbeat() {
        let (live, _, _) = live();
        live.heartbeat_epoch(500);
        assert!(live.apply_remote(set(500, 7, vec![])).await.applied);
        // The coordinator moved; its clock is behind.
        live.heartbeat_epoch(400);
        assert!(live.apply_remote(set(400, 1, vec![])).await.applied);
        let zombie = serde_json::to_value(hive("zombie")).unwrap();
        let report = live.apply_remote(set(500, 8, vec![zombie])).await;
        assert!(report.stale_epoch && !report.applied);
        assert_eq!(live.current_epoch(), 400);
        assert_eq!((live.epoch(), live.generation()), (400, 1));
        assert!(live.specs().is_empty());
        // The live coordinator's next change still applies.
        assert!(live.apply_remote(set(400, 2, vec![])).await.applied);
        assert_eq!(live.version(), (400, 2));
    }

    #[test]
    fn epochs_grow_with_the_start_time() {
        assert!(crate::epoch_from(1_000, u16::MAX) < crate::epoch_from(1_001, 0));
        assert_eq!(crate::epoch_from(0, 0), 1);
    }

    /// Round 4: an apply whose caller is cancelled mid-build leaves no
    /// entry in the single-flight map, and a later apply of the same set
    /// runs.
    #[tokio::test(start_paused = true)]
    async fn a_cancelled_apply_leaves_no_flight_behind() {
        let live = slow_live(&[("slow", 10)]);
        let task = tokio::spawn({
            let live = live.clone();
            async move {
                let slow = serde_json::to_value(hive("slow")).unwrap();
                live.apply_remote(set(1, 1, vec![slow])).await
            }
        });
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(live.apply_flights.lock().unwrap().len(), 1);
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert!(live.apply_flights.lock().unwrap().is_empty());
        let slow = serde_json::to_value(hive("slow")).unwrap();
        assert!(live.apply_remote(set(1, 1, vec![slow])).await.applied);
        assert!(live.apply_flights.lock().unwrap().is_empty());
    }

    /// Round 5: a pull whose callers are all cancelled leaves no shared
    /// fetch behind, so a later pull fetches afresh instead of joining the
    /// old fetch; a caller cancelled while another still waits keeps it.
    #[tokio::test(start_paused = true)]
    async fn a_cancelled_pull_leaves_no_fetch_behind() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let (live, _, _) = live();
        let fetches = Arc::new(AtomicUsize::new(0));
        let n = fetches.clone();
        let puller = CatalogPuller::new(live, move || {
            n.fetch_add(1, Ordering::SeqCst);
            Box::pin(async {
                tokio::time::sleep(Duration::from_secs(10)).await;
                Ok(())
            })
        });
        let spawn = || {
            let p = puller.clone();
            tokio::spawn(async move { p.pull().await })
        };
        let task = spawn();
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(puller.inner.in_flight.lock().unwrap().is_some());
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert!(puller.inner.in_flight.lock().unwrap().is_none());
        // Two callers share a fetch; cancelling one keeps it for the other.
        let (first, second) = (spawn(), spawn());
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(fetches.load(Ordering::SeqCst), 2, "a fresh fetch");
        first.abort();
        assert!(first.await.unwrap_err().is_cancelled());
        assert!(puller.inner.in_flight.lock().unwrap().is_some());
        assert_eq!(second.await.unwrap(), Ok(()));
        assert!(puller.inner.in_flight.lock().unwrap().is_none());
        assert_eq!(fetches.load(Ordering::SeqCst), 2, "joined, not refetched");
    }

    /// Round 3: a push and a pull of the same `(epoch, generation)` that
    /// overlap build each changed catalog once and report the same result.
    #[tokio::test(start_paused = true)]
    async fn overlapping_applies_of_one_set_build_once() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let builds = Arc::new(AtomicUsize::new(0));
        let n = builds.clone();
        let live = LiveCatalogs::with_test_builder(
            Arc::new(CatalogManager::new("memory", "default")),
            Arc::new(ConnectorRegistry::new()),
            Box::new(move |_| {
                n.fetch_add(1, Ordering::SeqCst);
                Ok(fake_built())
            }),
        );
        live.test_build_delay
            .lock()
            .unwrap()
            .insert("a".into(), Duration::from_secs(5));
        let changed = || set(7, 2, vec![serde_json::to_value(hive("a")).unwrap()]);
        let (push, pull) = tokio::join!(live.apply_remote(changed()), live.apply_remote(changed()));
        assert!(push.applied && pull.applied);
        assert_eq!(builds.load(Ordering::SeqCst), 1, "one build of a");
        assert_eq!(live.generation(), 2);
        // A later apply of the same set is stale, as before.
        assert!(!live.apply_remote(changed()).await.applied);
        assert_eq!(builds.load(Ordering::SeqCst), 1);
    }

    /// Round 3 (R1): a stored URL that validation refuses and that has no
    /// `://` (a libpq keyword string, a one-slash typo) is hidden whole,
    /// and the redacted form is a placeholder a PUT cannot store.
    #[test]
    fn a_refused_url_without_a_scheme_separator_is_hidden_whole() {
        for url in [
            "host=db.internal user=app password=hunter2 dbname=sales",
            "postgresql:/db?password=hunter2",
            "hunter2",
            // Round 4: a `://` inside a value is no scheme.
            "host=db user=app password=hunter2 sslrootcert=file:///etc/ca.pem",
            "password=hunter2 host=db sslrootcert=file:///etc/ca.pem",
            "mysql://app:hunter2@db/x",
        ] {
            let s = spec(serde_json::json!({
                "name": "p", "type": "postgresql", "connection_url": url
            }));
            let shown = redacted_spec(&s);
            assert_eq!(shown["connection_url"], REDACTED, "{url}");
            assert!(!shown.to_string().contains("hunter2"), "{shown}");
            assert!(!format!("{s:?}").contains("hunter2"));
            let e = validate_spec(&s).unwrap_err();
            assert!(!e.contains("hunter2"), "{e}");
            let back: CatalogConfig = serde_json::from_value(shown).unwrap();
            assert_eq!(redacted_secrets(&back), vec!["connection_url password"]);
        }
    }

    /// Round 4: a refused URL keeps only a leading `postgresql://` or
    /// `postgres://` (any case), never text before a `://` in its password.
    #[test]
    fn a_refused_url_keeps_only_a_leading_postgres_scheme() {
        for (url, shown_as) in [
            ("postgresql://u:p@hunter2@db/x", "postgresql://<redacted>"),
            ("POSTGRES://u:hunter2@db/x", "POSTGRES://<redacted>"),
            (
                "postgresql://db/x?password=hunter2://y@z",
                "postgresql://<redacted>",
            ),
            ("hunter2://x@db/y", REDACTED),
            ("u:hunter2://@db", REDACTED),
        ] {
            let s = spec(serde_json::json!({
                "name": "p", "type": "postgresql", "connection_url": url
            }));
            assert!(validate_spec(&s).is_err(), "{url}");
            let shown = redacted_spec(&s);
            assert_eq!(shown["connection_url"], shown_as, "{url}");
            assert!(!shown.to_string().contains("hunter2"), "{shown}");
            let back: CatalogConfig = serde_json::from_value(shown).unwrap();
            assert_eq!(redacted_secrets(&back), vec!["connection_url password"]);
        }
    }

    /// Round 3 (I2): a snapshot taken while commits run never pairs one
    /// generation's specs with another's version.
    #[test]
    fn a_snapshot_is_never_torn_by_a_commit() {
        let (live, _, _) = live();
        live.set_epoch(3);
        let uri = |g: u64| format!("h{g}:9083");
        let writer = std::thread::spawn({
            let live = live.clone();
            move || {
                for g in 1..=3000u64 {
                    let mut spec = hive("a");
                    spec.metastore_uri = Some(uri(g));
                    live.commit(g, vec![(spec, fake_built())], &[]);
                }
            }
        });
        let mut checked = 0;
        while !writer.is_finished() {
            let set = live.snapshot();
            if let Some(spec) = set.catalogs.first() {
                assert_eq!(
                    spec["metastore_uri"],
                    uri(set.generation),
                    "specs of another generation"
                );
                assert_eq!(set.epoch, 3);
                checked += 1;
            }
        }
        writer.join().unwrap();
        assert!(checked > 0);
    }

    /// Round 4: a worker's tag carries the coordinator's fingerprint of
    /// each catalog after the set crossed the wire, even when the
    /// coordinator merged its global `[storage]` in and the worker has a
    /// `[storage]` of its own; an unchanged catalog keeps its fingerprint
    /// across generations, a changed one gets a new one.
    #[tokio::test]
    async fn worker_and_coordinator_agree_on_each_catalog_fingerprint() {
        let storage = |region: &str| -> StorageConfig {
            serde_json::from_value(serde_json::json!({"s3": {"region": region}})).unwrap()
        };
        let coordinator_registry = Arc::new(ConnectorRegistry::new());
        let coordinator = LiveCatalogs::with_test_builder_and_storage(
            Arc::new(CatalogManager::new("lake", "tpch")),
            coordinator_registry.clone(),
            storage("us-east-1"),
            Box::new(|_| Ok(fake_built())),
        );
        coordinator.set_epoch(4);
        let pg = spec(serde_json::json!({
            "name": "pg", "type": "postgresql", "connection_url": "postgresql://u@h/db"
        }));
        coordinator.commit(
            1,
            vec![(hive("lake"), fake_built()), (pg, fake_built())],
            &[],
        );
        let worker_registry = Arc::new(ConnectorRegistry::new());
        let worker = LiveCatalogs::with_test_builder_and_storage(
            Arc::new(CatalogManager::new("memory", "default")),
            worker_registry.clone(),
            storage("eu-west-1"),
            Box::new(|_| Ok(fake_built())),
        );
        let wire = arneb_rpc::CatalogSet::decode(&coordinator.snapshot().encode()).unwrap();
        assert!(worker.apply_remote(wire).await.applied);
        let (planned, held) = (
            coordinator_registry.version().unwrap(),
            worker_registry.version().unwrap(),
        );
        assert_eq!(planned.catalogs.len(), 2);
        assert_eq!(
            held, planned,
            "same fingerprints, epoch, generation and defaults"
        );
        assert_eq!(held.default_catalog, "lake");
        // A change to `pg` alone leaves `lake`'s fingerprint as it was.
        let pg2 = spec(serde_json::json!({
            "name": "pg", "type": "postgresql", "connection_url": "postgresql://u@h2/db"
        }));
        coordinator.commit(2, vec![(pg2, fake_built())], &[]);
        let after = coordinator_registry.version().unwrap();
        assert_eq!(after.catalog("lake"), planned.catalog("lake"));
        assert_ne!(after.catalog("pg"), planned.catalog("pg"));
    }

    /// Every change moves the registry's `(epoch, generation)` tag in the
    /// same swap as the connectors, so a pinned copy names the set it holds.
    #[tokio::test]
    async fn the_registry_tag_follows_every_change() {
        let (live, _, connectors) = live();
        live.set_epoch(5);
        assert_eq!(eg(connectors.version()), Some((5, 0)));
        live.commit(3, vec![(hive("a"), fake_built())], &[]);
        assert_eq!(eg(connectors.version()), Some((5, 3)));
        let (pinned, _) = connectors.pinned(|| ());
        live.commit(4, Vec::new(), &["a".to_owned()]);
        assert_eq!(eg(connectors.version()), Some((5, 4)));
        assert!(connectors.get("a").is_none());
        assert_eq!(eg(pinned.version()), Some((5, 3)));
        assert!(pinned.get("a").is_some());
        assert!(live.apply_set(6, vec![hive("b")]).await.applied);
        assert_eq!(eg(connectors.version()), Some((5, 6)));
        assert_eq!(live.version(), (5, 6));
    }

    /// Two applies of sets that differ in one catalog: the one that swaps
    /// second rebuilds what the first changed under it.
    #[tokio::test(start_paused = true)]
    async fn an_apply_rebuilds_what_another_swapped_in_meanwhile() {
        let live = slow_live(&[("b", 30)]);
        live.install(hive("a"), fake_built());
        live.note_coordinator_epoch(7);
        // Generations 2 and 1 of epoch 7: both newer than the held 0.
        let mut changed_a = hive("a");
        changed_a.metastore_uri = Some("10.0.0.2:9083".into());
        let slow = tokio::spawn({
            let live = live.clone();
            async move {
                live.apply_remote(arneb_rpc::CatalogSet {
                    epoch: 7,
                    generation: 2,
                    catalogs: vec![
                        serde_json::to_value(hive("a")).unwrap(),
                        serde_json::to_value(hive("b")).unwrap(),
                    ],
                    default_catalog: None,
                    default_schema: None,
                })
                .await
            }
        });
        tokio::time::sleep(Duration::from_secs(1)).await;
        // The older generation swaps in first and changes a.
        live.apply_remote(arneb_rpc::CatalogSet {
            epoch: 7,
            generation: 1,
            catalogs: vec![serde_json::to_value(&changed_a).unwrap()],
            default_catalog: None,
            default_schema: None,
        })
        .await;
        assert_eq!((live.epoch(), live.generation()), (7, 1));
        let report = slow.await.unwrap();
        assert!(report.applied);
        assert_eq!((live.epoch(), live.generation()), (7, 2));
        let specs = live.specs();
        assert_eq!(specs.len(), 2);
        assert!(
            same_spec(&specs[0], &hive("a")),
            "a is the newer set's again"
        );
    }

    #[tokio::test]
    async fn apply_set_ignores_an_older_generation() {
        let (live, manager, _) = live();
        live.install(hive("lake"), fake_built());
        live.set_generation(5);
        for older in [5, 4, 0] {
            let report = live.apply_set(older, vec![]).await;
            assert_eq!(report, ApplyReport::default());
        }
        assert_eq!(live.generation(), 5);
        assert!(manager.catalog("lake").is_some(), "nothing was removed");
        assert_eq!(live.specs().len(), 1);
    }

    #[tokio::test]
    async fn apply_set_removes_catalogs_not_in_the_set() {
        let (live, manager, connectors) = live();
        live.install(hive("stale"), fake_built());
        live.set_generation(1);
        let pg = spec(serde_json::json!({
            "name": "pg",
            "type": "postgresql",
            "connection_url": format!("postgresql://u@127.0.0.1:{}/db", closed_port()),
            "connect_timeout_secs": 2
        }));
        let report = live.apply_set(2, vec![pg]).await;
        assert!(report.applied);
        assert_eq!(report.failed.len(), 1, "{report:?}");
        assert_eq!(report.failed[0].0, "pg");
        assert_eq!(live.generation(), 2, "the generation still advances");
        assert!(manager.catalog("stale").is_none());
        assert!(connectors.get("stale").is_none());
        assert!(manager.catalog("pg").is_none());
        assert!(live.specs().is_empty());
        assert!(!live.remove("stale"), "already gone");
    }

    #[tokio::test]
    async fn apply_set_keeps_an_unchanged_catalog_without_rebuilding() {
        let (live, manager, _) = live();
        // Its metastore does not exist, so a rebuild would fail.
        live.install(hive("lake"), fake_built());
        let report = live.apply_set(1, vec![hive("lake")]).await;
        assert_eq!(
            report,
            ApplyReport {
                applied: true,
                ..Default::default()
            }
        );
        assert!(manager.catalog("lake").is_some());
    }

    #[tokio::test]
    async fn build_refuses_an_unsupported_type_and_a_hive_spec_without_uri() {
        let (live, _, _) = live();
        let mysql = spec(serde_json::json!({"name": "m", "type": "mysql"}));
        assert!(matches!(
            live.build(&mysql).await,
            Err(CatalogBuildError::Invalid(_))
        ));
        let no_uri = spec(serde_json::json!({"name": "h", "type": "hive"}));
        assert!(matches!(
            live.build(&no_uri).await,
            Err(CatalogBuildError::Invalid(_))
        ));
    }

    #[tokio::test]
    async fn install_and_remove_touch_only_managed_catalogs() {
        let (live, manager, connectors) = live();
        manager.register_catalog("memory", Arc::new(MemoryCatalog::new()));
        assert!(!live.remove("memory"));
        assert!(manager.catalog("memory").is_some());
        live.install(hive("lake"), fake_built());
        assert!(connectors.get("lake").is_some());
        assert!(live.remove("lake"));
        assert!(manager.catalog("lake").is_none());
        assert!(connectors.get("lake").is_none());
    }

    /// A `mysql` spec: its URL may not carry a password, so a valid URL is
    /// shown whole (it is the destination, not a secret) and only the
    /// `password` field is redacted; a refused URL keeps only `mysql://`.
    #[test]
    fn mysql_specs_validate_and_redact() {
        let ok = spec(serde_json::json!({
            "name": "my", "type": "mysql",
            "connection_url": "mysql://app@db.internal:3306/sales", "password": "hunter2"
        }));
        assert!(validate_spec(&ok).is_ok());
        let shown = redacted_spec(&ok);
        assert_eq!(
            shown["connection_url"],
            "mysql://app@db.internal:3306/sales"
        );
        assert_eq!(shown["password"], REDACTED);
        assert_eq!(secret_fields(&ok), vec!["password"]);
        let back: CatalogConfig = serde_json::from_value(shown).unwrap();
        assert_eq!(redacted_secrets(&back), vec!["password"]);

        // A different host is a different destination.
        let moved = spec(serde_json::json!({
            "name": "my", "type": "mysql",
            "connection_url": "mysql://app@elsewhere:3306/sales", "password": "hunter2"
        }));
        assert!(!same_destination(&ok, &moved));
        // So is the same host without checking that it is the same.
        let mut verified = ok.clone();
        verified.ssl_mode = Some("verify-full".into());
        assert!(!same_destination(&verified, &ok));
        let mut other_ca = verified.clone();
        other_ca.ssl_root_cert = Some("/other-ca.pem".into());
        assert!(!same_destination(&verified, &other_ca));

        for url in [
            "mysql://app:hunter2@db/sales",
            "MYSQL://app:hunter2@db/sales",
            "mysql://db/sales?password=hunter2",
        ] {
            let s = spec(serde_json::json!({
                "name": "my", "type": "mysql", "connection_url": url
            }));
            let e = validate_spec(&s).unwrap_err();
            assert!(!e.contains("hunter2"), "{e}");
            let shown = redacted_spec(&s);
            assert!(!shown.to_string().contains("hunter2"), "{shown}");
            assert!(
                shown["connection_url"]
                    .as_str()
                    .unwrap()
                    .ends_with(REDACTED),
                "{shown}"
            );
            assert_eq!(secret_fields(&s), vec!["connection_url password"], "{url}");
            let back: CatalogConfig = serde_json::from_value(shown).unwrap();
            assert_eq!(redacted_secrets(&back), vec!["connection_url password"]);
        }
        let no_url = spec(serde_json::json!({"name": "my", "type": "mysql"}));
        assert!(validate_spec(&no_url)
            .unwrap_err()
            .contains("requires connection_url"));
    }

    /// A `sqlserver` spec: like `mysql`, its URL may not carry a password.
    #[test]
    fn sqlserver_specs_validate_and_redact() {
        let with = |url: &str| {
            spec(serde_json::json!({
                "name": "ms", "type": "sqlserver",
                "connection_url": url, "user": "app", "password": "hunter2"
            }))
        };
        let ok = with("sqlserver://db.internal:1433/sales");
        assert_eq!(validate_spec(&ok), Ok(()));
        let shown = redacted_spec(&ok);
        assert_eq!(
            shown["connection_url"],
            "sqlserver://db.internal:1433/sales"
        );
        assert_eq!(shown["password"], REDACTED);
        assert_eq!(secret_fields(&ok), vec!["password"]);
        assert!(!same_destination(&ok, &with("sqlserver://elsewhere/sales")));

        for url in [
            "sqlserver://app:hunter2@db/sales",
            "SQLSERVER://app:hunter2@db/sales",
            "sqlserver://db/sales;password=hunter2",
            "Server=db;Password=hunter2",
        ] {
            let s = with(url);
            let e = validate_spec(&s).unwrap_err();
            assert!(!e.contains("hunter2"), "{e}");
            let shown = redacted_spec(&s);
            assert!(!shown.to_string().contains("hunter2"), "{shown}");
            let kept = shown["connection_url"].as_str().unwrap();
            assert!(kept.ends_with(REDACTED), "{kept}");
        }
    }

    /// A `oracle` spec: like `mysql`, its URL may not carry a password.
    #[test]
    fn oracle_specs_validate_and_redact() {
        let with = |url: &str| {
            spec(serde_json::json!({
                "name": "ora", "type": "oracle",
                "connection_url": url, "user": "app", "password": "hunter2"
            }))
        };
        let ok = with("oracle://db.internal:1521/sales");
        assert_eq!(validate_spec(&ok), Ok(()));
        let shown = redacted_spec(&ok);
        assert_eq!(shown["connection_url"], "oracle://db.internal:1521/sales");
        assert_eq!(shown["password"], REDACTED);
        assert_eq!(secret_fields(&ok), vec!["password"]);
        assert!(!same_destination(&ok, &with("oracle://elsewhere/sales")));

        for url in [
            "oracle://app:hunter2@db/sales",
            "ORACLE://app:hunter2@db/sales",
            "oracle://db/sales?password=hunter2",
            "app/hunter2@db/sales",
        ] {
            let s = with(url);
            let e = validate_spec(&s).unwrap_err();
            assert!(!e.contains("hunter2"), "{e}");
            let shown = redacted_spec(&s);
            assert!(!shown.to_string().contains("hunter2"), "{shown}");
            let kept = shown["connection_url"].as_str().unwrap();
            assert!(kept.ends_with(REDACTED), "{kept}");
        }
    }

    /// A `clickhouse` spec: like `mysql`, its URL may not carry credentials.
    #[test]
    fn clickhouse_specs_validate_and_redact() {
        let with = |url: &str| {
            spec(serde_json::json!({
                "name": "ch", "type": "clickhouse",
                "connection_url": url, "user": "app", "password": "hunter2"
            }))
        };
        let ok = with("https://db.internal:8443");
        assert_eq!(validate_spec(&ok), Ok(()));
        let shown = redacted_spec(&ok);
        assert_eq!(shown["connection_url"], "https://db.internal:8443");
        assert_eq!(shown["password"], REDACTED);
        assert_eq!(secret_fields(&ok), vec!["password"]);
        assert!(!same_destination(&ok, &with("https://elsewhere:8443")));
        assert!(!same_destination(&ok, &with("http://db.internal:8443")));

        for url in [
            "http://app:hunter2@db:8123",
            "HTTPS://app:hunter2@db:8443",
            "https://db:8443/?password=hunter2",
        ] {
            let s = with(url);
            let e = validate_spec(&s).unwrap_err();
            assert!(!e.contains("hunter2"), "{e}");
            let shown = redacted_spec(&s);
            assert!(!shown.to_string().contains("hunter2"), "{shown}");
            let kept = shown["connection_url"].as_str().unwrap();
            assert!(kept.to_ascii_lowercase().starts_with("http"), "{kept}");
            assert!(kept.ends_with(REDACTED), "{kept}");
        }
        let no_url = spec(serde_json::json!({"name": "ch", "type": "clickhouse"}));
        assert!(validate_spec(&no_url)
            .unwrap_err()
            .contains("requires connection_url"));
    }

    /// A `mongodb` spec: options in the URL, but no credentials.
    #[test]
    fn mongodb_specs_validate_and_redact() {
        let with = |url: &str| {
            spec(serde_json::json!({
                "name": "app", "type": "mongodb", "connection_url": url,
                "user": "app", "password": "hunter2"
            }))
        };
        for url in [
            "mongodb://a:27017,b:27017/?replicaSet=rs0&tls=true",
            "mongodb+srv://cluster.example.net/?authMechanism=SCRAM-SHA-256",
        ] {
            let ok = with(url);
            assert_eq!(validate_spec(&ok), Ok(()), "{url}");
            let shown = redacted_spec(&ok);
            assert_eq!(shown["connection_url"], url);
            assert_eq!(shown["password"], REDACTED);
            assert_eq!(secret_fields(&ok), vec!["password"]);
            assert!(!same_destination(&ok, &with("mongodb://evil:27017")));
        }
        for (url, wanted) in [
            (
                "mongodb://app:hunter2@a:27017",
                format!("mongodb://{REDACTED}"),
            ),
            (
                "mongodb+srv://app:hunter2@a",
                format!("mongodb+srv://{REDACTED}"),
            ),
            (
                "mongodb://a/?tlsCertificateKeyFilePassword=hunter2",
                format!("mongodb://{REDACTED}"),
            ),
        ] {
            let s = with(url);
            let e = validate_spec(&s).unwrap_err();
            assert!(!e.contains("hunter2"), "{e}");
            assert_eq!(redacted_spec(&s)["connection_url"], wanted);
        }
    }

    /// A `kafka` spec: several servers, and no credentials in the URL.
    #[test]
    fn kafka_specs_validate_and_redact() {
        let with = |url: &str, mechanism: &str| {
            spec(serde_json::json!({
                "name": "events", "type": "kafka", "connection_url": url,
                "user": "app", "password": "hunter2", "sasl_mechanism": mechanism
            }))
        };
        let scram = "SCRAM-SHA-256";
        let ok = with("kafka://a:9092,b:9092", scram);
        assert_eq!(validate_spec(&ok), Ok(()));
        let shown = redacted_spec(&ok);
        assert_eq!(shown["connection_url"], "kafka://a:9092,b:9092");
        assert_eq!(shown["password"], REDACTED);
        assert_eq!(secret_fields(&ok), vec!["password"]);
        assert!(!same_destination(
            &ok,
            &with("kafka://a:9092,evil:9092", scram)
        ));
        // PLAIN would show the stored password to whoever answers.
        assert!(!same_destination(
            &ok,
            &with("kafka://a:9092,b:9092", "PLAIN")
        ));

        for url in ["kafka://app:hunter2@a:9092", "a:9092,app:hunter2@b:9092"] {
            let s = with(url, scram);
            let e = validate_spec(&s).unwrap_err();
            assert!(!e.contains("hunter2"), "{e}");
            let shown = redacted_spec(&s);
            assert!(!shown.to_string().contains("hunter2"), "{shown}");
        }
        let on_mysql = spec(serde_json::json!({
            "name": "my", "type": "mysql", "connection_url": "mysql://h", "sasl_mechanism": "PLAIN"
        }));
        assert!(validate_spec(&on_mysql)
            .unwrap_err()
            .contains("sasl_mechanism"));
    }

    /// The schema registry's password is a secret of its own, and where it
    /// is sent to is part of the destination.
    #[test]
    fn kafka_schema_registry_passwords_are_secrets() {
        let with = |url: &str, password: &str| {
            spec(serde_json::json!({
                "name": "events", "type": "kafka", "connection_url": "kafka://a:9092",
                "schema_registry_url": url, "schema_registry_user": "reader",
                "schema_registry_password": password
            }))
        };
        let stored = with("https://registry", "hunter3");
        assert_eq!(validate_spec(&stored), Ok(()));
        assert_eq!(secret_fields(&stored), vec!["schema_registry_password"]);
        let shown = redacted_spec(&stored);
        assert_eq!(shown["schema_registry_password"], REDACTED);
        assert_eq!(shown["schema_registry_url"], "https://registry");
        let mut back = spec(shown);
        assert_eq!(redacted_secrets(&back), vec!["schema_registry_password"]);
        fill_redacted(&mut back, &stored);
        assert_eq!(redacted_secrets(&back), Vec::<&str>::new());
        assert_eq!(back.schema_registry_password.unwrap().0, "hunter3");
        assert!(same_destination(&stored, &with("https://registry", "x")));
        assert!(!same_destination(&stored, &with("https://evil", "x")));
        assert!(!same_destination(&stored, &with("http://registry", "x")));

        let refused = with("https://u:hunter3@registry", "p");
        assert!(!validate_spec(&refused).unwrap_err().contains("hunter3"));
        assert!(!redacted_spec(&refused).to_string().contains("hunter3"));
        assert!(secret_fields(&refused).contains(&"schema_registry_url credentials"));
    }

    /// An `elasticsearch` or `opensearch` spec: like `clickhouse`.
    #[test]
    fn elasticsearch_specs_validate_and_redact() {
        for catalog_type in ["elasticsearch", "opensearch"] {
            let with = |url: &str| {
                spec(serde_json::json!({
                    "name": "logs", "type": catalog_type,
                    "connection_url": url, "password": "hunter2"
                }))
            };
            let ok = with("https://es.internal:9200");
            assert_eq!(validate_spec(&ok), Ok(()));
            let shown = redacted_spec(&ok);
            assert_eq!(shown["connection_url"], "https://es.internal:9200");
            assert_eq!(shown["password"], REDACTED);
            assert_eq!(secret_fields(&ok), vec!["password"]);
            assert!(!same_destination(&ok, &with("https://elsewhere:9200")));

            let bad = with("https://app:hunter2@es:9200");
            let e = validate_spec(&bad).unwrap_err();
            assert!(!e.contains("hunter2"), "{e}");
            assert_eq!(
                redacted_spec(&bad)["connection_url"],
                format!("https://{REDACTED}")
            );
            let no_url = spec(serde_json::json!({"name": "logs", "type": catalog_type}));
            assert!(validate_spec(&no_url)
                .unwrap_err()
                .contains("requires connection_url"));
        }
    }

    /// An `iceberg` spec: the OAuth2 secret (or token) is the `password`,
    /// and the places it is sent to are its destination.
    #[test]
    fn iceberg_specs_validate_and_redact() {
        let with = |extra: serde_json::Value| {
            let mut v = serde_json::json!({
                "name": "ice", "type": "iceberg", "uri": "https://catalog.example.com/api",
                "warehouse": "w", "user": "arneb", "password": "hunter2",
                "oauth2_server_uri": "https://auth.example.com/token"
            });
            for (k, val) in extra.as_object().unwrap() {
                v[k] = val.clone();
            }
            spec(v)
        };
        let ok = with(serde_json::json!({}));
        assert_eq!(validate_spec(&ok), Ok(()));
        let writable = with(serde_json::json!({"writes_enabled": true}));
        assert_eq!(validate_spec(&writable), Ok(()));
        assert_eq!(redacted_spec(&writable)["writes_enabled"], true);
        let hive_writes = spec(serde_json::json!({
            "name": "h", "type": "hive", "metastore_uri": "h:9083", "writes_enabled": true
        }));
        assert_eq!(validate_spec(&hive_writes), Ok(()));
        let mysql_writes = spec(serde_json::json!({
            "name": "m", "type": "mysql", "connection_url": "mysql://u@h/", "writes_enabled": true
        }));
        let e = validate_spec(&mysql_writes).unwrap_err();
        assert!(e.contains("writes_enabled"), "{e}");
        let shown = redacted_spec(&ok);
        assert_eq!(shown["uri"], "https://catalog.example.com/api");
        assert_eq!(shown["password"], REDACTED);
        assert_eq!(secret_fields(&ok), vec!["password"]);
        for moved in [
            serde_json::json!({"uri": "https://evil.example.com/api"}),
            serde_json::json!({"oauth2_server_uri": "https://evil.example.com/token"}),
        ] {
            assert!(!same_destination(&ok, &with(moved)));
        }
        assert!(same_destination(
            &ok,
            &with(serde_json::json!({"warehouse": "x"}))
        ));

        for bad in [
            serde_json::json!({"uri": null}),
            serde_json::json!({"uri": "thrift://h:9083"}),
            serde_json::json!({"password": null}),
        ] {
            assert!(validate_spec(&with(bad.clone())).is_err(), "{bad}");
        }
        for field in ["uri", "oauth2_server_uri"] {
            let s = with(serde_json::json!({field: "https://u:pw-31337@h/api"}));
            let e = validate_spec(&s).unwrap_err();
            let shown = redacted_spec(&s);
            assert!(!e.contains("pw-31337") && !shown.to_string().contains("pw-31337"));
            assert!(secret_fields(&s).contains(&"uri credentials"));
            let back: CatalogConfig = serde_json::from_value(shown).unwrap();
            assert!(redacted_secrets(&back).contains(&"uri credentials"));
        }
    }

    /// A worker has no `[storage]` of its own: the coordinator's goes with
    /// every catalog that reads object storage.
    #[test]
    fn served_iceberg_specs_carry_the_global_storage() {
        let global: StorageConfig = serde_json::from_value(serde_json::json!({
            "s3": {"region": "eu-west-1", "secret_access_key": "k"}
        }))
        .unwrap();
        let of = |v| effective_spec(&global, &spec(v)).storage;
        let ice = of(serde_json::json!({"name": "i", "type": "iceberg", "uri": "https://h"}));
        assert_eq!(
            ice.unwrap().s3.unwrap().region.as_deref(),
            Some("eu-west-1")
        );
        assert!(of(serde_json::json!({"name": "m", "type": "mysql"})).is_none());
    }
}
