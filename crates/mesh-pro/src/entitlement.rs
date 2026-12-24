use crate::error::AccountError;
use crate::http::ApiClient;
use crate::protocol::{DEFAULT_CACHE_TTL_SECONDS, Entitlement};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub const DEFAULT_API_BASE: &str = "https://api.crewmesh.dev";

const DEFAULT_GRACE_SECONDS: u64 = 86_400;

const CREDENTIALS_FILE: &str = "credentials.json";
const CACHE_FILE: &str = "entitlement.json";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Credentials {
    pub token: String,
    pub api_base: String,
    #[serde(default)]
    pub account_id: String,
    #[serde(default)]
    pub email: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct Cache {
    /// Which login this answer was given to. Another token, or another relay, must not use it.
    /// Empty in files from versions that did not record it, so those count for nobody.
    #[serde(default)]
    key: String,
    pro: bool,
    plan: String,
    account_id: String,
    #[serde(default)]
    email: Option<String>,
    #[serde(default)]
    notice: Option<String>,
    checked_at_unix: u64,
    valid_until_unix: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Status {
    pub logged_in: bool,
    pub account_id: Option<String>,
    pub email: Option<String>,
    pub plan: Option<String>,
    pub pro: bool,
    pub api_base: Option<String>,
    /// What the relay said when it refused the account instead of naming a plan.
    pub notice: Option<String>,
    pub cache_valid_until_unix: Option<u64>,
    /// The relay did not answer, so this is what it said last time.
    pub offline: bool,
}

impl Status {
    fn logged_out() -> Self {
        Self {
            logged_in: false,
            account_id: None,
            email: None,
            plan: None,
            pro: false,
            api_base: None,
            notice: None,
            cache_valid_until_unix: None,
            offline: false,
        }
    }
}

pub trait EntitlementApi: Send + Sync {
    fn fetch<'a>(
        &'a self,
        api_base: &'a str,
        token: &'a str,
        timeout: Duration,
    ) -> impl std::future::Future<Output = Result<Entitlement, AccountError>> + Send + 'a;
}

impl EntitlementApi for ApiClient {
    fn fetch<'a>(
        &'a self,
        api_base: &'a str,
        token: &'a str,
        timeout: Duration,
    ) -> impl std::future::Future<Output = Result<Entitlement, AccountError>> + Send + 'a {
        self.fetch_entitlement(api_base, token, timeout)
    }
}

pub struct Store {
    dir: PathBuf,
    now: Arc<dyn Fn() -> u64 + Send + Sync>,
    grace_seconds: u64,
    timeout: Duration,

    api_base_override: Option<String>,
}

impl Store {
    pub fn from_env() -> Self {
        let override_base = std::env::var("AGENT_MESH_API_BASE")
            .ok()
            .map(|value| value.trim().trim_end_matches('/').to_owned())
            .filter(|value| !value.is_empty());
        Self {
            dir: config_dir(),
            now: Arc::new(system_now),
            grace_seconds: env_u64(
                "AGENT_MESH_ENTITLEMENT_GRACE_SECONDS",
                DEFAULT_GRACE_SECONDS,
            ),
            timeout: Duration::from_millis(env_u64("AGENT_MESH_ENTITLEMENT_TIMEOUT_MS", 2_000)),
            api_base_override: override_base,
        }
    }

    pub fn new(
        dir: PathBuf,
        now: Arc<dyn Fn() -> u64 + Send + Sync>,
        grace_seconds: u64,
        timeout: Duration,
    ) -> Self {
        Self {
            dir,
            now,
            grace_seconds,
            timeout,
            api_base_override: None,
        }
    }

    pub fn load(&self) -> Option<Credentials> {
        let mut creds = self.read_credentials()?;
        creds.api_base = self.api_base(&creds);
        Some(creds)
    }

    pub async fn is_pro(&self, api: &impl EntitlementApi) -> bool {
        let Some(creds) = self.load() else {
            return false;
        };
        match self.fresh_cache(&creds, (self.now)()) {
            Some(cache) => cache.pro,
            None => self.refresh_pro(api).await.unwrap_or(false),
        }
    }

    /// `is_pro`, but the relay is asked even when the cached answer is still fresh. Fails when
    /// there is nothing to go by: the token was rejected, or the relay is unreachable and did not
    /// say Pro within the grace period.
    pub async fn refresh_pro(&self, api: &impl EntitlementApi) -> Result<bool, AccountError> {
        let Some(creds) = self.load() else {
            return Ok(false);
        };
        match self.refresh(&creds, api).await {
            Ok(cache) => Ok(cache.pro),
            Err(AccountError::Unauthorized) => Err(AccountError::Unauthorized),
            Err(err) => {
                let now = (self.now)();
                match self.cached(&creds, now) {
                    Some(cache) if cache.pro && self.within_grace(&cache, now) => Ok(true),
                    _ => Err(err),
                }
            }
        }
    }

    pub async fn login_with_token(
        &self,
        api: &impl EntitlementApi,
        api_base: &str,
        token: &str,
    ) -> Result<Entitlement, AccountError> {
        let base = api_base.trim().trim_end_matches('/').to_owned();
        let ent = api
            .fetch(&base, token, self.timeout)
            .await
            .inspect_err(|err| self.drop_if_rejected(err, &base, token))?;
        self.save_session(&base, token, &ent)?;
        Ok(ent)
    }

    pub fn save_session(
        &self,
        api_base: &str,
        token: &str,
        ent: &Entitlement,
    ) -> Result<(), AccountError> {
        let creds = Credentials {
            token: token.to_owned(),
            api_base: api_base.trim().trim_end_matches('/').to_owned(),
            account_id: ent.account_id.clone(),
            email: ent.email.clone(),
        };
        self.write_credentials(&creds)?;
        self.write_cache(&cache_from(&creds, ent, (self.now)()))?;
        Ok(())
    }

    /// Always asks the relay, so an upgrade, a cancellation or a revoked token shows right away. The
    /// cache only stands in while the relay cannot be reached.
    pub async fn status(&self, api: &impl EntitlementApi) -> Result<Status, AccountError> {
        let Some(creds) = self.load() else {
            return Ok(Status::logged_out());
        };
        match self.refresh(&creds, api).await {
            Ok(cache) => Ok(status_from(&creds, &cache, false)),
            Err(AccountError::Unauthorized) => Err(AccountError::Unauthorized),
            Err(err) => {
                let now = (self.now)();
                let Some(cache) = self.cached(&creds, now) else {
                    return Err(err);
                };
                let mut status = status_from(&creds, &cache, true);
                if !self.within_grace(&cache, now) {
                    status.pro = false;
                    status.plan = None;
                }
                Ok(status)
            }
        }
    }

    /// If `err` says the relay rejected `token`, forget the plan cached for it, so that no later
    /// outage can bring Pro back. The credentials stay, so `status` can say what is wrong. A plan
    /// cached for another token stays too: this can arrive after the user has logged in again.
    pub(crate) fn drop_if_rejected(&self, err: &AccountError, api_base: &str, token: &str) {
        if !matches!(err, AccountError::Unauthorized) {
            return;
        }
        let key = cache_key(api_base, token);
        if self
            .read_cache()
            .is_none_or(|cache| cache.key.is_empty() || cache.key == key)
        {
            self.clear_cache();
        }
    }

    /// One round trip to the relay. `Ok` is its answer, cached for whoever looks next.
    async fn refresh(
        &self,
        creds: &Credentials,
        api: &impl EntitlementApi,
    ) -> Result<Cache, AccountError> {
        let now = (self.now)();
        let answer = api
            .fetch(&creds.api_base, &creds.token, self.timeout)
            .await
            .inspect_err(|err| self.drop_if_rejected(err, &creds.api_base, &creds.token));
        let cache = match answer {
            Ok(ent) => cache_from(creds, &ent, now),
            // The relay answered, and the answer is no. That is not an outage to sit out.
            Err(AccountError::NotPro(notice)) => {
                let ent = Entitlement {
                    plan: "free".to_owned(),
                    pro: false,
                    account_id: creds.account_id.clone(),
                    email: creds.email.clone(),
                    cache_ttl_seconds: 60,
                };
                Cache {
                    notice: Some(notice),
                    ..cache_from(creds, &ent, now)
                }
            }
            Err(err) => return Err(err),
        };
        self.remember(creds, &cache);
        Ok(cache)
    }

    fn remember(&self, creds: &Credentials, cache: &Cache) {
        // The user may have logged out, or in as someone else, while the request was in flight.
        if self.load().is_none_or(|now| now.token != creds.token) {
            return;
        }
        // A hub on the free plan asks every few seconds. Don't write the same "no" every time.
        if !cache.pro
            && self
                .fresh_cache(creds, cache.checked_at_unix)
                .is_some_and(|known| known.same_answer(cache))
        {
            return;
        }
        if let Err(err) = self.write_cache(cache) {
            tracing::warn!(%err, "could not write the entitlement cache");
        }
    }

    fn fresh_cache(&self, creds: &Credentials, now: u64) -> Option<Cache> {
        self.cached(creds, now)
            .filter(|cache| now < cache.valid_until_unix)
    }

    /// The last answer this login got. One dated in the future comes from a clock that was wrong,
    /// and would otherwise stay fresh until that date.
    fn cached(&self, creds: &Credentials, now: u64) -> Option<Cache> {
        let key = cache_key(&creds.api_base, &creds.token);
        self.read_cache()
            .filter(|cache| cache.key == key && cache.checked_at_unix <= now)
    }

    fn within_grace(&self, cache: &Cache, now: u64) -> bool {
        now.saturating_sub(cache.checked_at_unix) <= self.grace_seconds
    }

    fn api_base(&self, creds: &Credentials) -> String {
        self.api_base_override
            .clone()
            .unwrap_or_else(|| creds.api_base.trim_end_matches('/').to_owned())
    }

    fn read_credentials(&self) -> Option<Credentials> {
        let path = self.dir.join(CREDENTIALS_FILE);
        let bytes = std::fs::read(&path).ok()?;
        match serde_json::from_slice(&bytes) {
            Ok(creds) => Some(creds),
            Err(err) => {
                tracing::warn!(path = %path.display(), %err, "ignoring unreadable credentials");
                None
            }
        }
    }

    fn write_credentials(&self, creds: &Credentials) -> Result<(), AccountError> {
        let bytes = serde_json::to_vec_pretty(creds)?;
        write_private(&self.dir.join(CREDENTIALS_FILE), &bytes)?;
        Ok(())
    }

    fn write_cache(&self, cache: &Cache) -> Result<(), AccountError> {
        let bytes = serde_json::to_vec_pretty(cache)?;
        write_private(&self.dir.join(CACHE_FILE), &bytes)?;
        Ok(())
    }

    fn read_cache(&self) -> Option<Cache> {
        let bytes = std::fs::read(self.dir.join(CACHE_FILE)).ok()?;
        serde_json::from_slice(&bytes).ok()
    }

    fn clear_cache(&self) {
        let path = self.dir.join(CACHE_FILE);
        if let Err(err) = std::fs::remove_file(&path)
            && err.kind() != std::io::ErrorKind::NotFound
        {
            tracing::warn!(path = %path.display(), %err, "could not remove entitlement cache");
        }
    }
}

impl Cache {
    fn same_answer(&self, other: &Self) -> bool {
        let undated = |cache: &Self| Self {
            checked_at_unix: 0,
            valid_until_unix: 0,
            ..cache.clone()
        };
        undated(self) == undated(other)
    }
}

/// Names a login without repeating the token in a second file. FNV-1a, because it has to come out
/// the same in every build that reads the file.
fn cache_key(api_base: &str, token: &str) -> String {
    let hash = format!("{api_base} {token}")
        .bytes()
        .fold(0xcbf2_9ce4_8422_2325_u64, |hash, byte| {
            (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3)
        });
    format!("{hash:016x}")
}

fn cache_from(creds: &Credentials, ent: &Entitlement, now: u64) -> Cache {
    let ttl = ttl_of(ent);
    Cache {
        key: cache_key(&creds.api_base, &creds.token),
        pro: ent.pro,
        plan: ent.plan.clone(),
        account_id: account_of(creds, ent),
        email: ent.email.clone().or(creds.email.clone()),
        notice: None,
        checked_at_unix: now,
        valid_until_unix: now.saturating_add(ttl),
    }
}

fn ttl_of(ent: &Entitlement) -> u64 {
    if ent.cache_ttl_seconds == 0 {
        DEFAULT_CACHE_TTL_SECONDS
    } else {
        ent.cache_ttl_seconds
    }
}

fn account_of(creds: &Credentials, ent: &Entitlement) -> String {
    if ent.account_id.is_empty() {
        creds.account_id.clone()
    } else {
        ent.account_id.clone()
    }
}

fn status_from(creds: &Credentials, cache: &Cache, offline: bool) -> Status {
    Status {
        logged_in: true,
        account_id: Some(cache.account_id.clone()),
        email: cache.email.clone().or(creds.email.clone()),
        plan: Some(cache.plan.clone()),
        pro: cache.pro,
        api_base: Some(creds.api_base.clone()),
        notice: cache.notice.clone(),
        cache_valid_until_unix: Some(cache.valid_until_unix),
        offline,
    }
}

pub fn config_dir() -> PathBuf {
    if let Some(explicit) = std::env::var_os("AGENT_MESH_CONFIG_DIR") {
        return PathBuf::from(explicit);
    }
    if let Some(xdg) = std::env::var_os("XDG_CONFIG_HOME").filter(|value| !value.is_empty()) {
        return PathBuf::from(xdg).join("agent-mesh");
    }
    std::env::var_os("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(std::env::temp_dir)
        .join(".config")
        .join("agent-mesh")
}

pub fn upgrade_message() -> String {
    "cross-machine messaging needs a Pro account. Run `agent-mesh login`.".to_owned()
}

pub fn logged_in() -> bool {
    Store::from_env().load().is_some()
}

pub fn logout() -> Result<(), AccountError> {
    let dir = config_dir();
    for name in [CREDENTIALS_FILE, CACHE_FILE] {
        match std::fs::remove_file(dir.join(name)) {
            Ok(()) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => return Err(err.into()),
        }
    }
    Ok(())
}

pub async fn pro_enabled() -> bool {
    match shared_api() {
        Ok(api) => Store::from_env().is_pro(api).await,
        Err(_) => false,
    }
}

/// `pro_enabled`, but the relay is asked now. See `Store::refresh_pro`.
pub async fn refresh_pro() -> Result<bool, AccountError> {
    Store::from_env().refresh_pro(shared_api()?).await
}

/// One HTTP client for the whole process. A hub asks often enough that setting up TLS and a new
/// connection each time would cost more than the question.
fn shared_api() -> Result<&'static ApiClient, AccountError> {
    static API: OnceLock<ApiClient> = OnceLock::new();
    if let Some(api) = API.get() {
        return Ok(api);
    }
    let api = ApiClient::new()?;
    Ok(API.get_or_init(|| api))
}

fn system_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs())
        .unwrap_or(0)
}

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

fn write_private(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};

    if let Some(parent) = path.parent() {
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(parent)?;
        std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700))?;
    }
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .mode(0o600)
        .open(path)?;
    file.write_all(bytes)?;
    file.write_all(b"\n")?;
    file.sync_all()?;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
    use super::*;
    use crate::error::AccountError;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

    struct Script {
        calls: AtomicUsize,
        results: Mutex<Vec<Result<Entitlement, AccountError>>>,
    }

    impl Script {
        fn new(results: Vec<Result<Entitlement, AccountError>>) -> Self {
            Self {
                calls: AtomicUsize::new(0),
                results: Mutex::new(results),
            }
        }

        /// `new` hands out its results from the back. This takes them in the order they happen.
        fn in_order(mut results: Vec<Result<Entitlement, AccountError>>) -> Self {
            results.reverse();
            Self::new(results)
        }

        fn calls(&self) -> usize {
            self.calls.load(Ordering::SeqCst)
        }
    }

    fn down() -> Result<Entitlement, AccountError> {
        Err(AccountError::Network {
            url: "http://relay.test".to_owned(),
            message: "down".to_owned(),
        })
    }

    fn revoked() -> Result<Entitlement, AccountError> {
        Err(AccountError::Unauthorized)
    }

    async fn log_in(store: &Store, api: &impl EntitlementApi, token: &str) {
        store
            .login_with_token(api, "http://relay.test", token)
            .await
            .unwrap();
    }

    impl EntitlementApi for Script {
        async fn fetch(
            &self,
            _api_base: &str,
            _token: &str,
            _timeout: Duration,
        ) -> Result<Entitlement, AccountError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.results
                .lock()
                .unwrap_or_else(|err| err.into_inner())
                .pop()
                .unwrap_or_else(|| {
                    Err(AccountError::Network {
                        url: "script".to_owned(),
                        message: "no scripted response left".to_owned(),
                    })
                })
        }
    }

    fn clock(start: u64) -> (Arc<AtomicU64>, Arc<dyn Fn() -> u64 + Send + Sync>) {
        let ticks = Arc::new(AtomicU64::new(start));
        let ticks_for_fn = Arc::clone(&ticks);
        let now: Arc<dyn Fn() -> u64 + Send + Sync> =
            Arc::new(move || ticks_for_fn.load(Ordering::SeqCst));
        (ticks, now)
    }

    struct Tmp(PathBuf);

    impl Tmp {
        fn new() -> Self {
            static N: AtomicU64 = AtomicU64::new(0);
            let path = std::env::temp_dir().join(format!(
                "mesh-pro-{}-{}",
                std::process::id(),
                N.fetch_add(1, Ordering::SeqCst)
            ));
            std::fs::create_dir_all(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for Tmp {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn store(dir: &Path, now: Arc<dyn Fn() -> u64 + Send + Sync>, grace: u64) -> Store {
        Store::new(dir.to_path_buf(), now, grace, Duration::from_secs(2))
    }

    fn pro_ent(ttl: u64) -> Entitlement {
        Entitlement {
            plan: "pro".to_owned(),
            pro: true,
            account_id: "acct_1".to_owned(),
            email: Some("ada@example.com".to_owned()),
            cache_ttl_seconds: ttl,
        }
    }

    fn free_ent(ttl: u64) -> Entitlement {
        Entitlement {
            plan: "free".to_owned(),
            pro: false,
            account_id: "acct_1".to_owned(),
            email: Some("ada@example.com".to_owned()),
            cache_ttl_seconds: ttl,
        }
    }

    #[tokio::test]
    async fn logged_out_never_calls_the_api() {
        let tmp = Tmp::new();
        let (_ticks, now) = clock(1_000);
        let store = store(&tmp.0, now, 100);
        let api = Script::new(vec![Ok(pro_ent(50))]);

        assert!(!store.is_pro(&api).await);
        assert_eq!(api.calls(), 0);
        assert!(!store.status(&api).await.unwrap().logged_in);
        assert_eq!(api.calls(), 0);
    }

    #[tokio::test]
    async fn a_pro_answer_is_cached_until_it_expires_and_a_later_free_answer_wins() {
        let tmp = Tmp::new();
        let (ticks, now) = clock(1_000);
        let store = store(&tmp.0, now, 10_000);

        let api = Script::new(vec![Ok(free_ent(50)), Ok(pro_ent(100))]);

        let ent = store
            .login_with_token(&api, "http://relay.test", "token-1")
            .await
            .unwrap();
        assert!(ent.pro);
        assert!(store.is_pro(&api).await, "fresh cache must not refetch");
        assert_eq!(api.calls(), 1);

        ticks.store(1_099, Ordering::SeqCst);
        assert!(store.is_pro(&api).await);
        assert_eq!(
            api.calls(),
            1,
            "one second before expiry still uses the cache"
        );

        ticks.store(1_100, Ordering::SeqCst);
        assert!(
            !store.is_pro(&api).await,
            "an expired cache is refreshed, and free is not Pro"
        );
        assert_eq!(api.calls(), 2);
    }

    #[tokio::test]
    async fn an_offline_refresh_keeps_pro_inside_grace_and_drops_it_after() {
        let tmp = Tmp::new();
        let (ticks, now) = clock(1_000);
        let store = store(&tmp.0, now, 100);
        let api = Script::new(vec![
            Err(AccountError::Network {
                url: "http://relay.test".to_owned(),
                message: "down".to_owned(),
            }),
            Err(AccountError::Network {
                url: "http://relay.test".to_owned(),
                message: "down".to_owned(),
            }),
            Ok(pro_ent(50)),
        ]);

        store
            .login_with_token(&api, "http://relay.test", "token-1")
            .await
            .unwrap();
        assert_eq!(api.calls(), 1);

        ticks.store(1_080, Ordering::SeqCst);
        assert!(store.is_pro(&api).await);
        assert_eq!(api.calls(), 2);

        ticks.store(1_101, Ordering::SeqCst);
        assert!(
            !store.is_pro(&api).await,
            "grace is measured from the last check"
        );
        assert_eq!(api.calls(), 3);
    }

    #[tokio::test]
    async fn a_revoked_token_does_not_keep_pro_via_grace() {
        let tmp = Tmp::new();
        let (ticks, now) = clock(1_000);
        let store = store(&tmp.0, now, 10_000);
        let api = Script::new(vec![Err(AccountError::Unauthorized), Ok(pro_ent(10))]);

        store
            .login_with_token(&api, "http://relay.test", "token-1")
            .await
            .unwrap();
        ticks.store(2_000, Ordering::SeqCst);
        assert!(!store.is_pro(&api).await);
        assert!(!tmp.0.join(CACHE_FILE).exists());
    }

    #[tokio::test]
    async fn a_free_plan_is_not_pro_and_is_cached() {
        let tmp = Tmp::new();
        let (_ticks, now) = clock(1_000);
        let store = store(&tmp.0, now, 100);
        let api = Script::new(vec![Ok(free_ent(100))]);

        let ent = store
            .login_with_token(&api, "http://relay.test", "token-1")
            .await
            .unwrap();
        assert!(!ent.pro);
        assert!(!store.is_pro(&api).await);
        assert_eq!(api.calls(), 1);
    }

    #[tokio::test]
    async fn credentials_are_owner_readable_only() {
        let tmp = Tmp::new();
        let (_ticks, now) = clock(1_000);
        let store = store(&tmp.0, now, 100);
        let api = Script::new(vec![Ok(pro_ent(100))]);
        store
            .login_with_token(&api, "http://relay.test", "token-1")
            .await
            .unwrap();

        use std::os::unix::fs::PermissionsExt;
        let creds = std::fs::metadata(tmp.0.join(CREDENTIALS_FILE)).unwrap();
        let cache = std::fs::metadata(tmp.0.join(CACHE_FILE)).unwrap();
        let dir = std::fs::metadata(&tmp.0).unwrap();
        assert_eq!(creds.permissions().mode() & 0o777, 0o600);
        assert_eq!(cache.permissions().mode() & 0o777, 0o600);
        assert_eq!(dir.permissions().mode() & 0o777, 0o700);
    }

    #[tokio::test]
    async fn status_asks_the_relay_however_fresh_the_cache_is() {
        let tmp = Tmp::new();
        let (_ticks, now) = clock(1_000);
        let store = store(&tmp.0, now, 10_000);
        let api = Script::in_order(vec![Ok(free_ent(900)), Ok(pro_ent(900)), Ok(free_ent(900))]);
        log_in(&store, &api, "token-1").await;

        // The clock never moves, so v0.0.6 would have repeated the first answer for 15 minutes.
        let upgraded = store.status(&api).await.unwrap();
        assert_eq!(
            (upgraded.plan.as_deref(), upgraded.pro),
            (Some("pro"), true)
        );
        assert!(!upgraded.offline);
        assert!(store.is_pro(&api).await, "the new answer is what is cached");
        assert_eq!(api.calls(), 2, "and reading it back costs no request");

        let cancelled = store.status(&api).await.unwrap();
        assert_eq!(
            (cancelled.plan.as_deref(), cancelled.pro),
            (Some("free"), false)
        );
        assert!(!store.is_pro(&api).await);
        assert_eq!(api.calls(), 3);
    }

    #[tokio::test]
    async fn refreshing_goes_past_a_fresh_answer_in_both_directions() {
        let tmp = Tmp::new();
        let (_ticks, now) = clock(1_000);
        let store = store(&tmp.0, now, 10_000);
        let api = Script::in_order(vec![Ok(free_ent(900)), Ok(pro_ent(900)), Ok(free_ent(900))]);
        log_in(&store, &api, "token-1").await;

        assert!(store.refresh_pro(&api).await.unwrap());
        assert!(!store.refresh_pro(&api).await.unwrap());
    }

    #[tokio::test]
    async fn a_revoked_token_loses_a_pro_answer_that_was_still_fresh_and_cannot_get_it_back() {
        let tmp = Tmp::new();
        let (_ticks, now) = clock(1_000);
        let store = store(&tmp.0, now, 10_000);
        let api = Script::in_order(vec![Ok(pro_ent(900)), revoked(), down(), down(), down()]);
        log_in(&store, &api, "token-1").await;
        assert!(store.is_pro(&api).await);

        let err = store.status(&api).await.unwrap_err();
        assert!(matches!(err, AccountError::Unauthorized));
        assert!(!tmp.0.join(CACHE_FILE).exists());

        // The relay goes away straight after. Grace is for accounts it last called Pro.
        assert!(!store.is_pro(&api).await);
        assert!(store.refresh_pro(&api).await.is_err());
        assert!(store.status(&api).await.is_err());
        assert_eq!(api.calls(), 5, "every one of those asked the relay");
        assert!(store.load().is_some(), "logging out is up to the user");
    }

    #[tokio::test]
    async fn a_revoked_token_is_not_pro_even_when_its_plan_cannot_be_deleted() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = Tmp::new();
        let (_ticks, now) = clock(1_000);
        let store = store(&tmp.0, now, 10_000);
        let api = Script::in_order(vec![Ok(pro_ent(900)), revoked(), revoked()]);
        log_in(&store, &api, "token-1").await;

        let set_mode = |mode| {
            let mode = std::fs::Permissions::from_mode(mode);
            std::fs::set_permissions(&tmp.0, mode).unwrap();
        };
        set_mode(0o500);
        let status = store.status(&api).await;
        let refreshed = store.refresh_pro(&api).await;
        set_mode(0o700);
        assert!(matches!(status, Err(AccountError::Unauthorized)));
        assert!(matches!(refreshed, Err(AccountError::Unauthorized)));
    }

    #[tokio::test]
    async fn a_refusal_is_an_answer_and_not_an_outage() {
        let tmp = Tmp::new();
        let (_ticks, now) = clock(1_000);
        let store = store(&tmp.0, now, 10_000);
        let refused = || {
            Err(AccountError::NotPro(
                "update your payment method".to_owned(),
            ))
        };
        let api = Script::in_order(vec![Ok(pro_ent(900)), refused(), down(), down()]);
        log_in(&store, &api, "token-1").await;

        let status = store.status(&api).await.unwrap();
        assert!(!status.pro && !status.offline);
        assert_eq!(status.notice.as_deref(), Some("update your payment method"));

        assert!(
            store.refresh_pro(&api).await.is_err(),
            "nor does it have grace"
        );
        let offline = store.status(&api).await.unwrap();
        assert!(!offline.pro && offline.offline);
    }

    #[tokio::test]
    async fn an_outage_never_turns_free_into_pro() {
        let tmp = Tmp::new();
        let (ticks, now) = clock(1_000);
        let store = store(&tmp.0, now, 10_000);
        let api = Script::in_order(vec![Ok(free_ent(900)), down(), down(), down()]);
        log_in(&store, &api, "token-1").await;

        let status = store.status(&api).await.unwrap();
        assert_eq!((status.plan.as_deref(), status.pro), (Some("free"), false));
        assert!(status.offline);
        assert!(store.refresh_pro(&api).await.is_err());
        ticks.store(2_000, Ordering::SeqCst);
        assert!(!store.is_pro(&api).await);
    }

    #[tokio::test]
    async fn a_cached_plan_counts_only_for_the_token_and_relay_that_got_it() {
        let tmp = Tmp::new();
        let (_ticks, now) = clock(1_000);
        let store = store(&tmp.0, now, 10_000);
        let api = Script::in_order(vec![Ok(pro_ent(900))]);
        log_in(&store, &api, "token-1").await;
        let mine = store.load().unwrap();
        assert!(store.is_pro(&api).await);

        let other_token = Credentials {
            token: "token-2".to_owned(),
            ..mine.clone()
        };
        let no_account = Credentials {
            account_id: String::new(),
            ..other_token.clone()
        };
        let other_relay = Credentials {
            api_base: "http://sandbox.test".to_owned(),
            ..mine.clone()
        };
        for creds in [other_token, no_account, other_relay] {
            store.write_credentials(&creds).unwrap();
            // `api` has nothing left to say, which reads as an outage.
            assert!(!store.is_pro(&api).await, "{creds:?}");
            assert!(store.status(&api).await.is_err(), "{creds:?}");
        }

        store.write_credentials(&mine).unwrap();
        assert!(store.is_pro(&api).await);
    }

    #[tokio::test]
    async fn a_late_rejection_of_an_old_token_leaves_the_new_login_alone() {
        let tmp = Tmp::new();
        let (_ticks, now) = clock(1_000);
        let store = store(&tmp.0, now, 10_000);
        let api = Script::in_order(vec![Ok(pro_ent(900)), Ok(pro_ent(900))]);
        log_in(&store, &api, "token-1").await;
        log_in(&store, &api, "token-2").await;

        store.drop_if_rejected(&AccountError::Unauthorized, "http://relay.test", "token-1");
        assert!(store.is_pro(&api).await);
        assert_eq!(api.calls(), 2, "still answered from the cache");

        store.drop_if_rejected(&AccountError::Unauthorized, "http://relay.test", "token-2");
        assert!(!tmp.0.join(CACHE_FILE).exists());
    }

    #[tokio::test]
    async fn logging_in_again_with_a_revoked_token_drops_its_plan() {
        let tmp = Tmp::new();
        let (_ticks, now) = clock(1_000);
        let store = store(&tmp.0, now, 10_000);
        let api = Script::in_order(vec![Ok(pro_ent(900)), revoked(), down()]);
        log_in(&store, &api, "token-1").await;

        let again = store.login_with_token(&api, "http://relay.test", "token-1");
        assert!(matches!(again.await, Err(AccountError::Unauthorized)));
        assert!(!store.is_pro(&api).await);
    }

    /// v0.0.6 wrote files like this one, and could leave a revoked account's Pro in them.
    #[tokio::test]
    async fn a_cache_that_does_not_name_its_login_is_checked_before_it_is_trusted() {
        let tmp = Tmp::new();
        let (_ticks, now) = clock(1_000);
        let store = store(&tmp.0, now, 10_000);
        let api = Script::in_order(vec![Ok(free_ent(900)), down(), revoked()]);
        log_in(&store, &api, "token-1").await;
        let old = r#"{"pro":true,"plan":"pro","account_id":"acct_1","email":null,
            "checked_at_unix":1000,"valid_until_unix":1900}"#;
        std::fs::write(tmp.0.join(CACHE_FILE), old).unwrap();

        assert!(!store.is_pro(&api).await);
        assert!(store.status(&api).await.is_err());
        assert!(
            !tmp.0.join(CACHE_FILE).exists(),
            "an older hub that is still running must not go on reading it"
        );
    }

    #[tokio::test]
    async fn a_cache_dated_in_the_future_is_not_trusted() {
        let tmp = Tmp::new();
        let (ticks, now) = clock(90_000);
        let store = store(&tmp.0, now, 10_000);
        let api = Script::in_order(vec![Ok(pro_ent(900)), down()]);
        log_in(&store, &api, "token-1").await;

        ticks.store(1_000, Ordering::SeqCst);
        assert!(!store.is_pro(&api).await);
        assert_eq!(api.calls(), 2);
    }

    #[tokio::test]
    async fn an_answer_that_arrives_after_a_logout_is_not_kept() {
        struct LogsOutMeanwhile(PathBuf);

        impl EntitlementApi for LogsOutMeanwhile {
            async fn fetch(
                &self,
                _api_base: &str,
                _token: &str,
                _timeout: Duration,
            ) -> Result<Entitlement, AccountError> {
                std::fs::remove_file(self.0.join(CREDENTIALS_FILE))?;
                std::fs::remove_file(self.0.join(CACHE_FILE))?;
                Ok(pro_ent(900))
            }
        }

        let tmp = Tmp::new();
        let (_ticks, now) = clock(1_000);
        let store = store(&tmp.0, now, 10_000);
        log_in(&store, &Script::new(vec![Ok(pro_ent(900))]), "token-1").await;

        store
            .status(&LogsOutMeanwhile(tmp.0.clone()))
            .await
            .unwrap();
        assert!(!tmp.0.join(CACHE_FILE).exists());
    }

    /// A hub on the free plan asks every few seconds for as long as it runs.
    #[tokio::test]
    async fn hearing_free_again_does_not_touch_the_disk_until_the_answer_expires() {
        let tmp = Tmp::new();
        let (ticks, now) = clock(1_000);
        let store = store(&tmp.0, now, 10_000);
        let api = Script::in_order(vec![
            Ok(free_ent(900)),
            Ok(free_ent(900)),
            Ok(free_ent(900)),
        ]);
        log_in(&store, &api, "token-1").await;
        let written = || std::fs::read_to_string(tmp.0.join(CACHE_FILE)).unwrap();
        let first = written();

        ticks.store(1_005, Ordering::SeqCst);
        assert!(!store.refresh_pro(&api).await.unwrap());
        assert_eq!(written(), first);

        ticks.store(1_900, Ordering::SeqCst);
        assert!(!store.refresh_pro(&api).await.unwrap());
        assert_ne!(written(), first);
    }
}
