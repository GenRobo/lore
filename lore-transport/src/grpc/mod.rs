// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
mod admin_client;
mod environment_client;
mod lock_client;
mod repository_client;
mod revision_client;
mod storage_client;

use std::collections::HashMap;
use std::error::Error;
use std::pin::Pin;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::Weak;
use std::sync::atomic::AtomicU32;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::task::Poll;
use std::time::Duration;
use std::time::Instant;

use async_trait::async_trait;
use bytes::Bytes;
use dashmap::DashMap;
use http::header::AUTHORIZATION;
use lore_base::lore_debug;
use lore_base::lore_info;
use lore_base::lore_spawn;
use lore_base::lore_trace;
use lore_base::types::*;
use lore_base::version::LORE_LIBRARY_VERSION;
use lore_base::version::lore_build_sha_short;
use lore_error_set::prelude::*;
use tokio::sync::Mutex;
use tokio::sync::RwLock;
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;
use tonic::Status;
use tonic::body::Body;
use tonic::codegen::InterceptedService;
use tonic::metadata::MetadataValue;
use tonic::service::Interceptor;
use tonic::transport::ClientTlsConfig;
use tower::Layer;
use tower::Service;
use tower::ServiceBuilder;
use url::Url;

use crate::auth::exchange::RENEW_TIMEOUT;
use crate::auth::exchange::auth_exchange;
use crate::auth::exchange::auth_exchange_custom_resource;
use crate::auth::exchange::is_expired;
use crate::auth::exchange::renew_authorization;
use crate::auth::exchange::token_expiry;
use crate::connection::CALL_RETRY_MAX_ATTEMPTS;
use crate::connection::CALL_RETRY_MAX_DELAY;
use crate::connection::CALL_RETRY_START_DELAY;
use crate::connection::Connection;
use crate::connection::RECONNECT_MAX_DELAY;
use crate::connection::RECONNECT_START_DELAY;
use crate::connection::reconnect_max_attempts;
use crate::deadline::GaveUp;
use crate::deadline::is_away;
use crate::deadline::next_attempt;
use crate::deadline::set_away;
use crate::error::ProtocolError;
use crate::traits::*;
use crate::types::*;

// gRPC request metadata key for repo/partition IDs. Note: these keys are required to have
// "-bin" at the end since they store binary data. It's a gRPC thing.
pub const PARTITION_ID_KEY: &str = "lore-partition-bin";
pub const REPOSITORY_ID_KEY: &str = "urc-repository-id-bin";

// TODO(mjansson): This needs to be configurable, URC source should not be Epic specific
pub const CORRELATION_ID_HEADER: &str = "x-epic-correlation-id";
pub const REVISION_LIST_STRATEGY_HEADER: &str = "x-lore-revision-list-strategy";

const RETRY_START_BACKOFF_MS: u64 = 50;
const RETRY_MAX_BACKOFF_MS: u64 = 10_000;
const RETRY_MAX_ATTEMPTS: usize = 60;
const GRPC_CONNECT_TIMEOUT_SECS: u64 = 5;

/// The status message a server ends a long-lived stream with once the token that opened it has
/// expired. The stream can be reopened with a renewed authorization.
pub const STREAM_TOKEN_EXPIRED: &str =
    "The token that authorized this stream has expired; re-authenticate";

/// Whether `status` ended a stream because the token that opened it expired.
pub fn is_stream_token_expiry(status: &Status) -> bool {
    status.code() == tonic::Code::PermissionDenied && status.message() == STREAM_TOKEN_EXPIRED
}

fn grpc_retry() -> crate::util::Retry {
    crate::util::retry(
        RETRY_START_BACKOFF_MS,
        RETRY_MAX_BACKOFF_MS,
        RETRY_MAX_ATTEMPTS,
    )
}

/// What a `GRPCAuth`'s authorization token is scoped to, so it can be exchanged again.
#[derive(Clone, Default)]
enum AuthScope {
    #[default]
    None,
    Repository(RepositoryId),
    Resource(String),
}

impl AuthScope {
    async fn exchange(
        &self,
        auth_url: &str,
        remote_domain: &str,
        identity: &str,
    ) -> (String, String, String) {
        match self {
            Self::Repository(repository) => {
                auth_exchange(auth_url, remote_domain, identity, *repository).await
            }
            Self::Resource(resource) => {
                auth_exchange_custom_resource(auth_url, remote_domain, identity, resource).await
            }
            Self::None => (String::new(), String::new(), String::new()),
        }
    }
}

/// A connection keeps its original identity and resource across renewals. Serialize exchanges
/// for this binding so a slow periodic refresh cannot overwrite a newer on-demand result.
#[derive(Default)]
struct BoundExchange {
    auth_url: String,
    identity: String,
    scope: AuthScope,
    lock: Mutex<()>,
}

impl BoundExchange {
    async fn tokens(&self, remote_domain: &str) -> (String, String, String) {
        // Only the initial exchange may select an identity from the store.
        if self.identity.is_empty() {
            return (String::new(), String::new(), String::new());
        }
        self.scope
            .exchange(&self.auth_url, remote_domain, &self.identity)
            .await
    }
}

#[derive(Default)]
pub struct GRPCAuth {
    pub remote_domain: String,
    pub authentication_token: String,
    pub authorization_token: String,
    pub refresher: Option<JoinHandle<()>>,
    authentication_expires: u64,
    authorization_expires: u64,
    exchange: Arc<BoundExchange>,
}

impl GRPCAuth {
    async fn new(
        auth_url: &str,
        remote_domain: &str,
        identity: &str,
        scope: AuthScope,
    ) -> Arc<parking_lot::RwLock<Self>> {
        let remote_domain = remote_domain.to_string();

        let (authentication_token, authorization_token, resolved_identity) =
            scope.exchange(auth_url, &remote_domain, identity).await;

        let exchange = Arc::new(BoundExchange {
            auth_url: auth_url.to_string(),
            identity: if identity.is_empty() {
                resolved_identity
            } else {
                identity.to_string()
            },
            scope,
            lock: Mutex::new(()),
        });
        let auth = Arc::new(parking_lot::RwLock::new(GRPCAuth {
            remote_domain: remote_domain.clone(),
            authentication_expires: token_expiry(&authentication_token).unwrap_or_default(),
            authorization_expires: token_expiry(&authorization_token).unwrap_or_default(),
            authentication_token,
            authorization_token,
            refresher: None,
            exchange: exchange.clone(),
        }));

        let auth_ref = Arc::downgrade(&auth);
        let refresher = Some(lore_spawn!(grpc_auth_refresher(
            auth_ref,
            exchange,
            remote_domain,
        )));

        {
            let mut auth = auth.write();
            auth.refresher = refresher;
        }

        auth
    }

    fn set_tokens(&mut self, authentication: String, authorization: String) {
        if self.authentication_token != authentication {
            self.authentication_expires = token_expiry(&authentication).unwrap_or_default();
            self.authentication_token = authentication;
        }
        if self.authorization_token != authorization {
            self.authorization_expires = token_expiry(&authorization).unwrap_or_default();
            self.authorization_token = authorization;
        }
    }

    // Repository discovery uses the login itself. Revision operations use a scoped grant.
    fn rpc_token_expired(&self) -> bool {
        match &self.exchange.scope {
            AuthScope::Repository(id) if id.is_zero() => is_expired(self.authentication_expires),
            _ => is_expired(self.authorization_expires),
        }
    }

    /// Read the new login before issuing an RPC, never by replaying a mutation.
    async fn prepare_rpc(auth: &GRPCAuthRef) -> Result<(), ProtocolError> {
        let (exchange, domain) = {
            let current = auth.read();
            if current.exchange.auth_url.is_empty() || !current.rpc_token_expired() {
                return Ok(());
            }
            (current.exchange.clone(), current.remote_domain.clone())
        };
        tokio::time::timeout(RENEW_TIMEOUT, async {
            let _guard = exchange.lock.lock().await;
            if !auth.read().rpc_token_expired() {
                return Ok(());
            }
            let (authentication, authorization, _) = exchange.tokens(&domain).await;
            let mut current = auth.write();
            current.set_tokens(authentication, authorization);
            if is_expired(current.authentication_expires) {
                Err(ProtocolError::from(lore_base::error::NotAuthenticated))
            } else if current.rpc_token_expired() {
                Err(ProtocolError::from(lore_base::error::NotAuthorized))
            } else {
                Ok(())
            }
        })
        .await
        .unwrap_or_else(|_| Err(ProtocolError::from(lore_base::error::NotAuthorized)))
    }

    /// Replace `expired`, an authorization token a server reported expired, with a new one from
    /// the token exchange, for every client sharing this authorization. A token already
    /// installed in its place is kept only while it is live itself. Fails, within the renewal
    /// timeout, when the exchange yields no token, because the identity or its grant has lapsed,
    /// or no live one.
    pub async fn renew(auth: &GRPCAuthRef, expired: &str) -> Result<(), ProtocolError> {
        let (exchange, domain) = {
            let current = auth.read();
            (current.exchange.clone(), current.remote_domain.clone())
        };
        tokio::time::timeout(RENEW_TIMEOUT, async {
            let _guard = exchange.lock.lock().await;
            {
                let current = auth.read();
                if current.authorization_token != expired
                    && !is_expired(current.authorization_expires)
                {
                    return Ok(());
                }
            }
            let (authentication, authorization) =
                renew_authorization(expired, || exchange.tokens(&domain)).await?;
            auth.write().set_tokens(authentication, authorization);
            Ok(())
        })
        .await
        .unwrap_or_else(|_| Err(ProtocolError::from(lore_base::error::NotAuthorized)))
    }
}

pub type GRPCAuthRef = Arc<parking_lot::RwLock<GRPCAuth>>;

async fn grpc_auth_refresher(
    auth: Weak<parking_lot::RwLock<GRPCAuth>>,
    exchange: Arc<BoundExchange>,
    remote_domain: String,
) {
    loop {
        tokio::time::sleep(Duration::from_secs(60)).await;

        // Check if connection is still used
        let Some(auth) = auth.upgrade() else {
            return;
        };

        let _guard = exchange.lock.lock().await;
        if let Ok((authentication, authorization, _)) =
            tokio::time::timeout(RENEW_TIMEOUT, exchange.tokens(&remote_domain)).await
        {
            auth.write().set_tokens(authentication, authorization);
        }
    }
}

pub fn inject_correlation_id(request: &mut tonic::Request<()>) -> Result<(), tonic::Status> {
    // In lore-transport, correlation_id is no longer available from ExecutionContext.
    // The correlation ID injection is now a no-op at this layer.
    // The caller (lore-core) can inject it if needed via a custom interceptor.
    let _ = request;
    Ok(())
}

pub fn inject_authorization(
    request: &mut tonic::Request<()>,
    token: &str,
) -> Result<(), tonic::Status> {
    if token.is_empty() {
        return Ok(());
    }
    let mut value = MetadataValue::from_str(&format!("Bearer {token}"))
        .map_err(|err| tonic::Status::failed_precondition(err.to_string()))?;
    value.set_sensitive(true);
    request.metadata_mut().insert(AUTHORIZATION.as_str(), value);
    Ok(())
}

pub fn inject_repository(
    request: &mut tonic::Request<()>,
    repository: RepositoryId,
) -> Result<(), tonic::Status> {
    if repository.is_zero() {
        return Ok(());
    }
    let value = MetadataValue::from_bytes(repository.data());
    request
        .metadata_mut()
        .append_bin(PARTITION_ID_KEY, value.clone());
    request.metadata_mut().append_bin(REPOSITORY_ID_KEY, value);

    Ok(())
}

#[derive(Clone)]
pub struct CorrelationInterceptor;

impl Interceptor for CorrelationInterceptor {
    fn call(
        &mut self,
        mut request: tonic::Request<()>,
    ) -> Result<tonic::Request<()>, tonic::Status> {
        inject_correlation_id(&mut request)?;
        Ok(request)
    }
}

#[derive(Clone)]
pub struct AuthnInterceptor {
    pub auth: Arc<parking_lot::RwLock<GRPCAuth>>,
}

impl Interceptor for AuthnInterceptor {
    fn call(
        &mut self,
        mut request: tonic::Request<()>,
    ) -> Result<tonic::Request<()>, tonic::Status> {
        inject_correlation_id(&mut request)?;
        inject_authorization(&mut request, self.auth.read().authentication_token.as_str())?;
        Ok(request)
    }
}

#[derive(Clone)]
pub struct AuthzInterceptor {
    pub repository: RepositoryId,
    pub auth: Arc<parking_lot::RwLock<GRPCAuth>>,
}

impl Interceptor for AuthzInterceptor {
    fn call(
        &mut self,
        mut request: tonic::Request<()>,
    ) -> Result<tonic::Request<()>, tonic::Status> {
        inject_correlation_id(&mut request)?;
        inject_authorization(&mut request, self.auth.read().authorization_token.as_str())?;
        inject_repository(&mut request, self.repository)?;
        Ok(request)
    }
}

#[derive(Clone, Debug)]
pub struct RequestLoggerService<S> {
    inner: S,
}

impl<S> Service<http::Request<Body>> for RequestLoggerService<S>
where
    S: Service<http::Request<Body>> + Send + Sync + Clone + 'static,
    S::Error: Error + Send + Sync + 'static,
    S::Future: Send,
    S::Response: std::fmt::Debug,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut core::task::Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx).map_err(Into::into)
    }

    fn call(&mut self, req: http::Request<Body>) -> Self::Future {
        let clone = self.inner.clone();
        let mut inner = std::mem::replace(&mut self.inner, clone);
        Box::pin(async move {
            lore_debug!("gRPC request: {req:?}");
            let start = Instant::now();
            let result = inner.call(req).await;
            let elapsed = start.elapsed().as_millis();
            match &result {
                Ok(response) => {
                    lore_debug!("gRPC response: {response:?} ({elapsed} ms)");
                }
                Err(err) => {
                    lore_debug!("gRPC failure: {err:?} ({elapsed} ms)");
                }
            }
            result
        })
    }
}

pub struct RequestLoggerLayer {}
impl<S> Layer<S> for RequestLoggerLayer
where
    S: Service<http::Request<Body>>,
{
    type Service = RequestLoggerService<S>;

    fn layer(&self, service: S) -> Self::Service {
        RequestLoggerService { inner: service }
    }
}

pub type Channel = RequestLoggerService<tonic::transport::Channel>;
pub type UnauthenticatedService = InterceptedService<Channel, CorrelationInterceptor>;
pub type AuthenticatedService = InterceptedService<Channel, AuthnInterceptor>;
pub type AuthorizedService = InterceptedService<Channel, AuthzInterceptor>;

const GRPC_PORT_DEFAULT: u16 = 41337;
const GRPCS_PORT_DEFAULT: u16 = 443;

type AuthUrl = String;
type UserIdentity = String;
type ResourceId = String;

pub struct GRPCConnection {
    /// The connections whose services call through this channel: the same channel serves
    /// every `Connection` to one remote, whichever opened it first.
    connections: parking_lot::Mutex<Vec<Weak<Connection>>>,
    remote_url: Url,
    channel: parking_lot::RwLock<Channel>,
    auth: DashMap<(AuthUrl, UserIdentity, ResourceId), GRPCAuthRef>,
    reconnect: AtomicU32,
    reconnector: Semaphore,
    /// How many times a caller with a deadline gave up reconnecting. A caller that waited
    /// for those attempts shares their failure instead of making the same attempts again.
    abandoned: AtomicU32,
}

/// The retry state of one call. A call that the server or the connection answers as unavailable
/// (`UNAVAILABLE` or `UNKNOWN`) is retried, after a growing wait and at most
/// [`CALL_RETRY_MAX_ATTEMPTS`] times, and then fails. Without the bound, a server that kept
/// answering `UNAVAILABLE` made a call retry at once and for ever, since every retry after the
/// first reconnect found the connection already reconnected.
pub struct CallRetry {
    reconnect_id: u32,
    backoff: crate::util::Retry,
}

impl GRPCConnection {
    pub fn channel(&self) -> Channel {
        self.channel.read().clone()
    }

    /// Note that the services of `connection` call through this channel, so that it is
    /// marked stale with the others when the channel is given up for good.
    fn used_by(&self, connection: Weak<Connection>) {
        if connection.strong_count() == 0 {
            return;
        }
        let mut connections = self.connections.lock();
        connections.retain(|known| known.strong_count() > 0);
        if !connections.iter().any(|known| known.ptr_eq(&connection)) {
            connections.push(connection);
        }
    }

    /// Retry state for a new call.
    pub fn call_retry(&self) -> CallRetry {
        CallRetry {
            reconnect_id: self.reconnect.load(Ordering::Relaxed),
            backoff: crate::util::retry(
                CALL_RETRY_START_DELAY,
                CALL_RETRY_MAX_DELAY,
                CALL_RETRY_MAX_ATTEMPTS,
            ),
        }
    }

    /// Before retrying `call`: wait out its backoff, or fail once its retries are spent or the
    /// caller's deadline has passed (see [`crate::deadline`]); then reconnect, unless another
    /// call has reconnected since `call` last did.
    pub async fn retry(&self, call: &mut CallRetry) -> Result<Channel, ProtocolError> {
        match crate::deadline::wait(call.backoff.wait()).await {
            Some(true) if !crate::deadline::expired() => {}
            Some(false) => {
                lore_debug!(
                    "Giving up on a call to {} after {} retries",
                    self.remote_url,
                    call.backoff.counter()
                );
                return Err(ProtocolError::from(lore_base::error::Disconnected));
            }
            _ => {
                lore_debug!(
                    "Giving up on a call to {} at its caller's deadline",
                    self.remote_url
                );
                return Err(ProtocolError::from(lore_base::error::Disconnected));
            }
        }
        let channel = self.reconnect(call.reconnect_id).await?;
        call.reconnect_id = self.reconnect.load(Ordering::Relaxed);
        Ok(channel)
    }

    /// Wait for the answer to a call that only asks, and changes nothing on the server, until
    /// the caller's deadline if it has one (see [`crate::deadline`]): the call is then dropped,
    /// which withdraws it from the channel and leaves the channel to the other calls, and
    /// fails as disconnected.
    ///
    /// A channel that lost its server connects again by itself once the server is back, with
    /// no reconnect made here: whatever the server answers shows that it is no longer away.
    async fn answer<T>(
        &self,
        call: impl Future<Output = Result<T, ProtocolError>>,
    ) -> Result<T, ProtocolError> {
        let answer = crate::deadline::wait(call)
            .await
            .unwrap_or_else(|| Err(ProtocolError::from(lore_base::error::Disconnected)));
        if !matches!(answer, Err(ProtocolError::Disconnected(_))) {
            set_away(self.remote_url.as_str(), false);
        }
        answer
    }

    pub async fn repository_authz(
        &self,
        auth_url: &str,
        identity: &str,
        repository: RepositoryId,
    ) -> GRPCAuthRef {
        let key = (
            auth_url.to_string(),
            identity.to_string(),
            repository.to_string(),
        );

        if let Some(auth) = self.auth.get(&key) {
            return auth.clone();
        }

        let auth = GRPCAuth::new(
            auth_url,
            self.remote_url.host_str().unwrap_or_default(),
            identity,
            AuthScope::Repository(repository),
        )
        .await;

        self.auth.insert(key, auth.clone());
        auth
    }

    /// Obtains auth for a non-repository resource. The caller-supplied
    /// `resource` string is passed verbatim to the auth backend, scoping the
    /// resulting authorization token to that resource. The same string keys
    /// the connection-local cache.
    pub async fn custom_resource_authz(
        &self,
        auth_url: &str,
        identity: &str,
        resource: &str,
    ) -> GRPCAuthRef {
        let key = (
            auth_url.to_string(),
            identity.to_string(),
            resource.to_string(),
        );

        if let Some(auth) = self.auth.get(&key) {
            return auth.clone();
        }

        let auth = GRPCAuth::new(
            auth_url,
            self.remote_url.host_str().unwrap_or_default(),
            identity,
            AuthScope::Resource(resource.to_string()),
        )
        .await;

        self.auth.insert(key, auth.clone());
        auth
    }

    /// Replace a channel that is lost with a new one, unless another call already has.
    ///
    /// A caller without a deadline makes every reconnect attempt, minutes of them, and gives
    /// the channel up for good when they are spent. A caller with a deadline (see
    /// [`crate::deadline`]) waits for a reconnect in progress, and makes attempts of its own,
    /// only until then, and makes a single attempt while the remote is known to be away. It
    /// gives up without giving the channel up: the next call tries again.
    pub async fn reconnect(&self, reconnect_id: u32) -> Result<Channel, ProtocolError> {
        let deadline = crate::deadline::current();
        let abandoned = self.abandoned.load(Ordering::Relaxed);
        let Some(_permit) = crate::deadline::wait(self.reconnector.acquire()).await else {
            return Err(ProtocolError::from(lore_base::error::Disconnected));
        };

        let current_reconnect_id = self.reconnect.load(Ordering::Relaxed);
        if current_reconnect_id == 0 {
            // Reconnection failed, give up
            return Err(ProtocolError::from(lore_base::error::Disconnected));
        }
        if current_reconnect_id > reconnect_id {
            // Something else completed the reconnection already
            return Ok(self.channel());
        }
        if deadline.is_some_and(|deadline| {
            Instant::now() >= deadline || self.abandoned.load(Ordering::Relaxed) != abandoned
        }) {
            // Out of time, or the attempts this caller waited behind were given up: it shares
            // their failure, and the channel is left for the next call to reconnect.
            return Err(ProtocolError::from(lore_base::error::Disconnected));
        }

        let mut retry_count = 1;
        let max_attempts = reconnect_max_attempts();
        let mut retry =
            crate::util::retry(RECONNECT_START_DELAY, RECONNECT_MAX_DELAY, max_attempts);
        let away = deadline.is_some() && is_away(self.remote_url.as_str());

        loop {
            if deadline.is_some() {
                lore_info!(
                    "Reconnecting to {} attempt {retry_count}, for a request with a deadline",
                    self.remote_url
                );
            } else {
                lore_info!(
                    "Reconnecting to {} attempt {} / {}",
                    self.remote_url,
                    retry_count,
                    max_attempts
                );
            }

            let start = Instant::now();

            // A connection attempt that is given up at the caller's deadline has failed.
            let attempt = crate::deadline::wait(connect_to_endpoint(self.remote_url.as_str()))
                .await
                .unwrap_or_else(|| Err(ProtocolError::from(lore_base::error::Disconnected)));
            match attempt {
                Ok(channel) => {
                    let new_reconnect_id = 1 + self.reconnect.fetch_add(1, Ordering::Relaxed);

                    lore_debug!(
                        "gRPC reconnection to {} complete in {}ms ({reconnect_id} -> {new_reconnect_id})",
                        self.remote_url,
                        start.elapsed().as_millis()
                    );

                    {
                        let mut lock = self.channel.write();
                        *lock = channel.clone();
                    }
                    set_away(self.remote_url.as_str(), false);

                    lore_info!("Reconnected to {}", self.remote_url);

                    return Ok(channel);
                }
                Err(err) => {
                    lore_debug!("Reconnect attempt failed: {err}");
                    match next_attempt(&mut retry, deadline, away).await {
                        Ok(()) => {}
                        Err(GaveUp::Exhausted) => {
                            lore_debug!("Reconnect attempts exhausted, giving up");
                            // Indicate that any pending commands entering this flow should give up
                            self.reconnect.store(0, Ordering::Relaxed);
                            for connection in self.connections.lock().iter() {
                                if let Some(connection) = connection.upgrade() {
                                    connection.stale.store(true, Ordering::Relaxed);
                                }
                            }
                            return Err(err);
                        }
                        Err(GaveUp::Deadline) => {
                            lore_info!(
                                "{} did not answer in the time a request had: the next request tries again",
                                self.remote_url
                            );
                            set_away(self.remote_url.as_str(), true);
                            self.abandoned.fetch_add(1, Ordering::Relaxed);
                            return Err(ProtocolError::from(lore_base::error::Disconnected));
                        }
                    }
                }
            }

            retry_count += 1;
        }
    }
}

#[allow(clippy::type_complexity)]
static CONNECTION_MAP: OnceLock<Mutex<Option<HashMap<String, Arc<RwLock<Weak<GRPCConnection>>>>>>> =
    OnceLock::new();

async fn lock_connection(remote_url: &Url) -> Arc<RwLock<Weak<GRPCConnection>>> {
    let remote_url = remote_url.to_string();
    let mut map = CONNECTION_MAP.get_or_init(|| Mutex::new(None)).lock().await;
    if map.is_none() {
        map.replace(HashMap::new());
    }
    let map = map.as_mut().unwrap();
    if let Some(connection) = map.get(&remote_url) {
        return connection.clone();
    }

    let connection = Arc::new(RwLock::new(Weak::new()));
    map.insert(remote_url, connection.clone());

    connection
}

const HTTP2_KEEP_ALIVE_INTERVAL: u64 = 30;
const HTTP2_KEEP_ALIVE_TIMEOUT: u64 = 20;

static USER_AGENT: OnceLock<String> = OnceLock::new();

/// Marker carrying this build's commit in the user agent, so the server can
/// require an exact build match (see `BUILD_MISMATCH_OVERRIDE_TOKEN`).
pub const BUILD_TOKEN_PREFIX: &str = "build/";

/// Appended when the operator has set `LORE_ALLOW_BUILD_MISMATCH`, asking the
/// server to admit a mismatched build. Break-glass only: it is a deliberate
/// request to run an unverified client/server pairing, and the server may refuse
/// to honour it.
pub const BUILD_MISMATCH_OVERRIDE_TOKEN: &str = "build-override/1";

/// True when the operator asked this client to tolerate a build mismatch.
pub fn build_mismatch_override_requested() -> bool {
    matches!(
        std::env::var("LORE_ALLOW_BUILD_MISMATCH").as_deref(),
        Ok("1") | Ok("true") | Ok("TRUE")
    )
}

/// User agent string for gRPC connections. Reads from `LORE_USER_AGENT` env var,
/// falls back to a default value.
///
/// The build commit rides here rather than in dedicated metadata because this
/// string is already attached to every gRPC request and is already surfaced
/// server-side (`grpc/tower/tracing.rs`), so the handshake needs no new plumbing.
/// A caller-supplied `LORE_USER_AGENT` is still honoured verbatim — it is the
/// documented escape hatch — so such a client simply cannot prove a match.
pub fn user_agent() -> &'static str {
    USER_AGENT
        .get_or_init(|| {
            if let Ok(explicit) = std::env::var("LORE_USER_AGENT") {
                return explicit;
            }
            let mut ua = format!(
                "lore-transport/{} {BUILD_TOKEN_PREFIX}{}",
                LORE_LIBRARY_VERSION.as_str(),
                lore_build_sha_short()
            );
            if build_mismatch_override_requested() {
                ua.push(' ');
                ua.push_str(BUILD_MISMATCH_OVERRIDE_TOKEN);
            }
            ua
        })
        .as_str()
}

/// Extract the build commit a peer advertised in its user agent, if any.
pub fn build_sha_from_user_agent(ua: &str) -> Option<&str> {
    ua.split_whitespace()
        .find_map(|part| part.strip_prefix(BUILD_TOKEN_PREFIX))
        .filter(|sha| !sha.is_empty())
}

/// Whether a peer asked to be admitted despite a build mismatch.
pub fn user_agent_requests_override(ua: &str) -> bool {
    ua.split_whitespace()
        .any(|part| part == BUILD_MISMATCH_OVERRIDE_TOKEN)
}

pub fn set_user_agent(name: String) -> bool {
    USER_AGENT.set(name).is_ok()
}

async fn connect_to_endpoint(remote: &str) -> Result<Channel, ProtocolError> {
    let mut endpoint = tonic::transport::Channel::from_shared(remote.to_string())
        .internal_with(|| format!("connect: {remote}"))?;

    let keep_alive_interval = std::env::var("LORE_HTTP2_KEEP_ALIVE_INTERVAL")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(HTTP2_KEEP_ALIVE_INTERVAL);
    let keep_alive_timeout = std::env::var("LORE_HTTP2_KEEP_ALIVE_TIMEOUT")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(HTTP2_KEEP_ALIVE_TIMEOUT);
    endpoint = endpoint
        .http2_keep_alive_interval(Duration::from_secs(keep_alive_interval))
        .keep_alive_timeout(Duration::from_secs(keep_alive_timeout));

    if remote.starts_with("https://") {
        endpoint = endpoint
            .tls_config(
                ClientTlsConfig::new()
                    .assume_http2(true)
                    .with_native_roots(),
            )
            .internal_with(|| format!("configuring TLS for {remote}"))?;
    }
    let user_agent = user_agent();
    endpoint = endpoint
        .user_agent(user_agent)
        .internal_with(|| format!("setting user agent for {remote}"))?;

    lore_trace!("Set user agent to {user_agent}");

    endpoint = endpoint.connect_timeout(Duration::from_secs(GRPC_CONNECT_TIMEOUT_SECS));

    // A failed transport connect means the server is unreachable; classify it
    // as `Disconnected`. The transport error has no variant to preserve, so log
    // it before collapsing.
    let channel = match endpoint.connect().await {
        Ok(channel) => channel,
        Err(err) => {
            lore_debug!("gRPC connection to {remote} failed: {err}");
            return Err(ProtocolError::from(lore_base::error::Disconnected));
        }
    };

    let channel = ServiceBuilder::new()
        .layer(RequestLoggerLayer {})
        .service(channel);

    Ok(channel)
}

pub async fn connect(
    connection: Weak<Connection>,
    remote_url: &str,
    reuse: bool,
) -> Result<Arc<GRPCConnection>, ProtocolError> {
    let parsed_url =
        Url::parse(remote_url).internal_with(|| format!("remote {remote_url} is invalid"))?;

    let host = parsed_url
        .host_str()
        .ok_or_else(|| ProtocolError::internal(format!("remote {remote_url} is invalid")))?;

    // Possible HTTPS schemes: urcs, grpcs, lores
    let (scheme, default_port) = if parsed_url.scheme().ends_with("s") {
        ("https", GRPCS_PORT_DEFAULT)
    } else {
        ("http", GRPC_PORT_DEFAULT)
    };

    // Use the LORE_GRPC_PORT env var as a temporary way to support
    // TLS-terminated LBs listening on a separate port in deployments
    let port = std::env::var("LORE_GRPC_PORT")
        .unwrap_or(parsed_url.port().unwrap_or(default_port).to_string());

    let remote = Url::parse(&format!("{scheme}://{host}:{port}"))
        .internal(&format!("remote {remote_url} is invalid"))?;

    let map_lock = lock_connection(&remote).await;
    let connection_lock = if reuse {
        let lock = map_lock.write().await;
        if let Some(channel) = lock.upgrade()
            && channel.reconnect.load(Ordering::Relaxed) > 0
        {
            lore_trace!("gRPC reusing previous connection: {remote}");
            channel.used_by(connection);
            return Ok(channel);
        }
        lore_trace!("gRPC found no previous valid connection: {remote}");
        Some(lock)
    } else {
        lore_trace!("gRPC unique connection: {remote}");
        None
    };

    lore_debug!("gRPC connecting: {remote}");

    let start = Instant::now();
    let channel = connect_to_endpoint(remote.as_str()).await?;

    lore_debug!(
        "gRPC connected in {}ms: {remote}",
        start.elapsed().as_millis()
    );

    let user = connection;
    let connection = Arc::new(GRPCConnection {
        connections: parking_lot::Mutex::new(Vec::new()),
        remote_url: remote,
        channel: parking_lot::RwLock::new(channel),
        auth: DashMap::new(),
        reconnect: AtomicU32::new(1),
        reconnector: Semaphore::new(1),
        abandoned: AtomicU32::new(0),
    });
    set_away(connection.remote_url.as_str(), false);
    connection.used_by(user);

    if let Some(mut lock) = connection_lock {
        *lock = Arc::downgrade(&connection);
        lore_trace!("Stored established gRPC connection");
    }

    Ok(connection)
}

async fn handle_error(retry: &mut crate::util::Retry, status: Status) -> Result<(), ProtocolError> {
    match status.code() {
        tonic::Code::ResourceExhausted => {
            if !retry.wait().await {
                return Err(ProtocolError::from(status));
            }
        }
        _ => return Err(ProtocolError::from(status)),
    }
    Ok(())
}

#[allow(clippy::unused_async)]
pub async fn storage_client(
    connection: Arc<GRPCConnection>,
    auth_url: &str,
    identity: &str,
    _repository: RepositoryId,
) -> Result<Arc<dyn Storage>, ProtocolError> {
    lore_trace!("Connecting gRPC storage client");

    let storage_client = storage_client::StorageService::new(connection.channel());

    let storage = GRPCStorage {
        connection,
        client: storage_client,
        auth_url: auth_url.to_string(),
        identity: identity.to_string(),
        session_counter: std::sync::atomic::AtomicU32::new(1),
        sessions: DashMap::new(),
    };

    lore_trace!("Connecting gRPC storage client complete");

    Ok(Arc::new(storage))
}

pub async fn revision_client(
    connection: Arc<GRPCConnection>,
    auth_url: &str,
    identity: &str,
    repository: RepositoryId,
) -> Result<Arc<dyn Revision>, ProtocolError> {
    lore_trace!("Creating gRPC revision client");

    let revision_client = revision_client::RevisionService::new(
        connection.channel(),
        repository,
        connection
            .repository_authz(auth_url, identity, repository)
            .await,
    );

    let revision = GRPCRevision {
        connection,
        client: RwLock::new(revision_client),
        auth_url: auth_url.to_string(),
        identity: identity.to_string(),
        repository,
    };

    lore_trace!("Connecting gRPC revision client complete");

    Ok(Arc::new(revision))
}

pub async fn admin_client(
    connection: Arc<GRPCConnection>,
    auth_url: &str,
    identity: &str,
    repository: RepositoryId,
) -> Result<Arc<dyn Admin>, ProtocolError> {
    lore_trace!("Creating gRPC admin client");

    let admin_client = admin_client::AdminService::new(
        connection.channel(),
        repository,
        connection
            .repository_authz(auth_url, identity, repository)
            .await,
    );

    let admin = GRPCAdmin {
        connection,
        client: RwLock::new(admin_client),
        auth_url: auth_url.to_string(),
        identity: identity.to_string(),
        repository,
    };

    lore_trace!("Connecting gRPC admin client complete");

    Ok(Arc::new(admin))
}

pub async fn repository_client(
    connection: Arc<GRPCConnection>,
    auth_url: &str,
    identity: &str,
) -> Result<Arc<dyn Repository>, ProtocolError> {
    lore_trace!("Connecting gRPC repository client");

    let repository_client = repository_client::RepositoryService::new(
        connection.channel(),
        connection
            .repository_authz(auth_url, identity, RepositoryId::default())
            .await,
    );

    let repository = GRPCRepository {
        connection,
        client: RwLock::new(repository_client),
        auth_url: auth_url.to_string(),
        identity: identity.to_string(),
    };

    lore_trace!("Connecting gRPC repository client complete");

    Ok(Arc::new(repository))
}

pub async fn lock_client(
    connection: Arc<GRPCConnection>,
    auth_url: &str,
    identity: &str,
    repository: RepositoryId,
) -> Result<Arc<dyn Lock>, ProtocolError> {
    lore_trace!("Connecting gRPC lock client");

    let lock_client = lock_client::LockService::new(
        connection.channel(),
        repository,
        connection
            .repository_authz(auth_url, identity, repository)
            .await,
    );

    let lock = GRPCLock {
        connection,
        repository,
        client: RwLock::new(lock_client),
        auth_url: auth_url.to_string(),
        identity: identity.to_string(),
    };

    lore_trace!("Connecting gRPC lock client complete");

    Ok(Arc::new(lock))
}

pub fn environment_client(
    connection: Arc<GRPCConnection>,
) -> Result<Arc<dyn Environment>, ProtocolError> {
    lore_trace!("Connecting gRPC environment client");

    let environment_client = environment_client::EnvironmentService::new(connection.channel());

    let environment = GRPCEnvironment {
        connection,
        client: RwLock::new(environment_client),
    };

    lore_trace!("Connecting gRPC environment client complete");

    Ok(Arc::new(environment))
}

pub async fn storage(
    connection: Weak<Connection>,
    remote_url: &str,
    auth_url: &str,
    identity: &str,
    repository: RepositoryId,
    index: usize,
) -> Result<Arc<dyn Storage>, ProtocolError> {
    // We open multiple storage connections, only reuse previous connections for the first
    let reuse = index == 0;
    let connection = connect(connection, remote_url, reuse).await?;
    storage_client(connection, auth_url, identity, repository).await
}

pub async fn revision(
    connection: Weak<Connection>,
    remote_url: &str,
    auth_url: &str,
    identity: &str,
    repository: RepositoryId,
) -> Result<Arc<dyn Revision>, ProtocolError> {
    let connection = connect(connection, remote_url, true).await?;
    revision_client(connection, auth_url, identity, repository).await
}

pub async fn repository(
    connection: Weak<Connection>,
    remote_url: &str,
    auth_url: &str,
    identity: &str,
) -> Result<Arc<dyn Repository>, ProtocolError> {
    let connection = connect(connection, remote_url, true).await?;
    repository_client(connection, auth_url, identity).await
}

pub async fn lock(
    connection: Weak<Connection>,
    remote_url: &str,
    auth_url: &str,
    identity: &str,
    repository: RepositoryId,
) -> Result<Arc<dyn Lock>, ProtocolError> {
    let connection = connect(connection, remote_url, true).await?;
    lock_client(connection, auth_url, identity, repository).await
}

pub async fn admin(
    connection: Weak<Connection>,
    remote_url: &str,
    auth_url: &str,
    identity: &str,
    repository: RepositoryId,
) -> Result<Arc<dyn Admin>, ProtocolError> {
    let connection = connect(connection, remote_url, true).await?;
    admin_client(connection, auth_url, identity, repository).await
}

pub async fn environment(
    connection: Weak<Connection>,
    remote_url: &str,
) -> Result<Arc<dyn Environment>, ProtocolError> {
    let connection = connect(connection, remote_url, true).await?;
    environment_client(connection)
}

struct RequestScopedCounter {
    counter: Arc<AtomicU64>,
}

impl RequestScopedCounter {
    pub fn new(counter: Arc<AtomicU64>) -> Self {
        counter.fetch_add(1, std::sync::atomic::Ordering::Release);
        RequestScopedCounter { counter }
    }
}

impl Drop for RequestScopedCounter {
    fn drop(&mut self) {
        self.counter
            .fetch_sub(1, std::sync::atomic::Ordering::Release);
    }
}

struct GRPCAdmin {
    connection: Arc<GRPCConnection>,
    client: RwLock<admin_client::AdminService>,
    auth_url: String,
    identity: String,
    repository: RepositoryId,
}

impl GRPCAdmin {
    async fn reconnect(&self, call: &mut CallRetry) -> Result<(), ProtocolError> {
        let channel = self.connection.retry(call).await?;

        let mut lock = self.client.write().await;
        *lock = admin_client::AdminService::new(
            channel,
            self.repository,
            self.connection
                .repository_authz(
                    self.auth_url.as_str(),
                    self.identity.as_str(),
                    self.repository,
                )
                .await,
        );

        Ok(())
    }
}

#[async_trait]
impl Admin for GRPCAdmin {
    async fn obliterate(&self, address: Address) -> Result<(), ProtocolError> {
        let mut call = self.connection.call_retry();
        loop {
            let result = self.client.read().await.obliterate(address).await;
            match result {
                Err(ProtocolError::Disconnected(_)) => {
                    self.reconnect(&mut call).await?;
                }
                result => return result,
            }
        }
    }
}

/// Storage protocol implementation over gRPC
struct GRPCStorage {
    connection: Arc<GRPCConnection>,
    client: storage_client::StorageService,
    /// Auth URL for token exchange.
    auth_url: String,
    /// Identity for token exchange.
    identity: String,
    /// Client-local session counter for monotonic session IDs.
    session_counter: std::sync::atomic::AtomicU32,
    /// Client-local session map: `session_id` -> context for metadata injection.
    /// Built at `session_start` time with the session's shared authorization.
    sessions: DashMap<u32, storage_client::GrpcSessionContext>,
}

impl GRPCStorage {
    /// Look up the cached session context. Cheap `DashMap` read, no auth token fetch.
    fn session_context(
        &self,
        session_id: u32,
    ) -> Result<storage_client::GrpcSessionContext, ProtocolError> {
        self.sessions
            .get(&session_id)
            .map(|entry| entry.value().clone())
            .ok_or_else(|| ProtocolError::internal("gRPC session not found"))
    }
}

#[async_trait]
impl Storage for GRPCStorage {
    async fn session_start(
        &self,
        repository: RepositoryId,
        correlation_id: &str,
    ) -> Result<u32, ProtocolError> {
        let auth = self
            .connection
            .repository_authz(&self.auth_url, &self.identity, repository)
            .await;

        let session_id = self
            .session_counter
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.sessions.insert(
            session_id,
            storage_client::GrpcSessionContext {
                repository,
                correlation_id: correlation_id.to_string(),
                auth,
            },
        );
        Ok(session_id)
    }

    async fn session_stop(&self, session_id: u32) -> Result<(), ProtocolError> {
        self.sessions.remove(&session_id);
        self.client.remove_session_streams(session_id);
        Ok(())
    }

    async fn get(
        &self,
        session_id: u32,
        address: &Address,
    ) -> Result<(Fragment, Bytes), ProtocolError> {
        let ctx = self.session_context(session_id)?;
        self.client.get(session_id, &ctx, address).await
    }

    async fn get_metadata(
        &self,
        session_id: u32,
        address: &Address,
    ) -> Result<Fragment, ProtocolError> {
        let ctx = self.session_context(session_id)?;
        self.client.get_metadata(session_id, &ctx, address).await
    }

    async fn put(
        &self,
        session_id: u32,
        address: Address,
        fragment: Fragment,
        payload: Option<Bytes>,
    ) -> Result<(), ProtocolError> {
        let ctx = self.session_context(session_id)?;
        self.client
            .put(session_id, &ctx, address, fragment, payload)
            .await
    }

    async fn query(&self, session_id: u32, address: &[Address]) -> Result<Bytes, ProtocolError> {
        let ctx = self.session_context(session_id)?;
        self.client.query(&ctx, address).await
    }

    async fn verify(
        &self,
        session_id: u32,
        address: &Address,
        heal: bool,
    ) -> Result<VerifyResult, ProtocolError> {
        let ctx = self.session_context(session_id)?;
        self.client.verify(&ctx, address, heal).await
    }

    async fn copy(
        &self,
        session_id: u32,
        source_repository: RepositoryId,
        source_address: Address,
        target_context: Context,
    ) -> Result<(), ProtocolError> {
        let ctx = self.session_context(session_id)?;
        self.client
            .copy(
                session_id,
                &ctx,
                source_repository,
                source_address,
                target_context,
            )
            .await
    }

    async fn mutable_load(
        &self,
        session_id: u32,
        key: &Hash,
        key_type: KeyType,
    ) -> Result<Hash, ProtocolError> {
        let ctx = self.session_context(session_id)?;
        self.client.mutable_load(&ctx, key, key_type).await
    }

    async fn mutable_store(
        &self,
        session_id: u32,
        key: Hash,
        value: Hash,
        key_type: KeyType,
    ) -> Result<(), ProtocolError> {
        let ctx = self.session_context(session_id)?;
        self.client.mutable_store(&ctx, key, value, key_type).await
    }

    async fn mutable_compare_and_swap(
        &self,
        session_id: u32,
        key: Hash,
        expected: Hash,
        value: Hash,
        key_type: KeyType,
    ) -> Result<Hash, ProtocolError> {
        let ctx = self.session_context(session_id)?;
        self.client
            .mutable_compare_and_swap(&ctx, key, expected, value, key_type)
            .await
    }
}

/// Revision protocol implementation over gRPC
struct GRPCRevision {
    connection: Arc<GRPCConnection>,
    client: RwLock<revision_client::RevisionService>,
    auth_url: String,
    identity: String,
    repository: RepositoryId,
}

impl GRPCRevision {
    async fn reconnect(&self, call: &mut CallRetry) -> Result<(), ProtocolError> {
        let channel = self.connection.retry(call).await?;

        let mut lock = self.client.write().await;
        *lock = revision_client::RevisionService::new(
            channel,
            self.repository,
            self.connection
                .repository_authz(
                    self.auth_url.as_str(),
                    self.identity.as_str(),
                    self.repository,
                )
                .await,
        );

        Ok(())
    }
}

#[async_trait]
impl Revision for GRPCRevision {
    async fn branch_create(
        &self,
        branch: BranchId,
        name: &str,
        category: &str,
        creator: &str,
        stack: &[BranchPoint],
    ) -> Result<Hash, ProtocolError> {
        let mut call = self.connection.call_retry();
        loop {
            let result = self
                .client
                .read()
                .await
                .branch_create(branch, name, category, creator, stack)
                .await;
            match result {
                Err(ProtocolError::Disconnected(_)) => {
                    self.reconnect(&mut call).await?;
                }
                result => return result,
            }
        }
    }

    async fn branch_delete(&self, branch: BranchId) -> Result<(), ProtocolError> {
        let mut call = self.connection.call_retry();
        loop {
            let result = self.client.read().await.branch_delete(branch).await;
            match result {
                Err(ProtocolError::Disconnected(_)) => {
                    self.reconnect(&mut call).await?;
                }
                result => return result,
            }
        }
    }

    async fn branch_query(
        &self,
        branch: Option<BranchId>,
        name: Option<&str>,
    ) -> Result<BranchQueryResponse, ProtocolError> {
        let mut call = self.connection.call_retry();
        loop {
            let result = self
                .connection
                .answer(async { self.client.read().await.branch_query(branch, name).await })
                .await;
            match result {
                Err(ProtocolError::Disconnected(_)) => {
                    self.reconnect(&mut call).await?;
                }
                result => return result,
            }
        }
    }

    async fn branch_push(
        &self,
        branch: BranchId,
        latest: Hash,
        force: bool,
        fast_forward_merge: bool,
    ) -> Result<BranchPushResponse, ProtocolError> {
        let mut call = self.connection.call_retry();
        loop {
            let result = self
                .client
                .read()
                .await
                .branch_push(branch, latest, force, fast_forward_merge)
                .await;
            match result {
                Err(ProtocolError::Disconnected(_)) => {
                    self.reconnect(&mut call).await?;
                }
                result => return result,
            }
        }
    }

    async fn branch_list(&self) -> Result<BranchListResponse, ProtocolError> {
        let mut call = self.connection.call_retry();
        loop {
            let result = self
                .connection
                .answer(async { self.client.read().await.branch_list().await })
                .await;
            match result {
                Err(ProtocolError::Disconnected(_)) => {
                    self.reconnect(&mut call).await?;
                }
                result => return result,
            }
        }
    }

    async fn revision_list(
        &self,
        signature: RevisionListStart,
    ) -> Result<RevisionListResponse, ProtocolError> {
        let mut call = self.connection.call_retry();
        loop {
            let result = self
                .client
                .read()
                .await
                .revision_list(signature.clone())
                .await;
            match result {
                Err(ProtocolError::Disconnected(_)) => {
                    self.reconnect(&mut call).await?;
                }
                result => return result,
            }
        }
    }

    async fn branch_metadata_get(&self, branch: BranchId) -> Result<Hash, ProtocolError> {
        let mut call = self.connection.call_retry();
        loop {
            let result = self.client.read().await.branch_metadata_get(branch).await;
            match result {
                Err(ProtocolError::Disconnected(_)) => {
                    self.reconnect(&mut call).await?;
                }
                result => return result,
            }
        }
    }

    async fn branch_metadata_set(
        &self,
        branch: BranchId,
        expected: Hash,
        new: Hash,
    ) -> Result<MetadataSetResult, ProtocolError> {
        let mut call = self.connection.call_retry();
        loop {
            let result = self
                .client
                .read()
                .await
                .branch_metadata_set(branch, expected, new)
                .await;
            match result {
                Err(ProtocolError::Disconnected(_)) => {
                    self.reconnect(&mut call).await?;
                }
                result => return result,
            }
        }
    }
}

/// Repository protocol implementation over gRPC
struct GRPCRepository {
    connection: Arc<GRPCConnection>,
    client: RwLock<repository_client::RepositoryService>,
    auth_url: String,
    identity: String,
}

impl GRPCRepository {
    async fn reconnect(&self, call: &mut CallRetry) -> Result<(), ProtocolError> {
        let channel = self.connection.retry(call).await?;

        let mut lock = self.client.write().await;
        *lock = repository_client::RepositoryService::new(
            channel,
            self.connection
                .repository_authz(
                    self.auth_url.as_str(),
                    self.identity.as_str(),
                    RepositoryId::default(),
                )
                .await,
        );

        Ok(())
    }
}

#[async_trait]
impl Repository for GRPCRepository {
    #[allow(clippy::too_many_arguments)]
    async fn create(
        &self,
        id: RepositoryId,
        name: &str,
        description: &str,
        default_branch_id: Context,
        default_branch_name: &str,
        creator: &str,
        created: u64,
    ) -> Result<RepositoryData, ProtocolError> {
        let mut call = self.connection.call_retry();
        loop {
            let result = self
                .client
                .read()
                .await
                .create(
                    id,
                    name,
                    description,
                    default_branch_id,
                    default_branch_name,
                    creator,
                    created,
                )
                .await;
            match result {
                Err(ProtocolError::Disconnected(_)) => {
                    self.reconnect(&mut call).await?;
                }
                result => return result,
            }
        }
    }

    async fn delete(&self, id: RepositoryId) -> Result<(), ProtocolError> {
        let mut call = self.connection.call_retry();
        loop {
            let result = self.client.read().await.delete(id).await;
            match result {
                Err(ProtocolError::Disconnected(_)) => {
                    self.reconnect(&mut call).await?;
                }
                result => return result,
            }
        }
    }

    async fn query(
        &self,
        id: Option<RepositoryId>,
        name: Option<&str>,
    ) -> Result<RepositoryData, ProtocolError> {
        let mut call = self.connection.call_retry();
        loop {
            let result = self.client.read().await.query(id, name).await;
            match result {
                Err(ProtocolError::Disconnected(_)) => {
                    self.reconnect(&mut call).await?;
                }
                result => return result,
            }
        }
    }

    async fn list(&self) -> Result<Vec<RepositoryData>, ProtocolError> {
        let mut call = self.connection.call_retry();
        loop {
            let result = self.client.read().await.list().await;
            match result {
                Err(ProtocolError::Disconnected(_)) => {
                    self.reconnect(&mut call).await?;
                }
                result => return result,
            }
        }
    }

    async fn metadata_get(&self, id: RepositoryId) -> Result<Hash, ProtocolError> {
        let mut call = self.connection.call_retry();
        loop {
            let result = self.client.read().await.metadata_get(id).await;
            match result {
                Err(ProtocolError::Disconnected(_)) => {
                    self.reconnect(&mut call).await?;
                }
                result => return result,
            }
        }
    }

    async fn metadata_set(
        &self,
        id: RepositoryId,
        expected: Hash,
        new: Hash,
    ) -> Result<MetadataSetResult, ProtocolError> {
        let mut call = self.connection.call_retry();
        loop {
            let result = self
                .client
                .read()
                .await
                .metadata_set(id, expected, new)
                .await;
            match result {
                Err(ProtocolError::Disconnected(_)) => {
                    self.reconnect(&mut call).await?;
                }
                result => return result,
            }
        }
    }
}

/// Lock protocol implementation over gRPC
struct GRPCLock {
    connection: Arc<GRPCConnection>,
    client: RwLock<lock_client::LockService>,
    auth_url: String,
    identity: String,
    repository: RepositoryId,
}

impl GRPCLock {
    async fn reconnect(&self, call: &mut CallRetry) -> Result<(), ProtocolError> {
        let channel = self.connection.retry(call).await?;

        let mut lock = self.client.write().await;
        *lock = lock_client::LockService::new(
            channel,
            self.repository,
            self.connection
                .repository_authz(
                    self.auth_url.as_str(),
                    self.identity.as_str(),
                    self.repository,
                )
                .await,
        );

        Ok(())
    }
}

#[async_trait]
impl Lock for GRPCLock {
    async fn lock(
        &self,
        resources: &[LockResource],
        owner: Option<&str>,
    ) -> Result<Vec<LockData>, ProtocolError> {
        let mut call = self.connection.call_retry();
        loop {
            let result = self.client.read().await.lock(resources, owner).await;
            match result {
                Err(ProtocolError::Disconnected(_)) => {
                    self.reconnect(&mut call).await?;
                }
                result => return result,
            }
        }
    }

    async fn query(
        &self,
        branch: Option<BranchId>,
        owner: Option<&str>,
        description: Option<&str>,
    ) -> Result<Vec<LockData>, ProtocolError> {
        let mut call = self.connection.call_retry();
        loop {
            let result = self
                .client
                .read()
                .await
                .query(branch, owner, description)
                .await;
            match result {
                Err(ProtocolError::Disconnected(_)) => {
                    self.reconnect(&mut call).await?;
                }
                result => return result,
            }
        }
    }

    async fn status(&self, resources: &[LockResource]) -> Result<Vec<LockData>, ProtocolError> {
        let mut call = self.connection.call_retry();
        loop {
            let result = self.client.read().await.status(resources).await;
            match result {
                Err(ProtocolError::Disconnected(_)) => {
                    self.reconnect(&mut call).await?;
                }
                result => return result,
            }
        }
    }

    async fn unlock(&self, resources: &[LockResource]) -> Result<Vec<LockResource>, ProtocolError> {
        let mut call = self.connection.call_retry();
        loop {
            let result = self.client.read().await.unlock(resources).await;
            match result {
                Err(ProtocolError::Disconnected(_)) => {
                    self.reconnect(&mut call).await?;
                }
                result => return result,
            }
        }
    }
}

/// Environment protocol implementation over gRPC
struct GRPCEnvironment {
    connection: Arc<GRPCConnection>,
    client: RwLock<environment_client::EnvironmentService>,
}

impl GRPCEnvironment {
    async fn reconnect(&self, call: &mut CallRetry) -> Result<(), ProtocolError> {
        let channel = self.connection.retry(call).await?;

        let mut lock = self.client.write().await;
        *lock = environment_client::EnvironmentService::new(channel);

        Ok(())
    }
}

#[async_trait]
impl Environment for GRPCEnvironment {
    async fn get(&self) -> Result<EnvironmentConfig, ProtocolError> {
        let mut call = self.connection.call_retry();
        loop {
            let result = self.client.read().await.get().await;
            match result {
                Err(ProtocolError::Disconnected(_)) => {
                    self.reconnect(&mut call).await?;
                }
                result => return result,
            }
        }
    }
}

#[cfg(test)]
mod build_handshake_tests {
    use super::*;

    #[test]
    fn user_agent_advertises_this_build() {
        let ua = format!(
            "lore-transport/0.8.6-nightly+0 {BUILD_TOKEN_PREFIX}{}",
            lore_build_sha_short()
        );
        assert_eq!(build_sha_from_user_agent(&ua), Some(lore_build_sha_short()));
        assert!(!user_agent_requests_override(&ua));
    }

    #[test]
    fn override_token_is_detected_only_when_present() {
        let plain = "lore-transport/x build/abc123def456";
        let overridden = "lore-transport/x build/abc123def456 build-override/1";
        assert!(!user_agent_requests_override(plain));
        assert!(user_agent_requests_override(overridden));
        // The build is still readable alongside an override request.
        assert_eq!(build_sha_from_user_agent(overridden), Some("abc123def456"));
    }

    #[test]
    fn a_user_agent_without_a_build_token_cannot_prove_a_match() {
        // Pre-handshake clients, and anything using the LORE_USER_AGENT escape
        // hatch, advertise no build: the server must treat this as unmatchable.
        assert_eq!(
            build_sha_from_user_agent("lore-transport/0.8.6-nightly+0"),
            None
        );
        assert_eq!(build_sha_from_user_agent("grpc-go/1.2"), None);
        assert_eq!(build_sha_from_user_agent(""), None);
        // An empty build token is not a build.
        assert_eq!(build_sha_from_user_agent("lore-transport/x build/"), None);
    }

    #[test]
    fn this_binary_knows_its_own_commit() {
        // Guards the stamping path: a build that cannot name its commit would
        // silently opt out of the handshake.
        assert!(
            !lore_base::version::lore_build_sha_is_unknown(),
            "build SHA was not stamped; check LORE_BUILD_SHA / git availability in build-helper.rs"
        );
        assert_eq!(lore_build_sha_short().len(), 12);
    }
}

#[cfg(test)]
mod call_retry_tests {
    use std::sync::atomic::AtomicUsize;
    use std::time::Duration;

    use lore_proto::lore::revision::v1 as revision_v1;
    use lore_proto::lore::revision::v1::revision_service_server::RevisionService;
    use lore_proto::lore::revision::v1::revision_service_server::RevisionServiceServer;
    use tonic::Request;
    use tonic::Response;

    use super::*;

    /// A revision server that answers every call with `code` and counts the calls.
    struct Unavailable {
        calls: Arc<AtomicUsize>,
        code: tonic::Code,
    }

    impl Unavailable {
        fn answer<T>(&self) -> Result<Response<T>, Status> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Err(Status::new(self.code, "test server: unavailable"))
        }
    }

    #[async_trait]
    impl RevisionService for Unavailable {
        type BranchListStream =
            tokio_stream::Empty<Result<revision_v1::BranchListResponse, Status>>;

        async fn branch_create(
            &self,
            _: Request<revision_v1::BranchCreateRequest>,
        ) -> Result<Response<revision_v1::BranchCreateResponse>, Status> {
            self.answer()
        }
        async fn branch_delete(
            &self,
            _: Request<revision_v1::BranchDeleteRequest>,
        ) -> Result<Response<revision_v1::BranchDeleteResponse>, Status> {
            self.answer()
        }
        async fn branch_get(
            &self,
            _: Request<revision_v1::BranchGetRequest>,
        ) -> Result<Response<revision_v1::BranchGetResponse>, Status> {
            self.answer()
        }
        async fn branch_list(
            &self,
            _: Request<revision_v1::BranchListRequest>,
        ) -> Result<Response<Self::BranchListStream>, Status> {
            self.answer()
        }
        async fn branch_push(
            &self,
            _: Request<revision_v1::BranchPushRequest>,
        ) -> Result<Response<revision_v1::BranchPushResponse>, Status> {
            self.answer()
        }
        async fn branch_metadata_get(
            &self,
            _: Request<revision_v1::BranchMetadataGetRequest>,
        ) -> Result<Response<revision_v1::BranchMetadataGetResponse>, Status> {
            self.answer()
        }
        async fn branch_metadata_set(
            &self,
            _: Request<revision_v1::BranchMetadataSetRequest>,
        ) -> Result<Response<revision_v1::BranchMetadataSetResponse>, Status> {
            self.answer()
        }
        async fn revision_list(
            &self,
            _: Request<revision_v1::RevisionListRequest>,
        ) -> Result<Response<revision_v1::RevisionListResponse>, Status> {
            self.answer()
        }
    }

    /// A revision client on a real loopback connection to a server that always answers `code`.
    async fn client_of_unavailable_server(code: tonic::Code) -> (GRPCRevision, Arc<AtomicUsize>) {
        let calls = Arc::new(AtomicUsize::new(0));
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .and_then(|listener| listener.local_addr())
            .expect("a free loopback port")
            .port();
        let server = RevisionServiceServer::new(Unavailable {
            calls: calls.clone(),
            code,
        });
        // The server runs no Lore code, so it needs no LORE_CONTEXT.
        #[allow(clippy::disallowed_methods)]
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(server)
                .serve(([127, 0, 0, 1], port).into()),
        );
        let url = format!("lore://127.0.0.1:{port}");
        let mut connection = None;
        for _ in 0..50 {
            if let Ok(established) = connect(Weak::new(), &url, false).await {
                connection = Some(established);
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let connection = connection.expect("connect to the test server");
        let repository = RepositoryId::default();
        let client = revision_client::RevisionService::new(
            connection.channel(),
            repository,
            Arc::new(parking_lot::RwLock::new(GRPCAuth::default())),
        );
        let revision = GRPCRevision {
            connection,
            client: RwLock::new(client),
            auth_url: String::new(),
            identity: String::new(),
            repository,
        };
        (revision, calls)
    }

    /// A server that keeps answering a push as unavailable must fail the push after a bounded
    /// number of retries, spread over seconds. Before the bound, the client retried at once and
    /// for ever: tens of thousands of pushes a minute against one origin.
    #[tokio::test]
    async fn a_push_answered_unavailable_fails_after_bounded_retries() {
        for code in [tonic::Code::Unavailable, tonic::Code::Unknown] {
            let (revision, calls) = client_of_unavailable_server(code).await;
            let started = std::time::Instant::now();
            let push = revision.branch_push(BranchId::default(), Hash::default(), false, false);
            let outcome = tokio::time::timeout(Duration::from_secs(60), push)
                .await
                .expect("the push must give up on its own");
            let elapsed = started.elapsed();

            assert!(
                matches!(outcome, Err(ProtocolError::Disconnected(_))),
                "{code:?}: the push must fail as disconnected, got {:?}",
                outcome.err()
            );
            assert_eq!(
                calls.load(Ordering::SeqCst),
                1 + CALL_RETRY_MAX_ATTEMPTS,
                "{code:?}: the first attempt and each retry reach the server once"
            );
            assert!(
                elapsed >= Duration::from_secs(5),
                "{code:?}: the retries back off ({elapsed:?})"
            );
        }
    }
}
