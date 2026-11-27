// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
use std::collections::HashMap;
use std::future::Future;
use std::time::Duration;
use std::time::Instant;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use lore_base::error::Disconnected;
use lore_base::error::Maintenance;
use lore_base::error::NoRemote;
use lore_base::error::NotAuthenticated;
use lore_base::error::NotAuthorized;
use lore_base::error::NotFound;
use lore_base::error::NotSupported;
use lore_base::error::Oversized;
use lore_base::error::SlowDown;
use lore_base::lore_debug;
use lore_base::lore_trace;
use lore_base::lore_warn;
use lore_base::types::RepositoryId;
use lore_credential::get_domain_or_empty;
use lore_credential::insecure_decode_token;
use lore_credential::token_store;
use lore_credential::token_store::tokens_only_for_recipient_domain;
use lore_credential::verify_jwt_usage_for_remote;
use lore_error_set::prelude::*;
use tokio::sync::Mutex;

use crate::auth::authentication;
use crate::error::ProtocolError;

#[error_set]
pub enum ExchangeError {
    NotAuthenticated,
    NotAuthorized,
    Disconnected,
    SlowDown,
    Maintenance,
    NotFound,
    NoRemote,
    NotSupported,
    Oversized,
}

type AuthUrl = String;
type Identity = String;
type CacheResourceId = String;
type RecipientDomain = String;
type AuthzCache = Mutex<HashMap<(AuthUrl, Identity, CacheResourceId, RecipientDomain), String>>;

static AUTHZ_CACHE: std::sync::OnceLock<AuthzCache> = std::sync::OnceLock::new();

fn cache() -> &'static AuthzCache {
    AUTHZ_CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

pub fn is_expired(expires: u64) -> bool {
    let expires = expires as u128;
    let current_time = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis();
    current_time >= expires
}

/// What stands between a stored login and a token exchange, as far as this client can tell
/// without asking the auth service.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LoginProblem {
    /// A login is stored, and its token has expired.
    Expired,
    /// No login is stored that may be sent to the remote.
    Missing,
}

impl LoginProblem {
    /// What to tell the user, with the command that fixes it for the server at `remote_url`.
    pub fn describe(self, remote_url: &str) -> String {
        match self {
            LoginProblem::Expired => format!(
                "The login for {remote_url} has expired: log in again with `lore auth login \
                 {remote_url}`"
            ),
            LoginProblem::Missing => format!(
                "There is no login for {remote_url}: log in with `lore auth login {remote_url}`"
            ),
        }
    }
}

/// The login token stored for `identity` at `auth_url` that `domain` may be sent, or why
/// there is none to exchange.
///
/// A token that is missing or has expired in this process's copy of the credential store is
/// looked for in the store again first: `lore auth login` in another process may have
/// replaced it since this process read the store. A process that outlives its login (one
/// serving a mount) picks the new login up this way, for the same identity and domain.
async fn stored_login(
    auth_url: &str,
    identity: &str,
    domain: &str,
) -> Result<String, LoginProblem> {
    let mut reloaded = false;
    loop {
        let problem = match token_store::load_user_token(
            auth_url,
            identity,
            tokens_only_for_recipient_domain(domain.to_string()),
        )
        .await
        {
            Ok(token) => {
                let expired = lore_credential::user_info_from_token(token.clone())
                    .is_some_and(|info| is_expired(info.expires));
                if !expired {
                    return Ok(token);
                }
                LoginProblem::Expired
            }
            Err(_) => LoginProblem::Missing,
        };
        if reloaded || token_store::reload_tokens().await.is_err() {
            return Err(problem);
        }
        reloaded = true;
    }
}

/// Why no login stored for `auth_url` can be exchanged for an authorization on
/// `remote_domain`: that of `identity`, or with none given, any of them. `None` when a login
/// is stored and has not expired: an exchange that is refused all the same is refused for
/// what the login grants, which logging in again does not change. Looks in the credential
/// store again first, as [`stored_login`] does.
pub async fn login_problem(
    auth_url: &str,
    remote_domain: &str,
    identity: &str,
) -> Option<LoginProblem> {
    if auth_url.is_empty() {
        return None;
    }
    if !identity.is_empty() {
        return stored_login(auth_url, identity, remote_domain).await.err();
    }
    let mut problem = LoginProblem::Missing;
    for entry in stored_identities(auth_url).await {
        match stored_login(auth_url, &entry, remote_domain).await {
            Ok(_) => return None,
            Err(LoginProblem::Expired) => problem = LoginProblem::Expired,
            Err(LoginProblem::Missing) => {}
        }
    }
    Some(problem)
}

/// The identities with a login stored for `auth_url`, looking in the credential store again
/// when this process knows of none.
async fn stored_identities(auth_url: &str) -> Vec<String> {
    let identities = token_store::load_identities(auth_url)
        .await
        .unwrap_or_default();
    if !identities.is_empty() || token_store::reload_tokens().await.is_err() {
        return identities;
    }
    token_store::load_identities(auth_url)
        .await
        .unwrap_or_default()
}

/// Log `problem` with the login for the server at `remote_url` as an error, naming the
/// command that fixes it. A login that is refused fails every session and connection sharing
/// it at the same moment: the same message is logged once a second at most.
pub fn report_login_problem(problem: LoginProblem, remote_url: &str) {
    static LAST: parking_lot::Mutex<Option<(String, Instant)>> = parking_lot::Mutex::new(None);
    let message = problem.describe(remote_url);
    {
        let mut last = LAST.lock();
        if last
            .as_ref()
            .is_some_and(|(said, at)| *said == message && at.elapsed() < Duration::from_secs(1))
        {
            return;
        }
        *last = Some((message.clone(), Instant::now()));
    }
    lore_base::lore_error!("{message}");
}

/// Longest a renewal may take, exchanges included, so a stalled broker fails the renewal
/// instead of holding up the stream or session that waits on it.
pub const RENEW_TIMEOUT: Duration = Duration::from_secs(20);

// A renewal waits for the exchange to issue a token other than the expired one: the client's
// clock may trail the server's by a little.
const RENEW_START_BACKOFF_MS: u64 = 250;
const RENEW_MAX_BACKOFF_MS: u64 = 2_000;
const RENEW_MAX_ATTEMPTS: usize = 12;

/// JWT expiry in the milliseconds used by `is_expired`. This is only a scheduling hint;
/// deciding whether the token authorizes a request is the server's job.
pub(crate) fn token_expiry(token: &str) -> Option<u64> {
    insecure_decode_token(token)
        .ok()?
        .claims
        .expires
        .checked_mul(1000)
}

/// Whether `token` is a JWT whose expiry has not passed on this client's clock.
pub fn is_token_live(token: &str) -> bool {
    token_expiry(token).is_some_and(|expires| !is_expired(expires))
}

/// Exchange again until `exchange` yields an authorization token that is live and is not
/// `expired`, within [`RENEW_TIMEOUT`]. Returns the authentication and authorization tokens.
/// Fails when an exchange yields no authorization token, because the identity or its grant has
/// lapsed, or when no such token arrives in time.
pub async fn renew_authorization<F, Fut>(
    expired: &str,
    mut exchange: F,
) -> Result<(String, String), ProtocolError>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = (String, String, String)>,
{
    let attempt = async {
        let mut retry = crate::util::retry(
            RENEW_START_BACKOFF_MS,
            RENEW_MAX_BACKOFF_MS,
            RENEW_MAX_ATTEMPTS,
        );
        loop {
            let (authentication, authorization, identity) = exchange().await;
            if authorization.is_empty() {
                lore_debug!("Authorization renewal found no token for {identity}");
                return Err(ProtocolError::from(NotAuthorized));
            }
            if authorization != expired && is_token_live(&authorization) {
                return Ok((authentication, authorization));
            }
            if !retry.wait().await {
                lore_debug!("Authorization renewal for {identity} found no live token");
                return Err(ProtocolError::from(NotAuthorized));
            }
        }
    };
    tokio::time::timeout(RENEW_TIMEOUT, attempt)
        .await
        .unwrap_or_else(|_| {
            lore_debug!("Authorization renewal timed out");
            Err(ProtocolError::from(NotAuthorized))
        })
}

/// Exchanges an authentication token for a repository-scoped authorization
/// token via the registered `Authentication` implementation.
///
/// Checks the in-memory cache and on-disk token store first. On miss,
/// loads the authn token and delegates to the implementation's
/// `exchange_for_repository`. The returned authz token is cached in memory
/// and persisted to the token store.
///
/// Token store keys use `"{auth_url}/{repository_id}"` (no implementation-
/// specific prefix). The `Authentication` implementation handles resource ID
/// formatting internally.
pub async fn exchange(
    auth_url: &str,
    identity: &str,
    repository: RepositoryId,
    recipient_domain: String,
) -> Result<String, ExchangeError> {
    if auth_url.is_empty() {
        lore_debug!("No auth url, unable to perform authz exchange");
        return Err(NotSupported {
            operation: "No authentication configured on server".to_string(),
        }
        .into());
    }
    if identity.is_empty() {
        lore_debug!("No identity, unable to perform authz exchange");
        return Err(NotAuthenticated.into());
    }

    let auth_domain = get_domain_or_empty(auth_url);
    let auth_url = auth_url.to_string();
    let repo_id_str = repository.to_string();
    let cache_key = (
        auth_url.clone(),
        identity.to_string(),
        repo_id_str.clone(),
        recipient_domain.clone(),
    );
    // The cache lock covers lookups and inserts only; token store reads and the exchange itself
    // run without it, so a slow broker cannot hold up every other exchange.
    let mut token = {
        let cache = cache().lock().await;
        lore_trace!(
            "Check for cached authz token for {cache_key:?} in cache with {} tokens",
            cache.len()
        );
        cache.get(&cache_key).cloned().unwrap_or_default()
    };

    // Token store key: "{auth_url}/{repository_id}" (no urc- prefix)
    let token_store_key = format!("{auth_url}/{repo_id_str}");

    if !token.is_empty() {
        lore_trace!("Found cached authz token for {cache_key:?}");
    } else {
        lore_trace!("Check for token store authz token for {token_store_key:?}");
        token = token_store::load_user_token(
            &token_store_key,
            identity,
            tokens_only_for_recipient_domain(recipient_domain.clone()),
        )
        .await
        .unwrap_or_default();
    }

    if !token.is_empty() {
        lore_trace!("Validating token expiry");
        if let Some(user_info) = lore_credential::user_info_from_token(token.clone()) {
            if !is_expired(user_info.expires) {
                lore_trace!("Using authz token for {cache_key:?}");
                cache().lock().await.insert(cache_key, token.clone());
                return Ok(token.clone());
            } else {
                lore_debug!("Authz token for {cache_key:?} has expired");
            }
        } else {
            lore_warn!("Invalid authz token found for {cache_key:?}");
        }
    } else {
        lore_trace!("No stored authz token found for {cache_key:?}");
    }

    // Load authn token for the auth service domain. One that has expired is looked for in the
    // credential store again first (see `stored_login`); what the store then holds goes to
    // the auth service either way, which has the last word on it.
    lore_trace!("Authorizing using authn identity: {identity}");
    let _ = stored_login(auth_url.as_str(), identity, &auth_domain).await;
    let Some(auth_service_only_token) = lore_credential::user_info(
        auth_url.as_str(),
        identity,
        tokens_only_for_recipient_domain(auth_domain),
    )
    .await
    else {
        lore_debug!("Not authenticated, unable to perform authz exchange");
        return Err(NotAuthenticated.into());
    };
    lore_trace!("Authorizing using endpoint: {auth_url}");

    let time_start = Instant::now();

    // Delegate to the Authentication implementation
    let auth_impl = authentication::find(&auth_url)
        .forward::<ExchangeError>("Unable to connect to auth exchange endpoint")?;
    // The correlation_id is no longer available from ExecutionContext in lore-transport.
    // Pass an empty string -- the gRPC interceptor may inject it from ambient state.
    let correlation_id = String::new();

    lore_trace!("Send auth exchange request");
    let authz = auth_impl
        .exchange_for_repository(
            &auth_url,
            &auth_service_only_token.token,
            repository,
            &correlation_id,
        )
        .await
        .map_err(|err| {
            if err.is_not_authorized() {
                ExchangeError::from(NotAuthorized)
            } else {
                ExchangeError::internal_with_context(err, "Failed to exchange token")
            }
        })?;

    let token = authz.token;
    if token.is_empty() {
        return Err(ExchangeError::internal("Empty token response"));
    }
    let decoded_token = insecure_decode_token(&token)
        .internal("Could not decode token")
        .map_err(ExchangeError::from)?;
    verify_jwt_usage_for_remote(&decoded_token.claims, &recipient_domain).map_err(|err| {
        lore_warn!("{err}");
        ExchangeError::internal_with_context(
            err,
            "The token is not suitable for what you intend to do",
        )
    })?;

    lore_trace!(
        "Authorization with user token successful in {} ms",
        time_start.elapsed().as_millis()
    );

    lore_trace!("Cached authz token for {cache_key:?}");

    cache().lock().await.insert(cache_key, token.clone());

    let _ = token_store::store_user_token(
        &token_store_key,
        identity,
        &token,
        decoded_token.claims.acceptable_root_domains(),
    )
    .await
    .map_err(|err| {
        lore_warn!("Failed to store token: {err}");
    });

    Ok(token)
}

/// Exchanges an authentication token for an authorization token scoped to an
/// arbitrary resource identifier (non-repository). Mirrors `exchange` but
/// delegates to the implementation's `exchange_for_custom_resource`, letting
/// callers authorize against resources the `RepositoryId` model cannot express.
///
/// The `resource_id` is used verbatim as the cache/token-store key and is
/// passed unmodified to the auth backend.
pub async fn exchange_custom_resource(
    auth_url: &str,
    identity: &str,
    resource_id: &str,
    recipient_domain: String,
) -> Result<String, ExchangeError> {
    if auth_url.is_empty() {
        lore_debug!("No auth url, unable to perform authz exchange");
        return Err(NotSupported {
            operation: "No authentication configured on server".to_string(),
        }
        .into());
    }
    if identity.is_empty() {
        lore_debug!("No identity, unable to perform authz exchange");
        return Err(NotAuthenticated.into());
    }
    if resource_id.is_empty() {
        lore_debug!("No resource_id, unable to perform authz exchange");
        return Err(ExchangeError::internal(
            "Failed to exchange token: empty resource_id",
        ));
    }

    let auth_domain = get_domain_or_empty(auth_url);
    let auth_url = auth_url.to_string();
    let cache_key = (
        auth_url.clone(),
        identity.to_string(),
        resource_id.to_string(),
        recipient_domain.clone(),
    );
    // As in `exchange`: the cache lock covers lookups and inserts only.
    let mut token = {
        let cache = cache().lock().await;
        lore_trace!(
            "Check for cached authz token for {cache_key:?} in cache with {} tokens",
            cache.len()
        );
        cache.get(&cache_key).cloned().unwrap_or_default()
    };

    // Token store key: "{auth_url}/{resource_id}" -- same shape as the
    // repository variant, with the resource ID taking the repository slot.
    let token_store_key = format!("{auth_url}/{resource_id}");

    if !token.is_empty() {
        lore_trace!("Found cached authz token for {cache_key:?}");
    } else {
        lore_trace!("Check for token store authz token for {token_store_key:?}");
        token = token_store::load_user_token(
            &token_store_key,
            identity,
            tokens_only_for_recipient_domain(recipient_domain.clone()),
        )
        .await
        .unwrap_or_default();
    }

    if !token.is_empty() {
        lore_trace!("Validating token expiry");
        if let Some(user_info) = lore_credential::user_info_from_token(token.clone()) {
            if !is_expired(user_info.expires) {
                lore_trace!("Using authz token for {cache_key:?}");
                cache().lock().await.insert(cache_key, token.clone());
                return Ok(token.clone());
            } else {
                lore_debug!("Authz token for {cache_key:?} has expired");
            }
        } else {
            lore_warn!("Invalid authz token found for {cache_key:?}");
        }
    } else {
        lore_trace!("No stored authz token found for {cache_key:?}");
    }

    lore_trace!("Authorizing using authn identity: {identity}");
    let _ = stored_login(auth_url.as_str(), identity, &auth_domain).await;
    let Some(auth_service_only_token) = lore_credential::user_info(
        auth_url.as_str(),
        identity,
        tokens_only_for_recipient_domain(auth_domain),
    )
    .await
    else {
        lore_debug!("Not authenticated, unable to perform authz exchange");
        return Err(NotAuthenticated.into());
    };
    lore_trace!("Authorizing using endpoint: {auth_url}");

    let time_start = Instant::now();

    let auth_impl = authentication::find(&auth_url)
        .forward::<ExchangeError>("Unable to connect to auth exchange endpoint")?;
    // The correlation_id is no longer available from ExecutionContext in lore-transport.
    // Pass an empty string -- the gRPC interceptor may inject it from ambient state.
    let correlation_id = String::new();

    lore_trace!("Send auth exchange request");
    let authz = auth_impl
        .exchange_for_custom_resource(
            &auth_url,
            &auth_service_only_token.token,
            resource_id,
            &correlation_id,
        )
        .await
        .map_err(|err| {
            if err.is_not_authorized() {
                ExchangeError::from(NotAuthorized)
            } else {
                ExchangeError::internal_with_context(err, "Failed to exchange token")
            }
        })?;

    let token = authz.token;
    if token.is_empty() {
        return Err(ExchangeError::internal("Empty token response"));
    }
    let decoded_token = insecure_decode_token(&token)
        .internal("Could not decode token")
        .map_err(ExchangeError::from)?;
    verify_jwt_usage_for_remote(&decoded_token.claims, &recipient_domain).map_err(|err| {
        lore_warn!("{err}");
        ExchangeError::internal_with_context(
            err,
            "The token is not suitable for what you intend to do",
        )
    })?;

    lore_trace!(
        "Authorization with user token successful in {} ms",
        time_start.elapsed().as_millis()
    );

    lore_trace!("Cached authz token for {cache_key:?}");

    cache().lock().await.insert(cache_key, token.clone());

    let _ = token_store::store_user_token(
        &token_store_key,
        identity,
        &token,
        decoded_token.claims.acceptable_root_domains(),
    )
    .await
    .map_err(|err| {
        lore_warn!("Failed to store token: {err}");
    });

    Ok(token)
}

/// Resolves an identity and obtains authentication/authorization tokens.
///
/// Returned tuple: (`authentication_token`, `authorization_token`, `resolved_identity`)
///
/// If `identity` is empty, iterates over available identities for the given
/// `auth_url` and tries to find one that can authenticate (and optionally
/// authorize for the given repository).
pub async fn auth_exchange(
    auth_url: &str,
    remote_domain: &str,
    identity: &str,
    repository: RepositoryId,
) -> (String, String, String) {
    if !identity.is_empty() {
        return auth_exchange_for_identity(auth_url, remote_domain, identity, repository).await;
    }

    // No identity given, resolve one from available identities
    let identities = stored_identities(auth_url).await;
    if identities.is_empty() {
        lore_debug!("No identities found for {auth_url}");
        return (String::new(), String::new(), String::new());
    }

    if repository.is_zero() {
        // No resource, pick first identity with a valid authn token
        for entry in &identities {
            let result =
                auth_exchange_for_identity(auth_url, remote_domain, entry, repository).await;
            if !result.0.is_empty() {
                return result;
            }
        }
        return (String::new(), String::new(), String::new());
    }

    // Try each identity: first check for cached/stored authz token, then try exchange
    for entry in &identities {
        let result = auth_exchange_for_identity(auth_url, remote_domain, entry, repository).await;
        if !result.1.is_empty() {
            return result;
        }
    }

    lore_debug!("No identity could be authorized for repository {repository}");
    (String::new(), String::new(), String::new())
}

async fn auth_exchange_for_identity(
    auth_url: &str,
    remote_domain: &str,
    identity: &str,
    repository: RepositoryId,
) -> (String, String, String) {
    // Reject missing and expired authn tokens
    let authentication_token = match stored_login(auth_url, identity, remote_domain).await {
        Ok(token) => token,
        Err(LoginProblem::Missing) => {
            lore_debug!("Auth exchange failed, no user authentication token found for {identity}");
            return (String::new(), String::new(), String::new());
        }
        Err(LoginProblem::Expired) => {
            lore_debug!("Skipping identity {identity}, authn token is expired");
            return (String::new(), String::new(), String::new());
        }
    };

    // This will return the cached authz token if it is still valid,
    // or perform an authz exchange if needed
    let authorization_token = if !repository.is_zero() {
        exchange(auth_url, identity, repository, remote_domain.to_string())
            .await
            .inspect_err(|err| {
                lore_debug!("Auth exchange failed for repository {repository}: {err}");
            })
            .unwrap_or_default()
    } else {
        String::new()
    };

    // Dedupe these debug lines: the same identity getting reselected for the
    // same repository/domain pair on every authz refresh is the steady-state
    // and just spams the log. Re-emit only when the inputs change. The lock
    // is dropped before we log so the dispatch (file write, event channel)
    // cannot block other callers.
    if !authorization_token.is_empty() {
        static LAST_AUTHORIZED: parking_lot::Mutex<Option<(String, RepositoryId, String)>> =
            parking_lot::Mutex::new(None);
        let key = (identity.to_string(), repository, remote_domain.to_string());
        let changed = {
            let mut last = LAST_AUTHORIZED.lock();
            if last.as_ref() != Some(&key) {
                *last = Some(key);
                true
            } else {
                false
            }
        };
        if changed {
            lore_debug!(
                "Selected identity {identity}, authorized for repository {repository} on {remote_domain}"
            );
        }
    } else if repository.is_zero() {
        static LAST_AUTHENTICATED: parking_lot::Mutex<Option<(String, String)>> =
            parking_lot::Mutex::new(None);
        let key = (identity.to_string(), remote_domain.to_string());
        let changed = {
            let mut last = LAST_AUTHENTICATED.lock();
            if last.as_ref() != Some(&key) {
                *last = Some(key);
                true
            } else {
                false
            }
        };
        if changed {
            lore_debug!("Selected identity {identity}, authenticated for {remote_domain}");
        }
    }

    (
        authentication_token,
        authorization_token,
        identity.to_string(),
    )
}

/// Resolves an identity and obtains authentication/authorization tokens for an
/// arbitrary resource identifier.
///
/// Returned tuple: (`authentication_token`, `authorization_token`, `resolved_identity`)
///
/// Mirrors `auth_exchange`, but authorizes against a caller-supplied resource
/// identifier rather than a repository.
pub async fn auth_exchange_custom_resource(
    auth_url: &str,
    remote_domain: &str,
    identity: &str,
    resource_id: &str,
) -> (String, String, String) {
    if !identity.is_empty() {
        return auth_exchange_custom_resource_for_identity(
            auth_url,
            remote_domain,
            identity,
            resource_id,
        )
        .await;
    }

    let Ok(identities) = token_store::load_identities(auth_url).await else {
        lore_debug!("No identities found for {auth_url}");
        return (String::new(), String::new(), String::new());
    };

    for entry in &identities {
        let result =
            auth_exchange_custom_resource_for_identity(auth_url, remote_domain, entry, resource_id)
                .await;
        if !result.1.is_empty() {
            return result;
        }
    }

    lore_debug!("No identity could be authorized for resource {resource_id}");
    (String::new(), String::new(), String::new())
}

async fn auth_exchange_custom_resource_for_identity(
    auth_url: &str,
    remote_domain: &str,
    identity: &str,
    resource_id: &str,
) -> (String, String, String) {
    let authentication_token = match stored_login(auth_url, identity, remote_domain).await {
        Ok(token) => token,
        Err(LoginProblem::Missing) => {
            lore_debug!("Auth exchange failed, no user authentication token found for {identity}");
            return (String::new(), String::new(), String::new());
        }
        Err(LoginProblem::Expired) => {
            lore_debug!("Skipping identity {identity}, authn token is expired");
            return (String::new(), String::new(), String::new());
        }
    };

    let authorization_token =
        exchange_custom_resource(auth_url, identity, resource_id, remote_domain.to_string())
            .await
            .inspect_err(|err| {
                lore_debug!("Auth exchange failed for resource {resource_id}: {err}");
            })
            .unwrap_or_default();

    // Dedupe: same identity reselected for the same resource/domain on every
    // refresh is the steady-state — re-emit only when the inputs change.
    // Drop the lock before logging so dispatch can't block other callers.
    if !authorization_token.is_empty() {
        static LAST_RESOURCE_AUTHORIZED: parking_lot::Mutex<Option<(String, String, String)>> =
            parking_lot::Mutex::new(None);
        let key = (
            identity.to_string(),
            resource_id.to_string(),
            remote_domain.to_string(),
        );
        let changed = {
            let mut last = LAST_RESOURCE_AUTHORIZED.lock();
            if last.as_ref() != Some(&key) {
                *last = Some(key);
                true
            } else {
                false
            }
        };
        if changed {
            lore_debug!(
                "Selected identity {identity}, authorized for resource {resource_id} on {remote_domain}"
            );
        }
    }

    (
        authentication_token,
        authorization_token,
        identity.to_string(),
    )
}
