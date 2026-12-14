// SPDX-FileCopyrightText: 2026 Epic Games, Inc.
// SPDX-License-Identifier: MIT
use futures::FutureExt;
pub mod admin_service;
pub mod environment;
pub mod forwarded_requests;
pub mod forwarded_revision;
pub mod handlers;
pub mod lock_service;
pub mod notification_service;
pub mod repository;
pub mod revision;
pub mod server;
pub mod storage;
pub mod storage_service;
pub mod thinclient;

use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;

mod grpc_internal_server;
mod replication_service;
pub mod tower;

pub use admin_service::LoreAdminService;
pub use grpc_internal_server::GrpcInternalServerBuilder;
use lore_base::types::Context;
use lore_base::types::KeyType;
use lore_revision::lore::RepositoryId;
use lore_revision::metadata::MetadataError;
use lore_revision::repository::RepositoryWriteToken;
use lore_revision::repository::ServerContext;
use lore_revision::state::StateError;
use lore_transport::grpc::CORRELATION_ID_HEADER;
use lore_transport::grpc::PARTITION_ID_KEY;
use lore_transport::grpc::REPOSITORY_ID_KEY;
pub use repository::LoreRepositoryV1Service;
pub use revision::LoreRevisionV1Service;
pub use server::GrpcServerBuilder;
pub use storage_service::LoreStorageService;
pub use thinclient::LoreThinClientV1Service;
use tokio::sync::mpsc::Sender;
use tokio::time::timeout;
use tonic::Code;
use tonic::Extensions;
use tonic::Status;
use tonic::metadata::MetadataMap;
use tracing::debug;
use tracing::info;
use tracing::warn;

use crate::auth::Access;
use crate::auth::jwt::AuthorizationToken;
use crate::auth::jwt::ResourcePermission;
use crate::auth::jwt::effective_grants;
use crate::auth::jwt::verify_authorization;
use crate::auth::managed;
use crate::auth::managed::Governance;
use crate::hooks::traits::HookError;
use crate::hooks::traits::StatusCode;
use crate::protocol::storage::messages::MessageHandleError;
use crate::util::get_user_id_from_token_ref;

/// Matches the Infrastructure alerting rule regex
/// for what counts as an internal status code error
pub fn is_code_considered_server_error(code: &Code) -> bool {
    matches!(code, Code::Internal | Code::Unavailable | Code::Cancelled)
}

pub(crate) fn simple_map_message_handle_error(error: MessageHandleError) -> Status {
    map_message_handle_error_to_status(&error, None, None)
}

pub fn map_message_handle_error_to_status(
    error: &MessageHandleError,
    message: Option<String>,
    details: Option<Bytes>,
) -> Status {
    let (code, message) = match error {
        MessageHandleError::AuthorizationFailure(err) => (
            Code::PermissionDenied,
            message.unwrap_or_else(|| format!("Authorization failed {err}")),
        ),
        MessageHandleError::MissingToken => (
            Code::Unauthenticated,
            message.unwrap_or_else(|| "Missing auth token".into()),
        ),
        MessageHandleError::AlreadyConnected => (
            Code::FailedPrecondition,
            message.unwrap_or_else(|| "Already connected".into()),
        ),
        MessageHandleError::BranchExists => (
            Code::AlreadyExists,
            message.unwrap_or_else(|| "Branch already exists".into()),
        ),
        MessageHandleError::BranchMismatch => (
            Code::InvalidArgument,
            message.unwrap_or_else(|| "Branch mismatch".into()),
        ),
        MessageHandleError::BranchProtected => (
            Code::PermissionDenied,
            message.unwrap_or_else(|| "Branch protected".into()),
        ),
        MessageHandleError::FragmentNotFound => (
            Code::NotFound,
            message.unwrap_or_else(|| "Fragment not found".into()),
        ),
        MessageHandleError::HashMismatch => (
            Code::InvalidArgument,
            message.unwrap_or_else(|| "Hash mismatch".into()),
        ),
        MessageHandleError::InvalidParentBranch => (
            Code::InvalidArgument,
            message.unwrap_or_else(|| "Invalid parent branch".into()),
        ),
        MessageHandleError::InternalError => (
            Code::Internal,
            message.unwrap_or_else(|| "Internal error".into()),
        ),
        MessageHandleError::MutableDataNotFound(hash) => (
            Code::NotFound,
            message.unwrap_or_else(|| format!("No data found for hash: {hash}")),
        ),
        MessageHandleError::NoSuchBranch => (
            Code::NotFound,
            message.unwrap_or_else(|| "No such branch".into()),
        ),
        MessageHandleError::NotConnected => (
            Code::FailedPrecondition,
            message.unwrap_or_else(|| "Not connected".into()),
        ),
        MessageHandleError::NotImplemented => (
            Code::Internal,
            message.unwrap_or_else(|| "Operation not implemented".into()),
        ),
        MessageHandleError::QueryResultSizeMismatch => (
            Code::Internal,
            message.unwrap_or_else(|| "Query result size mismatch".into()),
        ),
        MessageHandleError::StoreFailure => (
            Code::Internal,
            message.unwrap_or_else(|| "Store failure".into()),
        ),
        MessageHandleError::SlowDown => (
            Code::ResourceExhausted,
            message.unwrap_or_else(|| "slowdown".into()),
        ),
        MessageHandleError::Oversized => (
            Code::OutOfRange,
            message.unwrap_or_else(|| "Oversized fragment or blob".into()),
        ),
        MessageHandleError::Metadata => (
            Code::Internal,
            message.unwrap_or_else(|| "Metadata failure".into()),
        ),
        MessageHandleError::HashFailed => (
            Code::InvalidArgument,
            message.unwrap_or_else(|| "Hash failed".into()),
        ),
        MessageHandleError::InvalidFragment => (
            Code::InvalidArgument,
            message.unwrap_or_else(|| "Invalid fragment".into()),
        ),
        MessageHandleError::HandlerTimeout => (
            Code::Cancelled,
            message.unwrap_or_else(|| "Request Handler Timeout".into()),
        ),
        MessageHandleError::SessionLimitReached => (
            Code::Unavailable,
            message.unwrap_or_else(|| "Session limit reached".into()),
        ),
        MessageHandleError::SessionExpired | MessageHandleError::SourceSessionExpired => (
            Code::PermissionDenied,
            message.unwrap_or_else(|| TOKEN_EXPIRED.into()),
        ),
    };

    Status::with_details(code, message, details.unwrap_or_default())
}

pub fn get_repository(metadata: &MetadataMap) -> Result<RepositoryId, Status> {
    let repo_id = metadata
        .get_bin(PARTITION_ID_KEY)
        .or_else(|| metadata.get_bin(REPOSITORY_ID_KEY))
        .ok_or_else(|| Status::invalid_argument("Missing repository ID"))?;

    let context: Context = repo_id
        .to_bytes()
        .map_err(|e| Status::invalid_argument(format!("Error converting repo ID: {e}")))?
        .into();

    Ok(context.into())
}

pub fn get_authorization(extensions: &Extensions) -> Result<AuthorizationToken, Status> {
    match extensions.get::<AuthorizationToken>() {
        Some(auth) => Ok(auth.clone()),
        None => Err(Status::unauthenticated("Missing authorization")),
    }
}

/// Gate for mutating handlers: the token's matching resource grant must include write. A
/// request without an authorization extension (auth-off server, or the authn-only
/// interceptor) passes — presence-level authorization already ran where configured.
pub fn verify_write<T>(request: &tonic::Request<T>) -> Result<(), Status> {
    let write_denied = || {
        Status::permission_denied("Write access to the repository is required for this operation")
    };

    let Some(authorization) = request.extensions().get::<AuthorizationToken>() else {
        // No token on the request. Under auth this must never happen — the interceptor
        // rejects tokenless requests before the handler — so treat its absence as a denial
        // (fail closed) rather than trusting the interceptor ran. Only a server with auth
        // genuinely disabled passes through here.
        return if crate::auth::auth_enabled() {
            Err(write_denied())
        } else {
            Ok(())
        };
    };
    // Resolve the target repository from the request. A write gate that cannot determine which
    // repository is being written to must deny — never fall back to the default (zero)
    // repository, which a wildcard grant would spuriously match, authorizing a write to an
    // unknown target. Auth-disabled servers still pass through.
    let repository = match get_repository(request.metadata()) {
        Ok(repository) => repository,
        Err(_) => {
            return if crate::auth::auth_enabled() {
                Err(write_denied())
            } else {
                Ok(())
            };
        }
    };
    crate::auth::jwt::verify_write_authorization(authorization, repository)
        .map_err(|_refused| write_denied())
}

/// Gate for the raw `MutableStore` / `MutableCompareAndSwap` RPCs, after [`verify_write`]:
/// under auth (a token on the request, or auth enabled server-wide) a key type that a checked
/// RPC owns is refused, and every key on a store that cannot keep key types apart; see
/// [`crate::auth::raw_mutable_write_allowed`]. An unknown key type is left to the handler,
/// which rejects it as an invalid argument.
pub fn verify_raw_mutable_write<T>(
    request: &tonic::Request<T>,
    key_type: u32,
) -> Result<(), Status> {
    let under_auth =
        crate::auth::auth_enabled() || request.extensions().get::<AuthorizationToken>().is_some();
    match KeyType::try_from(key_type) {
        Ok(key_type) if under_auth && !crate::auth::raw_mutable_write_allowed(key_type) => {
            Err(Status::permission_denied(format!(
                "{key_type:?} keys cannot change through a raw store on this server"
            )))
        }
        _ => Ok(()),
    }
}

/// Authorize the repository a request names in its body, for services whose interceptor only
/// authenticates the caller. Call it before any lookup, so a caller without a grant gets the
/// same denial whether or not the repository exists. `auth_required` denies a request that
/// reached the handler without a token.
pub fn authorize_body_repository(
    authorization: Option<&AuthorizationToken>,
    auth_required: bool,
    repository: RepositoryId,
    access: Access,
) -> Result<(), Status> {
    let denied = || match access {
        Access::Read => Status::permission_denied("Not authorized to access repository"),
        Access::Write => Status::permission_denied(
            "Write access to the repository is required for this operation",
        ),
    };
    let Some(token) = authorization else {
        return if auth_required { Err(denied()) } else { Ok(()) };
    };
    let granted = match access {
        Access::Read => verify_authorization(token, repository),
        Access::Write => crate::auth::jwt::verify_write_authorization(token, repository),
    };
    granted.map_err(|_refused| denied())
}

pub use lore_transport::grpc::STREAM_TOKEN_EXPIRED as TOKEN_EXPIRED;

/// Gate each new item of work on a long-lived stream: the token that opened the stream must be
/// unexpired and still grant `access` on `repository`. Auth-off streams carry no token.
pub fn authorize_stream_work(
    authorization: Option<&AuthorizationToken>,
    repository: RepositoryId,
    access: Access,
) -> Result<(), Status> {
    let Some(token) = authorization else {
        return Ok(());
    };
    if crate::auth::jwt::remaining_lifetime(token).is_zero() {
        return Err(Status::permission_denied(TOKEN_EXPIRED));
    }
    authorize_body_repository(Some(token), true, repository, access)
}

pub fn link_read_authorizer(
    authorization: Option<AuthorizationToken>,
) -> lore_revision::state::CanReadRepository {
    match authorization {
        Some(token) => {
            Arc::new(move |repository_id| verify_authorization(&token, repository_id).is_ok())
        }
        None => lore_revision::state::allow_all_repositories(),
    }
}

pub fn get_user_id(extensions: &Extensions) -> String {
    let auth = extensions.get::<AuthorizationToken>();
    get_user_id_from_token_ref(auth)
}

/// Marker that opts the gRPC server crate into [`RepositoryWriteToken::server`].
///
/// Defined here (private) so the only path to mint a server token in this
/// crate is via [`get_write_token`] below.
struct LoreServer;
impl ServerContext for LoreServer {}
const LORE_SERVER: LoreServer = LoreServer;

/// Mint a fresh server-side write token. Server contexts are always writable
/// (the storage layer's per-bucket `RwLock`s are the actual concurrency
/// boundary), so handlers can call this directly at the start of a handler
/// without consulting the `RepositoryContext`.
pub fn get_write_token() -> RepositoryWriteToken {
    RepositoryWriteToken::server(&LORE_SERVER)
}

pub fn interpret_streaming_error(err: Status) -> Status {
    // Surfaced from tonic crate src/codec/decode.rs
    // An abrupt client error has occurred where they were streaming data then suddenly
    // they have dropped.
    if err.code() == Code::Internal && err.message() == "Unexpected EOF decoding stream." {
        return Status::invalid_argument(format!("Probable client disconnect: {}", err.message()));
    }

    err
}

pub(crate) async fn send_err<T>(status: Status, tx: Sender<Result<T, Status>>) {
    let rpc_status_code = rpc_code_to_str(&status.code());

    if is_code_considered_server_error(&status.code()) {
        warn!(response = ?status, rpc_status_code, "GRPC service send_err - server error");
    } else {
        info!(response = ?status, rpc_status_code, "GRPC service send_err - user error");
    }
    if let Err(e) = tx.send(Err(status)).await {
        debug!(send_error = ?e, "GRPC service error performing send_err");
    }
}

/// Warns if the status code is a server error — call at unified response points so internal failures are observable even when the error path didn't go through `warn_error_to_status`.
pub(crate) fn log_server_error(status: &Status) {
    if is_code_considered_server_error(&status.code()) {
        warn!(
            response = ?status,
            rpc_status_code = rpc_code_to_str(&status.code()),
            "GRPC handler server error response",
        );
    }
}

/// Whether any grant of the caller that applies to `repository` (exact or `urc-*`) carries
/// `owner` or `admin`. A token may hold several matching grants: every one of them counts.
pub fn is_owner_or_admin(extensions: &Extensions, repository: RepositoryId) -> bool {
    get_matching_permissions(extensions, repository)
        .iter()
        .any(|grant| {
            grant
                .permission
                .iter()
                .any(|permission| matches!(permission.as_str(), "owner" | "admin"))
        })
}

pub fn can_obliterate(extensions: &Extensions, repository: RepositoryId) -> bool {
    user_permissions(extensions, repository).contains(&"obliterate".to_string())
}

pub fn can_admin_lock(extensions: &Extensions, repository: RepositoryId) -> bool {
    has_required_permission(extensions, repository, "migrate")
}

/// The caller's grants that apply to `repository` (exact or `urc-*`) and count in full under
/// the managed repositories policy: on a managed repository, only a listed publisher's
/// explicit `publish` grant.
pub fn get_matching_permissions(
    extensions: &Extensions,
    repository: RepositoryId,
) -> Vec<ResourcePermission> {
    let Some(token) = extensions.get::<AuthorizationToken>() else {
        return Vec::new();
    };
    effective_grants(token, repository, &managed::current())
        .full
        .into_iter()
        .cloned()
        .collect()
}

pub fn has_required_permission(
    extensions: &Extensions,
    repository_to_check: RepositoryId,
    permission_to_check: &str,
) -> bool {
    get_matching_permissions(extensions, repository_to_check)
        .into_iter()
        .any(|resource_permission| {
            resource_permission
                .permission
                .contains(&permission_to_check.to_string())
        })
}

/// The permissions of the caller's explicit grant on `repository`, if that grant counts in
/// full under the managed repositories policy.
pub fn user_permissions(extensions: &Extensions, repository: RepositoryId) -> Vec<String> {
    let Some(token) = extensions.get::<AuthorizationToken>() else {
        return Vec::new();
    };
    // Only a managed repository narrows which explicit grant counts.
    let policy = managed::current();
    let counted = match policy.governance(&format!("urc-{repository}")) {
        Governance::Unmanaged => None,
        Governance::Managed { .. } => Some(effective_grants(token, repository, &policy).full),
    };
    for resource in token.resources.iter().flatten() {
        let resource_repository = resource
            .resource_id
            .strip_prefix("urc-")
            .unwrap_or_default();
        let resource_repository: RepositoryId = Context::from_str(resource_repository)
            .unwrap_or_default()
            .into();
        if resource_repository == repository {
            return if counted
                .as_ref()
                .is_none_or(|counted| counted.iter().any(|grant| std::ptr::eq(*grant, resource)))
            {
                resource.permission.clone()
            } else {
                Vec::new()
            };
        }
    }

    Vec::new()
}

pub fn extract_correlation_id<B>(request: &tonic::Request<B>) -> Option<String> {
    match request.metadata().get(CORRELATION_ID_HEADER) {
        Some(val) => val.to_str().map(|s| s.to_string()).ok(),
        None => None,
    }
}

pub fn rpc_code_to_str(code: &Code) -> &'static str {
    match code {
        Code::Ok => "Ok",
        Code::Cancelled => "Cancelled",
        Code::Unknown => "Unknown",
        Code::InvalidArgument => "InvalidArgument",
        Code::DeadlineExceeded => "DeadlineExceeded",
        Code::NotFound => "NotFound",
        Code::AlreadyExists => "AlreadyExists",
        Code::PermissionDenied => "PermissionDenied",
        Code::ResourceExhausted => "ResourceExhausted",
        Code::FailedPrecondition => "FailedPrecondition",
        Code::Aborted => "Aborted",
        Code::OutOfRange => "OutOfRange",
        Code::Unimplemented => "Unimplemented",
        Code::Internal => "Internal",
        Code::Unavailable => "Unavailable",
        Code::DataLoss => "DataLoss",
        Code::Unauthenticated => "Unauthenticated",
    }
}

pub trait ServerResultExt<T, E> {
    fn warn_map_err<Callback>(self, map: Callback) -> Result<T, Status>
    where
        Callback: FnOnce(&E) -> Status;
}

impl<T, E> ServerResultExt<T, E> for Result<T, E>
where
    E: std::error::Error,
{
    fn warn_map_err<Callback>(self, map: Callback) -> Result<T, Status>
    where
        Callback: FnOnce(&E) -> Status,
    {
        match self {
            Ok(t) => Ok(t),
            Err(error) => {
                let response = warn_error_to_status(&error, map);
                Err(response)
            }
        }
    }
}

pub fn warn_error_to_status<E, Callback>(error: &E, map: Callback) -> Status
where
    E: std::error::Error,
    Callback: FnOnce(&E) -> Status,
{
    let response = map(error);
    warn_mapped_error_status(error, &response);
    response
}

pub fn warn_mapped_error_status<E>(error: &E, response: &Status)
where
    E: std::error::Error,
{
    if !is_code_considered_server_error(&response.code()) {
        return;
    }
    let rpc_status_code = rpc_code_to_str(&response.code());
    warn!(?error, ?response, rpc_status_code, "error status");
}

/// Converts a [`HookError`] into a [`tonic::Status`].
///
/// Maps [`StatusCode`] variants to their corresponding gRPC status codes.
/// Non-rejection errors (timeout, panic, execution failure) map to `INTERNAL`.
pub fn hook_error_to_status(error: HookError) -> Status {
    match &error {
        HookError::Rejected {
            message, status, ..
        } => match status {
            StatusCode::PermissionDenied => Status::permission_denied(message),
            StatusCode::FailedPrecondition => Status::failed_precondition(message),
            StatusCode::ResourceExhausted => Status::resource_exhausted(message),
            StatusCode::InvalidArgument => Status::invalid_argument(message),
            StatusCode::Aborted => Status::aborted(message),
            StatusCode::Internal => Status::internal(message),
        },
        _ => Status::internal(error.to_string()),
    }
}

pub fn timeout_grpc<T>(
    duration: Duration,
    fut: impl Future<Output = Result<T, Status>>,
) -> impl Future<Output = Result<T, Status>> {
    timeout(duration, fut).map(|result| {
        result.unwrap_or_else(|_| Err(Status::cancelled("Request handler timeout exceeded")))
    })
}

pub trait FilterSlowDownExt<T, E> {
    fn filter_slow_down(self) -> Result<Result<T, E>, Status>;
}

impl<T> FilterSlowDownExt<T, StateError> for Result<T, StateError> {
    fn filter_slow_down(self) -> Result<Result<T, StateError>, Status> {
        if let Err(err) = &self
            && err.is_slow_down()
        {
            return Err(Status::resource_exhausted(err.to_string()));
        }
        Ok(self)
    }
}

impl<T> FilterSlowDownExt<T, MetadataError> for Result<T, MetadataError> {
    fn filter_slow_down(self) -> Result<Result<T, MetadataError>, Status> {
        if let Err(err) = &self
            && err.is_slow_down()
        {
            return Err(Status::resource_exhausted(err.to_string()));
        }
        Ok(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn get_authorization_extracts_auth() {
        let mut extensions = Extensions::new();
        let test_authz_token = AuthorizationToken::default();
        extensions.insert(test_authz_token.clone());

        let authz_data = get_authorization(&extensions).ok().unwrap();
        assert_eq!(authz_data, test_authz_token);
    }

    // GRID AZ-1 (reopened): exercise the whole write gate the mutating handlers call —
    // repository parsed from request metadata, token from request extensions (as the JWT
    // interceptor leaves it) — so a wiring gap between claim-parse and the gate is caught,
    // which the direct-construction jwt.rs unit test could not.
    #[test]
    fn verify_write_denies_read_only_token_through_request() {
        use tonic::metadata::MetadataValue;

        let repository_hex = "0194b726b34e72b0b45550b88a967076";
        let repository: RepositoryId = Context::from_str(repository_hex).unwrap().into();
        let resource_id = format!("urc-{repository}");

        let request_with = |permission: Vec<String>| {
            let mut request = tonic::Request::new(());
            request.metadata_mut().insert_bin(
                PARTITION_ID_KEY,
                MetadataValue::from_bytes(repository.data()),
            );
            request.extensions_mut().insert(AuthorizationToken {
                resources: Some(vec![ResourcePermission {
                    resource_id: resource_id.clone(),
                    permission,
                }]),
                ..Default::default()
            });
            request
        };

        // With auth enabled: a read-only grant is refused, a write grant passes.
        crate::auth::set_auth_enabled(true);
        assert!(
            verify_write(&request_with(vec!["read".to_string()])).is_err(),
            "read-only token must be denied write"
        );
        assert!(
            verify_write(&request_with(vec!["write".to_string()])).is_ok(),
            "write token must be allowed"
        );

        // A token scoped to this *specific* repository (not `urc-*`) with write is allowed —
        // the gate resolves the repository from the metadata every service sets (the lock,
        // branch, and storage paths all carry it), so a specific-RID grant matches. This is
        // the shape GRID's future per-repo-scoped write tokens (GDAM vendor libraries) use.
        // (`request_with` already grants `urc-{repository}`, i.e. a specific, non-wildcard id.)
        assert!(
            verify_write(&request_with(vec!["write".to_string(), "read".to_string()])).is_ok(),
            "a specific-repository read,write grant must be allowed to mutate that repository"
        );

        // A write whose target repository cannot be resolved is denied under auth, even for a
        // wildcard write grant — never authorized against the default (zero) repository.
        let mut no_repo = tonic::Request::new(());
        no_repo.extensions_mut().insert(AuthorizationToken {
            resources: Some(vec![ResourcePermission {
                resource_id: "urc-*".to_string(),
                permission: vec!["write".to_string()],
            }]),
            ..Default::default()
        });
        assert!(
            verify_write(&no_repo).is_err(),
            "a write with an unresolvable target repository must be denied under auth"
        );

        // Fail-closed: a request that reached a mutating handler without a token is denied
        // while auth is enabled (the interceptor should have rejected it first).
        let tokenless = tonic::Request::new(());
        assert!(
            verify_write(&tokenless).is_err(),
            "tokenless request must be denied while auth is enabled"
        );

        // Auth disabled server-wide: the gate passes through.
        crate::auth::set_auth_enabled(false);
        let tokenless = tonic::Request::new(());
        assert!(
            verify_write(&tokenless).is_ok(),
            "tokenless request passes when auth is disabled"
        );
    }

    #[test]
    fn get_matching_permissions_includes_matched_repo_permissions() {
        let mut extensions = Extensions::new();
        let test_repository_id = "urc-0194b726b34e72b0b45550b88a967076".to_string();
        let unrelated_repository_id = "urc-0192ae48ccf17060bc1ba9d04f6acb2f".to_string();
        let mut test_authz_token = AuthorizationToken::default();

        let test_resource_permission = ResourcePermission {
            resource_id: test_repository_id.clone(),
            permission: vec!["test_permission".to_string()],
        };

        test_authz_token.resources = Some(vec![test_resource_permission.clone()]);
        extensions.insert(test_authz_token.clone());

        let test_repository_context: RepositoryId =
            Context::from_str(test_repository_id.strip_prefix("urc-").unwrap())
                .unwrap()
                .into();
        let test_unrelated_repository_context: RepositoryId =
            Context::from_str(unrelated_repository_id.strip_prefix("urc-").unwrap())
                .unwrap()
                .into();
        let matched_resources = get_matching_permissions(&extensions, test_repository_context);
        let no_matched_resources =
            get_matching_permissions(&extensions, test_unrelated_repository_context);
        assert_eq!(matched_resources, vec![test_resource_permission]);
        assert_eq!(no_matched_resources, vec![]);
    }

    #[test]
    fn get_matching_permissions_includes_wildcard_resource() {
        let mut extensions = Extensions::new();
        let test_repository_id = "urc-0194b726b34e72b0b45550b88a967076".to_string();
        let unrelated_repository_id = "urc-0192ae48ccf17060bc1ba9d04f6acb2f".to_string();
        let mut test_authz_token = AuthorizationToken::default();

        let test_resource_permission = ResourcePermission {
            resource_id: test_repository_id.clone(),
            permission: vec!["test_permission".to_string()],
        };
        let test_wildcard_resource_permission = ResourcePermission {
            resource_id: "urc-*".to_string().clone(),
            permission: vec!["test_wildcard_permission".to_string()],
        };

        test_authz_token.resources = Some(vec![
            test_resource_permission.clone(),
            test_wildcard_resource_permission.clone(),
        ]);
        extensions.insert(test_authz_token.clone());

        let test_repository_context: RepositoryId =
            Context::from_str(test_repository_id.strip_prefix("urc-").unwrap())
                .unwrap()
                .into();
        let test_unrelated_repository_context: RepositoryId =
            Context::from_str(unrelated_repository_id.strip_prefix("urc-").unwrap())
                .unwrap()
                .into();
        let matched_resources = get_matching_permissions(&extensions, test_repository_context);
        let no_matched_resources =
            get_matching_permissions(&extensions, test_unrelated_repository_context);
        assert_eq!(
            matched_resources,
            vec![
                test_resource_permission,
                test_wildcard_resource_permission.clone()
            ]
        );
        assert_eq!(
            no_matched_resources,
            vec![test_wildcard_resource_permission]
        );
    }

    #[test]
    fn finds_existing_matching_permission_with_regular_repo() {
        let mut extensions = Extensions::new();
        let test_repository_id = "urc-0194b726b34e72b0b45550b88a967076".to_string();
        let unrelated_repository_id = "urc-0192ae48ccf17060bc1ba9d04f6acb2f".to_string();
        let mut test_authz_token = AuthorizationToken::default();

        let test_resource_permission = ResourcePermission {
            resource_id: test_repository_id.clone(),
            permission: vec![
                "test_permission".to_string(),
                "other_permission".to_string(),
            ],
        };

        test_authz_token.resources = Some(vec![test_resource_permission.clone()]);
        extensions.insert(test_authz_token.clone());

        let test_repository_context: RepositoryId =
            Context::from_str(test_repository_id.strip_prefix("urc-").unwrap())
                .unwrap()
                .into();
        let test_unrelated_repository_context: RepositoryId =
            Context::from_str(unrelated_repository_id.strip_prefix("urc-").unwrap())
                .unwrap()
                .into();

        // user has test_permission for a given repo in their token
        assert!(has_required_permission(
            &extensions,
            test_repository_context,
            "test_permission"
        ));
        // user has other_permission for a given repo in their token
        assert!(has_required_permission(
            &extensions,
            test_repository_context,
            "other_permission"
        ));
        // user doesn't have test_permission2 for a given repo in their token
        assert!(!has_required_permission(
            &extensions,
            test_repository_context,
            "test_permission2"
        ),);
        // user doesn't have test_permission for an unrelated repository
        assert!(!has_required_permission(
            &extensions,
            test_unrelated_repository_context,
            "test_permission"
        ),);
        // user doesn't have other_permission for an unrelated repository
        assert!(!has_required_permission(
            &extensions,
            test_unrelated_repository_context,
            "other_permission"
        ));
    }

    #[test]
    fn finds_existing_matching_permission_with_wildcard_repo() {
        let mut extensions = Extensions::new();
        let test_repository_id = "urc-0194b726b34e72b0b45550b88a967076".to_string();
        let unrelated_repository_id = "urc-0192ae48ccf17060bc1ba9d04f6acb2f".to_string();
        let mut test_authz_token = AuthorizationToken::default();

        let test_resource_permission = ResourcePermission {
            resource_id: test_repository_id.clone(),
            permission: vec![
                "test_permission".to_string(),
                "unique_permission".to_string(),
            ],
        };
        let test_wildcard_resource_permission = ResourcePermission {
            resource_id: "urc-*".to_string().clone(),
            permission: vec![
                "test_permission".to_string(),
                "test_wildcard_permission".to_string(),
                "another_wildcard_permission".to_string(),
            ],
        };

        test_authz_token.resources = Some(vec![
            test_resource_permission.clone(),
            test_wildcard_resource_permission.clone(),
        ]);
        extensions.insert(test_authz_token.clone());

        let test_repository_context: RepositoryId =
            Context::from_str(test_repository_id.strip_prefix("urc-").unwrap())
                .unwrap()
                .into();
        let test_unrelated_repository_context: RepositoryId =
            Context::from_str(unrelated_repository_id.strip_prefix("urc-").unwrap())
                .unwrap()
                .into();

        // user has test_permission for a given repo in their token
        assert!(has_required_permission(
            &extensions,
            test_repository_context,
            "test_permission"
        ));
        // user has unique_permission for a given repo in their token
        assert!(has_required_permission(
            &extensions,
            test_repository_context,
            "unique_permission"
        ));
        // user has test_wildcard_permission for a given repo — through the wildcard resource
        assert!(has_required_permission(
            &extensions,
            test_repository_context,
            "test_wildcard_permission"
        ));
        // user also has test_permission for an unrelated repository — through the wildcard resource
        assert!(has_required_permission(
            &extensions,
            test_unrelated_repository_context,
            "test_permission"
        ));

        // user doesn't have unique_permission for an unrelated repository
        assert!(!has_required_permission(
            &extensions,
            test_unrelated_repository_context,
            "unique_permission"
        ));
    }

    #[test]
    fn can_admin_lock_with_direct_permission_claim() {
        let mut extensions = Extensions::new();
        let test_repository_id = "urc-0194b726b34e72b0b45550b88a967076".to_string();
        let unrelated_repository_id = "urc-0192ae48ccf17060bc1ba9d04f6acb2f".to_string();
        let mut test_authz_token = AuthorizationToken::default();

        let test_resource_permission = ResourcePermission {
            resource_id: test_repository_id.clone(),
            permission: vec!["test_permission".to_string(), "migrate".to_string()],
        };

        test_authz_token.resources = Some(vec![test_resource_permission.clone()]);
        extensions.insert(test_authz_token.clone());

        let test_repository_context: RepositoryId =
            Context::from_str(test_repository_id.strip_prefix("urc-").unwrap())
                .unwrap()
                .into();
        let test_unrelated_repository_context: RepositoryId =
            Context::from_str(unrelated_repository_id.strip_prefix("urc-").unwrap())
                .unwrap()
                .into();

        // as user has "migrate" permission for a given repo, they CAN admin lock that repo
        assert!(can_admin_lock(&extensions, test_repository_context));

        // as user doesn't have "migrate" permission for an unrelated repo, they CAN'T admin lock that repo
        assert!(!can_admin_lock(
            &extensions,
            test_unrelated_repository_context
        ));
    }

    #[test]
    fn can_admin_lock_with_wildcard_permission_claim() {
        let mut extensions = Extensions::new();
        let test_repository_id = "urc-0194b726b34e72b0b45550b88a967076".to_string();
        let unrelated_repository_id = "urc-0192ae48ccf17060bc1ba9d04f6acb2f".to_string();
        let mut test_authz_token = AuthorizationToken::default();

        let test_resource_permission = ResourcePermission {
            resource_id: test_repository_id.clone(),
            permission: vec!["test_permission".to_string(), "migrate".to_string()],
        };

        let test_wildcard_resource_permission = ResourcePermission {
            resource_id: "urc-*".to_string().clone(),
            permission: vec![
                "migrate".to_string(),
                "test_wildcard_permission".to_string(),
            ],
        };

        test_authz_token.resources = Some(vec![
            test_resource_permission.clone(),
            test_wildcard_resource_permission.clone(),
        ]);
        extensions.insert(test_authz_token.clone());

        let test_repository_context: RepositoryId =
            Context::from_str(test_repository_id.strip_prefix("urc-").unwrap())
                .unwrap()
                .into();
        let test_unrelated_repository_context: RepositoryId =
            Context::from_str(unrelated_repository_id.strip_prefix("urc-").unwrap())
                .unwrap()
                .into();

        // as user has "migrate" permission for a given repo, they CAN admin lock that repo
        assert!(can_admin_lock(&extensions, test_repository_context));

        // user doesn't have direct "migrate" permission for an unrelated repo
        // but they have a wildcard token with "migrate", so they should be able to admin lock arbitrary repo
        assert!(can_admin_lock(
            &extensions,
            test_unrelated_repository_context
        ));
    }

    fn extensions_with_grants(grants: &[(&str, &[&str])]) -> Extensions {
        let mut extensions = Extensions::new();
        extensions.insert(AuthorizationToken {
            resources: Some(
                grants
                    .iter()
                    .map(|(resource_id, permission)| ResourcePermission {
                        resource_id: (*resource_id).to_string(),
                        permission: permission.iter().map(|p| (*p).to_string()).collect(),
                    })
                    .collect(),
            ),
            ..AuthorizationToken::default()
        });
        extensions
    }

    #[test]
    fn owner_or_admin_honours_every_matching_grant() {
        const REPOSITORY: &str = "urc-0194b726b34e72b0b45550b88a967076";
        const OTHER_REPOSITORY: &str = "urc-0192ae48ccf17060bc1ba9d04f6acb2f";
        let repository: RepositoryId = Context::from_str(REPOSITORY.strip_prefix("urc-").unwrap())
            .unwrap()
            .into();
        let other_repository: RepositoryId =
            Context::from_str(OTHER_REPOSITORY.strip_prefix("urc-").unwrap())
                .unwrap()
                .into();

        // An exact grant, as before.
        for elevated in ["owner", "admin"] {
            let extensions = extensions_with_grants(&[(REPOSITORY, &["write", elevated])]);
            assert!(is_owner_or_admin(&extensions, repository));
            assert!(!is_owner_or_admin(&extensions, other_repository));
        }

        // A wildcard grant applies to every repository.
        let extensions = extensions_with_grants(&[("urc-*", &["admin"])]);
        assert!(is_owner_or_admin(&extensions, repository));
        assert!(is_owner_or_admin(&extensions, other_repository));

        // A weaker grant listed first does not hide an elevated one that follows it.
        let extensions =
            extensions_with_grants(&[(REPOSITORY, &["read", "write"]), (REPOSITORY, &["admin"])]);
        assert!(is_owner_or_admin(&extensions, repository));
        let extensions = extensions_with_grants(&[(REPOSITORY, &["write"]), ("urc-*", &["owner"])]);
        assert!(is_owner_or_admin(&extensions, repository));

        // Write access alone is not elevated, whichever way it is granted.
        let extensions =
            extensions_with_grants(&[(REPOSITORY, &["read", "write"]), ("urc-*", &["write"])]);
        assert!(!is_owner_or_admin(&extensions, repository));

        // An elevated grant on another repository does not carry over.
        let extensions =
            extensions_with_grants(&[(REPOSITORY, &["write"]), (OTHER_REPOSITORY, &["admin"])]);
        assert!(!is_owner_or_admin(&extensions, repository));
        assert!(is_owner_or_admin(&extensions, other_repository));

        // No token (a server without authentication): nobody is elevated.
        assert!(!is_owner_or_admin(&Extensions::new(), repository));
    }

    mod timeout_grpc_tests {
        use std::time::Duration;

        use super::*;

        #[tokio::test]
        async fn returns_ok_when_future_succeeds_within_timeout() {
            let fut = async { Ok::<_, Status>(42) };
            let result = timeout_grpc(Duration::from_secs(1), fut).await;
            assert_eq!(result.unwrap(), 42);
        }

        #[tokio::test]
        async fn preserves_original_error_when_future_fails_within_timeout() {
            let fut = async { Err::<i32, _>(Status::not_found("missing")) };
            let result = timeout_grpc(Duration::from_secs(1), fut).await;
            let status = result.unwrap_err();
            assert_eq!(status.code(), Code::NotFound);
            assert_eq!(status.message(), "missing");
        }

        #[tokio::test]
        async fn returns_cancelled_when_future_exceeds_timeout() {
            let fut = async {
                tokio::time::sleep(Duration::from_secs(10)).await;
                Ok::<_, Status>(42)
            };
            let result = timeout_grpc(Duration::from_millis(10), fut).await;
            let status = result.unwrap_err();
            assert_eq!(status.code(), Code::Cancelled);
            assert!(status.message().contains("timeout"));
        }
    }

    mod filter_slow_down_tests {
        use lore_base::error::SlowDown;

        use super::*;

        #[test]
        fn state_ok_passes_through() {
            let result: Result<i32, StateError> = Ok(42);
            let filtered = result.filter_slow_down().unwrap();
            assert_eq!(filtered.unwrap(), 42);
        }

        #[test]
        fn state_slow_down_returns_resource_exhausted() {
            let result: Result<i32, StateError> = Err(StateError::from(SlowDown));
            let status = result.filter_slow_down().unwrap_err();
            assert_eq!(status.code(), Code::ResourceExhausted);
        }

        #[test]
        fn state_error_passes_through() {
            let result: Result<i32, StateError> = Err(StateError::internal("other error"));
            let filtered = result.filter_slow_down().unwrap();
            let underlying_error = filtered.expect_err("Should be err");
            assert!(!underlying_error.is_slow_down());
        }

        #[test]
        fn metadata_ok_passes_through() {
            let result: Result<i32, MetadataError> = Ok(42);
            let filtered = result.filter_slow_down().unwrap();
            assert_eq!(filtered.unwrap(), 42);
        }

        #[test]
        fn metadata_slow_down_returns_resource_exhausted() {
            let result: Result<i32, MetadataError> = Err(MetadataError::from(SlowDown));
            let status = result.filter_slow_down().unwrap_err();
            assert_eq!(status.code(), Code::ResourceExhausted);
        }

        #[test]
        fn metadata_error_passes_through() {
            let result: Result<i32, MetadataError> = Err(MetadataError::internal("other error"));
            let filtered = result.filter_slow_down().unwrap();
            let underlying_error = filtered.expect_err("Should be err");
            assert!(!underlying_error.is_slow_down());
        }
    }
}
