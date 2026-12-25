use super::{
    ChallengeQuery, ManagedShutdownRequest, ManagedShutdownResponse, Ownership,
    OwnershipChallengeResponse, ShutdownState,
};
use crate::security::{ApiError, allowed_origins};
use axum::{
    Json,
    body::Bytes,
    extract::{Query, State, rejection::BytesRejection},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
};
use lockbay_core::RedactedSecret;
use std::{sync::Arc, time::Duration};

fn check_origin(headers: &HeaderMap, allow_dev_origin: bool) -> Result<(), ApiError> {
    let mut origins = headers.get_all(header::ORIGIN).iter();
    let untrusted = origins.next().is_some_and(|origin| {
        !allowed_origins(allow_dev_origin)
            .iter()
            .any(|allowed| origin == *allowed)
    }) || origins.next().is_some();
    if untrusted {
        Err(forbidden("Untrusted Origin"))
    } else {
        Ok(())
    }
}

fn forbidden(message: &str) -> ApiError {
    ApiError::new(StatusCode::FORBIDDEN, message)
}

fn valid_nonce(raw: &str) -> bool {
    (8..=128).contains(&raw.len())
        && raw
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

fn bad_nonce() -> ApiError {
    ApiError::new(
        StatusCode::BAD_REQUEST,
        "nonce must be 8-128 ASCII [A-Za-z0-9_-]",
    )
}

/// 无 query 时返回 5 段公开挑战单行（`text/plain`，绝不含 shutdown_secret）；携带 `nonce` 时返回仅含 challenge 与 HMAC 的 JSON。
pub(super) async fn ownership_challenge(
    State(state): State<Arc<ShutdownState>>,
    headers: HeaderMap,
    Query(query): Query<ChallengeQuery>,
) -> Result<Response, ApiError> {
    check_origin(&headers, state.app.allow_dev_origin)?;
    let own = &state.ownership;
    let Some(nonce) = query.nonce else {
        return Ok((
            [(header::CONTENT_TYPE, "text/plain; charset=utf-8")],
            own.challenge_line(),
        )
            .into_response());
    };
    if !valid_nonce(&nonce) {
        return Err(bad_nonce());
    }
    Ok(Json(OwnershipChallengeResponse {
        pid: own.pid,
        ephemeral_parent_pid: own.ephemeral_parent_pid,
        instance_id: own.instance_id.clone(),
        challenge: own.challenge.clone(),
        nonce: nonce.clone(),
        proof: own.proof(&nonce),
    })
    .into_response())
}

fn verify_json(
    own: &Ownership,
    expected_parent: u32,
    req: &ManagedShutdownRequest,
) -> Result<(), ApiError> {
    if req.parent_pid != expected_parent {
        return Err(forbidden("Parent PID does not own this daemon instance"));
    }
    if req.instance_id != own.instance_id {
        return Err(ApiError::new(
            StatusCode::CONFLICT,
            "Daemon instance mismatch",
        ));
    }
    let secret = req.shutdown_secret.trim();
    if !RedactedSecret::new(own.shutdown_secret.clone()).matches_bytes(secret.as_bytes()) {
        return Err(forbidden("Invalid shutdown secret"));
    }
    Ok(())
}

fn verify_record(own: &Ownership, expected_parent: u32, bytes: &[u8]) -> Result<(), ApiError> {
    let text = std::str::from_utf8(bytes).map_err(|_| forbidden("Invalid shutdown proof"))?;
    let parts: Vec<&str> = text.split_whitespace().collect();
    if parts.len() != 4 || parts[0] != "lockbay-shutdown-v2" {
        return Err(forbidden("Invalid shutdown proof"));
    }
    let parent = parts[1]
        .parse::<u32>()
        .map_err(|_| forbidden("Invalid shutdown proof"))?;
    if parent != expected_parent {
        return Err(forbidden("Parent PID does not own this daemon instance"));
    }
    if parts[2] != own.instance_id {
        return Err(ApiError::new(
            StatusCode::CONFLICT,
            "Daemon instance mismatch",
        ));
    }
    if !RedactedSecret::new(own.shutdown_secret.clone()).matches_bytes(parts[3].as_bytes()) {
        return Err(forbidden("Invalid shutdown secret"));
    }
    Ok(())
}

pub(super) async fn managed_shutdown(
    State(state): State<Arc<ShutdownState>>,
    headers: HeaderMap,
    body: Result<Bytes, BytesRejection>,
) -> Result<Response, ApiError> {
    check_origin(&headers, state.app.allow_dev_origin)?;
    let own = &state.ownership;
    let expected_parent = own
        .ephemeral_parent_pid
        .ok_or_else(|| forbidden("Managed shutdown requires --ephemeral-parent-pid"))?;
    let bytes =
        body.map_err(|err| ApiError::new(StatusCode::BAD_REQUEST, format!("body: {err}")))?;
    let content_type = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if content_type.starts_with("application/json") {
        let req: ManagedShutdownRequest = serde_json::from_slice(&bytes)
            .map_err(|err| ApiError::new(StatusCode::BAD_REQUEST, format!("body: {err}")))?;
        verify_json(own, expected_parent, &req)?;
    } else {
        verify_record(own, expected_parent, &bytes)?;
    }
    let response = ManagedShutdownResponse {
        accepted: true,
        pid: own.pid,
        instance_id: own.instance_id.clone(),
    };
    if !*state.app.stopping.borrow() {
        let shutdown = state.shutdown.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            shutdown.send_replace(true);
        });
    }
    Ok(Json(response).into_response())
}
