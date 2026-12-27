//! The HTTP API and the status page.

use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Serialize;

use crate::app::Control;
use crate::status::StatusReport;

const INDEX: &str = include_str!("../assets/index.html");

pub(crate) fn router(control: Arc<Control>) -> Router {
    Router::new()
        .route("/", get(async || Html(INDEX)))
        .route("/api/status", get(get_status))
        .route("/api/destinations/{name}/enable", post(enable))
        .route("/api/destinations/{name}/disable", post(disable))
        .route("/api/reload", post(reload))
        .with_state(control)
}

async fn get_status(State(control): State<Arc<Control>>) -> Json<StatusReport> {
    Json(control.status.report())
}

async fn enable(State(control): State<Arc<Control>>, Path(name): Path<String>) -> StatusCode {
    set_enabled(control, name, true).await
}

async fn disable(State(control): State<Arc<Control>>, Path(name): Path<String>) -> StatusCode {
    set_enabled(control, name, false).await
}

// Changes run in tasks of their own: a client which hangs up drops the handler,
// and must not leave a change half made.

async fn set_enabled(control: Arc<Control>, name: String, enabled: bool) -> StatusCode {
    let change = tokio::spawn(async move { control.set_enabled(&name, enabled).await });
    match change.await {
        Ok(true) => StatusCode::NO_CONTENT,
        Ok(false) => StatusCode::NOT_FOUND,
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR,
    }
}

#[derive(Serialize)]
struct ErrorBody {
    error: String,
}

async fn reload(State(control): State<Arc<Control>>) -> Response {
    let change = tokio::spawn(async move { control.reload().await });
    match change.await {
        Ok(Ok(plan)) => Json(plan).into_response(),
        Ok(Err(error)) => {
            tracing::warn!(%error, "reload rejected");
            (StatusCode::BAD_REQUEST, Json(ErrorBody { error })).into_response()
        }
        Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
    }
}
