//! The HTTP API and the status page.

use std::sync::Arc;

use axum::extract::{Path, Request, State};
use axum::http::{HeaderMap, Method, StatusCode, header};
use axum::middleware::{self, Next};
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
        .route("/metrics", get(get_metrics))
        .route("/api/destinations/{name}/enable", post(enable))
        .route("/api/destinations/{name}/disable", post(disable))
        .route("/api/reload", post(reload))
        .layer(middleware::from_fn(refuse_cross_origin))
        .with_state(control)
}

/// There is no authentication, and a browser sends a plain POST across origins
/// without asking first. So any web page open on the LAN could change the router,
/// were its POSTs not refused here.
async fn refuse_cross_origin(request: Request, next: Next) -> Response {
    if request.method() == Method::POST && !is_same_origin(request.headers()) {
        return StatusCode::FORBIDDEN.into_response();
    }
    next.run(request).await
}

/// Whether every `Origin` names the host the request was sent to. Browsers always
/// send it with a POST from another origin; curl and scripts send none.
fn is_same_origin(headers: &HeaderMap) -> bool {
    let host = headers.get(header::HOST).and_then(|h| h.to_str().ok());
    headers.get_all(header::ORIGIN).iter().all(|origin| {
        // `null`, and anything else without a scheme, matches no host.
        let authority = origin.to_str().ok().and_then(|o| o.split_once("://"));
        authority
            .zip(host)
            .is_some_and(|((_, authority), host)| authority.eq_ignore_ascii_case(host))
    })
}

async fn get_status(State(control): State<Arc<Control>>) -> Json<StatusReport> {
    Json(control.status.report())
}

async fn get_metrics(State(control): State<Arc<Control>>) -> impl IntoResponse {
    let content_type = "application/openmetrics-text; version=1.0.0; charset=utf-8";
    let text = control.status.metrics_text();
    ([(header::CONTENT_TYPE, content_type)], text)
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
