//! The HTTP API.

use axum::extract::State;
use axum::routing::get;
use axum::{Json, Router};

use crate::status::{StatusBoard, StatusReport};

pub fn router(status: StatusBoard) -> Router {
    Router::new()
        .route("/api/status", get(get_status))
        .with_state(status)
}

async fn get_status(State(status): State<StatusBoard>) -> Json<StatusReport> {
    Json(status.report())
}
