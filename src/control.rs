use std::sync::Arc;

use axum::Router;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};

use crate::proto::google::cloud::tasks::v2::cloud_tasks_server::CloudTasks;
use crate::proto::google::cloud::tasks::v2::{CreateQueueRequest, Queue};
use crate::state::{self, Emulator, QueueState};

/// Serves endpoints Cloud Tasks lacks, which reset emulator and wait for queues to empty
pub(crate) fn router(emulator: Arc<Emulator>, queues: Vec<String>) -> Router {
    let idle = Router::new()
        .route("/emulator/{*path}", get(wait_idle))
        .with_state(emulator.clone());
    let reset = Router::new()
        .route("/emulator:reset", post(reset))
        .with_state((emulator, Arc::new(queues)));
    idle.merge(reset)
}

/// State holding only `queues`, each created with default config
pub(crate) async fn startup_state(queues: &[String]) -> Result<state::State, String> {
    let emulator = Emulator::default();
    for name in queues {
        let request = CreateQueueRequest {
            parent: name
                .rsplit_once("/queues/")
                .map_or(name.as_str(), |(parent, _)| parent)
                .to_owned(),
            queue: Some(Queue {
                name: name.clone(),
                ..Default::default()
            }),
        };
        emulator
            .create_queue(tonic::Request::new(request))
            .await
            .map_err(|status| format!("Cannot create {name}: {}", status.message()))?;
    }
    Ok(emulator.state.into_inner().unwrap())
}

/// Returns emulator to state it started with, keeping OIDC key
async fn reset(State((emulator, queues)): State<(Arc<Emulator>, Arc<Vec<String>>)>) -> StatusCode {
    let fresh = startup_state(&queues)
        .await
        .expect("startup created these queues already");
    emulator.state.lock().unwrap().reset(fresh);
    StatusCode::NO_CONTENT
}

/// Answers once queue in path such as `projects/p/locations/l/queues/q:waitIdle` holds no tasks
async fn wait_idle(State(emulator): State<Arc<Emulator>>, Path(path): Path<String>) -> Response {
    let Some(name) = path.strip_suffix(":waitIdle") else {
        return StatusCode::NOT_FOUND.into_response();
    };
    loop {
        let mut settled = {
            let state = emulator.state.lock().unwrap();
            let Some(queue) = state.queues.get(name) else {
                return (
                    StatusCode::NOT_FOUND,
                    format!("Queue {name} does not exist"),
                )
                    .into_response();
            };
            if queue.tasks().is_empty() {
                return StatusCode::NO_CONTENT.into_response();
            }
            if queue.state == QueueState::Paused {
                return (
                    StatusCode::CONFLICT,
                    format!("Queue {name} is paused with tasks left"),
                )
                    .into_response();
            }
            queue.settled.subscribe()
        };
        // Errs once delete or reset drops queue, which next pass checks
        let _ = settled.changed().await;
    }
}
