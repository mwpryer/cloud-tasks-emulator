mod api;
mod control;
mod filter;
mod names;
mod oidc;
mod rest;
mod scheduler;
mod state;

use std::sync::{Arc, LazyLock, Mutex};

use axum::Router;
use axum::extract::Request;
use axum::http::{HeaderMap, StatusCode, Uri, header};
use axum::middleware;
use axum::response::Response;
use axum::routing::get;
use prost_reflect::DescriptorPool;
use tokio::net::TcpListener;
use tokio::sync::Notify;
use tonic::Status;
use tonic::service::Routes;
use tonic::transport::server::TcpIncoming;

use crate::proto::google::cloud::tasks::v2::cloud_tasks_server::CloudTasksServer;
use crate::proto::google::longrunning::operations_server::OperationsServer;
use crate::state::Emulator;

pub mod proto {
    pub mod google {
        pub mod api {
            tonic::include_proto!("google.api");
        }
        pub mod cloud {
            pub mod tasks {
                pub mod v2 {
                    tonic::include_proto!("google.cloud.tasks.v2");
                }
            }
        }
        pub mod iam {
            pub mod v1 {
                tonic::include_proto!("google.iam.v1");
            }
        }
        pub mod longrunning {
            tonic::include_proto!("google.longrunning");
        }
        pub mod rpc {
            tonic::include_proto!("google.rpc");
        }
        pub mod r#type {
            tonic::include_proto!("google.r#type");
        }
    }
}

static DESCRIPTORS: LazyLock<DescriptorPool> = LazyLock::new(|| {
    DescriptorPool::decode(include_bytes!(concat!(env!("OUT_DIR"), "/descriptors.bin")).as_slice())
        .expect("build.rs encodes the descriptors")
});

/// Serves gRPC, REST and OIDC discovery for `issuer`, creating each of `queues` with default config
pub async fn serve(
    listener: TcpListener,
    issuer: String,
    queues: Vec<String>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let emulator = Arc::new(Emulator {
        state: Mutex::new(control::startup_state(&queues).await?),
        wake: Notify::new(),
    });
    let issuer = Arc::new(oidc::Issuer::new(issuer));
    tokio::spawn(scheduler::run(emulator.clone(), issuer.clone()));
    let discovery = Router::new()
        .route("/.well-known/openid-configuration", get(oidc::discovery))
        .route("/jwks", get(oidc::jwks))
        .with_state(issuer);
    let cloud_tasks =
        CloudTasksServer::from_arc(emulator.clone()).max_decoding_message_size(usize::MAX);
    let grpc = Routes::new(cloud_tasks).add_service(OperationsServer::from_arc(emulator.clone()));
    let routes = grpc
        .clone()
        .into_axum_router()
        .merge(discovery)
        .merge(control::router(emulator, queues))
        .merge(rest::router(grpc))
        .fallback(unserved)
        .layer(middleware::map_request(refuse_web_pages));
    tonic::transport::Server::builder()
        .accept_http1(true)
        .add_routes(routes.into())
        .serve_with_incoming(TcpIncoming::from(listener).with_nodelay(Some(true)))
        .await?;
    Ok(())
}

/// Refuses any `Origin`, as emulator serves no pages of its own that could send one
async fn refuse_web_pages(request: Request) -> Result<Request, (StatusCode, &'static str)> {
    if request.headers().contains_key(header::ORIGIN) {
        return Err((
            StatusCode::FORBIDDEN,
            "The emulator refuses requests from web pages",
        ));
    }
    Ok(request)
}

async fn unserved(headers: HeaderMap, uri: Uri) -> Response {
    let grpc = headers
        .get(header::CONTENT_TYPE)
        .is_some_and(|content_type| content_type.as_bytes().starts_with(b"application/grpc"));
    if grpc {
        Status::unimplemented("").into_http()
    } else {
        rest::not_found(uri.path())
    }
}
