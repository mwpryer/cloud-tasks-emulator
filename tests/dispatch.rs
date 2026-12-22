mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, SystemTime};

use cloud_tasks_emulator::proto::google::cloud::tasks::v2::{
    CreateQueueRequest, CreateTaskRequest, DeleteQueueRequest, HttpRequest, OidcToken,
    PauseQueueRequest, PurgeQueueRequest, Queue, RateLimits, RetryConfig, Task, http_request, task,
};
use jsonwebtoken::jwk::JwkSet;
use jsonwebtoken::{Algorithm, DecodingKey, Validation};
use prost_types::Timestamp;
use reqwest::StatusCode;
use serde_json::Value;
use tokio::net::TcpListener;

fn queue(retry_config: Option<RetryConfig>) -> CreateQueueRequest {
    CreateQueueRequest {
        parent: "projects/p/locations/l".to_owned(),
        queue: Some(Queue {
            name: "projects/p/locations/l/queues/q".to_owned(),
            retry_config,
            ..Default::default()
        }),
    }
}

fn create(url: &str) -> CreateTaskRequest {
    CreateTaskRequest {
        parent: "projects/p/locations/l/queues/q".to_owned(),
        task: Some(Task {
            name: "projects/p/locations/l/queues/q/tasks/t".to_owned(),
            message_type: Some(task::MessageType::HttpRequest(HttpRequest {
                url: url.to_owned(),
                ..Default::default()
            })),
            ..Default::default()
        }),
        response_view: task::View::Unspecified.into(),
    }
}

fn elapsed(from: Option<Timestamp>, to: Option<Timestamp>) -> Duration {
    let from = SystemTime::try_from(from.unwrap()).unwrap();
    SystemTime::try_from(to.unwrap())
        .unwrap()
        .duration_since(from)
        .unwrap()
}

#[tokio::test]
async fn waits_for_schedule_time() {
    let mut client = support::start_emulator().await;
    let receiver = support::Receiver::start().await;
    client.create_queue(queue(None)).await.unwrap();
    let schedule_time = SystemTime::now() + Duration::from_millis(300);
    let mut request = create(&receiver.url_for("t", "200"));
    request.task.as_mut().unwrap().schedule_time = Some(Timestamp::from(schedule_time));

    client.create_task(request).await.unwrap();

    assert!(receiver.wait_for("t", 1).await[0].time >= schedule_time);
}

#[tokio::test]
async fn eta_header_matches_schedule_time() {
    let mut client = support::start_emulator().await;
    let receiver = support::Receiver::start().await;
    client.create_queue(queue(None)).await.unwrap();

    let task = client
        .create_task(create(&receiver.url_for("t", "200")))
        .await
        .unwrap()
        .into_inner();

    let schedule_time = task.schedule_time.unwrap();
    let eta = format!(
        "{}.{:06}",
        schedule_time.seconds,
        schedule_time.nanos / 1000
    );
    let requests = receiver.wait_for("t", 1).await;
    assert_eq!(
        requests[0].headers["x-cloudtasks-tasketa"],
        eta.trim_end_matches('0').trim_end_matches('.')
    );
}

#[tokio::test]
async fn first_retry_waits_min_backoff() {
    let mut client = support::start_emulator().await;
    let receiver = support::Receiver::start().await;
    client.create_queue(queue(None)).await.unwrap();
    client
        .create_task(create(&receiver.url_for("t", "404")))
        .await
        .unwrap();

    let task = support::poll_task(
        &mut client,
        "projects/p/locations/l/queues/q/tasks/t",
        |task| task.response_count == 1,
    )
    .await
    .unwrap();

    assert_eq!(
        elapsed(task.last_attempt.unwrap().response_time, task.schedule_time),
        Duration::from_millis(100)
    );
}

#[tokio::test]
async fn retry_past_9999_waits_until_end_of_9999() {
    let mut client = support::start_emulator().await;
    let receiver = support::Receiver::start().await;
    let backoff = prost_types::Duration {
        seconds: 315_576_000_000,
        nanos: 0,
    };
    client
        .create_queue(queue(Some(RetryConfig {
            min_backoff: Some(backoff),
            max_backoff: Some(backoff),
            ..Default::default()
        })))
        .await
        .unwrap();
    client
        .create_task(create(&receiver.url_for("t", "404")))
        .await
        .unwrap();

    let task = support::poll_task(
        &mut client,
        "projects/p/locations/l/queues/q/tasks/t",
        |task| task.response_count == 1,
    )
    .await
    .unwrap();

    assert_eq!(
        task.schedule_time,
        Some(Timestamp {
            seconds: 253_402_300_799,
            nanos: 0,
        })
    );
}

#[tokio::test]
async fn retry_past_clock_range_waits_until_end_of_9999() {
    let mut client = support::start_emulator().await;
    let receiver = support::Receiver::start().await;
    let backoff = prost_types::Duration {
        seconds: i64::MAX,
        nanos: 0,
    };
    client
        .create_queue(queue(Some(RetryConfig {
            min_backoff: Some(backoff),
            max_backoff: Some(backoff),
            ..Default::default()
        })))
        .await
        .unwrap();
    client
        .create_task(create(&receiver.url_for("t", "404")))
        .await
        .unwrap();

    let task = support::poll_task(
        &mut client,
        "projects/p/locations/l/queues/q/tasks/t",
        |task| task.response_count == 1,
    )
    .await
    .unwrap();

    assert_eq!(
        task.schedule_time,
        Some(Timestamp {
            seconds: 253_402_300_799,
            nanos: 0,
        })
    );
}

#[tokio::test]
async fn near_zero_rate_leaves_other_queues_dispatching() {
    let mut client = support::start_emulator().await;
    let receiver = support::Receiver::start().await;
    let backoff = prost_types::Duration {
        seconds: 0,
        nanos: 1,
    };
    client
        .create_queue(CreateQueueRequest {
            parent: "projects/p/locations/l".to_owned(),
            queue: Some(Queue {
                name: "projects/p/locations/l/queues/near-zero".to_owned(),
                rate_limits: Some(RateLimits {
                    max_dispatches_per_second: 1e-300,
                    ..Default::default()
                }),
                retry_config: Some(RetryConfig {
                    min_backoff: Some(backoff),
                    max_backoff: Some(backoff),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        })
        .await
        .unwrap();
    client
        .create_task(CreateTaskRequest {
            parent: "projects/p/locations/l/queues/near-zero".to_owned(),
            task: Some(Task {
                name: "projects/p/locations/l/queues/near-zero/tasks/t".to_owned(),
                message_type: Some(task::MessageType::HttpRequest(HttpRequest {
                    url: receiver.url_for("burst", "404"),
                    ..Default::default()
                })),
                ..Default::default()
            }),
            response_view: task::View::Unspecified.into(),
        })
        .await
        .unwrap();
    // Burst of 10 spends every token, which never refills, leaving retry due but waiting
    support::poll_task(
        &mut client,
        "projects/p/locations/l/queues/near-zero/tasks/t",
        |task| task.response_count == 10,
    )
    .await
    .unwrap();
    client.create_queue(queue(None)).await.unwrap();

    client
        .create_task(create(&receiver.url_for("t", "200")))
        .await
        .unwrap();

    assert_eq!(receiver.wait_for("t", 1).await.len(), 1);
}

#[tokio::test]
async fn rate_limit_holds_task_past_burst_for_next_token() {
    let mut client = support::start_emulator().await;
    let receiver = support::Receiver::start().await;
    let mut request = queue(None);
    request.queue.as_mut().unwrap().rate_limits = Some(RateLimits {
        max_dispatches_per_second: 1.0,
        ..Default::default()
    });
    client.create_queue(request).await.unwrap();
    // Burst of 10 dispatches at once, leaving 11th task to wait
    let mut names = Vec::new();
    for _ in 0..11 {
        let mut request = create(&receiver.url_for("t", "slow"));
        request.task.as_mut().unwrap().name = String::new();
        names.push(client.create_task(request).await.unwrap().into_inner().name);
    }

    let first = support::poll_task(&mut client, &names[0], |task| task.dispatch_count == 1)
        .await
        .unwrap();
    let last = support::poll_task(&mut client, &names[10], |task| task.dispatch_count == 1)
        .await
        .unwrap();

    assert!(
        elapsed(
            first.first_attempt.unwrap().dispatch_time,
            last.first_attempt.unwrap().dispatch_time
        ) >= Duration::from_secs(1)
    );
}

#[tokio::test]
async fn concurrency_limit_holds_task_until_attempt_in_flight_finishes() {
    let mut client = support::start_emulator().await;
    let receiver = support::Receiver::start().await;
    let mut request = queue(None);
    request.queue.as_mut().unwrap().rate_limits = Some(RateLimits {
        max_concurrent_dispatches: 1,
        ..Default::default()
    });
    client.create_queue(request).await.unwrap();
    client
        .create_task(create(&receiver.url_for("t", "hold")))
        .await
        .unwrap();
    let mut request = create(&receiver.url_for("t", "hold"));
    request.task.as_mut().unwrap().name = String::new();

    client.create_task(request).await.unwrap();

    let requests = receiver.wait_for("t", 2).await;
    assert!(requests[1].time.duration_since(requests[0].time).unwrap() >= Duration::from_secs(1));
}

#[tokio::test]
async fn reuses_connection_when_body_follows_headers() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let (mut client, url) = support::start_emulator_with_url().await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let handler = format!("http://{}/t", listener.local_addr().unwrap());
    let connections = Arc::new(AtomicUsize::new(0));
    let accepted = connections.clone();
    tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            accepted.fetch_add(1, Ordering::Relaxed);
            tokio::spawn(async move {
                let mut request = [0; 1024];
                while stream.read(&mut request).await.unwrap() > 0 {
                    stream
                        .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\n")
                        .await
                        .unwrap();
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    stream.write_all(b"ok").await.unwrap();
                }
            });
        }
    });
    let mut request = queue(None);
    request.queue.as_mut().unwrap().rate_limits = Some(RateLimits {
        max_concurrent_dispatches: 1,
        ..Default::default()
    });
    client.create_queue(request).await.unwrap();
    client.create_task(create(&handler)).await.unwrap();
    let mut request = create(&handler);
    request.task.as_mut().unwrap().name = String::new();
    client.create_task(request).await.unwrap();

    reqwest::Client::new()
        .get(format!(
            "{url}/emulator/projects/p/locations/l/queues/q:waitIdle"
        ))
        .timeout(Duration::from_secs(5))
        .send()
        .await
        .unwrap();

    assert_eq!(connections.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn oidc_token_verifies_with_discovered_keys() {
    let (mut client, url) = support::start_emulator_with_url().await;
    let receiver = support::Receiver::start().await;
    client.create_queue(queue(None)).await.unwrap();
    let request = CreateTaskRequest {
        parent: "projects/p/locations/l/queues/q".to_owned(),
        task: Some(Task {
            message_type: Some(task::MessageType::HttpRequest(HttpRequest {
                url: receiver.url_for("t", "200"),
                authorization_header: Some(http_request::AuthorizationHeader::OidcToken(
                    OidcToken {
                        service_account_email: "tasks@p.iam.gserviceaccount.com".to_owned(),
                        audience: "https://example.com/audience".to_owned(),
                    },
                )),
                ..Default::default()
            })),
            ..Default::default()
        }),
        response_view: task::View::Unspecified.into(),
    };
    client.create_task(request).await.unwrap();
    let authorization = receiver.wait_for("t", 1).await[0].headers["authorization"].clone();
    let token = authorization
        .to_str()
        .unwrap()
        .strip_prefix("Bearer ")
        .unwrap();
    let get = async |url: &str| reqwest::get(url).await.unwrap().bytes().await.unwrap();
    let discovery: Value =
        serde_json::from_slice(&get(&format!("{url}/.well-known/openid-configuration")).await)
            .unwrap();
    let keys: JwkSet =
        serde_json::from_slice(&get(discovery["jwks_uri"].as_str().unwrap()).await).unwrap();
    let kid = jsonwebtoken::decode_header(token).unwrap().kid.unwrap();
    let mut validation = Validation::new(Algorithm::RS256);
    validation.set_issuer(&[&url]);
    validation.set_audience(&["https://example.com/audience"]);

    let claims = jsonwebtoken::decode::<Value>(
        token,
        &DecodingKey::from_jwk(keys.find(&kid).unwrap()).unwrap(),
        &validation,
    );

    assert_eq!(
        claims.unwrap().claims["email"],
        "tasks@p.iam.gserviceaccount.com"
    );
}

#[tokio::test]
async fn retry_a_second_later_sends_new_oidc_token() {
    let mut client = support::start_emulator().await;
    let receiver = support::Receiver::start().await;
    let retry_config = RetryConfig {
        min_backoff: Some(prost_types::Duration {
            seconds: 1,
            nanos: 0,
        }),
        ..Default::default()
    };
    client
        .create_queue(queue(Some(retry_config)))
        .await
        .unwrap();
    let request = CreateTaskRequest {
        parent: "projects/p/locations/l/queues/q".to_owned(),
        task: Some(Task {
            message_type: Some(task::MessageType::HttpRequest(HttpRequest {
                url: receiver.url_for("t", "500,200"),
                authorization_header: Some(http_request::AuthorizationHeader::OidcToken(
                    OidcToken {
                        service_account_email: "tasks@p.iam.gserviceaccount.com".to_owned(),
                        audience: "https://example.com/audience".to_owned(),
                    },
                )),
                ..Default::default()
            })),
            ..Default::default()
        }),
        response_view: task::View::Unspecified.into(),
    };

    client.create_task(request).await.unwrap();

    let requests = receiver.wait_for("t", 2).await;
    assert_ne!(
        requests[0].headers["authorization"],
        requests[1].headers["authorization"]
    );
}

#[tokio::test]
async fn wait_idle_answers_once_queue_has_no_tasks() {
    let receiver = support::Receiver::start().await;
    let (mut client, url) = support::start_emulator_with_url().await;
    client.create_queue(queue(None)).await.unwrap();
    client
        .create_task(create(&receiver.url_for("t", "500,200")))
        .await
        .unwrap();

    let response = reqwest::Client::new()
        .get(format!(
            "{url}/emulator/projects/p/locations/l/queues/q:waitIdle"
        ))
        .timeout(Duration::from_secs(5))
        .send()
        .await
        .unwrap();

    assert_eq!(
        (response.status(), receiver.received("t").len()),
        (StatusCode::NO_CONTENT, 2)
    );
}

#[tokio::test]
async fn wait_idle_rejects_unknown_queue() {
    let (_, url) = support::start_emulator_with_url().await;

    let response = reqwest::get(format!(
        "{url}/emulator/projects/p/locations/l/queues/q:waitIdle"
    ))
    .await
    .unwrap();

    assert_eq!(
        (response.status(), response.text().await.unwrap()),
        (
            StatusCode::NOT_FOUND,
            "Queue projects/p/locations/l/queues/q does not exist".to_owned()
        )
    );
}

#[tokio::test]
async fn wait_idle_rejects_paused_queue_with_tasks() {
    let (mut client, url) = support::start_emulator_with_url().await;
    client.create_queue(queue(None)).await.unwrap();
    client
        .pause_queue(PauseQueueRequest {
            name: "projects/p/locations/l/queues/q".to_owned(),
        })
        .await
        .unwrap();
    client
        .create_task(create("http://127.0.0.1:1/t"))
        .await
        .unwrap();

    let response = reqwest::get(format!(
        "{url}/emulator/projects/p/locations/l/queues/q:waitIdle"
    ))
    .await
    .unwrap();

    assert_eq!(
        (response.status(), response.text().await.unwrap()),
        (
            StatusCode::CONFLICT,
            "Queue projects/p/locations/l/queues/q is paused with tasks left".to_owned()
        )
    );
}

#[tokio::test]
async fn wait_idle_answers_once_queue_is_purged() {
    let (mut client, url) = support::start_emulator_with_url().await;
    client.create_queue(queue(None)).await.unwrap();
    let mut request = create("http://127.0.0.1:1/t");
    request.task.as_mut().unwrap().schedule_time = Some(Timestamp::from(
        SystemTime::now() + Duration::from_secs(24 * 60 * 60),
    ));
    client.create_task(request).await.unwrap();
    let idle = tokio::spawn(
        reqwest::Client::new()
            .get(format!(
                "{url}/emulator/projects/p/locations/l/queues/q:waitIdle"
            ))
            .timeout(Duration::from_secs(5))
            .send(),
    );
    // Lets wait start first
    tokio::time::sleep(Duration::from_millis(100)).await;

    client
        .purge_queue(PurgeQueueRequest {
            name: "projects/p/locations/l/queues/q".to_owned(),
        })
        .await
        .unwrap();

    assert_eq!(
        idle.await.unwrap().unwrap().status(),
        StatusCode::NO_CONTENT
    );
}

#[tokio::test]
async fn wait_idle_rejects_queue_paused_while_waiting() {
    let (mut client, url) = support::start_emulator_with_url().await;
    client.create_queue(queue(None)).await.unwrap();
    let mut request = create("http://127.0.0.1:1/t");
    request.task.as_mut().unwrap().schedule_time = Some(Timestamp::from(
        SystemTime::now() + Duration::from_secs(24 * 60 * 60),
    ));
    client.create_task(request).await.unwrap();
    let idle = tokio::spawn(
        reqwest::Client::new()
            .get(format!(
                "{url}/emulator/projects/p/locations/l/queues/q:waitIdle"
            ))
            .timeout(Duration::from_secs(5))
            .send(),
    );
    // Lets wait start first
    tokio::time::sleep(Duration::from_millis(100)).await;

    client
        .pause_queue(PauseQueueRequest {
            name: "projects/p/locations/l/queues/q".to_owned(),
        })
        .await
        .unwrap();

    assert_eq!(idle.await.unwrap().unwrap().status(), StatusCode::CONFLICT);
}

#[tokio::test]
async fn wait_idle_rejects_queue_deleted_while_waiting() {
    let (mut client, url) = support::start_emulator_with_url().await;
    client.create_queue(queue(None)).await.unwrap();
    let mut request = create("http://127.0.0.1:1/t");
    request.task.as_mut().unwrap().schedule_time = Some(Timestamp::from(
        SystemTime::now() + Duration::from_secs(24 * 60 * 60),
    ));
    client.create_task(request).await.unwrap();
    let idle = tokio::spawn(
        reqwest::Client::new()
            .get(format!(
                "{url}/emulator/projects/p/locations/l/queues/q:waitIdle"
            ))
            .timeout(Duration::from_secs(5))
            .send(),
    );
    // Lets wait start first
    tokio::time::sleep(Duration::from_millis(100)).await;

    client
        .delete_queue(DeleteQueueRequest {
            name: "projects/p/locations/l/queues/q".to_owned(),
        })
        .await
        .unwrap();

    assert_eq!(idle.await.unwrap().unwrap().status(), StatusCode::NOT_FOUND);
}
