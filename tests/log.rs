mod support;

use std::net::TcpListener;
use std::process::Stdio;
use std::time::Duration;

use reqwest::StatusCode;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::Command;

#[tokio::test]
async fn unreachable_handler_logs_cause() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let mut emulator = Command::new(env!("CARGO_BIN_EXE_cloud-tasks-emulator"))
        .env("LISTEN_ADDR", address.to_string())
        .env("OIDC_ISSUER", format!("http://{address}"))
        .env("QUEUES", "projects/p/locations/l/queues/q")
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut log = BufReader::new(emulator.stderr.take().unwrap()).lines();
    log.next_line().await.unwrap().unwrap();

    reqwest::Client::new()
        .post(format!(
            "http://{address}/v2/projects/p/locations/l/queues/q/tasks"
        ))
        .body(r#"{"task": {"httpRequest": {"url": "http://127.0.0.1:1/"}}}"#)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    let line = log.next_line().await.unwrap().unwrap();
    assert!(
        line.contains("http://127.0.0.1:1/: unreachable: Connection refused"),
        "{line}"
    );
}

#[tokio::test]
async fn dispatch_ignores_proxy_variables() {
    let receiver = support::Receiver::start().await;
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let mut emulator = Command::new(env!("CARGO_BIN_EXE_cloud-tasks-emulator"))
        .env("LISTEN_ADDR", address.to_string())
        .env("OIDC_ISSUER", format!("http://{address}"))
        .env("QUEUES", "projects/p/locations/l/queues/q")
        .env("HTTP_PROXY", "http://127.0.0.1:1")
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut log = BufReader::new(emulator.stderr.take().unwrap()).lines();
    log.next_line().await.unwrap().unwrap();

    reqwest::Client::new()
        .post(format!(
            "http://{address}/v2/projects/p/locations/l/queues/q/tasks"
        ))
        .body(format!(
            r#"{{"task": {{"httpRequest": {{"url": "{}"}}}}}}"#,
            receiver.url_for("t", "200")
        ))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    let line = log.next_line().await.unwrap().unwrap();
    assert!(line.ends_with(": 200"), "{line}");
}

#[tokio::test]
async fn task_finishes_after_log_closes() {
    let receiver = support::Receiver::start().await;
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let mut emulator = Command::new(env!("CARGO_BIN_EXE_cloud-tasks-emulator"))
        .env("LISTEN_ADDR", address.to_string())
        .env("OIDC_ISSUER", format!("http://{address}"))
        .env("QUEUES", "projects/p/locations/l/queues/q")
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut log = BufReader::new(emulator.stderr.take().unwrap()).lines();
    log.next_line().await.unwrap().unwrap();
    drop(log);
    let client = reqwest::Client::new();
    client
        .post(format!(
            "http://{address}/v2/projects/p/locations/l/queues/q/tasks"
        ))
        .body(format!(
            r#"{{"task": {{"httpRequest": {{"url": "{}"}}}}}}"#,
            receiver.url_for("t", "200")
        ))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap();

    let idle = client
        .get(format!(
            "http://{address}/emulator/projects/p/locations/l/queues/q:waitIdle"
        ))
        .timeout(Duration::from_secs(5))
        .send()
        .await
        .unwrap();

    assert_eq!(idle.status(), StatusCode::NO_CONTENT);
}
