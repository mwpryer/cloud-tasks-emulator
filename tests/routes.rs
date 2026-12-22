mod support;

use std::time::{Duration, SystemTime};

use cloud_tasks_emulator::proto::google::cloud::tasks::v2::{
    CreateQueueRequest, CreateTaskRequest, HttpRequest, Queue, Task, task,
};
use cloud_tasks_emulator::proto::google::iam::v1::GetIamPolicyRequest;
use cloud_tasks_emulator::proto::google::iam::v1::iam_policy_client::IamPolicyClient;
use prost_types::Timestamp;
use reqwest::{StatusCode, header};
use tonic::Code;

#[tokio::test]
async fn rest_path_outside_v2_is_not_found() {
    let (_, url) = support::start_emulator_with_url().await;

    let response = reqwest::get(format!("{url}/v2beta3/projects/p/locations/l/queues"))
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn unserved_grpc_service_is_unimplemented() {
    let (_, url) = support::start_emulator_with_url().await;
    let mut client = IamPolicyClient::connect(url).await.unwrap();

    let status = client
        .get_iam_policy(GetIamPolicyRequest::default())
        .await
        .unwrap_err();

    assert_eq!(status.code(), Code::Unimplemented);
}

#[tokio::test]
async fn rest_accepts_credentials_in_query() {
    let (_, url) = support::start_emulator_with_url().await;

    let response = reqwest::get(format!(
        "{url}/v2/projects/p/locations/l/queues?key=k&access_token=t&oauth_token=t"
    ))
    .await
    .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn rest_refuses_web_pages() {
    let (_, url) = support::start_emulator_with_url().await;

    let response = reqwest::Client::new()
        .get(format!("{url}/v2/projects/p/locations/l/queues"))
        .header(header::ORIGIN, "https://example.com")
        .send()
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn reset_refuses_web_pages() {
    let (_, url) = support::start_emulator_with_url().await;

    let response = reqwest::Client::new()
        .post(format!("{url}/emulator:reset"))
        .header(header::ORIGIN, "https://example.com")
        .send()
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn rest_lists_task_bodies_past_4_mib() {
    let (mut client, url) = support::start_emulator_with_url().await;
    client
        .create_queue(CreateQueueRequest {
            parent: "projects/p/locations/l".to_owned(),
            queue: Some(Queue {
                name: "projects/p/locations/l/queues/q".to_owned(),
                ..Default::default()
            }),
        })
        .await
        .unwrap();
    let in_an_hour = SystemTime::now() + Duration::from_secs(3600);
    for _ in 0..5 {
        let request = CreateTaskRequest {
            parent: "projects/p/locations/l/queues/q".to_owned(),
            task: Some(Task {
                schedule_time: Some(Timestamp::from(in_an_hour)),
                message_type: Some(task::MessageType::HttpRequest(HttpRequest {
                    url: "https://example.com/work".to_owned(),
                    body: vec![0; 1_000_000],
                    ..Default::default()
                })),
                ..Default::default()
            }),
            response_view: task::View::Unspecified.into(),
        };
        client.create_task(request).await.unwrap();
    }

    let response = reqwest::get(format!(
        "{url}/v2/projects/p/locations/l/queues/q/tasks?responseView=FULL"
    ))
    .await
    .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
}
