mod support;

use cloud_tasks_emulator::proto::google::cloud::tasks::v2::{
    AppEngineHttpRequest, CreateQueueRequest, CreateTaskRequest, Queue, Task, task,
};
use tonic::Code;

#[tokio::test]
async fn create_task_rejects_app_engine_request() {
    let mut client = support::start_emulator().await;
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
    let request = CreateTaskRequest {
        parent: "projects/p/locations/l/queues/q".to_owned(),
        task: Some(Task {
            message_type: Some(task::MessageType::AppEngineHttpRequest(
                AppEngineHttpRequest::default(),
            )),
            ..Default::default()
        }),
        response_view: task::View::Unspecified.into(),
    };

    let status = client.create_task(request).await.unwrap_err();

    assert_eq!(status.code(), Code::NotFound);
}
