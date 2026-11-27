mod support;

use cloud_tasks_emulator::proto::google::iam::v1::GetIamPolicyRequest;
use cloud_tasks_emulator::proto::google::iam::v1::iam_policy_client::IamPolicyClient;
use reqwest::StatusCode;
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
