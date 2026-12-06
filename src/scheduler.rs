use std::error::Error;
use std::sync::Arc;
use std::time::SystemTime;

use reqwest::header::HeaderName;
use reqwest::{Client, Method};

use crate::oidc::Issuer;
use crate::state::{Delivery, Emulator, HttpMethod, Outcome, Request, Started, Token};

pub(crate) async fn run(emulator: Arc<Emulator>, issuer: Arc<Issuer>) {
    let client = Client::builder()
        .no_proxy()
        .build()
        .expect("default client config builds");
    loop {
        let Started { deliveries, wait } =
            emulator.state.lock().unwrap().start_due(SystemTime::now());
        for delivery in deliveries {
            tokio::spawn(deliver(
                emulator.clone(),
                issuer.clone(),
                client.clone(),
                delivery,
            ));
        }
        match wait {
            Some(wait) => {
                tokio::select! {
                    () = emulator.wake.notified() => {}
                    () = tokio::time::sleep(wait) => {}
                }
            }
            None => emulator.wake.notified().await,
        }
    }
}

async fn deliver(emulator: Arc<Emulator>, issuer: Arc<Issuer>, client: Client, delivery: Delivery) {
    use std::io::Write;

    let (outcome, result) = match &delivery.request {
        Some(request) => match send(&issuer, &client, request).await {
            Ok(status) => (Outcome::Status(status), status.to_string()),
            Err(error) if error.is_timeout() => {
                (Outcome::DeadlineExceeded, "deadline exceeded".to_owned())
            }
            Err(error) => {
                let mut cause: &dyn Error = &error;
                while let Some(source) = cause.source() {
                    cause = source;
                }
                (Outcome::Unreachable, format!("unreachable: {cause}"))
            }
        },
        None => (Outcome::Unreachable, "unreachable".to_owned()),
    };
    emulator
        .state
        .lock()
        .unwrap()
        .finish_attempt(&delivery, outcome, SystemTime::now());
    emulator.wake.notify_one();

    let line = match &delivery.request {
        Some(request) => format!("{} {}: {result}\n", delivery.task, request.url),
        None => format!("{}: {result}\n", delivery.task),
    };
    // One write, whose failure on closed stderr must not stop dispatch
    let _ = std::io::stderr().write_all(line.as_bytes());
}

async fn send(issuer: &Issuer, client: &Client, request: &Request) -> Result<u16, reqwest::Error> {
    let method = match request.http_method {
        HttpMethod::Post => Method::POST,
        HttpMethod::Get => Method::GET,
        HttpMethod::Head => Method::HEAD,
        HttpMethod::Put => Method::PUT,
        HttpMethod::Delete => Method::DELETE,
        HttpMethod::Patch => Method::PATCH,
        HttpMethod::Options => Method::OPTIONS,
    };
    let mut builder = client
        .request(method, request.url.clone())
        .timeout(request.deadline)
        .body(request.body.clone());
    for (name, value) in &request.headers {
        // Cloud Tasks leaves out header whose name HTTP cannot carry
        if let Ok(name) = HeaderName::from_bytes(name.as_bytes()) {
            builder = builder.header(name, value);
        }
    }
    if let Some(token) = &request.token {
        let token = match token {
            // Opaque, as only Google APIs could check real access token
            Token::OAuth => format!("{:032x}", rand::random::<u128>()),
            Token::Oidc {
                service_account_email,
                audience,
            } => issuer.id_token(service_account_email, audience, SystemTime::now()),
        };
        builder = builder.bearer_auth(token);
    }
    let mut response = builder.send().await?;
    let status = response.status().as_u16();
    // Connection returns to pool only once body is read to its end
    while let Ok(Some(_)) = response.chunk().await {}
    Ok(status)
}
