use std::{net::Shutdown::Read, time::Duration};

use axum::{
    Extension, Json, Router, extract::{DefaultBodyLimit, Request, State, rejection::{self, JsonRejection}}, http::{HeaderMap, StatusCode, request, status}, middleware::{self, Next}, response::{IntoResponse, Response}, routing::{get, post},
};
use rand::Rng;
use reqwest::{Client, redirect::Attempt};
use serde::{Deserialize, Serialize};
use tokio::time::Sleep;
use tower::retry::backoff;
use uuid::Uuid;

use crate::RetryOutcome::UpstreamTimeout;

// --------------Request------------------
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ChatCompletionRequest {
    model: String,
    messages: Vec<ChatMessageRequsest>,

    #[serde(default)]
    stream: bool,

    max_tokens: Option<u32>,
    temperature: Option<f32>,
}
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ChatMessageRequsest{
    role : ChatRole,
    content: String,
}
#[derive(Debug, Deserialize, Serialize,Eq, PartialEq)]
#[serde(rename_all = "lowercase")]
enum ChatRole {
    System,
    User,
    Assistant,
}
#[derive(Serialize)]
struct OllamaChatRequest<'a>{
    model: &'a str,
    messages: &'a [ChatMessageRequsest],
    stream: bool,

}
//---------- Response ----------------
#[derive(Debug, Serialize)]
struct ChatResponse{
    id: String,
    object: String,
    created: u64,
    model: String,
    choices: Vec<ChatChoice>,
    usage: Usage,
}
#[derive(Debug, Serialize)]
struct ChatChoice{
    index: u32,
    message: ChatMessageResponse,
    finish_reason: String,
}
#[derive(Debug, Serialize)]
struct ChatMessageResponse{
    role : String,
    content: String,
}
#[derive(Debug, Serialize)]
struct  Usage{
    prompt_tokens: u32,
    completion_tokens: u32,
    total_tokens: u32,
}
#[derive(Debug, Deserialize)]
struct  OllamaChatReponse {
    model: String,
    message: OllamaMessage,
    done: bool,
    prompt_eval_count : Option<u32>,
    eval_count: Option<u32>,
}
#[derive(Debug, Deserialize)]
struct OllamaMessage{
    role: String,
    content: String,
}

//------------Error-----------
#[derive(Debug)]
struct AppError {
    kind: AppErrorKind,
    request_id: String,
}
#[derive(Debug, Clone, PartialEq, Eq)]
enum AppErrorKind{
    InvalidRequest(&'static str),
    InvalidJson,
    RequestBodyTooLarge,
    UpstreamTimeout,
    UpstreamFailure,
    InternalServerError,
    ModelUnavailable,
    RetryableConnectionFailure,

}
#[derive(Debug, Clone, PartialEq, Eq)]
enum RetryOutcome {
    RetryableConnectionFailure,
    UpstreamTimeout,
    Permanent(AppErrorKind),
}
#[derive(Debug, Serialize)]
struct ApiErrorResponse{
    error : ApiError,
}
#[derive(Debug, Serialize)]
struct ApiError{
    code: String,
    message: String,
    request_id: String,
}
//--------------- App state ----------
#[derive(Clone)]
pub struct AppState {
    pub client : Client,
    pub baseUrl: String,
}

#[cfg(test)]
mod test {
    use super::*;

    fn valid_request() -> ChatCompletionRequest{
        ChatCompletionRequest{
            model: "llama3.3".to_string(),
            messages: vec![ChatMessageRequsest{
                role: ChatRole::User,
                content: "Explain backpressure".to_string(),
            }],
            stream: false,
            max_tokens: Some(256),
            temperature: Some(0.7),
        }
    }

    #[test]
    fn parse_valid_req(){
        let json = r#"{
            "model": "llama3.2",
            "messages": [
                {"role":  "user", "content": "Hello , I need to understand Rust Borrowing  rules and how to use them in real code."}
            ]
        }"#;
        let req : ChatCompletionRequest = serde_json::from_str(json).unwrap();

        assert_eq!(req.model, "llama3.2");
        assert_eq!(req.messages.len(), 1);
        assert_eq!(req.messages[0].role , ChatRole::User);
        assert!(!req.stream);
        assert_eq!(req.max_tokens, None);
        assert_eq!(req.temperature, None);
    }
    #[test]
    fn reponse_serializes_to_json(){
        let rep : ChatResponse = ChatResponse { id: "chatcmpl-test".to_string(), object: "chat.completion".to_string(), created: 1760000000, model: "llama3.2".to_string(), choices: vec![ChatChoice {index: 0, message: ChatMessageResponse { role: "assistant".to_string(), content: "Hello, how are you ".to_string()}, finish_reason: "stop".to_string()}], usage: Usage { prompt_tokens: 10, completion_tokens: 5, total_tokens: 15 }, };


        let json = serde_json::to_value(&rep).unwrap();
        assert_eq!(json["object"], "chat.completion");
        assert_eq!(json["choices"][0]["message"]["content"], "Hello, how are you ");
        assert_eq!(json["usage"]["total_tokens"], 15);

    }
    #[test]
    fn valid_request_passes_validation(){
        assert!(valid_request().validate().is_ok());
    }
    #[test]
    fn empty_model_fails_validation(){
        let mut req = valid_request();
        req.model = "".to_string();
        
        assert!(req.validate().is_err());
    }
    #[test]
    fn invalid_role_fails(){
        let json = r#"{
            "model": "llama3.3",
            "messages": [
                {"role": "admin", "content": "Hello"}
            ]
        }"#;
        let res = serde_json::from_str::<ChatCompletionRequest>(json);
        assert!(res.is_err());
    }
    #[test]
    fn zer_max_token(){
        let mut req = valid_request();
        req.max_tokens = Some(0);
        assert!(req.validate().is_err());
    }
    #[test]
    fn excessive_temperature_fails(){
        let mut req = valid_request();
        req.temperature = Some(3.0);
        assert!(req.validate().is_err());
    }
}

impl RetryOutcome {
    fn app_error_kind(&self) -> AppErrorKind {
        match self {
            Self::RetryableConnectionFailure => AppErrorKind::RetryableConnectionFailure,
            Self::UpstreamTimeout => AppErrorKind::UpstreamTimeout,
            Self::Permanent(kind) => kind.clone(),
        }
    }
}

impl ChatCompletionRequest {
    fn validate (&self) -> Result<(), &'static str>{
        if self.model.trim().is_empty() || self.model.chars().count() > 64{
            return Err("model must contain 1 to 64 characters");
        }

        if self.messages.len() > 50 || self.messages.is_empty(){
            return Err("must must contain 1 to 50 items");
        }

        for msg in &self.messages{
            let len = msg.content.chars().count();

            if len == 0 || len > 16000{
                return Err("message content must contain 1 to 16000 characters");
            }
        }
        if let Some(max_tokens) = self.max_tokens{
                if !(1..=2048).contains(&max_tokens){
                    return  Err("max_tokens must be between 1 to 2048");
                }
            }
        if let Some(temp) = self.temperature{
                if !temp.is_finite() || !(0.0..=2.0).contains(&temp){
                    return  Err("temperature must be between 0.0 and 2.0");
                }
        }
        Ok(())
     
    }
}

impl AppError{
    fn details(&self) -> (StatusCode, &'static str, &'static str){
        match &self.kind{
            AppErrorKind::InvalidRequest(message) => (
                StatusCode::BAD_REQUEST,
                "invalid_request",
                *message,
            ),
            AppErrorKind::InvalidJson => (
                StatusCode::BAD_REQUEST,
                "invalid_json",
                "Invalid Json request body",
            ),
            AppErrorKind::RequestBodyTooLarge => (
                StatusCode::PAYLOAD_TOO_LARGE,
                "request_body_too_large",
                "Request body exceeds the allow size",
            ),
            AppErrorKind::UpstreamFailure => (
                StatusCode::BAD_GATEWAY,
                "upstream_failure",
                "The upstream service failed",
            ),
            AppErrorKind::UpstreamTimeout => (
                StatusCode::GATEWAY_TIMEOUT,
                "upstream_timeout",
                "The upstream service timed",
            ),
            AppErrorKind::InternalServerError => (
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal_server_error",
                "Something went wrong in the server",
            ),
            AppErrorKind::ModelUnavailable => (
                StatusCode::BAD_GATEWAY,
                "model_unavailable",
                "The requested model is unavailable",
            ),
            AppErrorKind::RetryableConnectionFailure => (
                StatusCode::BAD_GATEWAY,
                "retryable_connection_failure",
                "The upstream service could not be reached"
            )
        }

    }
}

//making IntoResponse for AppError

impl IntoResponse for AppError {
    fn into_response(self) -> Response {
        let (status, code, message) = self.details();

        let body = ApiErrorResponse {
            error: ApiError {
                code: code.to_string(),
                message: message.to_string(),
                request_id: self.request_id,
            },
        };

        (status, Json(body)).into_response()
    }
}


impl AppState {
    //connet_timeout : limit how long client wait to establish the connection
    // timeout : limit the overall request , including waiting for ollama response
    //adjust them based on you latency
    pub fn new(base_url: impl Into<String>) -> Self{
        let client = Client::builder()
            .connect_timeout(Duration::from_secs(3))
            .timeout(Duration::from_secs(60))
            .build()
            .expect("failed to build reqwest client");

        Self { client, baseUrl: base_url.into() }
    }
}

async fn call_ollama_once(
    state: &AppState,
    url: &str,
    request: &OllamaChatRequest<'_>,
   
) ->  Result<OllamaChatReponse, RetryOutcome> {
    let response = state
                .client
                .post(url)
                .json(request)
                .send()
                .await
                .map_err(|error| {
                    if error.is_timeout() {
                        RetryOutcome::UpstreamTimeout
                    } else if  error.is_connect(){
                        RetryOutcome::RetryableConnectionFailure
                    } else {
                        RetryOutcome::Permanent(AppErrorKind::UpstreamFailure)
                    }
                })?;
        if !response.status().is_success() {
            let kind = match response.status() {
                StatusCode::NOT_FOUND => AppErrorKind::ModelUnavailable,
                _ => AppErrorKind::UpstreamFailure,
            };
            return Err(RetryOutcome::Permanent(kind))
        }

        response
            .json::<OllamaChatReponse>()
            .await
            .map_err(|_| RetryOutcome::Permanent(AppErrorKind::UpstreamFailure))

}
fn retry_delay(attempt: u32) -> Duration{
    let jitter_ms = rand::rng().random_range(0..=64u64);
    let base = Duration::from_millis(100).saturating_mul(attempt.max(1));
    let delay = base + Duration::from_millis(jitter_ms);
    delay.min(Duration::from_secs(1))
}

async fn call_ollama_wtih_retry_at_dealine (
    state: &AppState,
    url: &str,
    request : &OllamaChatRequest<'_>,
    overall_deadline: tokio::time::Instant,
) -> Result<OllamaChatReponse, RetryOutcome> {
    let mut attempt = 0u32;
    let mut last_error : Option<RetryOutcome> = None;

    loop {
        let remaining = overall_deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Err(last_error.unwrap_or(RetryOutcome::UpstreamTimeout));
        }
        if attempt >= 2 {
            return Err(last_error.unwrap_or(RetryOutcome::UpstreamTimeout));
        }
        match tokio::time::timeout(remaining, call_ollama_once(state, url, request)).await {
            Ok(Ok(response)) => return Ok(response),

            Ok(Err(err)) => match err {
                RetryOutcome::RetryableConnectionFailure => {
                    if attempt >= 2 {
                        return Err(last_error.unwrap_or(RetryOutcome::RetryableConnectionFailure));
                    }
                    let backoff = retry_delay(attempt + 1);
                    let Sleep_for = backoff.min(remaining);
                    if Sleep_for ==  Duration::ZERO {
                        return Err(RetryOutcome::UpstreamTimeout);
                    }
                    tokio::time::sleep(Sleep_for).await;

                    last_error = Some(RetryOutcome::RetryableConnectionFailure);
                    attempt += 1;
                    continue;
                }
                err => {
                    last_error = Some(err.clone());
                    return Err(err);
                }
            },
            Err(_) => {
                return Err(RetryOutcome::UpstreamTimeout);
            }
        }

    }
    Err(last_error.unwrap_or(RetryOutcome::UpstreamTimeout))

}

async fn call_ollama_with_retry (
    state: &AppState,
    url: &str,
    request : &OllamaChatRequest<'_>,
) -> Result<OllamaChatReponse, RetryOutcome> {
    let overall_deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    call_ollama_wtih_retry_at_dealine(state, url, request, overall_deadline).await
}
async fn health() -> impl IntoResponse{
    (StatusCode::OK, "task is alive")
}

async fn chat_completions(
    State(state): State<AppState>,
    Extension(request_id): Extension<String>,
    req: Result<Json<ChatCompletionRequest>, JsonRejection>,
) -> impl IntoResponse {
    let req = match req {
        Ok(Json(req)) => req,
        Err(rejection) => {
            let kind = if rejection.status() == StatusCode::PAYLOAD_TOO_LARGE {
                AppErrorKind::RequestBodyTooLarge
            }else{
                AppErrorKind::InvalidJson
            };
            return AppError {
                kind,
                request_id,
            }
            .into_response();
        }
    };
    match req.validate() {
        Ok(()) => {
            let url = format!("{}/api/chat", state.baseUrl);

            let upstream_req = OllamaChatRequest {
                model: &req.model,
                messages: &req.messages,
                stream: false,
            };

            match call_ollama_with_retry(&state, &url, &upstream_req).await {
                Ok(upstream_response) => {
                    let prompt_tokens = upstream_response.eval_count.unwrap_or(0);
                    let completion_tokens = upstream_response.eval_count.unwrap_or(0);
                    let body = ChatResponse {
                        id: format!("chat.completion-{}", Uuid::new_v4()),
                        object: "chat.completion".to_string(),
                        created: std::time::SystemTime::now()
                                .duration_since(std::time::UNIX_EPOCH)
                                .unwrap()
                                .as_secs(),
                        model: upstream_response.model,
                        choices: vec![ChatChoice {
                            index: 0,
                            message: ChatMessageResponse { 
                                role: upstream_response.message.role, 
                                content: upstream_response.message.content 
                            },
                            finish_reason: "stop".to_string(),
                        }],
                        usage : Usage { 
                            prompt_tokens: prompt_tokens, 
                            completion_tokens: completion_tokens, 
                            total_tokens: prompt_tokens + completion_tokens,
                        },
                    };
                    return (StatusCode::OK, Json(body)).into_response();
                }
                Err(otucome) => {
                    let kind = otucome.app_error_kind();
                    return AppError {kind, request_id}.into_response();
                }
            }
        }
        Err(err) => {
            return AppError {
                kind: AppErrorKind::InvalidRequest(err),
                request_id,
            }
            .into_response();
        }
    }
}

async fn request_id_middleware(mut req: Request, next: Next) -> Response{
    let request_id = Uuid::new_v4().to_string();

    req.extensions_mut().insert(request_id.clone());

    let mut response = next.run(req).await;

    response.headers_mut().insert(
        "x-request-id", 
        request_id.parse().unwrap(),
    );

    response
}

//tokio runtime, await -> execute the future
#[tokio::main]
async fn main() {
    let state = AppState::new("http://localhost:11434");
    let app = Router::new()
                .route("/health", get(health))
                .route("/v1/chat/completions", post(chat_completions))
                .layer(DefaultBodyLimit::max(256 * 1024))
                .layer(middleware::from_fn(request_id_middleware))
                .with_state(state);
                                

    let listner = tokio::net::TcpListener::bind("0.0.0.0:3421").await.unwrap();
    /*
    Tcplistener is a os level thing which claims add:port and wait for incoming connections
    since our application has to run on a port on our device this is waht allocates that. 
    0.0.0.0 -> accept req from anywhere,
    await -> binding a port take time so we pause and do other things
    unwarp -> if this opreation fails through err 
     */

    print!("task is runing on http://localhost:3421");
    axum::serve(listner,app).await.unwrap();
}

