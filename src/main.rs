use axum::{Router, routing::{get}, http::StatusCode, response::IntoResponse};
use serde::{Deserialize, Serialize};

// --------------Request------------------
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ChatRequest {
    model: String,
    messages: Vec<ChatMessageRequsest>,

    #[serde(default)]
    stream: bool,

    max_token: Option<u32>,
    temp: Option<f32>,
}
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ChatMessageRequsest{
    role : String,
    content: String,
}

//---------- Response ----------------
#[derive(Debug, Serialize)]
struct ChatResponse{
    id: String,
    object: String,
    created: u64,
    model: String,
    choice: Vec<ChatChoice>,
    useage: Useage,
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
struct  Useage{
    prompt_token: u32,
    completion_token: u32,
    total_token: u32,
}
#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn parse_valid_req(){
        let json = r#"{
            "model": "llama3.2",
            "messages": [
                {"role":  "user", "content": "Hello , I need to understand Rust Borrowing  rules and how to use them in real code."}
            ]
        }"#;
        let req : ChatRequest = serde_json::from_str(json).unwrap();

        assert_eq!(req.model, "llama3.2");
        assert_eq!(req.messages.len(), 1);
        assert_eq!(req.messages[0].role , "user");
        assert!(!req.stream);
        assert_eq!(req.max_token, None);
        assert_eq!(req.temp, None);
    }
}
//tokio runtime, await -> pause until it complete
#[tokio::main]
async fn main() {
    let app = Router::new()
                .route("/health", get(health));
                                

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
async fn health() -> impl IntoResponse{
    (StatusCode::OK, "task is alive");
}
