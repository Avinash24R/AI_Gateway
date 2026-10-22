use axum::{Router, routing::{get}, http::StatusCode, response::IntoResponse};
use serde::{Deserialize, Serialize};

// --------------Request------------------
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ChatCompletionRequest {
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
            max_token: Some(256),
            temp: Some(0.7),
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
        assert_eq!(req.max_token, None);
        assert_eq!(req.temp, None);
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
        req.max_token = Some(0);
        assert!(req.validate().is_err());
    }
    #[test]
    fn excessive_temperature_fails(){
        let mut req = valid_request();
        req.temp = Some(3.0);
        assert!(req.validate().is_err());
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

            match msg.role {
                ChatRole::System | ChatRole::User | ChatRole::Assistant => {}
            }
        }
        if let Some(max_tokens) = self.max_token{
                if !(1..2048).contains(&max_tokens){
                    return  Err("max_tokens must be between 1 to 2048");
                }
            }
        if let Some(temp) = self.temp{
                if !temp.is_finite() || !(0.0..=2.0).contains(&temp){
                    return  Err("temperature must be between 0.0 and 2.0");
                }
        }
        Ok(())
     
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
