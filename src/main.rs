use axum::{Router, routing::{Route, get}, http::StatusCode, response::IntoResponse};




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
