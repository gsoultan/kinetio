//! An axum app served by hyper on kinetio.
//!
//! cargo run --release --example axum_hello --features hyper
//! curl http://127.0.0.1:3000/  and  curl http://127.0.0.1:3000/users/7

use axum::extract::Path;
use axum::routing::get;
use axum::Router;
use hyper::server::conn::http1;
use hyper_util::service::TowerToHyperService;
use kinetio::io::PollStream;
use kinetio::net::TcpListener;

async fn root() -> &'static str {
    "Hello from axum on kinetio\n"
}

async fn user(Path(id): Path<u32>) -> String {
    format!("user {id}\n")
}

fn main() {
    let addr = std::env::var("ADDR").unwrap_or_else(|_| "127.0.0.1:3000".into());
    let workers = std::env::var("WORKERS")
        .ok()
        .and_then(|w| w.parse().ok())
        .unwrap_or(1);
    println!("listening on http://{addr} with {workers} core(s)");
    kinetio::Builder::new()
        .workers(workers)
        .run(|_| {
            let addr = addr.clone();
            async move {
                let app = Router::new()
                    .route("/", get(root))
                    .route("/users/{id}", get(user));
                let listener = TcpListener::bind_reuseport(addr.as_str()).unwrap();
                loop {
                    let Ok((stream, _)) = listener.accept().await else {
                        continue;
                    };
                    let _ = stream.set_nodelay(true);
                    let service = TowerToHyperService::new(app.clone());
                    kinetio::spawn(async move {
                        let _ = http1::Builder::new()
                            .serve_connection(PollStream::new(stream), service)
                            .await;
                    });
                }
            }
        })
        .unwrap();
}
