//! `#[kinetio::main]` in place of building a runtime by hand.
use std::time::Duration;

#[kinetio::main]
async fn main() {
    let t = std::time::Instant::now();
    kinetio::time::sleep(Duration::from_millis(5)).await;
    let v = kinetio::spawn(async { "spawned" }).await.unwrap();
    println!("{v} after {:?}", t.elapsed());
}
