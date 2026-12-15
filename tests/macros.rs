use std::time::Duration;

#[kinetio::test]
async fn plain_test_runs_on_kinetio() {
    kinetio::time::sleep(Duration::from_millis(2)).await;
    assert_eq!(kinetio::spawn(async { 21 * 2 }).await.unwrap(), 42);
}

#[kinetio::test(workers = 2)]
async fn multi_core_test() {
    let h = kinetio::spawn_balanced(|| async { 7 });
    assert_eq!(h.await.unwrap(), 7);
}

#[kinetio::test]
async fn result_return() -> std::io::Result<()> {
    let s = kinetio::net::UdpSocket::bind("127.0.0.1:0")?;
    drop(s);
    Ok(())
}
