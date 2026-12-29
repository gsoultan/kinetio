//! `TcpStream::send_file`, on io_uring and on epoll.

mod common;

use std::path::PathBuf;
use std::rc::Rc;
use std::time::Duration;

use kinetio::fs::File;
use kinetio::net::{TcpListener, TcpStream};
use kinetio::{spawn, Builder, Runtime};

const SIZE: usize = 5 << 20;

struct Source(PathBuf);

impl Source {
    fn new(name: &str) -> Source {
        let name = format!("kinetio-send-file-{}-{name}", std::process::id());
        let path = std::env::temp_dir().join(name);
        std::fs::write(&path, bytes(0, SIZE)).unwrap();
        Source(path)
    }
}

impl Drop for Source {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

fn bytes(from: usize, len: usize) -> Vec<u8> {
    (from..from + len).map(|n| (n % 251) as u8).collect()
}

fn runtimes() -> Vec<Runtime> {
    vec![
        Runtime::new().unwrap(),
        Builder::new().driver(common::fallback().0).build().unwrap(),
    ]
}

async fn pair() -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let client = spawn(async move { TcpStream::connect(addr).await.unwrap() });
    let (server, _) = listener.accept().await.unwrap();
    (server, client.await.unwrap())
}

/// Send all of a range, and say in how many calls.
async fn send(socket: &TcpStream, mut file: File, mut pos: u64, mut len: u64) -> usize {
    let mut calls = 0;
    while len > 0 {
        let (sent, back) = socket.send_file(file, pos, len).await;
        file = back;
        let sent = sent.unwrap();
        assert!(sent > 0 && sent <= len);
        pos += sent;
        len -= sent;
        calls += 1;
    }
    calls
}

#[test]
fn files_arrive_whole_and_in_part() {
    let source = Source::new("parts");
    for runtime in runtimes() {
        runtime.block_on(async {
            for (pos, len) in [(0, SIZE), (0, 1), (70_001, 300_000), (SIZE - 5, 5)] {
                // A receiver that keeps up, and one that dawdles.
                for pause in [0, 3] {
                    let (server, client) = pair().await;
                    let reader = spawn(async move {
                        let mut got = Vec::new();
                        loop {
                            let part = Vec::with_capacity(256 << 10);
                            let (read, part) = client.read(part).await;
                            if read.unwrap() == 0 {
                                return got;
                            }
                            got.extend_from_slice(&part);
                            kinetio::time::sleep(Duration::from_millis(pause)).await;
                        }
                    });
                    let file = File::open(&source.0).await.unwrap();
                    send(&server, file, pos as u64, len as u64).await;
                    // The socket is as good as before for other writes.
                    server.write_all(b"end".to_vec()).await.0.unwrap();
                    drop(server);
                    let mut want = bytes(pos, len);
                    want.extend_from_slice(b"end");
                    assert!(reader.await.unwrap() == want, "{len} from {pos}");
                }
            }
        });
    }
}

#[test]
fn the_end_of_the_file_is_zero() {
    let source = Source::new("end");
    for runtime in runtimes() {
        runtime.block_on(async {
            let (server, _client) = pair().await;
            let file = File::open(&source.0).await.unwrap();
            let (sent, file) = server.send_file(file, SIZE as u64, 10).await;
            assert_eq!(sent.unwrap(), 0);
            let (sent, file) = server.send_file(file, SIZE as u64 - 4, 10).await;
            assert_eq!(sent.unwrap(), 4);
            assert_eq!(server.send_file(file, 0, 0).await.0.unwrap(), 0);
        });
    }
}

/// A receiver that takes nothing keeps no pool thread, and a sender that
/// gives up on it can.
#[test]
fn a_stuck_receiver_can_be_given_up() {
    let source = Source::new("stuck");
    for runtime in runtimes() {
        runtime.block_on(async {
            let (server, client) = pair().await;
            let server = Rc::new(server);
            let (socket, path) = (server.clone(), source.0.clone());
            let all = async move {
                loop {
                    let file = File::open(&path).await.unwrap();
                    send(&socket, file, 0, SIZE as u64).await;
                }
            };
            let stuck = kinetio::time::timeout(Duration::from_millis(300), all).await;
            assert!(stuck.is_err());
            drop(client);
            let file = File::open(&source.0).await.unwrap();
            let mut result = server.send_file(file, 0, SIZE as u64).await;
            // The first call may still find room.
            for _ in 0..100 {
                if result.0.is_err() {
                    break;
                }
                result = server.send_file(result.1, 0, SIZE as u64).await;
            }
            assert!(result.0.is_err());
        });
    }
}
