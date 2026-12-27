//! Benchmarks of the bridge, the HTTP server and the review channel.
//!
//! Run in release mode for accurate numbers:
//! `cargo test --release bench:: -- --ignored --nocapture --test-threads=1`

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use serde_json::json;

use crate::bridge::{Bridge, Route, StopSignal, keep_alive};
use crate::server::McpServer;
use crate::testkit::{EXAMPLE_SPEC, ExampleApp, comment};

struct CountingListener {
    inner: tokio::net::TcpListener,
    accepts: Arc<AtomicUsize>,
}

impl axum::serve::Listener for CountingListener {
    type Io = tokio::net::TcpStream;
    type Addr = std::net::SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        loop {
            match self.inner.accept().await {
                Ok(conn) => {
                    self.accepts.fetch_add(1, Ordering::Relaxed);
                    return conn;
                }
                Err(_) => tokio::time::sleep(Duration::from_millis(5)).await,
            }
        }
    }

    fn local_addr(&self) -> std::io::Result<Self::Addr> {
        self.inner.local_addr()
    }
}

fn percentile(sorted: &[Duration], p: f64) -> Duration {
    if sorted.is_empty() {
        return Duration::ZERO;
    }
    let max_idx = sorted.len() - 1;
    #[allow(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        clippy::cast_precision_loss
    )]
    let idx = ((max_idx as f64) * p).round() as usize;
    sorted[idx.min(max_idx)]
}

fn report(label: &str, samples: &mut [Duration], extra: &str) {
    samples.sort_unstable();
    let total: Duration = samples.iter().copied().sum();
    let mean = total / u32::try_from(samples.len().max(1)).unwrap_or(1);
    let p50 = percentile(samples, 0.50);
    let p95 = percentile(samples, 0.95);
    let p99 = percentile(samples, 0.99);
    eprintln!(
        "[BENCH] {label:<42} n={:<4} mean={:>8.3}ms p50={:>8.3}ms p95={:>8.3}ms p99={:>8.3}ms total={:>8.2}ms {extra}",
        samples.len(),
        mean.as_secs_f64() * 1000.0,
        p50.as_secs_f64() * 1000.0,
        p95.as_secs_f64() * 1000.0,
        p99.as_secs_f64() * 1000.0,
        total.as_secs_f64() * 1000.0,
    );
}

const DOC: &str = "/docs/a.txt";

const TASKS_META: &str = r#""_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientCapabilities":{"extensions":{"io.modelcontextprotocol/tasks":{}}}}"#;

#[test]
#[ignore = "performance benchmark"]
fn b1_bridge_http_roundtrip() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let listener = rt.block_on(tokio::net::TcpListener::bind("127.0.0.1:0")).unwrap();
    let port = listener.local_addr().unwrap().port();
    let accepts = Arc::new(AtomicUsize::new(0));
    let app = ExampleApp::new();
    app.open(DOC).unwrap();
    let server = McpServer::new(app);
    let counting = CountingListener {
        inner: listener,
        accepts: accepts.clone(),
    };
    rt.spawn({
        let server = server.clone();
        async move { axum::serve(counting, crate::http::mcp_router(server, axum::Router::new())).await }
    });

    let bridge = Bridge::new(&EXAMPLE_SPEC, port);
    let status_line = format!(
        r#"{{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{{"name":"viewer_status","arguments":{{"path":{DOC:?}}}}}}}"#
    );

    // Warmup
    for _ in 0..10 {
        let _ = bridge.forward(&status_line, json!(1));
    }

    let before_accepts = accepts.load(Ordering::Relaxed);
    let mut status_samples = Vec::with_capacity(200);
    for _ in 0..200 {
        let t0 = Instant::now();
        let resp = bridge.forward(&status_line, json!(1));
        status_samples.push(t0.elapsed());
        assert_eq!(resp["result"]["isError"], false);
    }
    let status_accepts = accepts.load(Ordering::Relaxed) - before_accepts;
    report(
        "B1a bridge forward(viewer_status)",
        &mut status_samples,
        &format!("tcp_accepts={status_accepts}"),
    );

    // Create a running task and poll tasks/get 200 times
    let wait_line = format!(
        r#"{{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{{"name":"wait_for_feedback","arguments":{{"path":{DOC:?}}},{TASKS_META}}}}}"#
    );
    let created = bridge.forward(&wait_line, json!(2));
    let task_id = created["result"]["taskId"].as_str().unwrap().to_owned();
    let get_line = format!(
        r#"{{"jsonrpc":"2.0","id":3,"method":"tasks/get","params":{{"taskId":"{task_id}",{TASKS_META}}}}}"#
    );
    let Route::Task(get_req) = bridge.route(&get_line) else {
        panic!("expected Route::Task");
    };

    let before_accepts = accepts.load(Ordering::Relaxed);
    let mut poll_samples = Vec::with_capacity(200);
    for _ in 0..200 {
        let t0 = Instant::now();
        let resp = bridge.task_request(&get_line, &get_req);
        poll_samples.push(t0.elapsed());
        assert_eq!(resp["result"]["status"], "working");
    }
    let poll_accepts = accepts.load(Ordering::Relaxed) - before_accepts;
    report(
        "B1b bridge task_request(tasks/get)",
        &mut poll_samples,
        &format!("tcp_accepts={poll_accepts}"),
    );

    server.shutdown(false);
    rt.shutdown_background();
}

#[test]
#[ignore = "performance benchmark"]
fn b2_wait_delivery_and_progress_latency() {
    let rt = tokio::runtime::Runtime::new().unwrap();
    let listener = rt.block_on(tokio::net::TcpListener::bind("127.0.0.1:0")).unwrap();
    let port = listener.local_addr().unwrap().port();
    let app = ExampleApp::new();
    app.open(DOC).unwrap();
    let server = McpServer::new(app.clone());
    rt.spawn({
        let server = server.clone();
        async move { axum::serve(listener, crate::http::mcp_router(server, axum::Router::new())).await }
    });
    let bridge = Bridge::new(&EXAMPLE_SPEC, port);

    let mut queued_zero = Vec::with_capacity(5);
    let zero_line = format!(
        r#"{{"jsonrpc":"2.0","id":10,"method":"tools/call","params":{{"name":"wait_for_feedback","arguments":{{"path":{DOC:?},"timeout_seconds":0}}}}}}"#
    );
    for i in 0..5 {
        app.submit(DOC, vec![comment(&format!("q{i}"))]);
        let t0 = Instant::now();
        let resp = bridge.forward(&zero_line, json!(10));
        queued_zero.push(t0.elapsed());
        assert!(resp.to_string().contains(&format!("[q{i}]")));
    }
    report("B2a wait(queued, timeout=0)", &mut queued_zero, "");

    let mut queued_default = Vec::with_capacity(5);
    let default_line = format!(
        r#"{{"jsonrpc":"2.0","id":11,"method":"tools/call","params":{{"name":"wait_for_feedback","arguments":{{"path":{DOC:?}}}}}}}"#
    );
    for i in 0..5 {
        app.submit(DOC, vec![comment(&format!("d{i}"))]);
        let t0 = Instant::now();
        let resp = bridge.forward(&default_line, json!(11));
        queued_default.push(t0.elapsed());
        assert!(resp.to_string().contains(&format!("[d{i}]")));
    }
    report("B2b wait(queued, default timeout)", &mut queued_default, "");

    let mut progress_join = Vec::with_capacity(10);
    for _ in 0..10 {
        let stop = Arc::new(StopSignal::default());
        let waiter_stop = stop.clone();
        let progress = std::thread::spawn(move || {
            keep_alive(&json!("tok"), &waiter_stop, Duration::from_secs(15), |_| {});
        });
        std::thread::sleep(Duration::from_millis(7));
        let t0 = Instant::now();
        stop.stop();
        progress.join().unwrap();
        progress_join.push(t0.elapsed());
    }
    report("B2c keep_alive shutdown join", &mut progress_join, "");

    server.shutdown(false);
    rt.shutdown_background();
}
