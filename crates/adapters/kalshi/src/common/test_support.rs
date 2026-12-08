// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

//! Test-only log capture and JSON HTTP fixture support (#278).

use std::{
    path::PathBuf,
    sync::{Mutex, Once, OnceLock},
    time::Duration,
};

static INSTALL: Once = Once::new();
static INSTALL_LOCK: Mutex<()> = Mutex::new(());

fn log_path() -> PathBuf {
    std::env::temp_dir().join(format!("kalshi-278-logs-{}.log", std::process::id()))
}

/// Installs the Nautilus logger (the adapter's standard logging path)
/// writing to a temp file, once per test process. Using `init_logging`
/// rather than claiming the `log` singleton directly keeps the factories
/// live-node test working: its own `init_logging` then returns another
/// guard instead of failing on an already-claimed logger. The factories
/// test calls this first so this file configuration wins.
pub(crate) fn install_log_capture() {
    let _lock = INSTALL_LOCK
        .lock()
        .expect("log install lock is not poisoned");
    INSTALL.call_once(|| {
        use nautilus_common::logging::{
            init_logging, logger::LoggerConfig, writer::FileWriterConfig,
        };
        use nautilus_core::UUID4;
        use nautilus_model::identifiers::TraderId;

        let path = log_path();
        let directory = path
            .parent()
            .expect("temp log path has a parent")
            .to_string_lossy()
            .into_owned();
        let file_name = path
            .file_name()
            .expect("temp log path has a file name")
            .to_string_lossy()
            .into_owned();
        let config = LoggerConfig::builder()
            .stdout_level(log::LevelFilter::Off)
            .fileout_level(log::LevelFilter::Trace)
            .is_colored(false)
            .clear_log_file(true)
            .build()
            .expect("log capture config is valid");
        let guard = init_logging(
            TraderId::from("TRADER-278"),
            UUID4::new(),
            config,
            FileWriterConfig::new(Some(directory), Some(file_name), None, None),
        )
        .expect("log capture initializes");
        // Keep logging alive for the whole test process.
        Box::leak(Box::new(guard));
    });
}

fn read_logs() -> Vec<String> {
    let Ok(text) = std::fs::read_to_string(log_path()) else {
        return Vec::new();
    };
    text.lines()
        .map(|line| {
            // Normalize "timestamp [INFO] target: message" to
            // "INFO target: message" for assertions.
            for level in ["TRACE", "DEBUG", "INFO", "WARN", "ERROR"] {
                let marker = format!("[{level}] ");
                if let Some(index) = line.find(&marker) {
                    return format!("{level} {}", &line[index + marker.len()..]);
                }
            }
            line.to_owned()
        })
        .collect()
}

fn settled_logs() -> Vec<String> {
    install_log_capture();
    log::logger().flush();
    let mut previous = read_logs();
    let mut stable = 0;
    for _ in 0..100 {
        std::thread::sleep(Duration::from_millis(10));
        let current = read_logs();
        if current.len() == previous.len() {
            stable += 1;
            if stable >= 3 {
                return current;
            }
        } else {
            stable = 0;
            previous = current;
        }
    }
    previous
}

pub(crate) fn log_mark() -> usize {
    settled_logs().len()
}

pub(crate) fn logs_since(mark: usize) -> Vec<String> {
    settled_logs().into_iter().skip(mark).collect()
}

/// Serializes the #278 log tests against each other. Other tests still run
/// in parallel, so each #278 test also uses a unique marker (client order
/// ID, exchange index, or WS sid) in its assertions.
pub(crate) async fn log_test_guard() -> tokio::sync::MutexGuard<'static, ()> {
    static GUARD: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();
    install_log_capture();
    GUARD
        .get_or_init(|| tokio::sync::Mutex::new(()))
        .lock()
        .await
}

/// Serves JSON responses for sequential HTTP requests until aborted.
pub(crate) fn serve_json<F>(
    listener: tokio::net::TcpListener,
    reply: F,
) -> tokio::task::JoinHandle<()>
where
    F: Fn(&str) -> serde_json::Value + Send + 'static,
{
    tokio::spawn(async move {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            let mut request = Vec::new();
            let mut byte = [0_u8; 1];
            while !request.ends_with(b"\r\n\r\n") {
                if socket.read_exact(&mut byte).await.is_err() {
                    break;
                }
                request.push(byte[0]);
            }
            let text = String::from_utf8_lossy(&request);
            let target = text
                .lines()
                .next()
                .and_then(|line| line.split_whitespace().nth(1))
                .unwrap_or("/")
                .to_owned();
            let content_length = text
                .lines()
                .find_map(|line| {
                    line.to_ascii_lowercase()
                        .strip_prefix("content-length:")
                        .and_then(|value| value.trim().parse::<usize>().ok())
                })
                .unwrap_or(0);
            if content_length > 0 {
                let mut body = vec![0_u8; content_length];
                let _ = socket.read_exact(&mut body).await;
            }
            let body = reply(&target).to_string();
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = socket.write_all(response.as_bytes()).await;
        }
    })
}

/// Asserts the #278 mutation REST timing contract: INFO sent and received
/// records naming the mutation kind and client order ID, with timestamps
/// and a duration on receipt. One combined record containing both halves
/// also satisfies the contract.
pub(crate) fn assert_mutation_rest_logs(logs: &[String], kind: &str, client_ids: &[&str]) {
    let relevant: Vec<String> = logs
        .iter()
        .map(|line| line.to_ascii_lowercase())
        .filter(|line| {
            line.contains(&format!("kind={kind}"))
                && client_ids
                    .iter()
                    .any(|id| line.contains(&id.to_ascii_lowercase()))
        })
        .collect();
    assert!(
        relevant.iter().any(|line| {
            line.starts_with("info ")
                && line.contains("sent")
                && (line.contains("ts_ns=") || line.contains("sent_ts"))
        }),
        "missing INFO mutation REST sent log for kind={kind} client_ids={client_ids:?}; logs: {logs:?}"
    );
    assert!(
        relevant.iter().any(|line| {
            line.starts_with("info ")
                && line.contains("received")
                && (line.contains("ts_ns=") || line.contains("received_ts"))
                && (line.contains("duration_ms=")
                    || line.contains("duration_us=")
                    || line.contains("duration_ns="))
        }),
        "missing INFO mutation REST received log for kind={kind} client_ids={client_ids:?}; logs: {logs:?}"
    );
}

/// Returns captured INFO queue-position-reset records (#282) whose line
/// contains every marker (client order ID, causation ID, venue timestamp),
/// so parallel tests cannot satisfy or break a #282 assertion.
pub(crate) fn queue_reset_lines(logs: &[String], markers: &[&str]) -> Vec<String> {
    logs.iter()
        .map(|line| line.to_ascii_lowercase())
        .filter(|line| {
            line.starts_with("info ")
                && line.contains("queue position reset")
                && markers
                    .iter()
                    .all(|marker| line.contains(&marker.to_ascii_lowercase()))
        })
        .collect()
}
