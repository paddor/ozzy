use super::*;
use crate::{
    client::REPLY_TIMEOUT,
    commands::tests::{asked, pretend},
    tests::{A, B, status},
};
use ozzy_config::DeploymentMode;
use ozzy_sim::broker;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering::Relaxed},
};
use tokio::time::Instant;

const SCRAPE: &str = "GET /metrics HTTP/1.1\r\n\r\n";

/// What a client that sends `request` gets.
async fn answer(request: &str) -> Result<String, io::ErrorKind> {
    let brokers = Brokers::new(Vec::new());
    ask(request, &brokers, &mut brokers.cluster()).await
}

async fn ask(
    request: &str,
    brokers: &Brokers,
    cluster: &mut Cluster,
) -> Result<String, io::ErrorKind> {
    let (mut client, broker_end) = tokio::io::duplex(64 * 1024);
    client.write_all(request.as_bytes()).await.unwrap();
    client.shutdown().await.unwrap();
    let result = serve(broker_end, brokers, cluster).await;
    result.map_err(|error| error.kind())?;
    let mut answer = String::new();
    client.read_to_string(&mut answer).await.unwrap();
    Ok(answer)
}

#[tokio::test]
async fn a_scrape_gets_the_page_and_anything_else_is_refused() {
    for target in ["/metrics", "/metrics?name=ozzy_up"] {
        let request = format!("GET {target} HTTP/1.1\r\nHost: here\r\n\r\n");
        let page = answer(&request).await.unwrap();
        assert!(page.starts_with("HTTP/1.1 200 OK\r\n"), "{page}");
        let (head, body) = page.split_once("\r\n\r\n").unwrap();
        let length = format!("Content-Length: {}\r\n", body.len());
        assert!(head.contains(&length), "{head}");
        assert!(body.contains("ozzy_problems{severity=\"critical\"} 0\n"));
    }
    let other = answer("GET / HTTP/1.1\r\n\r\n").await.unwrap();
    assert!(other.starts_with("HTTP/1.1 404 "), "{other}");
    let other = answer("POST /metrics HTTP/1.1\r\n\r\n").await.unwrap();
    assert!(other.starts_with("HTTP/1.1 405 "), "{other}");
}

#[tokio::test(start_paused = true)]
async fn a_client_that_does_not_ask_is_let_go() {
    let cut = answer("GET /metrics HTTP/1.1\r\n").await;
    assert_eq!(cut, Err(io::ErrorKind::InvalidData));
    let endless = "x".repeat(HEAD + 1);
    assert_eq!(answer(&endless).await, Err(io::ErrorKind::InvalidData));

    let brokers = Brokers::new(Vec::new());
    let (_silent, broker_end) = tokio::io::duplex(64);
    let result = serve(broker_end, &brokers, &mut brokers.cluster()).await;
    assert_eq!(result.unwrap_err().kind(), io::ErrorKind::TimedOut);
}

/// Only the first scrape waits for a broker that was never there.
#[tokio::test(start_paused = true)]
async fn a_broker_that_is_not_there_delays_one_scrape() {
    let context = ozzy::Context::new();
    let endpoint = format!("inproc://ozzy-metrics-{}", uuid::Uuid::now_v7());
    let named = vec![("broker-0".to_owned(), endpoint.as_str().into())];
    let brokers = Brokers::connect(&context, named).await.unwrap();
    let mut cluster = brokers.cluster();
    let mut waits = Vec::new();
    for _ in 0..3 {
        let asked = Instant::now();
        let page = ask(SCRAPE, &brokers, &mut cluster).await.unwrap();
        assert!(page.contains("ozzy_up{broker=\"broker-0\"} 0\n"), "{page}");
        waits.push(asked.elapsed().as_secs());
    }
    assert_eq!(waits, [REPLY_TIMEOUT.as_secs(), 0, 0]);
    brokers.close().await;
}

/// One that goes away is down at once, and says nothing more.
#[tokio::test]
async fn a_broker_that_went_away_is_down() {
    let endpoint = format!("inproc://ozzy-metrics-{}", uuid::Uuid::now_v7());
    let served = broker::Cluster::configured(DeploymentMode::Single, None, |config| {
        for broker in config.brokers.values_mut() {
            broker.endpoints.admin = Some(endpoint.clone());
        }
    })
    .await;
    served.brokers[0].ready().await.unwrap();
    let context = served.runtime.context().clone();
    let named = vec![("broker-0".to_owned(), endpoint.as_str().into())];
    let brokers = Brokers::connect(&context, named).await.unwrap();
    let mut cluster = brokers.cluster();
    let page = ask(SCRAPE, &brokers, &mut cluster).await.unwrap();
    assert!(page.contains("ozzy_up{broker=\"broker-0\"} 1\n"), "{page}");
    assert!(page.contains("ozzy_uptime_seconds"), "{page}");
    served.shutdown().await;
    let page = ask(SCRAPE, &brokers, &mut cluster).await.unwrap();
    assert!(page.contains("ozzy_up{broker=\"broker-0\"} 0\n"), "{page}");
    assert!(!page.contains("ozzy_uptime_seconds"), "{page}");
    brokers.close().await;
}

/// A host that lost its power closes no connection, and neither does a broker
/// that hangs.
#[tokio::test(start_paused = true)]
async fn a_silent_broker_is_down_and_holds_up_no_other() {
    let context = ozzy::Context::current();
    let silent = Arc::new(AtomicBool::new(false));
    let mut named = Vec::new();
    for (name, id) in [("broker-a", A), ("broker-b", B)] {
        let endpoint = format!("inproc://ozzy-metrics-{name}");
        let quiet = Arc::clone(&silent);
        let says = move |request| {
            let answers = id != A || !quiet.load(Relaxed);
            answers.then(|| asked(id, vec![status(0, 10, id)], &request))
        };
        pretend(&context, &endpoint, says).await;
        named.push((name.to_owned(), endpoint.as_str().into()));
    }
    let brokers = Brokers::connect(&context, named).await.unwrap();
    let mut cluster = brokers.cluster();
    let up = |page: &str, name: &str| {
        let up = |up| page.contains(&format!("ozzy_up{{broker=\"{name}\"}} {up}\n"));
        let facts = page.contains(&format!("ozzy_uptime_seconds{{broker=\"{name}\"}}"));
        assert!(up(u8::from(facts)), "{name}: {page}");
        facts
    };
    for (now_silent, longest) in [(false, 0), (true, 5), (true, 5), (false, 0)] {
        silent.store(now_silent, Relaxed);
        let since = Instant::now();
        let page = ask(SCRAPE, &brokers, &mut cluster).await.unwrap();
        assert_eq!(since.elapsed().as_secs(), longest);
        assert_eq!(up(&page, "broker-a"), !now_silent);
        assert!(up(&page, "broker-b"));
    }
    brokers.close().await;
}
