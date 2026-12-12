use anyhow::Result;
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::{collections::BTreeMap, io::Write, time::{Duration, SystemTime, UNIX_EPOCH}};
use tokio::sync::mpsc;
use tokio_tungstenite::{connect_async, tungstenite::Message};

const DEPTH: usize = 10;

fn now_ns() -> u128 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_nanos()
}

// recv_ns,venue,kind,ex_ms,f1,f2,f3
// book/bbo: f1=bids "px@sz|px@sz", f2=asks, f3=""
// trade   : f1=px, f2=sz, f3=side(B=buy aggressor / S=sell aggressor)
fn row(venue: &str, kind: &str, ex_ms: i64, a: &str, b: &str, c: &str) -> String {
    format!("{},{},{},{},{},{},{}\n", now_ns(), venue, kind, ex_ms, a, b, c)
}

fn levels_str(v: &[Value], px: &str, sz: &str) -> String {
    v.iter().take(DEPTH).map(|x| {
        if x.is_array() { format!("{}@{}", x[0].as_str().unwrap_or(""), x[1].as_str().unwrap_or("")) }
        else { format!("{}@{}", x[px].as_str().unwrap_or(""), x[sz].as_str().unwrap_or("")) }
    }).collect::<Vec<_>>().join("|")
}

async fn hyperliquid(tx: mpsc::UnboundedSender<String>, coin: String) -> Result<()> {
    let (mut ws, _) = connect_async("wss://api.hyperliquid.xyz/ws").await?;
    for sub in [json!({"type":"l2Book","coin":coin,"fast":true}), json!({"type":"bbo","coin":coin}), json!({"type":"trades","coin":coin})] {
        ws.send(Message::Text(json!({"method":"subscribe","subscription":sub}).to_string())).await?;
    }
    let mut ping = tokio::time::interval(Duration::from_secs(20));
    loop {
        tokio::select! {
            _ = ping.tick() => { ws.send(Message::Text(json!({"method":"ping"}).to_string())).await?; }
            msg = ws.next() => {
                let Some(msg) = msg else { anyhow::bail!("hl closed") };
                let Message::Text(t) = msg? else { continue };
                let v: Value = match serde_json::from_str(&t) { Ok(v) => v, Err(_) => continue };
                match v["channel"].as_str() {
                    Some("l2Book") => {
                        let d = &v["data"];
                        let lv = d["levels"].as_array().unwrap();
                        let b = levels_str(lv[0].as_array().unwrap(), "px", "sz");
                        let a = levels_str(lv[1].as_array().unwrap(), "px", "sz");
                        let _ = tx.send(row("hl", "book", d["time"].as_i64().unwrap_or(0), &b, &a, ""));
                    }
                    Some("bbo") => {
                        let d = &v["data"]; let bb = &d["bbo"];
                        if bb[0].is_null() || bb[1].is_null() { continue; }
                        let f = |x: &Value| format!("{}@{}", x["px"].as_str().unwrap_or(""), x["sz"].as_str().unwrap_or(""));
                        let _ = tx.send(row("hl", "bbo", d["time"].as_i64().unwrap_or(0), &f(&bb[0]), &f(&bb[1]), ""));
                    }
                    Some("trades") => {
                        for x in v["data"].as_array().into_iter().flatten() {
                            let _ = tx.send(row("hl", "trade", x["time"].as_i64().unwrap_or(0),
                                x["px"].as_str().unwrap_or(""), x["sz"].as_str().unwrap_or(""),
                                x["side"].as_str().unwrap_or("")));
                        }
                    }
                    _ => {}
                }
            }
        }
    }
}

async fn binance(tx: mpsc::UnboundedSender<String>, sym: String, route: &'static str) -> Result<()> {
    let s = sym.to_lowercase();
    let stream = if route == "public" { format!("{s}@depth20@100ms") } else { format!("{s}@aggTrade") };
    let url = format!("wss://fstream.binance.com/{route}/stream?streams={stream}");
    let (mut ws, _) = connect_async(url).await?;
    while let Some(msg) = ws.next().await {
        let Message::Text(t) = msg? else { continue };
        let v: Value = match serde_json::from_str(&t) { Ok(v) => v, Err(_) => continue };
        let d = &v["data"];
        match d["e"].as_str() {
            Some("depthUpdate") => {
                let b = levels_str(d["b"].as_array().unwrap(), "", "");
                let a = levels_str(d["a"].as_array().unwrap(), "", "");
                let _ = tx.send(row("bn", "book", d["E"].as_i64().unwrap_or(0), &b, &a, ""));
            }
            Some("aggTrade") => {
                // m=true: buyer is maker => sell aggressor
                let side = if d["m"].as_bool().unwrap_or(false) { "S" } else { "B" };
                let _ = tx.send(row("bn", "trade", d["T"].as_i64().unwrap_or(0),
                    d["p"].as_str().unwrap_or(""), d["q"].as_str().unwrap_or(""), side));
            }
            _ => {}
        }
    }
    anyhow::bail!("bn closed")
}

type Side = BTreeMap<u64, (String, String)>; // key = price*1e8, (px, sz)

fn key(p: &str) -> u64 { (p.parse::<f64>().unwrap_or(0.0) * 1e8).round() as u64 }

fn apply(side: &mut Side, arr: Option<&Vec<Value>>) {
    for x in arr.into_iter().flatten() {
        let (p, q) = (x["price"].as_str().unwrap_or("0"), x["size"].as_str().unwrap_or("0"));
        if q.parse::<f64>().unwrap_or(0.0) == 0.0 { side.remove(&key(p)); }
        else { side.insert(key(p), (p.to_string(), q.to_string())); }
    }
}

async fn lighter(tx: mpsc::UnboundedSender<String>, market: u32) -> Result<()> {
    let (mut ws, _) = connect_async("wss://mainnet.zklighter.elliot.ai/stream").await?;
    ws.send(Message::Text(json!({"type":"subscribe","channel":format!("order_book/{market}")}).to_string())).await?;
    let (mut bids, mut asks): (Side, Side) = (BTreeMap::new(), BTreeMap::new());
    while let Some(msg) = ws.next().await {
        let Message::Text(t) = msg? else { continue };
        let v: Value = match serde_json::from_str(&t) { Ok(v) => v, Err(_) => continue };
        let ob = &v["order_book"];
        if ob.is_null() { continue; }
        if v["type"].as_str().unwrap_or("").starts_with("subscribed") { bids.clear(); asks.clear(); }
        apply(&mut bids, ob["bids"].as_array());
        apply(&mut asks, ob["asks"].as_array());
        let b = bids.values().rev().take(DEPTH).map(|(p, q)| format!("{p}@{q}")).collect::<Vec<_>>().join("|");
        let a = asks.values().take(DEPTH).map(|(p, q)| format!("{p}@{q}")).collect::<Vec<_>>().join("|");
        let ex = v["timestamp"].as_i64().unwrap_or(0);
        let _ = tx.send(row("lt", "book", ex, &b, &a, ""));
    }
    anyhow::bail!("lighter closed")
}

fn spawn_forever<F, Fut>(name: &'static str, f: F)
where F: Fn() -> Fut + Send + 'static, Fut: std::future::Future<Output = Result<()>> + Send + 'static {
    tokio::spawn(async move {
        loop {
            if let Err(e) = f().await { eprintln!("{name}: {e}, reconnecting"); }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    });
}

#[tokio::main]
async fn main() -> Result<()> {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let args: Vec<String> = std::env::args().collect();
    let arg = |k: &str, d: &str| args.iter().position(|a| a == k).and_then(|i| args.get(i + 1)).cloned().unwrap_or(d.to_string());
    let (coin, sym, outdir) = (arg("--hl-coin", "HYPE"), arg("--bn-symbol", "HYPEUSDT"), arg("--outdir", "data"));
    let lighter_market = arg("--lighter-market", "").parse::<u32>().ok();
    std::fs::create_dir_all(&outdir)?;

    let (tx, mut rx) = mpsc::unbounded_channel::<String>();
    { let (tx, coin) = (tx.clone(), coin.clone()); spawn_forever("hl", move || hyperliquid(tx.clone(), coin.clone())); }
    for route in ["public", "market"] { let (tx, sym) = (tx.clone(), sym.clone()); spawn_forever("bn", move || binance(tx.clone(), sym.clone(), route)); }
    if let Some(m) = lighter_market { let tx = tx.clone(); spawn_forever("lt", move || lighter(tx.clone(), m)); }
    drop(tx);

    // single writer: hourly rotation, buffered, flush every 1s
    let mut cur_hour = 0u64;
    let mut w: Option<std::io::BufWriter<std::fs::File>> = None;
    let mut flush = tokio::time::interval(Duration::from_secs(1));
    loop {
        tokio::select! {
            _ = flush.tick() => { if let Some(w) = w.as_mut() { w.flush()?; } }
            line = rx.recv() => {
                let Some(line) = line else { break };
                let hour = (now_ns() / 3_600_000_000_000) as u64;
                if hour != cur_hour || w.is_none() {
                    if let Some(w) = w.as_mut() { w.flush()?; }
                    let f = std::fs::OpenOptions::new().create(true).append(true).open(format!("{outdir}/ticks_{hour}.csv"))?;
                    w = Some(std::io::BufWriter::with_capacity(1 << 20, f));
                    cur_hour = hour;
                }
                w.as_mut().unwrap().write_all(line.as_bytes())?;
            }
        }
    }
    Ok(())
}
