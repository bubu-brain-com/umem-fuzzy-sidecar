//! Tenant-scoped Levenshtein search over a read-only timeline snapshot.
use fst::{IntoStreamer, Map, MapBuilder, Streamer};
use levenshtein_automata::Distance;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

fn env_or(key: &str, default: &str) -> String {
    std::env::var(key).unwrap_or_else(|_| default.to_string())
}

struct Config {
    kernel_url: String,
    kernel_token: String,
    tenant: String,
    listen: String,
    k_default: u8,
    k_adaptive: bool,
    max_results: usize,
    sync_ms: u64,
}

impl Config {
    fn from_env() -> Self {
        Self {
            kernel_url: env_or("SIDECAR_KERNEL_URL", "http://127.0.0.1:18791"),
            kernel_token: env_or("SIDECAR_KERNEL_TOKEN", ""),

            tenant: env_or("SIDECAR_TENANT", ""),
            listen: env_or("SIDECAR_LISTEN", "127.0.0.1:28792"),
            k_default: env_or("SIDECAR_K", "2").parse().unwrap_or(2),
            k_adaptive: matches!(
                env_or("SIDECAR_K_ADAPTIVE", "0").as_str(),
                "1" | "true" | "TRUE" | "yes"
            ),
            max_results: env_or("SIDECAR_MAX_RESULTS", "50").parse().unwrap_or(50),
            sync_ms: env_or("SIDECAR_SYNC_MS", "2000").parse().unwrap_or(2000),
        }
    }
}

#[derive(Deserialize, Clone, Serialize)]
pub struct TimelineMessage {
    #[serde(alias = "twigId", alias = "twigid")]
    pub twig_id: u64,
    #[serde(alias = "twigPos", alias = "twigpos")]
    pub twig_pos: u64,
    #[serde(default)]
    pub deleted: bool,
    #[serde(rename = "entryHash", alias = "entryhash")]
    pub entry_hash: Option<String>,
    #[serde(rename = "sessionId", alias = "sessionid")]
    pub session_id: Option<String>,

    #[serde(rename = "sourceId", alias = "sourceid")]
    pub source_id: Option<String>,
    #[serde(default)]
    pub content: String,
}

#[derive(Deserialize)]
struct TimelineResponse {
    #[serde(default)]
    #[allow(dead_code)]
    count: u64,
    messages: Vec<TimelineMessage>,
}

#[derive(Deserialize)]
struct KernelStats {
    #[serde(default)]
    total_messages: Option<u64>,
    #[serde(rename = "totalMessages")]
    total_messages_camel: Option<u64>,
}

impl KernelStats {
    fn total(&self) -> u64 {
        self.total_messages_camel
            .or(self.total_messages)
            .unwrap_or(0)
    }
}

#[derive(Clone, Serialize)]
struct Doc {
    twig_id: u64,
    twig_pos: u64,
    entry_hash: String,
    session_id: String,
    source_id: String,
    content: String,
    terms: Vec<String>,
}

#[derive(Serialize)]
struct IndexStats {
    docs: usize,
    terms: usize,
    last_rebuild_ms: f64,
    total_messages_seen: u64,
}

type Position = (u64, u64);
struct Index {
    map: Map<Vec<u8>>,
    term_docs: BTreeMap<String, Vec<Position>>,
    docs: BTreeMap<Position, Doc>,
    last_rebuild_ms: f64,
    total_seen: u64,
}

impl Index {
    fn empty() -> Self {
        let mut b = MapBuilder::memory();
        b.insert("__seed__", 0).unwrap();
        let bytes = b.into_inner().expect("fst seed build");
        Self {
            map: Map::new(bytes).expect("fst map from bytes"),
            term_docs: BTreeMap::new(),
            docs: BTreeMap::new(),
            last_rebuild_ms: 0.0,
            total_seen: 0,
        }
    }
}

fn tokenize(text: &str) -> Vec<String> {
    text.to_lowercase()
        .split(|c: char| !c.is_alphanumeric())
        .filter(|t| t.len() >= 2)
        .map(|t| t.to_string())
        .collect()
}

fn kernel_get(cfg: &Config, path: &str) -> Result<String, String> {
    let resp = minreq::get(format!("{}{}", cfg.kernel_url, path))
        .with_header("x-umem-internal-token", &cfg.kernel_token)
        .with_header("x-tenant-id", &cfg.tenant)
        .with_timeout(5)
        .send()
        .map_err(|e| format!("kernel request failed: {}", e))?;
    if resp.status_code != 200 {
        return Err(format!("kernel returned {}", resp.status_code));
    }
    Ok(resp.as_str().map(|s| s.to_string()).unwrap_or_default())
}

fn fetch_timeline(cfg: &Config) -> Result<TimelineResponse, String> {
    let body = kernel_get(cfg, "/timeline?limit=1000000")?;
    serde_json::from_str(&body).map_err(|e| format!("timeline parse: {}", e))
}

fn fetch_stats(cfg: &Config) -> Result<KernelStats, String> {
    let body = kernel_get(cfg, "/stats")?;
    serde_json::from_str(&body).map_err(|e| format!("stats parse: {}", e))
}

fn rebuild(cfg: &Config) -> Result<Index, String> {
    let expected = fetch_stats(cfg)?.total();
    let snapshot = fetch_timeline(cfg)?;
    if (snapshot.messages.len() as u64) < expected {
        return Err("Timeline shorter than reported total".into());
    }
    build_index(snapshot)
}

fn build_index(tl: TimelineResponse) -> Result<Index, String> {
    let t0 = Instant::now();
    if tl.count > tl.messages.len() as u64 {
        return Err("Incomplete timeline".into());
    }

    let mut term_docs: BTreeMap<String, Vec<Position>> = BTreeMap::new();
    let mut docs: BTreeMap<Position, Doc> = BTreeMap::new();

    for m in tl.messages.iter().filter(|m| !m.deleted) {
        let (twig_id, twig_pos) = (m.twig_id, m.twig_pos);
        let pos = (twig_id, twig_pos);
        if docs.contains_key(&pos) {
            return Err("Duplicate timeline position".into());
        }
        let terms = tokenize(&m.content);
        for t in &terms {
            term_docs.entry(t.clone()).or_default().push(pos);
        }
        docs.insert(
            pos,
            Doc {
                twig_id,
                twig_pos,
                entry_hash: m.entry_hash.clone().unwrap_or_default(),
                session_id: m.session_id.clone().unwrap_or_default(),
                source_id: m.source_id.clone().unwrap_or_default(),
                content: m.content.clone(),
                terms,
            },
        );
    }

    let mut b = MapBuilder::memory();

    for (i, term) in term_docs.keys().enumerate() {
        let id = i as u64;
        b.insert(term.as_bytes(), id).map_err(|e| e.to_string())?;
    }
    let bytes = b.into_inner().map_err(|e| e.to_string())?;
    let map = Map::new(bytes).map_err(|e| e.to_string())?;

    let mut idx = Index::empty();
    idx.map = map;
    idx.term_docs = term_docs;
    idx.docs = docs;
    idx.last_rebuild_ms = t0.elapsed().as_secs_f64() * 1000.0;
    idx.total_seen = tl.messages.len() as u64;
    Ok(idx)
}

#[derive(Serialize)]
struct TermMatch {
    term: String,
    distance: u8,
    doc_count: usize,
}

#[derive(Serialize)]
struct PerTermResult {
    query_term: String,
    matches: Vec<TermMatch>,
}

#[derive(Serialize)]
struct SearchResult {
    query: String,
    k: u8,
    took_ms: f64,
    per_term: Vec<PerTermResult>,
    results: Vec<serde_json::Value>,
    total_matched_docs: usize,
}

fn fuzzy_query(idx: &Index, query: &str, k: u8, max_results: usize) -> SearchResult {
    let t0 = Instant::now();
    let q_terms = tokenize(query);
    let mut per_term: Vec<PerTermResult> = Vec::new();

    let mut doc_scores: BTreeMap<Position, (u64, u64)> = BTreeMap::new();
    let mut doc_best_term_dist: BTreeMap<(Position, usize), u64> = BTreeMap::new();

    for (qi, qt) in q_terms.iter().enumerate() {
        let dfa = levenshtein_automata::LevenshteinAutomatonBuilder::new(k, false).build_dfa(qt);
        let mut matches: Vec<TermMatch> = Vec::new();
        let mut stream = idx.map.search(&dfa).into_stream();
        while let Some((term_bytes, _)) = stream.next() {
            let term = match std::str::from_utf8(term_bytes) {
                Ok(s) => s.to_string(),
                Err(_) => continue,
            };
            if let Some(doc_ids) = idx.term_docs.get(&term) {
                let dist = dfa.eval(term.as_bytes());
                let d = match dist {
                    Distance::Exact(d) => d as u64,
                    Distance::AtLeast(_) => continue,
                };
                matches.push(TermMatch {
                    term: term.clone(),
                    distance: d as u8,
                    doc_count: doc_ids.len(),
                });
                for doc_id in doc_ids {
                    let key = (*doc_id, qi);
                    let e = doc_best_term_dist.entry(key).or_insert(u64::MAX);
                    if d < *e {
                        *e = d;
                    }
                }
            }
        }
        matches.sort_by_key(|m| (m.distance, m.term.clone()));
        per_term.push(PerTermResult {
            query_term: qt.clone(),
            matches,
        });
    }

    for ((position, _qi), best_d) in doc_best_term_dist {
        if best_d == u64::MAX {
            continue;
        }
        let e = doc_scores.entry(position).or_insert((0, 0));
        e.0 += 1;
        e.1 += best_d;
    }

    let mut ranked: Vec<(Position, (u64, u64))> = doc_scores.into_iter().collect();
    ranked.sort_by(|a, b| {
        b.1 .0
            .cmp(&a.1 .0)
            .then(a.1 .1.cmp(&b.1 .1))
            .then(a.0.cmp(&b.0))
    });

    let total = ranked.len();
    let results: Vec<serde_json::Value> = ranked
        .iter()
        .take(max_results)
        .filter_map(|(position, (matched, dist))| {
            idx.docs.get(position).map(|d| {
                serde_json::json!({
                    "twigId": d.twig_id,
                    "twigPos": d.twig_pos,
                    "entryHash": d.entry_hash,
                    "sessionId": d.session_id,
                    "sourceId": d.source_id,
                    "content": d.content,
                    "matchedQueryTerms": matched,
                    "totalDistance": dist,
                })
            })
        })
        .collect();

    SearchResult {
        query: query.to_string(),
        k,
        took_ms: t0.elapsed().as_secs_f64() * 1000.0,
        total_matched_docs: total,
        per_term,
        results,
    }
}

fn parse_query_param(url: &str, key: &str) -> Option<String> {
    let q = url.split_once('?')?.1;
    for pair in q.split('&') {
        let mut it = pair.splitn(2, '=');
        if it.next() == Some(key) {
            return Some(urldecode(it.next().unwrap_or("")));
        }
    }
    None
}

fn urldecode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'%' => {
                if i + 2 < bytes.len() {
                    let hex = std::str::from_utf8(&bytes[i + 1..i + 3]).unwrap_or("");
                    if let Ok(v) = u8::from_str_radix(hex, 16) {
                        out.push(v);
                        i += 3;
                        continue;
                    }
                }
                out.push(b'%');
                i += 1;
            }
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            b => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn json_response(req: tiny_http::Request, status: u16, body: String) {
    let response = tiny_http::Response::from_string(body)
        .with_status_code(status)
        .with_header(
            tiny_http::Header::from_bytes(&b"Content-Type"[..], &b"application/json"[..]).unwrap(),
        );
    let _ = req.respond(response);
}

fn handle(idx: &Arc<RwLock<Index>>, cfg: &Config, req: tiny_http::Request, url: &str) {
    let path = url.split('?').next().unwrap_or("/");
    match path {
        "/health" => {
            let idx = idx.read().unwrap();
            json_response(
                req,
                200,
                serde_json::json!({
                    "service": "umem-fuzzy-sidecar",
                    "version": env!("CARGO_PKG_VERSION"),
                    "status": "ok",
                    "indexReady": true,
                    "docs": idx.docs.len(),
                    "terms": idx.map.len(),
                    "kernelUrl": cfg.kernel_url,
                    "tenant": cfg.tenant,
                })
                .to_string(),
            );
        }
        "/stats" => {
            let idx = idx.read().unwrap();
            json_response(
                req,
                200,
                serde_json::to_string(&IndexStats {
                    docs: idx.docs.len(),
                    terms: idx.map.len(),
                    last_rebuild_ms: idx.last_rebuild_ms,
                    total_messages_seen: idx.total_seen,
                })
                .unwrap(),
            );
        }
        "/fuzzy" => {
            let q = match parse_query_param(url, "q") {
                Some(q) if !q.is_empty() => q,
                _ => {
                    json_response(
                        req,
                        400,
                        serde_json::json!({"error": "q required"}).to_string(),
                    );
                    return;
                }
            };
            let k: u8 = match parse_query_param(url, "k") {
                Some(v) => match v.parse::<u8>() {
                    Ok(n) if n <= 3 => n,
                    Ok(_) => {
                        json_response(
                            req,
                            400,
                            serde_json::json!({"error": "k out of range: 0..=3"}).to_string(),
                        );
                        return;
                    }
                    Err(_) => {
                        json_response(
                            req,
                            400,
                            serde_json::json!({"error": "k invalid"}).to_string(),
                        );
                        return;
                    }
                },

                None => {
                    if cfg.k_adaptive {
                        let n = q.chars().count();
                        if n <= 2 {
                            0
                        } else if n <= 5 {
                            1
                        } else {
                            2
                        }
                    } else {
                        cfg.k_default
                    }
                }
            };
            let idx = idx.read().unwrap();
            let result = fuzzy_query(&idx, &q, k, cfg.max_results);
            json_response(req, 200, serde_json::to_string(&result).unwrap());
        }
        _ => {
            json_response(
                req,
                404,
                serde_json::json!({"error": "NOT_FOUND", "message": format!("Unknown route: {}", path)})
                    .to_string(),
            );
        }
    }
}

fn main() {
    let cfg = Config::from_env();
    if cfg.k_default > 3 || cfg.max_results == 0 || cfg.sync_ms == 0 {
        eprintln!("Expected k in 0..=3 and positive result and polling limits");
        std::process::exit(1)
    }
    if cfg.kernel_token.trim().is_empty() {
        eprintln!("SIDECAR_KERNEL_TOKEN required");
        std::process::exit(1);
    }

    if cfg.tenant.trim().is_empty() {
        eprintln!(
            "SIDECAR_TENANT required — without it the kernel serves its empty default tenant"
        );
        std::process::exit(1);
    }

    let idx = match rebuild(&cfg) {
        Ok(i) => {
            eprintln!(
                "[sidecar] bootstrap ok: {} docs, {} terms ({} ms)",
                i.docs.len(),
                i.map.len(),
                i.last_rebuild_ms
            );
            i
        }
        Err(e) => {
            eprintln!("[sidecar] bootstrap failed: {}", e);
            std::process::exit(1)
        }
    };
    let idx = Arc::new(RwLock::new(idx));

    {
        let idx = Arc::clone(&idx);
        let cfg = Config::from_env();
        std::thread::spawn(move || loop {
            std::thread::sleep(Duration::from_millis(cfg.sync_ms));
            let expected = match fetch_stats(&cfg) {
                Ok(s) => s.total(),
                Err(e) => {
                    eprintln!("Stats unavailable: {e}");
                    continue;
                }
            };
            let current = idx.read().unwrap().total_seen;
            if expected != current {
                eprintln!("[sidecar] sync: {} -> {}, rebuild", current, expected);
                match rebuild(&cfg) {
                    Ok(new) => *idx.write().unwrap() = new,
                    Err(e) => eprintln!("[sidecar] rebuild failed: {}", e),
                }
            }
        });
    }

    let server = Arc::new(tiny_http::Server::http(&cfg.listen).expect("listen failed"));
    eprintln!("[sidecar] listening on {}", cfg.listen);
    let mut workers = Vec::new();
    for _ in 0..2 {
        let server = Arc::clone(&server);
        let idx = Arc::clone(&idx);
        let cfg = Config::from_env();
        workers.push(std::thread::spawn(move || loop {
            if let Ok(req) = server.recv() {
                let url = req.url().to_string();
                let method = req.method().to_string();
                if method == "GET" {
                    handle(&idx, &cfg, req, &url);
                } else {
                    json_response(
                        req,
                        405,
                        serde_json::json!({"error": "METHOD_NOT_ALLOWED"}).to_string(),
                    );
                }
            }
        }));
    }
    for w in workers {
        let _ = w.join();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    fn sample() -> Index {
        build_index(
            serde_json::from_value(json!({"count":3,"messages":[
            {"twigId":2,"twigPos":0,"content":"bravo","entryHash":"second"},
            {"twig_id":1,"twig_pos":0,"content":"alpha","entryHash":"first"},
            {"twigId":1,"twigPos":2,"content":"hidden","deleted":true}
            ]}))
            .unwrap(),
        )
        .unwrap()
    }
    #[test]
    fn same_offset_in_two_twigs() {
        let idx = sample();
        assert_eq!(idx.docs.len(), 2);
        for (q, h) in [("alpha", "first"), ("bravo", "second")] {
            let r = fuzzy_query(&idx, q, 0, 10);
            assert_eq!(r.results[0]["entryHash"], h);
            assert_eq!(r.results[0]["content"], q);
        }
        assert_eq!(fuzzy_query(&idx, "hidden", 0, 10).total_matched_docs, 0);
    }
    #[test]
    fn transposition_costs_two() {
        let idx = sample();
        assert_eq!(fuzzy_query(&idx, "barvo", 1, 10).total_matched_docs, 0);
        assert_eq!(fuzzy_query(&idx, "barvo", 2, 10).total_matched_docs, 1);
        assert_eq!(fuzzy_query(&idx, "xyzzyqq", 2, 10).total_matched_docs, 0);
    }
    #[test]
    fn stable_order_and_result_cap() {
        let idx = sample();
        let r = fuzzy_query(&idx, "bravo alpha", 0, 1);
        assert_eq!(r.total_matched_docs, 2);
        assert_eq!(r.results.len(), 1);
        assert_eq!(r.results[0]["twigId"], 1);
    }
    #[test]
    fn reject_invalid_snapshots() {
        assert!(serde_json::from_str::<TimelineResponse>("{}").is_err());
        assert!(
            serde_json::from_value::<TimelineResponse>(json!({"messages":[{"content":"x"}]}))
                .is_err()
        );
        let m = json!({"twigId":1,"twigPos":0,"content":"x"});
        for v in [json!({"messages":[m,m]}), json!({"count":2,"messages":[m]})] {
            assert!(build_index(serde_json::from_value(v).unwrap()).is_err())
        }
    }
    #[test]
    fn url_decoding_handles_unicode_and_short_escapes() {
        assert_eq!(urldecode("a+b%20%C3%A4%"), "a b ä%");
        assert_eq!(urldecode("%€"), "%€");
    }
}
