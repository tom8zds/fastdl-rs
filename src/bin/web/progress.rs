//! The queue and RPC retain fixed-size storage blocks. A browser needs bounded
//! byte-position maps, even if a multi-terabyte object is heavily fragmented.
use serde_json::{Map, Value, json};

pub(super) const FIELDS: [&str; 12] = [
    "bytes",
    "total",
    "speed",
    "new_bytes",
    "reused_bytes",
    "worker_progress",
    "chunks",
    "phase",
    "finalize_ms",
    "checkpoint_ms",
    "cleanup_ms",
    "publish_ms",
];
// Per-attempt counters are separate from useful bytes and durable progress.
pub(super) const RECOVERY: [(&str, &str); 3] = [
    ("restarts", "HTTP restart"),
    ("replayed_bytes", "discarded byte"),
    ("handoffs", "handoff"),
];
pub(super) fn counters() -> impl Iterator<Item = &'static str> {
    // Peer-triggered restarts are already included in the HTTP restart total.
    ["requests", "elapsed_ms", "peer_restarts"]
        .into_iter()
        .chain(RECOVERY.map(|(key, _)| key))
}
const DISPLAY_LIMIT: usize = 8192;

pub(super) fn append_recovery(job: &Value, log: &mut String) {
    let mut details = Vec::new();
    for (key, label) in RECOVERY {
        if let Some(n) = job[key].as_u64().filter(|&n| n > 0) {
            let suffix = if n == 1 { "" } else { "s" };
            let mut detail = format!("{n} {label}{suffix}");
            if key == "restarts"
                && let Some(peers) = job["peer_restarts"].as_u64().filter(|&p| p > 0 && p <= n)
            {
                detail.push_str(&format!(" ({peers} based on peer speeds)"));
            }
            details.push(detail);
        }
    }
    if !details.is_empty() {
        log.push('\n');
        log.push_str(&details.join(", "));
        log.push('.');
    }
}

fn compact_map(chunks: &Value) -> Value {
    let Some(states) = chunks["states"].as_str() else {
        return Value::Null;
    };
    let stride = states.len().div_ceil(DISPLAY_LIMIT).max(1);
    let mut result = json!({
        "size": chunks["size"], "count": chunks["count"],
        "chunk_bytes": chunks["chunk_bytes"]
    });
    if stride == 1 {
        result["states"] = json!(states);
    } else {
        // Bins cover equal spans of the file, except possibly the last.
        // Mixed bins have verified *and* missing bytes. Never show them as done.
        let display: String = states
            .as_bytes()
            .chunks(stride)
            .map(|bin| {
                if bin.iter().all(|&s| s == b'2') {
                    '2'
                } else if bin.contains(&b'2') {
                    '3'
                } else if bin.contains(&b'1') {
                    '1'
                } else {
                    '0'
                }
            })
            .collect();
        result["display_states"] = json!(display);
        result["display_block_bytes"] = json!(
            chunks["chunk_bytes"]
                .as_u64()
                .unwrap_or_default()
                .saturating_mul(stride as u64)
        );
    }
    result
}

fn select(row: &Value, fields: &[&str]) -> Map<String, Value> {
    fields
        .iter()
        .filter_map(|&key| row.get(key).map(|v| (key.to_owned(), v.clone())))
        .collect()
}

fn workers(rows: &Value) -> Value {
    let Some(rows) = rows.as_array() else {
        return json!([]);
    };
    Value::Array(
        rows.iter()
            .take(16)
            .map(|w| {
                let mut row = select(w, &["ip", "speed", "bytes", "total"]);
                let current = &w["current"];
                row.insert(
                    "current".into(),
                    if current.is_object() {
                        let mut run = select(current, &["index", "start", "bytes", "total"]);
                        for key in ["setup_ms", "reserved_bytes", "extensions"] {
                            run.insert(key.into(), json!(current[key].as_u64()));
                        }
                        Value::Object(run)
                    } else {
                        Value::Null
                    },
                );
                Value::Object(row)
            })
            .collect(),
    )
}

/// Include only numeric progress fields, worker locations and the job ID.
/// URLs, logs, paths and server state never enter the live updates.
pub(super) fn patch(job: &Value) -> Value {
    let mut out = select(
        job,
        &["id", "bytes", "total", "speed", "new_bytes", "reused_bytes"],
    );
    out.extend(select(
        job,
        &[
            "phase",
            "finalize_ms",
            "checkpoint_ms",
            "cleanup_ms",
            "publish_ms",
        ],
    ));
    if let Some(rate) = job["avg_speed"].as_f64().filter(|&n| n >= 0.) {
        out.insert("avg_speed".into(), rate.into());
    }
    for key in counters() {
        if let Some(n) = job[key].as_u64() {
            out.insert(key.into(), n.into());
        }
    }
    out.insert("chunks".into(), compact_map(&job["chunks"]));
    out.insert("worker_progress".into(), workers(&job["worker_progress"]));
    Value::Object(out)
}

pub(super) fn public_job(job: &Value, compact: bool) -> Value {
    let mut out = Map::new();
    if let Some(fields) = job.as_object() {
        for (key, value) in fields {
            let v = match key.as_str() {
                "destination_identity" | "discard_partial" => continue,
                // Redact paths, fragments, query strings and malformed URLs.
                "url" => json!(
                    value
                        .as_str()
                        .and_then(|u| url::Url::parse(u).ok())
                        .map(|u| u.origin().ascii_serialization())
                        .unwrap_or_default()
                ),
                "chunks" if compact => compact_map(value),
                "worker_progress" if compact => workers(value),
                "log" if compact => continue, // available on demand at /api/log
                _ => value.clone(),
            };
            out.insert(key.clone(), v);
        }
    }
    Value::Object(out)
}

/// A stopped job has no in-flight bytes. Reconstruct verified lengths from
/// the storage map including any shorter last block, independent of request sizes.
pub(super) fn stopped(job: &mut Value) {
    if job["phase"].is_string() {
        job["phase"] = json!("interrupted");
    }
    job["speed"] = json!(0);
    job["worker_progress"] = json!([]);
    if job["kind"] != "download" {
        return;
    }
    let c = &job["chunks"];
    let mut bytes = 0u64;
    if let (Some(states), Some(block), Some(size)) = (
        c["states"].as_str(),
        c["chunk_bytes"].as_u64(),
        c["size"].as_u64().or_else(|| job["total"].as_u64()),
    ) {
        let clean: String = states
            .bytes()
            .enumerate()
            .map(|(i, s)| {
                if s == b'2' {
                    let start = block.saturating_mul(i as u64);
                    bytes = bytes.saturating_add(block.min(size.saturating_sub(start)));
                    '2'
                } else {
                    '0'
                }
            })
            .collect();
        job["chunks"]["states"] = json!(clean);
    }
    let reused = bytes.min(job["reused_bytes"].as_u64().unwrap_or_default());
    let verified_new = bytes - reused;
    // On an interrupted snapshot, remove any unverified bytes from the
    // average too. Scaling retains the original sub-millisecond precision.
    if let Some(rate) = job["avg_speed"].as_f64() {
        let reported = job["new_bytes"].as_u64().unwrap_or_default();
        if verified_new == 0 || reported == 0 {
            job["avg_speed"] = json!(0);
        } else if verified_new < reported {
            job["avg_speed"] = json!(rate * verified_new as f64 / reported as f64);
        }
    }
    job["reused_bytes"] = json!(reused);
    job["new_bytes"] = json!(verified_new);
    job["bytes"] = json!(bytes);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn browser_bins_preserve_sparse_offsets_and_hide_transport_fields() {
        let states = "22102000".to_string() + &"0".repeat(DISPLAY_LIMIT) + "2";
        let j = json!({"id":"test","url":"https://example.com/hidden?key=hidden","log":"hidden",
          "destination_identity":"hidden","kind":"download",
          "worker_progress":[{"url":"hidden","ip":"local-1","speed":4,
          "current":{"start":8,"bytes":1,"total":4,"index":2,"url":"hidden","setup_ms":43,
          "reserved_bytes":128,"extensions":2}},
          {"current":{"setup_ms":null,"reserved_bytes":null,"extensions":0}},
          {"current":{"setup_ms":"hidden","reserved_bytes":-1,"extensions":"hidden"}}],
          "chunks":{"chunk_bytes":4,"count":states.len(),"size":states.len()*4-1,"states":states,"raw":"hidden"}});
        let live = patch(&j);
        assert!(!live.to_string().contains("hidden"));
        assert_eq!(live["worker_progress"][0]["current"]["start"], 8);
        let run = &live["worker_progress"][0]["current"];
        assert_eq!(run["setup_ms"], 43);
        assert_eq!(run["total"], 4);
        assert_eq!(run["reserved_bytes"], 128);
        assert_eq!(run["extensions"], 2);
        assert_eq!(live["worker_progress"][1]["current"]["extensions"], 0);
        assert!(live["worker_progress"][1]["current"]["reserved_bytes"].is_null());
        assert!(live["worker_progress"][2]["current"]["reserved_bytes"].is_null());
        assert!(live["worker_progress"][2]["current"]["extensions"].is_null());
        assert_eq!(
            live["worker_progress"][1]["current"].get("setup_ms"),
            Some(&Value::Null)
        );
        assert!(live["worker_progress"][2]["current"]["setup_ms"].is_null());
        let c = &live["chunks"];
        assert!(c["states"].is_null());
        assert_eq!(c["display_block_bytes"], 8);
        let map = c["display_states"].as_str().unwrap_or_default();
        assert!(map.starts_with("2130"));
        assert!(map.ends_with('2'));
        assert!(map.len() <= DISPLAY_LIMIT);
        assert_eq!(c["count"], states.len());
        let compact = public_job(&j, true);
        assert!(!compact.to_string().contains("hidden"));
        assert_eq!(&compact["chunks"], c);
        assert_eq!(compact["worker_progress"], live["worker_progress"]);
        assert_eq!(public_job(&j, false)["chunks"]["states"], states);
    }

    #[test]
    fn interrupted_job_shows_only_verified_bytes() {
        let mut j = json!({"kind":"download","worker_progress":[{}],"bytes":13,"new_bytes":9,
            "reused_bytes":4,"speed":9,"chunks":{"states":"2102","chunk_bytes":4,"size":14}});
        stopped(&mut j);
        assert_eq!(j["bytes"], 6);
        assert_eq!(j["new_bytes"], 2);
        assert_eq!(j["chunks"]["states"], "2002");
        assert_eq!(j["worker_progress"], json!([]));
        j["chunks"] = Value::Null;
        stopped(&mut j);
        assert_eq!(j["bytes"], 0);
        assert_eq!(j["new_bytes"], 0);
        assert_eq!(j["reused_bytes"], 0);
    }
}
