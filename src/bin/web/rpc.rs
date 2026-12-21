//! HTTP subset of the aria2 JSON-RPC protocol. This is a translation layer over
//! the same App jobs that drive the UI. There is no separate downloader here.
use crate::App;
use axum::{
    Json,
    body::Bytes,
    extract::State,
    http::{HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
};
use serde_json::{Map, Value, json};
use std::{path::Path, sync::LazyLock};
use subtle::ConstantTimeEq;

const METHODS: &[&str] = &[
    "aria2.addUri",
    "aria2.tellStatus",
    "aria2.tellActive",
    "aria2.tellWaiting",
    "aria2.tellStopped",
    "aria2.getGlobalStat",
    "aria2.getVersion",
    "aria2.getSessionInfo",
    "aria2.getFiles",
    "aria2.getUris",
    "aria2.getOption",
    "aria2.getGlobalOption",
    "aria2.changeGlobalOption",
    "aria2.changeOption",
    "aria2.remove",
    "aria2.forceRemove",
    "aria2.pause",
    "aria2.forcePause",
    "aria2.unpause",
    "aria2.pauseAll",
    "aria2.forcePauseAll",
    "aria2.unpauseAll",
    "aria2.removeDownloadResult",
    "aria2.purgeDownloadResult",
    "aria2.changePosition",
    "system.multicall",
    "system.listMethods",
    "system.listNotifications",
];
const MAX_BATCH: usize = 100;
const MAX_BODY: usize = 256 * 1024;
static SESSION: LazyLock<String> = LazyLock::new(|| uuid::Uuid::new_v4().simple().to_string());

#[derive(Debug)]
struct Fault(i32, String);
type Result<T> = std::result::Result<T, Fault>;

impl Fault {
    fn params() -> Self {
        Self(-32602, "Invalid parameters".into())
    }
    fn failed(msg: &str) -> Self {
        Self(1, msg.into())
    }
    fn as_json(&self) -> Value {
        json!({"code": self.0, "message":self.1})
    }
    fn reply(&self, id: &Value) -> Value {
        json!({"jsonrpc":"2.0", "id":id, "error":self.as_json()})
    }
}

impl From<anyhow::Error> for Fault {
    fn from(error: anyhow::Error) -> Self {
        // Keep implementation details and internal causes out of the RPC response.
        Self(1, error.to_string().chars().take(300).collect())
    }
}

// The JSON-RPC endpoint only uses explicit method tokens, never login cookies.
fn cors(mut response: Response) -> Response {
    let h = response.headers_mut();
    h.insert(
        header::ACCESS_CONTROL_ALLOW_ORIGIN,
        HeaderValue::from_static("*"),
    );
    h.insert(
        header::ACCESS_CONTROL_ALLOW_METHODS,
        HeaderValue::from_static("POST, OPTIONS"),
    );
    h.insert(
        header::ACCESS_CONTROL_ALLOW_HEADERS,
        HeaderValue::from_static("Content-Type"),
    );
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

pub async fn options() -> Response {
    cors(StatusCode::NO_CONTENT.into_response())
}

pub async fn handle(State(app): State<App>, body: Bytes) -> Response {
    if body.len() > MAX_BODY {
        return cors(StatusCode::PAYLOAD_TOO_LARGE.into_response());
    }
    let result = tokio::task::spawn_blocking(move || match serde_json::from_slice(&body) {
        Ok(v) => run(&app, v),
        Err(_) => Some(Fault(-32700, "Parse error".into()).reply(&Value::Null)),
    })
    .await;
    cors(match result {
        Ok(Some(reply)) => Json(reply).into_response(),
        Ok(None) => StatusCode::NO_CONTENT.into_response(),
        Err(_) => Json(Fault(-32603, "Internal error".into()).reply(&Value::Null)).into_response(),
    })
}

fn invalid() -> Value {
    Fault(-32600, "Invalid request".into()).reply(&Value::Null)
}

fn run(app: &App, request: Value) -> Option<Value> {
    let mut remaining = MAX_BATCH;
    match request {
        Value::Array(rows) if rows.is_empty() || rows.len() > MAX_BATCH => Some(invalid()),
        Value::Array(rows) => {
            let replies: Vec<_> = rows
                .iter()
                .filter_map(|row| one(app, row, &mut remaining))
                .collect();
            (!replies.is_empty()).then_some(Value::Array(replies))
        }
        other => one(app, &other, &mut remaining),
    }
}

fn one(app: &App, req: &Value, remaining: &mut usize) -> Option<Value> {
    let id = &req["id"];
    let Some(method) = req["method"].as_str() else {
        return Some(invalid());
    };
    if req["jsonrpc"] != "2.0" || !(id.is_string() || id.is_number() || id.is_null()) {
        return Some(invalid());
    }
    let reply = dispatch(app, method, req.get("params"), remaining, false);
    // A notification omits the ID. Explicit JSON null still receives a response.
    req.get("id")?;
    Some(match reply {
        Ok(v) => json!({"jsonrpc":"2.0", "id":id, "result":v}),
        Err(e) => e.reply(id),
    })
}

fn authorize<'a>(token: &str, params: &'a [Value]) -> Result<&'a [Value]> {
    let supplied = params
        .first()
        .and_then(Value::as_str)
        .and_then(|s| s.strip_prefix("token:"))
        .unwrap_or_default();
    if token.is_empty() || !bool::from(supplied.as_bytes().ct_eq(token.as_bytes())) {
        return Err(Fault::failed("Unauthorized"));
    }
    Ok(&params[1..])
}

fn dispatch(
    app: &App,
    method: &str,
    params: Option<&Value>,
    remaining: &mut usize,
    nested: bool,
) -> Result<Value> {
    let args = match params {
        None => &[][..],
        Some(Value::Array(p)) => p.as_slice(),
        _ => return Err(Fault::params()),
    };
    if method == "system.multicall" {
        let [Value::Array(calls)] = args else {
            return Err(Fault::params());
        };
        if nested || calls.len() > *remaining {
            return Err(Fault::params());
        }
        let mut results = Vec::with_capacity(calls.len());
        for call in calls {
            // Each request authenticates independently, as in aria2.
            let sub = call["methodName"]
                .as_str()
                .ok_or_else(Fault::params)
                .and_then(|m| dispatch(app, m, call.get("params"), remaining, true));
            results.push(match sub {
                Ok(v) => Value::Array(vec![v]),
                Err(fault) => fault.as_json(),
            });
        }
        return Ok(Value::Array(results));
    }
    *remaining = remaining.checked_sub(1).ok_or_else(Fault::params)?;
    if method == "system.listMethods" {
        return Ok(json!(METHODS));
    }
    if method == "system.listNotifications" {
        return Ok(json!([]));
    }
    if !METHODS.contains(&method) {
        return Err(Fault(-32601, "Unsupported method".into()));
    }
    let a = authorize(app.token(), args)?;
    match (method, a) {
        ("aria2.getVersion", []) => Ok(
            json!({"version":"1.37.0-fastdl-rs","engine":"FastDL Rust","enabledFeatures":["HTTPS"]}),
        ),
        ("aria2.getSessionInfo", []) => Ok(json!({"sessionId": SESSION.as_str()})),
        ("aria2.getGlobalOption", []) => {
            let settings = app.settings();
            Ok(
                json!({"dir":settings["output"],"max-concurrent-downloads":settings["max_concurrent_downloads"].to_string()}),
            )
        }
        ("aria2.changeGlobalOption", [options]) => {
            let o = parse_options(options, &["dir", "max-concurrent-downloads"])?;
            let limit = option(o, "max-concurrent-downloads")
                .map(|s| s.parse::<usize>().map_err(|_| Fault::params()))
                .transpose()?;
            app.set_global_options(option(o, "dir"), limit)?;
            Ok(json!("OK"))
        }
        ("aria2.addUri", _) => add_uri(app, a),
        _ => job_call(app, method, a),
    }
}

fn parse_options<'a>(value: &'a Value, allowed: &[&str]) -> Result<&'a Map<String, Value>> {
    let opts = value.as_object().ok_or_else(Fault::params)?;
    for (key, val) in opts {
        if !allowed.contains(&key.as_str()) {
            return Err(Fault::failed("Unsupported FastDL option"));
        }
        if !val.is_string() {
            return Err(Fault::params());
        }
    }
    Ok(opts)
}

fn option<'a>(opts: &'a Map<String, Value>, key: &str) -> Option<&'a str> {
    opts.get(key).and_then(Value::as_str)
}

fn add_uri(app: &App, args: &[Value]) -> Result<Value> {
    let [Value::Array(uris), rest @ ..] = args else {
        return Err(Fault::params());
    };
    let [Value::String(url)] = uris.as_slice() else {
        return Err(Fault::failed("FastDL accepts one HTTP(S) URL per job"));
    };
    if rest.len() > 2 {
        return Err(Fault::params());
    }
    let empty = json!({});
    let o = parse_options(rest.first().unwrap_or(&empty), &["out", "dir", "pause"])?;
    let paused = match option(o, "pause") {
        Some("true") => true,
        None | Some("false") => false,
        _ => return Err(Fault::params()),
    };
    let pos = rest
        .get(1)
        .map(|p| {
            p.as_u64()
                .and_then(|v| usize::try_from(v).ok())
                .ok_or_else(Fault::params)
        })
        .transpose()?;
    let id = app.enqueue(
        url,
        option(o, "out").unwrap_or_default(),
        option(o, "dir").unwrap_or_default(),
        paused,
        pos,
    )?;
    Ok(json!(gid(&id)))
}

fn gid(id: &str) -> &str {
    id.get(..16).unwrap_or(id)
}
fn id(j: &Value) -> &str {
    j["id"].as_str().unwrap_or_default()
}
fn status(j: &Value) -> &'static str {
    match j["state"].as_str() {
        Some("queued") => "waiting",
        Some("running" | "cancelling" | "pausing") => "active",
        Some("paused") => "paused",
        Some("completed") => "complete",
        Some("cancelled") => "removed",
        _ => "error",
    }
}
fn waiting(j: &Value) -> bool {
    matches!(status(j), "waiting" | "paused")
}
fn stopped(j: &Value) -> bool {
    matches!(status(j), "removed" | "complete" | "error")
}

fn find<'a>(jobs: &'a [Value], given: &Value) -> Result<&'a Value> {
    let prefix = given.as_str().ok_or_else(Fault::params)?;
    if !(1..=32).contains(&prefix.len()) || !prefix.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(Fault::failed("Invalid GID"));
    }
    let lower = prefix.to_ascii_lowercase();
    let mut matches = jobs.iter().filter(|job| id(job).starts_with(&lower));
    match (matches.next(), matches.next()) {
        (Some(job), None) => Ok(job),
        _ => Err(Fault::failed("GID not found or ambiguous")),
    }
}

fn fields(args: &[Value]) -> Result<&[Value]> {
    match args {
        [] => Ok(&[]),
        [Value::Array(keys)] if keys.iter().all(Value::is_string) => Ok(keys),
        _ => Err(Fault::params()),
    }
}

fn rate(j: &Value) -> u64 {
    if status(j) == "active" {
        j["speed"].as_f64().unwrap_or_default() as u64
    } else {
        0
    }
}

fn uris(j: &Value) -> Value {
    json!([{"uri": j["url"],"status": if status(j)=="active" {"used"} else {"waiting"}}])
}
fn bytes(j: &Value, key: &str) -> String {
    j[key].as_u64().unwrap_or_default().to_string()
}
fn files(j: &Value) -> Value {
    let dir = Path::new(j["directory"].as_str().unwrap_or_default());
    let path = dir.join(j["name"].as_str().unwrap_or_default());
    json!([{"index":"1","path":path,"selected":"true","length":bytes(j,"total"),
            "completedLength":bytes(j,"bytes"),"uris":uris(j)}])
}

// aria2 bitfields store the first piece in the highest bit of the first byte.
fn bitfield(states: &str) -> String {
    let mut buf = vec![0u8; states.len().div_ceil(8)];
    for (i, s) in states.bytes().enumerate() {
        if s == b'2' {
            buf[i / 8] |= 0x80 >> (i % 8);
        }
    }
    hex::encode(buf)
}

fn row(j: &Value, keys: &[Value]) -> Value {
    let state = status(j);
    let connections = if state == "active" {
        j["worker_progress"]
            .as_array()
            .map(|workers| workers.iter().filter(|w| !w["current"].is_null()).count())
            .unwrap_or_default()
    } else {
        0
    };
    let mut record = json!({
        "gid":gid(id(j)),"status":state,"totalLength":bytes(j,"total"),"completedLength":bytes(j,"bytes"),
        "downloadSpeed":rate(j).to_string(),"uploadSpeed":"0","uploadLength":"0",
        "connections":connections.to_string(),"dir":j["directory"],
        "errorCode":if state=="error"{"1"} else {"0"},"errorMessage":j["error"].as_str().unwrap_or_default(),
        "numSeeders":"0","seeder":"false","followedBy":[],
        "pieceLength":bytes(&j["chunks"],"chunk_bytes"),"numPieces":bytes(&j["chunks"],"count"),
    });
    if keys.is_empty() || keys.iter().any(|k| k == "files") {
        record["files"] = files(j);
    }
    if (keys.is_empty() || keys.iter().any(|k| k == "bitfield"))
        && let Some(states) = j["chunks"]["states"].as_str()
    {
        record["bitfield"] = json!(bitfield(states));
    }
    if !keys.is_empty()
        && let Some(values) = record.as_object_mut()
    {
        values.retain(|k, _| keys.iter().any(|key| key == k.as_str()));
    }
    record
}

fn page(mut jobs: Vec<&Value>, args: &[Value]) -> Result<Value> {
    let [offset, count, rest @ ..] = args else {
        return Err(Fault::params());
    };
    let offset = offset.as_i64().ok_or_else(Fault::params)?;
    let count = count
        .as_u64()
        .filter(|n| *n <= 1000)
        .ok_or_else(Fault::params)?;
    let keys = fields(rest)?;
    let start = if offset < 0 {
        jobs.reverse();
        offset.unsigned_abs() - 1
    } else {
        offset as u64
    };
    Ok(Value::Array(
        jobs.into_iter()
            .skip(start as usize)
            .take(count as usize)
            .map(|j| row(j, keys))
            .collect(),
    ))
}

fn global_stats(jobs: &[Value]) -> Value {
    let active = jobs.iter().filter(|j| status(j) == "active").count();
    let queued = jobs.iter().filter(|j| waiting(j)).count();
    let stopped = (jobs.len() - active - queued).to_string();
    let speed = jobs.iter().map(rate).fold(0u64, u64::saturating_add);
    json!({"numActive":active.to_string(),"numWaiting":queued.to_string(),"numStopped":stopped,
           "numStoppedTotal":stopped,"downloadSpeed":speed.to_string(),"uploadSpeed":"0"})
}

fn job_call(app: &App, method: &str, args: &[Value]) -> Result<Value> {
    let mut jobs = app.jobs();
    jobs.retain(|j| j["kind"] == "download");
    match (method, args) {
        ("aria2.tellActive", _) => {
            let keys = fields(args)?;
            Ok(Value::Array(
                jobs.iter()
                    .filter(|j| status(j) == "active")
                    .map(|j| row(j, keys))
                    .collect(),
            ))
        }
        ("aria2.tellWaiting", _) => page(jobs.iter().filter(|j| waiting(j)).collect(), args),
        ("aria2.tellStopped", _) => {
            // Positive offsets count from the earliest stop; -1 starts at the latest.
            let mut rows: Vec<_> = jobs.iter().filter(|j| stopped(j)).collect();
            let time = |j: &Value| j["finished"].as_f64().unwrap_or_default();
            rows.sort_by(|l, r| time(l).total_cmp(&time(r)));
            page(rows, args)
        }
        ("aria2.getGlobalStat", []) => Ok(global_stats(&jobs)),
        (
            "aria2.pauseAll"
            | "aria2.forcePauseAll"
            | "aria2.unpauseAll"
            | "aria2.purgeDownloadResult",
            [],
        ) => {
            match method {
                "aria2.purgeDownloadResult" => app.purge_results()?,
                "aria2.unpauseAll" => app.pause_all(false)?,
                _ => app.pause_all(true)?,
            }
            Ok(json!("OK"))
        }
        (_, [given, rest @ ..]) => {
            let j = find(&jobs, given)?;
            match (method, rest) {
                ("aria2.tellStatus", _) => Ok(row(j, fields(rest)?)),
                ("aria2.getFiles", []) => Ok(files(j)),
                ("aria2.getUris", []) => Ok(uris(j)),
                ("aria2.getOption", []) => Ok(json!({"dir":j["directory"],"out":j["name"]})),
                ("aria2.changeOption", [options]) => {
                    let opts = parse_options(options, &["dir", "out"])?;
                    app.update_target(id(j), option(opts, "out"), option(opts, "dir"))?;
                    Ok(json!("OK"))
                }
                ("aria2.changePosition", [pos, how]) => {
                    let q: Vec<_> = jobs.iter().filter(|row| waiting(row)).collect();
                    let old = q
                        .iter()
                        .position(|item| id(item) == id(j))
                        .ok_or_else(Fault::params)?;
                    let last = q.len().saturating_sub(1) as i64;
                    let base = match how.as_str() {
                        Some("POS_SET") => 0,
                        Some("POS_CUR") => old as i64,
                        Some("POS_END") => last,
                        _ => return Err(Fault::params()),
                    };
                    let delta = pos.as_i64().ok_or_else(Fault::params)?;
                    let target = base.saturating_add(delta).clamp(0, last) as usize;
                    Ok(json!(app.move_job(id(j), target)?))
                }
                (_, []) => {
                    let action = match method {
                        "aria2.remove" | "aria2.forceRemove" => "cancel",
                        "aria2.pause" | "aria2.forcePause" => "pause",
                        "aria2.unpause" => "unpause",
                        "aria2.removeDownloadResult" => "removeResult",
                        _ => return Err(Fault::params()),
                    };
                    app.control(id(j), action)?;
                    Ok(json!(if action == "removeResult" {
                        "OK"
                    } else {
                        gid(id(j))
                    }))
                }
                _ => Err(Fault::params()),
            }
        }
        _ => Err(Fault::params()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn token_is_explicit_and_per_method() {
        assert!(authorize("", &[json!("token:")]).is_err());
        assert!(authorize("ok", &[json!("ok")]).is_err());
        assert!(authorize("ok", &[json!("token:no")]).is_err());
        assert_eq!(
            authorize("ok", &[json!("token:ok"), json!(3)]).ok(),
            Some(&[json!(3)][..])
        );
    }
    #[test]
    fn partial_gid_matches_only_unique_jobs() {
        let rows = [json!({"id":"a001"}), json!({"id":"a002"})];
        assert!(find(&rows, &json!("a00")).is_err());
        assert!(find(&rows, &json!("")).is_err());
        assert_eq!(find(&rows, &json!("A001")).ok(), Some(&rows[0]));
    }
    #[test]
    fn byte_accounting_and_reverse_pages() {
        let a = json!({"id":"a001","state":"running","bytes":7,"total":13,"speed":3.7,
                        "chunks":{"chunk_bytes":8,"count":2,"states":"21"}});
        let b = json!({"id":"b002","state":"paused","speed":99});
        assert_eq!(global_stats(&[a.clone(), b.clone()])["downloadSpeed"], "3");
        assert_eq!(
            row(&a, &[json!("completedLength"), json!("bitfield")]),
            json!({"completedLength":"7","bitfield":"80"})
        );
        assert_eq!(bitfield("201002122"), "8580");
        assert_eq!(
            page(vec![&a, &b], &[json!(-1), json!(2), json!(["gid"])]).ok(),
            Some(json!([{"gid":"b002"},{"gid":"a001"}]))
        );
        assert!(page(vec![&a], &[json!(0), json!(-1)]).is_err());
    }
}
