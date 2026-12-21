use super::{App, rpc};
use anyhow::{Context, Result, bail, ensure};
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Path, Query, Request, State},
    http::{HeaderMap, HeaderValue, Method, StatusCode, header},
    middleware::{self, Next},
    response::{
        Html, IntoResponse, Response,
        sse::{Event, KeepAlive, Sse},
    },
    routing::{get, post},
};
use serde_json::{Value, json};
use std::{convert::Infallible, net::SocketAddr, sync::Arc, time::Duration};
use subtle::ConstantTimeEq;

pub(super) fn router(app: App, listener: SocketAddr) -> Router {
    let gate = (app.clone(), listener);
    Router::new()
        .route(
            "/",
            get(|| async { Html(include_str!("../../../static/index.html")) }),
        )
        .route(
            "/app.js",
            get(|| async {
                (
                    [(
                        header::CONTENT_TYPE,
                        "application/javascript; charset=utf-8",
                    )],
                    include_str!("../../../static/app.js"),
                )
            }),
        )
        .route(
            "/style.css",
            get(|| async {
                (
                    [(header::CONTENT_TYPE, "text/css; charset=utf-8")],
                    include_str!("../../../static/style.css"),
                )
            }),
        )
        .route("/api/session", get(session))
        .route("/api/state", get(snapshot))
        .route("/api/events", get(events))
        .route("/api/log/{id}", get(log))
        .route("/api/{action}", post(action))
        .route("/jsonrpc", post(rpc::handle).options(rpc::options))
        .layer(DefaultBodyLimit::max(262144))
        .layer(middleware::from_fn_with_state(gate, guard))
        .with_state(app)
}
fn reject(code: StatusCode, why: &str) -> Response {
    (code, Json(json!({"error":why}))).into_response()
}
fn header_str<'a>(headers: &'a HeaderMap, name: &str) -> &'a str {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
}
fn authed(headers: &HeaderMap, app: &App) -> bool {
    header_str(headers, "cookie").split(';').any(|entry| {
        entry
            .trim()
            .strip_prefix("fastdl_rs_session=")
            .is_some_and(|v| bool::from(v.as_bytes().ct_eq(app.session().as_bytes())))
    })
}
async fn guard(
    State((app, listener)): State<(App, SocketAddr)>,
    req: Request,
    next: Next,
) -> Response {
    let headers = req.headers();
    let host = header_str(headers, "host");
    if host != listener.to_string()
        && !(listener.ip().is_loopback() && host == format!("localhost:{}", listener.port()))
    {
        return reject(StatusCode::FORBIDDEN, "invalid host");
    }
    let path = req.uri().path();
    if path.starts_with("/api/") {
        if req.method() == Method::POST
            && (header_str(headers, "x-fastdl") != "1"
                || header_str(headers, "sec-fetch-site") == "cross-site"
                || (headers.contains_key("origin")
                    && header_str(headers, "origin") != format!("http://{host}")))
        {
            return reject(StatusCode::FORBIDDEN, "cross-origin request rejected");
        }
        if !matches!(path, "/api/session" | "/api/login") && !authed(headers, &app) {
            return reject(StatusCode::UNAUTHORIZED, "login required");
        }
    }
    let mut res = next.run(req).await;
    for (k, v) in [
        ("cache-control", "no-store"),
        ("x-content-type-options", "nosniff"),
        ("x-frame-options", "DENY"),
        ("referrer-policy", "no-referrer"),
        (
            "content-security-policy",
            "default-src 'self'; script-src 'self'; style-src 'self'; base-uri 'none'; frame-ancestors 'none'; form-action 'self'",
        ),
    ] {
        res.headers_mut().insert(k, HeaderValue::from_static(v));
    }
    res
}
async fn session(State(app): State<App>, headers: HeaderMap) -> Json<Value> {
    Json(json!({"authenticated":authed(&headers,&app)}))
}
#[derive(serde::Deserialize)]
struct DisplayQuery {
    compact: Option<u8>,
}
async fn snapshot(State(app): State<App>, Query(query): Query<DisplayQuery>) -> Json<Value> {
    let jobs = app.public_jobs(query.compact == Some(1));
    Json(json!({"settings":app.settings(),"jobs":jobs}))
}
async fn log(State(app): State<App>, Path(id): Path<String>) -> Response {
    match app.job(&id) {
        Ok(row) => Json(json!({"log":row["log"].as_str().unwrap_or("")})).into_response(),
        Err(_) => reject(StatusCode::NOT_FOUND, "job not found"),
    }
}
async fn events(State(app): State<App>, Query(query): Query<DisplayQuery>) -> Response {
    let mut changes = app.changes();
    let mut updates = app.updates();
    let compact = query.compact == Some(1);
    let stream = async_stream::stream! {
        let mut sent = updates.borrow_and_update().clone();
        yield Ok::<_,Infallible>(Event::default().data("refresh"));
        loop {
            // Each progress snapshot holds the latest sample per transfer.
            // Coalescing a slow browser's updates cannot starve a quieter job.
            let changed = tokio::select! {
                biased;
                result = changes.changed() => { if result.is_err() { break; } true }
                result = updates.changed() => { if result.is_err() { break; } false }
            };
            if changed || !compact {
                if !compact { updates.mark_unchanged(); }
                yield Ok(Event::default().data("refresh"));
            } else {
                let latest = updates.borrow_and_update().clone();
                for (id, payload) in &latest {
                    if !sent.get(id).is_some_and(|previous| Arc::ptr_eq(previous, payload)) {
                        yield Ok(Event::default().event("progress").data(payload.as_ref()));
                    }
                }
                sent = latest;
            }
            if !compact { tokio::time::sleep(Duration::from_millis(300)).await; }
        }
    };
    Sse::new(stream)
        .keep_alive(KeepAlive::default())
        .into_response()
}
async fn action(
    State(app): State<App>,
    Path(action): Path<String>,
    Json(body): Json<Value>,
) -> Response {
    if action == "login" || action == "logout" {
        let cookie = if action == "login" {
            let token = body["token"].as_str().unwrap_or("");
            if !bool::from(token.as_bytes().ct_eq(app.token().as_bytes())) {
                tokio::time::sleep(Duration::from_millis(400)).await;
                return reject(StatusCode::UNAUTHORIZED, "incorrect access token");
            }
            format!(
                "fastdl_rs_session={}; HttpOnly; SameSite=Strict; Path=/api",
                app.session()
            )
        } else {
            "fastdl_rs_session=; HttpOnly; SameSite=Strict; Path=/api; Max-Age=0".to_owned()
        };
        return ([(header::SET_COOKIE, cookie)], Json(json!({"ok":true}))).into_response();
    }
    // Directory creation and durable queue writes may touch a slow external mount.
    match tokio::task::spawn_blocking(move || dispatch(&app, &action, &body)).await {
        Ok(Ok(v)) => Json(v).into_response(),
        Ok(Err(e)) => reject(StatusCode::BAD_REQUEST, &e.to_string()),
        Err(_) => reject(StatusCode::INTERNAL_SERVER_ERROR, "request failed"),
    }
}
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Delete {
    id: String,
    #[serde(default)]
    discard_partial: bool,
}

fn dispatch(app: &App, action: &str, body: &Value) -> Result<Value> {
    let required = |k: &str| body[k].as_str().context("missing required field");
    let optional = |k: &str| body[k].as_str().unwrap_or("");
    Ok(match action {
        "download" => {
            json!({"id":app.enqueue(required("url")?,optional("name"),optional("directory"),false,None)?})
        }
        "delete" => {
            let cmd: Delete = serde_json::from_value(body.clone())
                .context("expected id and optional discard_partial boolean")?;
            let pending = app.delete(&cmd.id, cmd.discard_partial)?;
            json!({"ok":true,"pending":pending})
        }
        "retry" => json!({"id":app.retry(required("id")?)?}),
        "cancel" | "pause" | "unpause" => {
            app.control(required("id")?, action)?;
            json!({"ok":true})
        }
        "benchmark" => json!({"id":app.benchmark(body["seconds"].as_u64().unwrap_or(15))?}),
        "default-directory" => json!({"directory":app.set_default_dir(required("directory")?)?}),
        "concurrency" => {
            let limit = body["max_concurrent_downloads"]
                .as_u64()
                .context("expected an integer download limit")?
                .try_into()?;
            app.set_global_options(None, Some(limit))?;
            json!({"settings":app.settings()})
        }
        "request-size" => {
            let size = body["request_mib"]
                .as_u64()
                .context("expected an integer request size in MiB")?;
            app.set_request_mib(size)?;
            json!({"settings":app.settings()})
        }
        "pool-enabled" => {
            let enabled = body["pool_enabled"]
                .as_bool()
                .context("expected a boolean pool_enabled")?;
            app.set_pool_enabled(enabled)?;
            json!({"settings":app.settings()})
        }
        "pool" => {
            ensure!(
                body["reserved"] == true,
                "confirm the workers are allocated for this downloader"
            );
            app.set_pool(
                required("start")?.parse()?,
                required("end")?.parse()?,
                body["count"]
                    .as_u64()
                    .context("missing worker count")?
                    .try_into()?,
            )?;
            json!({"settings":app.settings(),"message":"Updated Rust worker selection."})
        }
        _ => bail!("unknown operation"),
    })
}
