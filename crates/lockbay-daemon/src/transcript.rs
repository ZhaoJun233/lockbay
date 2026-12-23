use crate::{
    api::{App, workspace_id},
    events::{self, Owner},
    goals::{parse_goal_id, workspace_root_and_terminals},
    security::ApiError,
    transcript_replay::{StreamCtx, TranscriptQuery, parse_page_query, stream},
};
use axum::{
    Json, Router,
    extract::{Path, Query, State, WebSocketUpgrade},
    http::{HeaderMap, StatusCode},
    response::Response,
    routing::get,
};
use lockbay_runtime::kernel::{TranscriptEventView, TranscriptPage};
use serde::Deserialize;
use serde_json::Value;

#[derive(Deserialize)]
struct TranscriptWsQuery {
    parent_pid: Option<String>,
    ticket: Option<String>,
    after_seq: Option<i64>,
}

pub(super) fn http_routes() -> Router<App> {
    Router::new().route(
        "/api/workspaces/{ws_id}/goals/{goal_id}/transcript",
        get(list_transcript),
    )
}

pub(super) fn ws_routes() -> Router<App> {
    Router::new().route("/ws/transcript/{ws_id}/{goal_id}", get(upgrade))
}

fn serialized_len(view: &TranscriptEventView) -> Option<usize> {
    serde_json::to_vec(view).ok().map(|bytes| bytes.len())
}

fn truncation_payload(view: &TranscriptEventView) -> Value {
    let original = serde_json::to_vec(&view.payload).map_or(0, |bytes| bytes.len());
    let marker = format!(
        "[truncated transcript event: original payload {original} bytes exceeds page byte budget]"
    );
    serde_json::json!({ "text": marker })
}

/// Enforce the exact serialized JSON array budget of `GET .../transcript`.
/// Forward pages keep the fetch prefix; reverse pages keep the fetch suffix (newest first),
/// mirroring the store cursor direction so truncated pages never skip events.
fn bounded_page(
    events: Vec<TranscriptEventView>,
    max_bytes: usize,
    after: bool,
) -> Vec<TranscriptEventView> {
    let mut ordered: Vec<TranscriptEventView> = if after {
        events
    } else {
        events.into_iter().rev().collect()
    };
    let mut kept: Vec<TranscriptEventView> = Vec::new();
    let mut used = 2_usize;
    for mut view in ordered.drain(..) {
        let separator = usize::from(!kept.is_empty());
        let Some(len) = serialized_len(&view) else {
            break;
        };
        let needed = used.saturating_add(separator).saturating_add(len);
        if needed <= max_bytes {
            used = needed;
            kept.push(view);
            continue;
        }
        if kept.is_empty() {
            view.payload = truncation_payload(&view);
            let Some(len) = serialized_len(&view) else {
                break;
            };
            let needed = used.saturating_add(len);
            if needed <= max_bytes {
                used = needed;
                kept.push(view);
                continue;
            }
        }
        break;
    }
    if !after {
        kept.reverse();
    }
    kept
}

async fn list_transcript(
    State(app): State<App>,
    Path((raw_ws, raw_goal)): Path<(String, String)>,
    Query(q): Query<TranscriptQuery>,
) -> Result<Json<Vec<TranscriptEventView>>, ApiError> {
    let ws = workspace_id(raw_ws)?;
    let gid = parse_goal_id(raw_goal)?;
    let page = parse_page_query(&q).map_err(|msg| ApiError::new(StatusCode::BAD_REQUEST, msg))?;
    let max_bytes = page.max_bytes;
    let after = matches!(page.page, TranscriptPage::After(_));
    let (root, _) = workspace_root_and_terminals(&app, ws).await?;
    let kernel = app.kernel.clone();
    let events =
        tokio::task::spawn_blocking(move || kernel.list_transcript_page(&root, &gid, &page))
            .await
            .map_err(|_| ApiError::internal())??;
    Ok(Json(bounded_page(events, max_bytes, after)))
}

async fn upgrade(
    State(app): State<App>,
    Path((raw_ws, raw_goal)): Path<(String, String)>,
    Query(q): Query<TranscriptWsQuery>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Result<Response, ApiError> {
    let owner = Owner {
        parent_pid: q.parent_pid,
        ticket: q.ticket,
    };
    events::verify_ws(&headers, &owner, &app)?;
    let ws_id = workspace_id(raw_ws)?;
    let gid = parse_goal_id(raw_goal)?;
    let after_seq = q.after_seq.unwrap_or(0).max(0);
    let (root, _) = workspace_root_and_terminals(&app, ws_id).await?;
    // 先订阅实时广播，再捕获固定高水位；补齐只回放到该高水位，之后由实时广播续接。
    let rx = app.kernel.subscribe_transcript(&gid);
    let done = app.stopping.subscribe();
    let kernel = app.kernel.clone();
    let (probe_kernel, probe_root, probe_gid) = (kernel.clone(), root.clone(), gid.clone());
    let high_water = tokio::task::spawn_blocking(move || {
        probe_kernel.latest_transcript_seq(&probe_root, &probe_gid)
    })
    .await
    .map_err(|_| ApiError::internal())??;
    Ok(ws.on_upgrade(move |socket| {
        stream(
            socket,
            StreamCtx {
                kernel,
                root,
                goal_id: gid,
                after_seq,
                high_water,
            },
            rx,
            done,
        )
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::routing::get;
    use futures_util::StreamExt;
    use lockbay_core::GoalId;
    use lockbay_runtime::{
        kernel::{
            AgentOsKernel, CreateGoalRequest, TranscriptEventView, TranscriptPage,
            TranscriptPageQuery,
        },
        manual::Terminals,
    };
    use std::{fs, sync::Arc, time::Duration};
    use tokio::sync::broadcast;
    use tokio_tungstenite::{connect_async, tungstenite::Message as ClientMsg};

    fn python_bin() -> Result<String, Box<dyn std::error::Error>> {
        for bin in ["python", "python3"] {
            if std::process::Command::new(bin)
                .arg("--version")
                .output()
                .is_ok_and(|o| o.status.success())
            {
                return Ok(bin.into());
            }
        }
        Err("python executable not found".into())
    }

    #[tokio::test]
    async fn ws_transcript_recovers_out_of_order_broadcast_without_dropping_frames()
    -> Result<(), Box<dyn std::error::Error>> {
        let python = python_bin()?;
        let tmp = tempfile::tempdir()?;
        let repo = tmp.path().join("repo");
        let data = tmp.path().join("data");
        fs::create_dir_all(&repo)?;
        fs::create_dir_all(&data)?;
        let script = tmp.path().join("emit2.py");
        fs::write(
            &script,
            "import json, sys\nfor i in (1, 2):\n    sys.stdout.write(json.dumps({'type':'assistant','message':{'content':[{'type':'text','text':f'msg-{i}'}]}})+'\\n')\n    sys.stdout.flush()\nfor _ in sys.stdin:\n    pass\n",
        )?;
        let kernel = Arc::new(AgentOsKernel::new(data, 0, None));
        kernel.reconcile_workspace_once("ws-ooo", 1, &repo)?;
        let terminals = Terminals::default();
        let goal = kernel.create_goal(
            "ws-ooo",
            &repo,
            terminals,
            CreateGoalRequest {
                title: "OOO".into(),
                prompt: "go".into(),
                preset_id: "claude".into(),
                model_name: None,
                reasoning_effort: None,
                custom_cmd: Some(format!(
                    "{python} -u \"{}\"",
                    script.to_string_lossy().replace('\\', "/")
                )),
                permission_mode: "auto".into(),
                isolation_mode: "shared_read_write".into(),
                reference_dirs: Vec::new(),
                usage_limits: None,
                max_turns: Some(4),
                context_threshold_pct: Some(80),
                max_exec_ms: None,
            },
        )?;
        let gid: GoalId = goal.goal_id.parse()?;
        // 等待两条真实 Transcript 事件落盘（seq=1, seq=2）。
        let mut stored = Vec::new();
        for _ in 0..40 {
            stored = kernel.list_transcript_after(&repo, &gid, 0, 10)?;
            if stored.len() >= 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(stored.len() >= 2, "expected >= 2 stored transcript events");
        let (ev1, ev2) = (stored[0].clone(), stored[1].clone());
        assert_eq!((ev1.seq, ev2.seq), (1, 2));

        // 构造一个带人工乱序广播通道的真实 WS 端点：先推送 seq=2，再推送 seq=1，
        // 验证客户端收到 [1, 2] 且不丢不重。high_water=0 模拟握手时无历史积压。
        let (tx, _) = broadcast::channel::<TranscriptEventView>(16);
        let (stop_tx, _) = tokio::sync::watch::channel(false);
        let app = Router::new().route(
            "/ws",
            get({
                let (kernel, repo, gid, tx, stop_tx) = (
                    kernel.clone(),
                    repo.clone(),
                    gid.clone(),
                    tx.clone(),
                    stop_tx.clone(),
                );
                move |ws: WebSocketUpgrade| async move {
                    let rx = tx.subscribe();
                    let done = stop_tx.subscribe();
                    ws.on_upgrade(move |socket| {
                        stream(
                            socket,
                            StreamCtx {
                                kernel,
                                root: repo,
                                goal_id: gid,
                                after_seq: 0,
                                high_water: 0,
                            },
                            rx,
                            done,
                        )
                    })
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let (mut ws, _) = connect_async(format!("ws://{addr}/ws")).await?;
        // 故意乱序推送：先发 seq=2，再发 seq=1，再重复发 seq=2。
        let _ = tx.send(ev2.clone());
        let _ = tx.send(ev1.clone());
        let _ = tx.send(ev2);

        let mut received = Vec::new();
        for _ in 0..2 {
            let frame = tokio::time::timeout(Duration::from_secs(5), ws.next())
                .await?
                .ok_or("ws closed early")??;
            if let ClientMsg::Text(text) = frame {
                let parsed: TranscriptEventView = serde_json::from_str(text.as_str())?;
                received.push(parsed.seq);
            }
        }
        // 确认没有多余重复帧。
        let extra = tokio::time::timeout(Duration::from_millis(150), ws.next()).await;
        assert!(extra.is_err(), "unexpected duplicate frame: {extra:?}");
        assert_eq!(received, vec![1, 2]);

        stop_tx.send_replace(true);
        kernel.shutdown();
        server.abort();
        Ok(())
    }

    fn sample_view(seq: i64, payload: serde_json::Value) -> TranscriptEventView {
        TranscriptEventView {
            goal_id: "goal-page".into(),
            seq,
            process_id: "proc-page".into(),
            kind: "text".into(),
            payload,
            created_at: "2026-01-01T00:00:00.000Z".into(),
        }
    }

    fn assert_body_within(
        page: &[TranscriptEventView],
        label: &str,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let body = serde_json::to_vec(page)?;
        let cap = crate::transcript_replay::DEFAULT_PAGE_BYTES;
        assert!(
            body.len() <= cap,
            "{label}: {} bytes exceeds {cap}",
            body.len()
        );
        Ok(())
    }

    #[test]
    fn bounded_page_trims_in_cursor_direction_and_summarizes_oversized_first_event()
    -> Result<(), Box<dyn std::error::Error>> {
        let normal = sample_view(1, serde_json::json!({ "text": "a".repeat(400) }));
        let event_len = serde_json::to_vec(&normal)?.len();
        let two_events_cap = 2 + event_len * 2 + 1;
        let events = vec![
            normal.clone(),
            sample_view(2, serde_json::json!({ "text": "a".repeat(400) })),
            sample_view(3, serde_json::json!({ "text": "a".repeat(400) })),
        ];
        let forward = bounded_page(events.clone(), two_events_cap, true);
        assert_eq!(
            forward.iter().map(|view| view.seq).collect::<Vec<_>>(),
            vec![1, 2]
        );
        assert_body_within(&forward, "forward exact cap")?;

        let reverse = bounded_page(events, two_events_cap, false);
        assert_eq!(
            reverse.iter().map(|view| view.seq).collect::<Vec<_>>(),
            vec![2, 3]
        );
        assert_body_within(&reverse, "reverse exact cap")?;

        let huge = sample_view(9, serde_json::json!({ "text": "B".repeat(1_100_000) }));
        let single_cap = 1024;
        let summarized = bounded_page(vec![huge], single_cap, true);
        assert_eq!(summarized.len(), 1);
        assert_eq!(summarized[0].seq, 9);
        assert_eq!(summarized[0].process_id, "proc-page");
        assert_eq!(summarized[0].kind, "text");
        let marker = summarized[0]
            .payload
            .get("text")
            .and_then(serde_json::Value::as_str)
            .unwrap_or_default();
        assert!(marker.contains("truncated"), "{marker}");
        assert_body_within(&summarized, "summarized oversize")?;
        Ok(())
    }

    #[tokio::test]
    async fn transcript_http_pages_stay_under_one_mib_and_cross_oversized_event()
    -> Result<(), Box<dyn std::error::Error>> {
        let python = python_bin()?;
        let tmp = tempfile::tempdir()?;
        let repo = tmp.path().join("repo");
        let data = tmp.path().join("data");
        fs::create_dir_all(&repo)?;
        fs::create_dir_all(&data)?;
        let script = tmp.path().join("pages_big.py");
        fs::write(
            &script,
            r#"import json, sys
sys.stdin.readline()
for i in range(1, 1008):
    text = "B" * 1100000 if i == 501 else f"{i:04d}" + "x" * 1996
    sys.stdout.write(json.dumps({"type": "assistant", "message": {"content": [{"type": "text", "text": text}]}}) + "\n")
sys.stdout.write(json.dumps({"type": "result", "subtype": "success", "usage": {"input_tokens": 1, "output_tokens": 1}}) + "\n")
sys.stdout.flush()
sys.exit(0)
"#,
        )?;
        let kernel = Arc::new(AgentOsKernel::new(data, 0, None));
        kernel.reconcile_workspace_once("ws-pages", 1, &repo)?;
        let terminals = Terminals::default();
        let goal = kernel.create_goal(
            "ws-pages",
            &repo,
            terminals,
            CreateGoalRequest {
                title: "Paged History".into(),
                prompt: "go".into(),
                preset_id: "claude".into(),
                model_name: None,
                reasoning_effort: None,
                custom_cmd: Some(format!(
                    "{python} -u \"{}\"",
                    script.to_string_lossy().replace('\\', "/")
                )),
                permission_mode: "auto".into(),
                isolation_mode: "shared_read_write".into(),
                reference_dirs: Vec::new(),
                usage_limits: None,
                max_turns: Some(4),
                context_threshold_pct: Some(80),
                max_exec_ms: None,
            },
        )?;
        let gid: GoalId = goal.goal_id.parse()?;
        let pid = goal.root_process_id.clone().ok_or("missing root pid")?;
        let started = tokio::time::Instant::now();
        let max_seq = {
            let mut last = -1_i64;
            let mut stable = 0_u8;
            loop {
                let seq = kernel.latest_transcript_seq(&repo, &gid)?;
                if seq >= 1008 && seq == last {
                    stable += 1;
                    if stable >= 4 {
                        break seq;
                    }
                } else {
                    stable = 0;
                }
                last = seq;
                if started.elapsed() > Duration::from_secs(90) {
                    return Err(format!("timed out waiting for transcript, last seq={seq}").into());
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        };
        let max_bytes = crate::transcript_replay::DEFAULT_PAGE_BYTES;

        // Forward cursor must cross seq 501 without stalling or dropping rows.
        let mut cursor = 0_i64;
        let mut fwd_seqs = Vec::new();
        let mut fwd_marker = 0_usize;
        while cursor < max_seq {
            let query = TranscriptPageQuery {
                page: TranscriptPage::After(cursor),
                limit: 500,
                max_bytes,
            };
            let views = kernel.list_transcript_page(&repo, &gid, &query)?;
            let page = bounded_page(views, max_bytes, true);
            assert!(!page.is_empty(), "forward page stalled after_seq={cursor}");
            assert_body_within(&page, "forward page")?;
            assert!(page.windows(2).all(|pair| pair[0].seq < pair[1].seq));
            if let Some(ev) = page.iter().find(|ev| ev.seq == 501) {
                fwd_marker += 1;
                assert_eq!(ev.kind, "text");
                assert_eq!(ev.process_id, pid);
                let text = ev
                    .payload
                    .get("text")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or_default();
                assert!(text.contains("truncated"), "{text}");
            }
            fwd_seqs.extend(page.iter().map(|ev| ev.seq));
            let next = page.last().map_or(cursor, |ev| ev.seq);
            assert!(next > cursor, "forward cursor did not advance");
            cursor = next;
        }
        assert_eq!(fwd_marker, 1);
        assert_eq!(fwd_seqs, (1..=max_seq).collect::<Vec<_>>());

        // Reverse cursor must also cross seq 501 and walk every row exactly once.
        let mut cursor = max_seq + 1;
        let mut rev_seqs = Vec::new();
        let mut rev_marker = 0_usize;
        while cursor > 1 {
            let query = TranscriptPageQuery {
                page: TranscriptPage::Before(cursor),
                limit: 500,
                max_bytes,
            };
            let views = kernel.list_transcript_page(&repo, &gid, &query)?;
            let page = bounded_page(views, max_bytes, false);
            assert!(!page.is_empty(), "reverse page stalled before_seq={cursor}");
            assert_body_within(&page, "reverse page")?;
            assert!(page.windows(2).all(|pair| pair[0].seq < pair[1].seq));
            if let Some(ev) = page.iter().find(|ev| ev.seq == 501) {
                rev_marker += 1;
                assert_eq!(ev.kind, "text");
                assert_eq!(ev.process_id, pid);
                let text = ev
                    .payload
                    .get("text")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or_default();
                assert!(text.contains("truncated"), "{text}");
            }
            rev_seqs.extend(page.iter().map(|ev| ev.seq));
            let first = page.first().map_or(cursor, |ev| ev.seq);
            assert!(first < cursor, "reverse cursor did not advance");
            cursor = first;
        }
        assert_eq!(rev_marker, 1);
        rev_seqs.sort_unstable();
        assert_eq!(rev_seqs, (1..=max_seq).collect::<Vec<_>>());

        let after_500_views = kernel.list_transcript_page(
            &repo,
            &gid,
            &TranscriptPageQuery {
                page: TranscriptPage::After(500),
                limit: 500,
                max_bytes,
            },
        )?;
        let after_500 = bounded_page(after_500_views, max_bytes, true);
        assert_eq!(after_500.first().map(|ev| ev.seq), Some(501));
        let before_502_views = kernel.list_transcript_page(
            &repo,
            &gid,
            &TranscriptPageQuery {
                page: TranscriptPage::Before(502),
                limit: 500,
                max_bytes,
            },
        )?;
        let before_502 = bounded_page(before_502_views, max_bytes, false);
        assert!(!before_502.is_empty(), "before_seq=502 stalled");
        assert!(before_502.iter().any(|ev| ev.seq == 501));

        kernel.shutdown();
        Ok(())
    }
}
