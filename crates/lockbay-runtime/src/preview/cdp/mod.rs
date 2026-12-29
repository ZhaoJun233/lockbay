mod browser;
mod client;
mod discover;
mod profile;
use super::{
    PreviewPool,
    design::{Capture, NoteRequest, wire::Rect},
    target::Target,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use client::{Cdp, CdpError, CdpReason::*, CdpStage::*, R};
use serde_json::{Value, json};
use std::{path::PathBuf, time::Duration};
use tokio::time::{Instant, sleep, timeout_at};

const CAPTURE_TIMEOUT: Duration = Duration::from_secs(15);

fn degraded(error: CdpError, start: Instant) -> Capture {
    let CdpError {
        stage,
        reason,
        os_error,
        exit_code,
    } = error;
    let elapsed_ms = start.elapsed().as_millis() as u64;
    tracing::warn!(
        stage = stage.as_str(),
        reason = reason.as_str(),
        elapsed_ms,
        os_error,
        exit_code,
        "CDP capture degraded"
    );
    let mut capture = Capture {
        status: "failed",
        warning: Some(format!(
            "CDP capture failed (stage={}, reason={}). Saved text-only design note.",
            stage.as_str(),
            reason.as_str()
        )),
        ..Default::default()
    };
    if reason == Unavailable {
        capture.status = "unavailable";
        capture.warning = Some(
            "No local Edge/Chrome/Chromium binary detected; saved text-only design note.".into(),
        );
    }
    capture
}

pub(super) async fn capture(pool: &PreviewPool, target: Target, r: &NoteRequest) -> Capture {
    let start = Instant::now();
    let total_deadline = start + CAPTURE_TIMEOUT;
    let status = crate::discovery::cdp_status();
    let Some(exe) = status.executable_path else {
        return degraded(BrowserStart.error(Unavailable), start);
    };
    let browser_kind = status.browser_name.unwrap_or("unknown");
    let bounded = async {
        let _permit = timeout_at(total_deadline, pool.capture.acquire())
            .await
            .map_err(|_| Queue.error(Timeout))?
            .map_err(|_| Queue.error(Closed))?;
        let _reserved = pool
            .reserve_target(target.address.port())
            .map_err(|_| Queue.error(Reserved))?;
        let launch = Instant::now();
        let queue_ms = launch.duration_since(start).as_millis() as u64;
        if launch >= total_deadline {
            return Err(Queue.error(Timeout));
        }
        let mut browser =
            browser::Browser::start(PathBuf::from(exe), &target).map_err(|e| BrowserStart.io(e))?;
        let result = async {
            let port = browser.port(total_deadline).await?;
            pool.reserve_debugger(port)
                .map_err(|_| DevtoolsPort.error(Reserved))?;
            let connect = Instant::now();
            let port_ms = connect.duration_since(launch).as_millis() as u64;
            let mut c = Cdp::connect(port, target.clone(), total_deadline).await?;
            timeout_at(total_deadline, setup(&mut c, r))
                .await
                .map_err(|_| Setup.error(Timeout))??;
            let load = Instant::now();
            let connect_ms = load.duration_since(connect).as_millis() as u64;
            c.stage = PageLoad;
            let load_deadline = total_deadline.min(load + Duration::from_secs(8));
            timeout_at(load_deadline, page_load(&mut c, &target, r))
                .await
                .map_err(|_| PageLoad.error(Timeout))??;
            let shot = Instant::now();
            let load_ms = shot.duration_since(load).as_millis() as u64;
            c.stage = Screenshot;
            if r.include_screenshot {
                c.capture.png = Some(
                    timeout_at(total_deadline, screenshot(&mut c, &r.bounding_rect))
                        .await
                        .map_err(|_| Screenshot.error(Timeout))??,
                );
            }
            if !r.include_cdp_logs {
                c.capture.console.clear();
                c.capture.network.clear();
            }
            let shot_ms = shot.elapsed().as_millis() as u64;
            Ok((c.capture, port_ms, connect_ms, load_ms, shot_ms))
        }
        .await;
        // Synchronous cleanup must finish before releasing reservation and permit.
        let cleanup = Instant::now();
        drop(browser);
        let cleanup_ms = cleanup.elapsed().as_millis() as u64;
        tracing::info!(cleanup_ms, "CDP browser cleanup");
        let (capture, port_ms, connect_ms, load_ms, shot_ms) = result?;
        let total_ms = start.elapsed().as_millis() as u64;
        tracing::info!(
            stage = "captured",
            browser_kind,
            total_ms,
            queue_ms,
            port_ms,
            connect_ms,
            load_ms,
            shot_ms,
            cleanup_ms,
            "CDP capture succeeded"
        );
        Ok(capture)
    };
    bounded.await.unwrap_or_else(|e| degraded(e, start))
}
async fn setup(c: &mut Cdp, r: &NoteRequest) -> R<()> {
    for domain in ["Page.enable", "Runtime.enable", "Network.enable"] {
        c.call(domain, json!({})).await?;
    }
    c.call("Fetch.enable", json!({"patterns":[{"urlPattern":"*"}]}))
        .await?;
    c.call(
        "Target.setAutoAttach",
        json!({"autoAttach":true,"waitForDebuggerOnStart":true,"flatten":true}),
    )
    .await?;
    if r.viewport.width > 0 && r.viewport.height > 0 {
        c.call("Emulation.setDeviceMetricsOverride",json!({"width":r.viewport.width.min(4096),"height":r.viewport.height.min(4096),"deviceScaleFactor":1,"mobile":r.viewport.width<=480})).await?;
    }
    Ok(())
}
async fn page_load(c: &mut Cdp, target: &Target, r: &NoteRequest) -> R<()> {
    c.loaded = false;
    if c.call("Page.navigate", json!({"url":target.normalized}))
        .await?
        .get("errorText")
        .is_some()
    {
        return Err(PageLoad.error(Navigation));
    }
    while !c.loaded {
        c.next().await?;
    }
    if r.scroll_x != 0 || r.scroll_y != 0 {
        let expr = format!(
            "new Promise(r=>{{window.scrollTo({},{});requestAnimationFrame(()=>requestAnimationFrame(()=>r(true)));}})",
            r.scroll_x, r.scroll_y
        );
        c.call(
            "Runtime.evaluate",
            json!({"expression":expr,"awaitPromise":true,"returnByValue":true}),
        )
        .await?;
    }
    let settled = sleep(Duration::from_millis(250));
    tokio::pin!(settled);
    loop {
        tokio::select! {
            biased;
            _ = &mut settled => break,
            frame = c.next() => { frame?; }
        }
    }
    Ok(())
}
async fn screenshot(c: &mut Cdp, r: &Rect) -> R<Vec<u8>> {
    let vp = &c.call("Page.getLayoutMetrics", json!({})).await?["cssVisualViewport"];
    let get = |k: &str| {
        vp.get(k)
            .and_then(Value::as_f64)
            .ok_or_else(|| Screenshot.error(InvalidClip))
    };
    let (w, h) = (
        get("clientWidth")?.min(8192.),
        get("clientHeight")?.min(8192.),
    );
    if r.width <= 0.
        || r.height <= 0.
        || r.x >= w
        || r.y >= h
        || r.x + r.width <= 0.
        || r.y + r.height <= 0.
    {
        return Err(Screenshot.error(InvalidClip));
    }
    let (x, y) = ((r.x - 16.).max(0.), (r.y - 16.).max(0.));
    let clip = json!({"x":x+get("pageX")?,"y":y+get("pageY")?,"width":(r.x+r.width+16.).min(w)-x,"height":(r.y+r.height+16.).min(h)-y,"scale":1});
    let reply = c
        .call(
            "Page.captureScreenshot",
            json!({"format":"png","clip":clip}),
        )
        .await?;
    let data = reply["data"]
        .as_str()
        .filter(|s| s.len() <= 8 * 1024 * 1024 * 4 / 3 + 4)
        .ok_or_else(|| Screenshot.error(InvalidPng))?;
    let bytes = STANDARD
        .decode(data)
        .map_err(|_| Screenshot.error(InvalidPng))?;
    if bytes.len() > 8 * 1024 * 1024 || !bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        return Err(Screenshot.error(InvalidPng));
    }
    Ok(bytes)
}
