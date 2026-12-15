// SPDX-License-Identifier: MIT
// Copyright (c) 2026 kazuph (cua-driver hardened fork)

//! MCP/Socket tools for low-latency ScreenCaptureKit window frame streaming:
//! `start_frame_stream`, `get_frame_stream`, and `stop_frame_stream`.

use std::sync::OnceLock;

use async_trait::async_trait;
use cua_driver_core::{
    protocol::ToolResult,
    tool::{Tool, ToolDef},
};
use serde_json::{json, Value};

use crate::frame_stream::{self, StreamSnapshot};

pub struct StartFrameStreamTool;
pub struct GetFrameStreamTool;
pub struct StopFrameStreamTool;

fn snapshot_to_json(snap: &StreamSnapshot) -> Value {
    let frames: Vec<Value> = snap
        .frames
        .iter()
        .map(|f| {
            let mut obj = json!({
                "seq": f.seq,
                "timestamp_ms": f.timestamp_ms,
                "width": f.width,
                "height": f.height,
                "jpeg_bytes": f.jpeg_bytes,
                "dirty_rect_count": f.dirty_rect_count,
            });
            if !f.jpeg_b64.is_empty() {
                obj["jpeg_b64"] = Value::String(f.jpeg_b64.clone());
            }
            obj
        })
        .collect();

    json!({
        "stream_id": snap.stream_id,
        "window_id": snap.window_id,
        "pid": snap.pid,
        "window_width_pts": snap.window_width_pts,
        "window_height_pts": snap.window_height_pts,
        "capture_width": snap.capture_width,
        "capture_height": snap.capture_height,
        "latest_seq": snap.latest_seq,
        "total_frames": snap.total_frames,
        "skipped_unchanged": snap.skipped_unchanged,
        "stream_failed": snap.stream_failed,
        "waited_ms": snap.waited_ms,
        "frame_count": frames.len(),
        "frames": frames,
    })
}

fn start_def() -> &'static ToolDef {
    static DEF: OnceLock<ToolDef> = OnceLock::new();
    DEF.get_or_init(|| ToolDef {
        name: "start_frame_stream".into(),
        description: "Start a background ScreenCaptureKit (SCStream) live frame ring buffer for one window. Returns stream_id and the initial frame.".into(),
        input_schema: json!({
            "type": "object",
            "properties": {
                "window_id": {"type": "integer", "minimum": 1},
                "pid": {"type": "integer", "minimum": 1},
                "fps": {"type": "integer", "minimum": 1, "maximum": 30},
                "max_width": {"type": "integer", "minimum": 256, "maximum": 1920},
                "jpeg_quality": {"type": "integer", "minimum": 30, "maximum": 95},
                "buffer_size": {"type": "integer", "minimum": 1, "maximum": 32},
                "session": cua_driver_core::tool_schema::session_schema()
            },
            "required": ["window_id"],
            "additionalProperties": false
        }),
        read_only: true,
        destructive: false,
        idempotent: false,
        open_world: false,
    })
}

fn get_def() -> &'static ToolDef {
    static DEF: OnceLock<ToolDef> = OnceLock::new();
    DEF.get_or_init(|| ToolDef {
        name: "get_frame_stream".into(),
        description: "Read the most recent changed JPEG frames from an active SCStream ring buffer in <10ms, optionally waiting up to wait_for_change_ms for a visual update.".into(),
        input_schema: json!({
            "type": "object",
            "properties": {
                "stream_id": {"type": "string", "minLength": 1},
                "max_frames": {"type": "integer", "minimum": 1, "maximum": 32},
                "since_seq": {"type": "integer", "minimum": 0},
                "wait_for_change_ms": {"type": "integer", "minimum": 0, "maximum": 5000},
                "include_images": {"type": "boolean"},
                "session": cua_driver_core::tool_schema::session_schema()
            },
            "required": ["stream_id"],
            "additionalProperties": false
        }),
        read_only: true,
        destructive: false,
        idempotent: true,
        open_world: false,
    })
}

fn stop_def() -> &'static ToolDef {
    static DEF: OnceLock<ToolDef> = OnceLock::new();
    DEF.get_or_init(|| ToolDef {
        name: "stop_frame_stream".into(),
        description: "Stop an active SCStream frame ring buffer and release ScreenCaptureKit resources.".into(),
        input_schema: json!({
            "type": "object",
            "properties": {
                "stream_id": {"type": "string", "minLength": 1},
                "session": cua_driver_core::tool_schema::session_schema()
            },
            "required": ["stream_id"],
            "additionalProperties": false
        }),
        read_only: true,
        destructive: false,
        idempotent: true,
        open_world: false,
    })
}

#[async_trait]
impl Tool for StartFrameStreamTool {
    fn def(&self) -> &ToolDef {
        start_def()
    }

    async fn invoke(&self, args: Value) -> ToolResult {
        let Some(window_id) = args
            .get("window_id")
            .and_then(Value::as_u64)
            .and_then(|v| u32::try_from(v).ok())
        else {
            return ToolResult::error("start_frame_stream requires a positive integer window_id");
        };
        let pid = args
            .get("pid")
            .and_then(Value::as_i64)
            .and_then(|v| i32::try_from(v).ok());
        let session_id = args
            .get("session")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned);

        let mut cfg = frame_stream::default_stream_config(window_id, pid, session_id);
        if let Some(fps) = args.get("fps").and_then(Value::as_i64) {
            cfg.fps = fps as i32;
        }
        if let Some(mw) = args.get("max_width").and_then(Value::as_u64) {
            cfg.max_width = mw as u32;
        }
        if let Some(q) = args.get("jpeg_quality").and_then(Value::as_u64) {
            cfg.jpeg_quality = q as u8;
        }
        if let Some(bs) = args.get("buffer_size").and_then(Value::as_u64) {
            cfg.buffer_size = bs as usize;
        }

        let res = tokio::task::spawn_blocking(move || frame_stream::start_stream(cfg)).await;
        match res {
            Ok(Ok(snap)) => {
                let structured = snapshot_to_json(&snap);
                ToolResult::text(format!(
                    "Started frame stream {} for window {} ({}x{}, latest_seq={})",
                    snap.stream_id,
                    snap.window_id,
                    snap.capture_width,
                    snap.capture_height,
                    snap.latest_seq
                ))
                .with_structured(structured)
            }
            Ok(Err(err)) => ToolResult::error(format!("start_frame_stream failed: {err}")),
            Err(err) => ToolResult::error(format!("start_frame_stream join error: {err}")),
        }
    }
}

#[async_trait]
impl Tool for GetFrameStreamTool {
    fn def(&self) -> &ToolDef {
        get_def()
    }

    async fn invoke(&self, args: Value) -> ToolResult {
        let Some(stream_id) = args.get("stream_id").and_then(Value::as_str).map(ToOwned::to_owned)
        else {
            return ToolResult::error("get_frame_stream requires stream_id");
        };
        let max_frames = args
            .get("max_frames")
            .and_then(Value::as_u64)
            .unwrap_or(4) as usize;
        let since_seq = args.get("since_seq").and_then(Value::as_u64);
        let wait_for_change_ms = args
            .get("wait_for_change_ms")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let include_images = args
            .get("include_images")
            .and_then(Value::as_bool)
            .unwrap_or(true);

        let res = tokio::task::spawn_blocking(move || {
            frame_stream::get_frames(
                &stream_id,
                max_frames,
                since_seq,
                wait_for_change_ms,
                include_images,
            )
        })
        .await;

        match res {
            Ok(Ok(snap)) => {
                let structured = snapshot_to_json(&snap);
                ToolResult::text(format!(
                    "Stream {}: {} frame(s), latest_seq={}, waited={}ms",
                    snap.stream_id,
                    snap.frames.len(),
                    snap.latest_seq,
                    snap.waited_ms
                ))
                .with_structured(structured)
            }
            Ok(Err(err)) => ToolResult::error(format!("get_frame_stream failed: {err}")),
            Err(err) => ToolResult::error(format!("get_frame_stream join error: {err}")),
        }
    }
}

#[async_trait]
impl Tool for StopFrameStreamTool {
    fn def(&self) -> &ToolDef {
        stop_def()
    }

    async fn invoke(&self, args: Value) -> ToolResult {
        let Some(stream_id) = args.get("stream_id").and_then(Value::as_str).map(ToOwned::to_owned)
        else {
            return ToolResult::error("stop_frame_stream requires stream_id");
        };
        let stopped = tokio::task::spawn_blocking(move || frame_stream::stop_stream(&stream_id))
            .await
            .unwrap_or(false);
        ToolResult::text(if stopped {
            "Frame stream stopped."
        } else {
            "Frame stream was not active."
        })
        .with_structured(json!({ "stopped": stopped }))
    }
}
