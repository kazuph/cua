// SPDX-License-Identifier: MIT
// Copyright (c) 2026 kazuph (cua-driver hardened fork)

//! Live `ScreenCaptureKit` (`SCStream` + reusable `SCScreenshotManager` pump)
//! window frame ring buffer for low-latency video-streaming GUI automation (`cua-sky`).
//!
//! Captures a single desktop-independent window in the background at a configured
//! FPS using ScreenCaptureKit's GPU scaler, skips unchanged frames via fast pixel
//! digest comparison, encodes changed frames directly to compact JPEG in memory,
//! and notifies waiters on every visual change.

use std::collections::{HashMap, VecDeque};
use std::io::Cursor;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use base64::Engine as _;
use cua_driver_core::damage_settle::frame_digest;
use image::codecs::jpeg::JpegEncoder;
use image::ColorType;
use screencapturekit::cm::SCFrameStatus;
use screencapturekit::prelude::{
    CMSampleBuffer, CMSampleBufferExt, CMSampleBufferSCExt, CMTime, ErrorHandler, PixelFormat,
    SCContentFilter, SCShareableContent, SCStream, SCStreamConfiguration, SCStreamOutputType,
};
use screencapturekit::screenshot_manager::SCScreenshotManager;

const MAX_BUFFER_SIZE: usize = 32;
const DEFAULT_BUFFER_SIZE: usize = 16;
const DEFAULT_FPS: i32 = 12;
const DEFAULT_MAX_WIDTH: u32 = 768;
const DEFAULT_JPEG_QUALITY: u8 = 72;
const MAX_IDLE_SECONDS: u64 = 300;
const FIRST_FRAME_TIMEOUT: Duration = Duration::from_millis(1200);

#[derive(Clone, Debug)]
pub struct StreamFrame {
    pub seq: u64,
    pub timestamp_ms: u64,
    pub width: u32,
    pub height: u32,
    pub jpeg_bytes: usize,
    pub jpeg_b64: String,
    pub dirty_rect_count: usize,
}

#[derive(Clone, Debug)]
pub struct StreamStartConfig {
    pub window_id: u32,
    pub pid: Option<i32>,
    pub fps: i32,
    pub max_width: u32,
    pub jpeg_quality: u8,
    pub buffer_size: usize,
    pub session_id: Option<String>,
}

impl StreamStartConfig {
    pub fn normalized(mut self) -> Self {
        self.fps = self.fps.clamp(1, 30);
        self.max_width = self.max_width.clamp(256, 1920);
        self.jpeg_quality = self.jpeg_quality.clamp(30, 95);
        self.buffer_size = self.buffer_size.clamp(1, MAX_BUFFER_SIZE);
        self
    }
}

#[derive(Clone, Debug)]
pub struct StreamSnapshot {
    pub stream_id: String,
    pub window_id: u32,
    pub pid: Option<i32>,
    pub window_width_pts: f64,
    pub window_height_pts: f64,
    pub capture_width: u32,
    pub capture_height: u32,
    pub latest_seq: u64,
    pub total_frames: u64,
    pub skipped_unchanged: u64,
    pub stream_failed: bool,
    pub waited_ms: u64,
    pub frames: Vec<StreamFrame>,
}

struct RingInner {
    frames: VecDeque<StreamFrame>,
    capacity: usize,
    next_seq: u64,
    last_digest: Option<u64>,
    total_frames: u64,
    skipped_unchanged: u64,
    failed: bool,
    last_read: Instant,
}

struct SharedRing {
    inner: Mutex<RingInner>,
    cv: Condvar,
    jpeg_quality: u8,
    window_width_pts: f64,
    window_height_pts: f64,
    capture_width: u32,
    capture_height: u32,
    last_scstream_ms: AtomicU64,
    stop_flag: AtomicBool,
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

impl SharedRing {
    fn new(
        capacity: usize,
        jpeg_quality: u8,
        window_width_pts: f64,
        window_height_pts: f64,
        capture_width: u32,
        capture_height: u32,
    ) -> Self {
        Self {
            inner: Mutex::new(RingInner {
                frames: VecDeque::with_capacity(capacity),
                capacity,
                next_seq: 0,
                last_digest: None,
                total_frames: 0,
                skipped_unchanged: 0,
                failed: false,
                last_read: Instant::now(),
            }),
            cv: Condvar::new(),
            jpeg_quality,
            window_width_pts,
            window_height_pts,
            capture_width,
            capture_height,
            last_scstream_ms: AtomicU64::new(0),
            stop_flag: AtomicBool::new(false),
        }
    }

    fn mark_stopped(&self) {
        self.stop_flag.store(true, Ordering::SeqCst);
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        g.failed = true;
        self.cv.notify_all();
    }

    fn push_rgb_if_changed(
        &self,
        digest: u64,
        rgb: &[u8],
        width: u32,
        height: u32,
        dirty_rect_count: usize,
    ) {
        {
            let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if g.last_digest == Some(digest) && !g.frames.is_empty() {
                g.skipped_unchanged += 1;
                return;
            }
        }

        let mut jpeg_buf = Vec::with_capacity(16 * 1024);
        let enc_res = {
            let mut cursor = Cursor::new(&mut jpeg_buf);
            let mut enc = JpegEncoder::new_with_quality(&mut cursor, self.jpeg_quality);
            enc.encode(rgb, width, height, ColorType::Rgb8.into())
        };
        if enc_res.is_err() {
            return;
        }

        let jpeg_bytes = jpeg_buf.len();
        let jpeg_b64 = base64::engine::general_purpose::STANDARD.encode(&jpeg_buf);
        let timestamp_ms = now_ms();

        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if g.last_digest == Some(digest) && !g.frames.is_empty() {
            g.skipped_unchanged += 1;
            return;
        }
        g.next_seq += 1;
        g.total_frames += 1;
        g.last_digest = Some(digest);
        let seq = g.next_seq;
        if g.frames.len() >= g.capacity {
            g.frames.pop_front();
        }
        g.frames.push_back(StreamFrame {
            seq,
            timestamp_ms,
            width,
            height,
            jpeg_bytes,
            jpeg_b64,
            dirty_rect_count,
        });
        self.cv.notify_all();
    }

    fn on_sample(&self, sample: &CMSampleBuffer) {
        if self.stop_flag.load(Ordering::Relaxed) {
            return;
        }
        if !matches!(
            sample.frame_status(),
            Some(SCFrameStatus::Complete) | Some(SCFrameStatus::Started) | None
        ) {
            return;
        }
        let Some(buffer) = sample.image_buffer() else {
            return;
        };
        let Ok(pixels) = buffer.lock_read_only() else {
            return;
        };

        let width = pixels.width();
        let height = pixels.height();
        let bytes_per_row = pixels.bytes_per_row();
        if width == 0 || height == 0 || bytes_per_row < width * 4 {
            return;
        }
        self.last_scstream_ms.store(now_ms(), Ordering::Relaxed);
        let slice = pixels.as_slice();
        let digest = frame_digest(slice, width * 4, bytes_per_row, height);
        let dirty_rect_count = sample.dirty_rects().map(|r| r.len()).unwrap_or(0);

        {
            let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if g.last_digest == Some(digest) && !g.frames.is_empty() {
                g.skipped_unchanged += 1;
                return;
            }
        }

        let mut rgb = Vec::with_capacity(width * height * 3);
        for y in 0..height {
            let row_start = y * bytes_per_row;
            let row = &slice[row_start..row_start + width * 4];
            for px in row.chunks_exact(4) {
                rgb.push(px[2]); // R
                rgb.push(px[1]); // G
                rgb.push(px[0]); // B
            }
        }
        drop(pixels);

        self.push_rgb_if_changed(digest, &rgb, width as u32, height as u32, dirty_rect_count);
    }

    fn on_rgba_frame(&self, rgba: &[u8], width: u32, height: u32) {
        let w = width as usize;
        let h = height as usize;
        if w == 0 || h == 0 || rgba.len() < w * h * 4 {
            return;
        }
        let digest = frame_digest(rgba, w * 4, w * 4, h);
        {
            let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if g.last_digest == Some(digest) && !g.frames.is_empty() {
                g.skipped_unchanged += 1;
                return;
            }
        }
        let mut rgb = Vec::with_capacity(w * h * 3);
        for px in rgba.chunks_exact(4) {
            rgb.push(px[0]);
            rgb.push(px[1]);
            rgb.push(px[2]);
        }
        self.push_rgb_if_changed(digest, &rgb, width, height, 1);
    }
}

struct LiveStream {
    stream_id: String,
    window_id: u32,
    pid: Option<i32>,
    session_id: Option<String>,
    stream: SCStream,
    ring: Arc<SharedRing>,
}

impl LiveStream {
    fn stop(self) {
        self.ring.mark_stopped();
        let _ = self.stream.stop_capture();
    }
}

fn registry() -> &'static Mutex<HashMap<String, LiveStream>> {
    static REG: OnceLock<Mutex<HashMap<String, LiveStream>>> = OnceLock::new();
    REG.get_or_init(|| Mutex::new(HashMap::new()))
}

fn reap_idle_streams() {
    let cutoff = Duration::from_secs(MAX_IDLE_SECONDS);
    let now = Instant::now();
    let stale: Vec<LiveStream> = {
        let mut map = registry().lock().unwrap_or_else(|e| e.into_inner());
        let stale_ids: Vec<String> = map
            .iter()
            .filter_map(|(id, ls)| {
                let g = ls.ring.inner.lock().unwrap_or_else(|e| e.into_inner());
                (now.saturating_duration_since(g.last_read) > cutoff || g.failed)
                    .then(|| id.clone())
            })
            .collect();
        stale_ids
            .into_iter()
            .filter_map(|id| map.remove(&id))
            .collect()
    };
    for s in stale {
        s.stop();
    }
}

pub fn stop_session_streams(session_id: &str) {
    let owned: Vec<LiveStream> = {
        let mut map = registry().lock().unwrap_or_else(|e| e.into_inner());
        let ids: Vec<String> = map
            .iter()
            .filter_map(|(id, ls)| {
                (ls.session_id.as_deref() == Some(session_id)).then(|| id.clone())
            })
            .collect();
        ids.into_iter().filter_map(|id| map.remove(&id)).collect()
    };
    for s in owned {
        s.stop();
    }
}

pub fn start_stream(cfg: StreamStartConfig) -> anyhow::Result<StreamSnapshot> {
    reap_idle_streams();
    let cfg = cfg.normalized();

    if !crate::permissions::status::screen_recording_granted() {
        anyhow::bail!("Screen Recording permission is not granted.");
    }

    let content = SCShareableContent::get()
        .map_err(|e| anyhow::anyhow!("SCShareableContent::get failed: {e}"))?;
    let window = content
        .windows()
        .into_iter()
        .find(|w| w.window_id() == cfg.window_id)
        .ok_or_else(|| {
            anyhow::anyhow!(
                "ScreenCaptureKit could not find window_id {}",
                cfg.window_id
            )
        })?;

    if let Some(expected_pid) = cfg.pid {
        if let Some(owner) = window.owning_application() {
            if owner.process_id() != expected_pid {
                anyhow::bail!(
                    "window_id {} belongs to pid {}, expected pid {}",
                    cfg.window_id,
                    owner.process_id(),
                    expected_pid
                );
            }
        }
    }

    let filter = SCContentFilter::create().with_window(&window).build();
    let rect = filter.content_rect();
    let frame = window.frame();
    let (w_pts, h_pts) = if rect.size.width >= 1.0 && rect.size.height >= 1.0 {
        (rect.size.width, rect.size.height)
    } else {
        (frame.size.width.max(1.0), frame.size.height.max(1.0))
    };

    let scale = f64::from(filter.point_pixel_scale()).max(1.0);
    let raw_w = (w_pts * scale).round().max(1.0);
    let raw_h = (h_pts * scale).round().max(1.0);
    let out_w = ((raw_w.min(f64::from(cfg.max_width))).round().max(2.0) as u32) & !1;
    let out_h = (((f64::from(out_w.max(2)) * (raw_h / raw_w)).round().max(2.0)) as u32) & !1;
    let out_w = out_w.max(2);
    let out_h = out_h.max(2);

    let stream_cfg = SCStreamConfiguration::new()
        .with_width(out_w)
        .with_height(out_h)
        .with_pixel_format(PixelFormat::BGRA)
        .with_shows_cursor(false)
        .with_queue_depth(3)
        .with_minimum_frame_interval(&CMTime::new(1, cfg.fps));

    let ring = Arc::new(SharedRing::new(
        cfg.buffer_size,
        cfg.jpeg_quality,
        w_pts,
        h_pts,
        out_w,
        out_h,
    ));

    // Seed an immediate initial keyframe using the GPU-scaled window filter so
    // even static/off-space background windows have seq=1 immediately.
    if let Ok(cg_img) = SCScreenshotManager::capture_image(&filter, &stream_cfg) {
        if let Ok(rgba_frame) = crate::capture::cgimage_to_rgba(&cg_img, "frame_stream_seed") {
            ring.on_rgba_frame(&rgba_frame.rgba, rgba_frame.width, rgba_frame.height);
        }
    }

    let on_err = Arc::clone(&ring);
    let mut stream = SCStream::new_with_delegate(
        &filter,
        &stream_cfg,
        ErrorHandler::new(move |error| {
            tracing::debug!(%error, "frame stream SCStream callback ended");
            // Keep pump alive if SCStream ends due to window occlusion; stop_flag controls lifecycle.
            let _ = &on_err;
        }),
    );
    let on_frame = Arc::clone(&ring);
    let _ = stream.add_output_handler(
        move |sample: CMSampleBuffer, _: SCStreamOutputType| on_frame.on_sample(&sample),
        SCStreamOutputType::Screen,
    );
    let _ = stream.start_capture();

    // Background reusable-plan pump: stays idle (0 work) whenever SCStream delivers
    // frames directly, and automatically drives smooth GPU-scaled frames for static
    // or occluded background windows where macOS throttles SCStream callbacks.
    let pump_ring = Arc::clone(&ring);
    let pump_filter = SCContentFilter::create().with_window(&window).build();
    let pump_cfg = SCStreamConfiguration::new()
        .with_width(out_w)
        .with_height(out_h)
        .with_shows_cursor(false);
    let interval = Duration::from_millis((1000 / cfg.fps.max(1)) as u64);
    let _ = std::thread::Builder::new()
        .name(format!("cua-frame-pump-{}", cfg.window_id))
        .spawn(move || {
            let mut consecutive_errors = 0u32;
            while !pump_ring.stop_flag.load(Ordering::Relaxed) {
                let tick = Instant::now();
                let sc_age = now_ms().saturating_sub(pump_ring.last_scstream_ms.load(Ordering::Relaxed));
                if sc_age > 350 {
                    match SCScreenshotManager::capture_image(&pump_filter, &pump_cfg) {
                        Ok(img) => {
                            consecutive_errors = 0;
                            if let Ok(rf) =
                                crate::capture::cgimage_to_rgba(&img, "frame_stream_pump")
                            {
                                pump_ring.on_rgba_frame(&rf.rgba, rf.width, rf.height);
                            }
                        }
                        Err(_) => {
                            consecutive_errors += 1;
                            if consecutive_errors >= 15 {
                                pump_ring.mark_stopped();
                                break;
                            }
                        }
                    }
                }
                let elapsed = tick.elapsed();
                if elapsed < interval {
                    std::thread::sleep(interval - elapsed);
                }
            }
        });

    let stream_id = format!("fs_{}", uuid::Uuid::new_v4().simple());
    let wait_start = Instant::now();
    {
        let mut g = ring.inner.lock().unwrap_or_else(|e| e.into_inner());
        let deadline = Instant::now() + FIRST_FRAME_TIMEOUT;
        while g.next_seq == 0 && !g.failed {
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                break;
            }
            let (guard, _) = ring.cv.wait_timeout(g, rem).unwrap_or_else(|e| e.into_inner());
            g = guard;
        }
    }
    let waited_ms = wait_start.elapsed().as_millis() as u64;

    let snap = snapshot_from_ring(
        &stream_id,
        cfg.window_id,
        cfg.pid,
        &ring,
        1,
        None,
        true,
        waited_ms,
    );

    let live = LiveStream {
        stream_id: stream_id.clone(),
        window_id: cfg.window_id,
        pid: cfg.pid,
        session_id: cfg.session_id,
        stream,
        ring,
    };
    registry()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(stream_id, live);

    Ok(snap)
}

pub fn get_frames(
    stream_id: &str,
    max_frames: usize,
    since_seq: Option<u64>,
    wait_for_change_ms: u64,
    include_images: bool,
) -> anyhow::Result<StreamSnapshot> {
    let (window_id, pid, ring) = {
        let map = registry().lock().unwrap_or_else(|e| e.into_inner());
        let ls = map
            .get(stream_id)
            .ok_or_else(|| anyhow::anyhow!("Unknown frame stream '{stream_id}'"))?;
        (ls.window_id, ls.pid, Arc::clone(&ls.ring))
    };

    let wait_start = Instant::now();
    if wait_for_change_ms > 0 {
        let target_after = since_seq.unwrap_or_else(|| {
            ring.inner.lock().unwrap_or_else(|e| e.into_inner()).next_seq
        });
        let timeout = Duration::from_millis(wait_for_change_ms.min(5000));
        let deadline = Instant::now() + timeout;
        let mut g = ring.inner.lock().unwrap_or_else(|e| e.into_inner());
        while g.next_seq <= target_after && !g.failed {
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                break;
            }
            let (guard, _) = ring.cv.wait_timeout(g, rem).unwrap_or_else(|e| e.into_inner());
            g = guard;
        }
    }
    let waited_ms = wait_start.elapsed().as_millis() as u64;

    Ok(snapshot_from_ring(
        stream_id,
        window_id,
        pid,
        &ring,
        max_frames.clamp(1, MAX_BUFFER_SIZE),
        since_seq,
        include_images,
        waited_ms,
    ))
}

pub fn stop_stream(stream_id: &str) -> bool {
    let removed = registry()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .remove(stream_id);
    if let Some(ls) = removed {
        ls.stop();
        true
    } else {
        false
    }
}

#[allow(clippy::too_many_arguments)]
fn snapshot_from_ring(
    stream_id: &str,
    window_id: u32,
    pid: Option<i32>,
    ring: &SharedRing,
    max_frames: usize,
    since_seq: Option<u64>,
    include_images: bool,
    waited_ms: u64,
) -> StreamSnapshot {
    let mut g = ring.inner.lock().unwrap_or_else(|e| e.into_inner());
    g.last_read = Instant::now();
    let mut selected: Vec<StreamFrame> = g
        .frames
        .iter()
        .filter(|f| since_seq.map_or(true, |s| f.seq > s))
        .cloned()
        .collect();
    if selected.is_empty() {
        if let Some(last) = g.frames.back() {
            selected.push(last.clone());
        }
    }
    if selected.len() > max_frames {
        let start = selected.len() - max_frames;
        selected = selected.split_off(start);
    }
    if !include_images {
        for f in &mut selected {
            f.jpeg_b64.clear();
        }
    }
    StreamSnapshot {
        stream_id: stream_id.to_owned(),
        window_id,
        pid,
        window_width_pts: ring.window_width_pts,
        window_height_pts: ring.window_height_pts,
        capture_width: ring.capture_width,
        capture_height: ring.capture_height,
        latest_seq: g.next_seq,
        total_frames: g.total_frames,
        skipped_unchanged: g.skipped_unchanged,
        stream_failed: g.failed,
        waited_ms,
        frames: selected,
    }
}

pub fn default_stream_config(
    window_id: u32,
    pid: Option<i32>,
    session_id: Option<String>,
) -> StreamStartConfig {
    StreamStartConfig {
        window_id,
        pid,
        fps: DEFAULT_FPS,
        max_width: DEFAULT_MAX_WIDTH,
        jpeg_quality: DEFAULT_JPEG_QUALITY,
        buffer_size: DEFAULT_BUFFER_SIZE,
        session_id,
    }
}
