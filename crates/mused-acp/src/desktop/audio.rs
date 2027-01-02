//! Desktop audio capture (`desktop.listen`) with pure-Rust PCM WAV analysis.
//!
//! Captures either desktop playback audio (`source="system"` via PipeWire/Pulse `.monitor`
//! loopback on Linux, or OS-native capture via `ffmpeg`), microphone input (`source="mic"`),
//! or both mixed (`source="both"`). Returns amplitude/silence diagnostics plus an
//! [`McpToolMedia`] audio block that `mused-acp` uploads to the Muse VM (`[Attached audio: ...]`).
//!
//! Privacy: `desktop.listen` is always non-read-only (permission-gated) and bounded by a hard
//! per-call duration cap ([`MAX_LISTEN_DURATION_SECS`]).

use std::path::Path;
#[cfg(target_os = "linux")]
use std::process::Stdio;
use std::time::{Duration, Instant};

use serde_json::Value;
#[cfg(target_os = "linux")]
use tokio::process::Command;
use tokio_util::sync::CancellationToken;

use mused_core::MusedError;

use crate::mcp_bridge::{McpCallOutput, McpToolMedia};

use super::capture::base64_encode;
use super::{parse_bool_forgiving, parse_f64_forgiving, BuiltInDesktop};

pub const DEFAULT_LISTEN_DURATION_SECS: f64 = 5.0;
pub const MIN_LISTEN_DURATION_SECS: f64 = 0.5;
pub const MAX_LISTEN_DURATION_SECS: f64 = 30.0;
const SILENCE_THRESHOLD_DBFS: f64 = -50.0;
const SILENCE_TRIM_TAIL_MS: u32 = 250;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ListenSource {
    System,
    Mic,
    Both,
}

impl ListenSource {
    pub fn parse(raw: Option<&str>) -> Result<Self, MusedError> {
        let s = raw.unwrap_or("system").trim().to_ascii_lowercase();
        match s.as_str() {
            "" | "system" | "desktop" | "output" | "loopback" | "monitor" => Ok(Self::System),
            "mic" | "microphone" | "input" => Ok(Self::Mic),
            "both" | "all" | "mix" => Ok(Self::Both),
            other => Err(MusedError::Validation(format!(
                "Invalid audio `source` '{other}'; expected \"system\", \"mic\", or \"both\"."
            ))),
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::System => "system",
            Self::Mic => "mic",
            Self::Both => "both",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AudioFormat {
    Wav,
    Ogg,
    Mp3,
}

impl AudioFormat {
    pub fn parse(raw: Option<&str>) -> Result<Self, MusedError> {
        let s = raw.unwrap_or("wav").trim().to_ascii_lowercase();
        match s.as_str() {
            "" | "wav" => Ok(Self::Wav),
            "ogg" | "opus" => Ok(Self::Ogg),
            "mp3" => Ok(Self::Mp3),
            other => Err(MusedError::Validation(format!(
                "Invalid audio `format` '{other}'; expected \"wav\", \"ogg\", or \"mp3\"."
            ))),
        }
    }

    pub fn ext(&self) -> &'static str {
        match self {
            Self::Wav => "wav",
            Self::Ogg => "ogg",
            Self::Mp3 => "mp3",
        }
    }

    pub fn mime_type(&self) -> &'static str {
        match self {
            Self::Wav => "audio/wav",
            Self::Ogg => "audio/ogg",
            Self::Mp3 => "audio/mpeg",
        }
    }
}

/// Amplitude & duration statistics extracted in pure Rust from a 16-bit PCM WAV buffer.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct AudioStats {
    pub sample_rate: u32,
    pub channels: u16,
    pub sample_frames: usize,
    pub duration_ms: u64,
    pub peak_dbfs: f64,
    pub rms_dbfs: f64,
    pub is_silent: bool,
}

/// Locate the `fmt ` and `data` chunk offsets inside a standard 16-bit PCM RIFF/WAVE buffer.
fn parse_wav_pcm16_layout(bytes: &[u8]) -> Option<(u32, u16, usize, usize)> {
    if bytes.len() < 44 || &bytes[0..4] != b"RIFF" || &bytes[8..12] != b"WAVE" {
        return None;
    }
    let mut pos = 12usize;
    let mut sample_rate = None;
    let mut channels = None;
    let mut bits_per_sample = None;
    let mut audio_format = None;
    let mut data_span = None;

    while pos + 8 <= bytes.len() {
        let id = &bytes[pos..pos + 4];
        let chunk_len = u32::from_le_bytes([
            bytes[pos + 4],
            bytes[pos + 5],
            bytes[pos + 6],
            bytes[pos + 7],
        ]) as usize;
        let body_start = pos + 8;
        let body_end = body_start.saturating_add(chunk_len).min(bytes.len());
        if id == b"fmt " && body_end >= body_start + 16 {
            audio_format = Some(u16::from_le_bytes([
                bytes[body_start],
                bytes[body_start + 1],
            ]));
            channels = Some(u16::from_le_bytes([
                bytes[body_start + 2],
                bytes[body_start + 3],
            ]));
            sample_rate = Some(u32::from_le_bytes([
                bytes[body_start + 4],
                bytes[body_start + 5],
                bytes[body_start + 6],
                bytes[body_start + 7],
            ]));
            bits_per_sample = Some(u16::from_le_bytes([
                bytes[body_start + 14],
                bytes[body_start + 15],
            ]));
        } else if id == b"data" {
            data_span = Some((body_start, body_end));
        }
        // RIFF chunks are 2-byte aligned.
        let advance = chunk_len + (chunk_len % 2);
        let next = body_start.saturating_add(advance);
        if next <= pos {
            break;
        }
        pos = next;
    }

    if audio_format != Some(1) || bits_per_sample != Some(16) {
        return None;
    }
    let sr = sample_rate.filter(|&v| v > 0)?;
    let ch = channels.filter(|&v| v > 0)?;
    let (start, end) = data_span?;
    Some((sr, ch, start, end))
}

/// Analyze 16-bit PCM WAV bytes in pure Rust to compute duration, peak/RMS dBFS, and silence state.
pub fn analyze_wav_pcm16(bytes: &[u8]) -> Option<AudioStats> {
    let (sample_rate, channels, start, end) = parse_wav_pcm16_layout(bytes)?;
    let data = &bytes[start..end];
    let bytes_per_frame = (channels as usize) * 2;
    if bytes_per_frame == 0 {
        return None;
    }
    let sample_frames = data.len() / bytes_per_frame;
    let total_samples = sample_frames * (channels as usize);
    let mut peak = 0i32;
    let mut sum_sq = 0.0f64;

    for chunk in data[..total_samples * 2].chunks_exact(2) {
        let s = i16::from_le_bytes([chunk[0], chunk[1]]) as i32;
        let abs = s.abs();
        if abs > peak {
            peak = abs;
        }
        let norm = (s as f64) / 32768.0;
        sum_sq += norm * norm;
    }

    let peak_dbfs = if peak == 0 {
        -96.0
    } else {
        20.0 * ((peak as f64) / 32768.0).log10()
    };
    let rms_dbfs = if total_samples == 0 || sum_sq <= 0.0 {
        -96.0
    } else {
        20.0 * (sum_sq / (total_samples as f64)).sqrt().log10()
    };
    let duration_ms = ((sample_frames as u64) * 1000) / (sample_rate as u64);

    Some(AudioStats {
        sample_rate,
        channels,
        sample_frames,
        duration_ms,
        peak_dbfs,
        rms_dbfs,
        is_silent: peak_dbfs < SILENCE_THRESHOLD_DBFS,
    })
}

/// Trim trailing silence from a 16-bit PCM WAV buffer (keeping a 250ms tail margin so speech
/// never clips). Returns `None` if the clip is entirely silent or cannot be parsed.
pub fn trim_wav_trailing_silence(bytes: &[u8]) -> Option<Vec<u8>> {
    let (sample_rate, channels, start, end) = parse_wav_pcm16_layout(bytes)?;
    let data = &bytes[start..end];
    let bytes_per_frame = (channels as usize) * 2;
    let total_frames = data.len() / bytes_per_frame;
    if total_frames == 0 {
        return None;
    }
    // -50 dBFS in 16-bit signed PCM is ~104.
    let threshold: i32 = 104;
    let mut last_active_frame: Option<usize> = None;
    for f in (0..total_frames).rev() {
        let offset = f * bytes_per_frame;
        let mut active = false;
        for c in 0..(channels as usize) {
            let s = i16::from_le_bytes([data[offset + c * 2], data[offset + c * 2 + 1]]) as i32;
            if s.abs() >= threshold {
                active = true;
                break;
            }
        }
        if active {
            last_active_frame = Some(f);
            break;
        }
    }
    let last_frame = last_active_frame?;
    let margin_frames = ((sample_rate as usize) * (SILENCE_TRIM_TAIL_MS as usize)) / 1000;
    let keep_frames = (last_frame + 1 + margin_frames).min(total_frames);
    if keep_frames >= total_frames {
        return Some(bytes.to_vec());
    }
    let pcm_slice = &data[..keep_frames * bytes_per_frame];
    Some(encode_wav_pcm16(sample_rate, channels, pcm_slice))
}

/// Wrap raw 16-bit little-endian PCM bytes in a minimal standard 44-byte RIFF/WAVE header.
pub fn encode_wav_pcm16(sample_rate: u32, channels: u16, pcm_le: &[u8]) -> Vec<u8> {
    let data_len = pcm_le.len().min(u32::MAX as usize - 36) as u32;
    let byte_rate = sample_rate
        .saturating_mul(channels as u32)
        .saturating_mul(2);
    let block_align = channels.saturating_mul(2);
    let riff_len = 36u32.saturating_add(data_len);

    let mut out = Vec::with_capacity(44 + data_len as usize);
    out.extend_from_slice(b"RIFF");
    out.extend_from_slice(&riff_len.to_le_bytes());
    out.extend_from_slice(b"WAVE");
    out.extend_from_slice(b"fmt ");
    out.extend_from_slice(&16u32.to_le_bytes());
    out.extend_from_slice(&1u16.to_le_bytes()); // PCM
    out.extend_from_slice(&channels.to_le_bytes());
    out.extend_from_slice(&sample_rate.to_le_bytes());
    out.extend_from_slice(&byte_rate.to_le_bytes());
    out.extend_from_slice(&block_align.to_le_bytes());
    out.extend_from_slice(&16u16.to_le_bytes());
    out.extend_from_slice(b"data");
    out.extend_from_slice(&data_len.to_le_bytes());
    out.extend_from_slice(&pcm_le[..data_len as usize]);
    out
}

impl BuiltInDesktop {
    #[cfg(target_os = "linux")]
    pub(super) async fn linux_default_audio_monitor(&self) -> Option<String> {
        if !self.bin_exists("pactl").await {
            return None;
        }
        let (ok, out, _) = self
            .run_cmd("pactl", &["get-default-sink"], None, Duration::from_secs(2))
            .await
            .ok()?;
        let sink = out.trim();
        if ok && !sink.is_empty() {
            Some(format!("{sink}.monitor"))
        } else {
            None
        }
    }

    #[cfg(target_os = "linux")]
    async fn linux_default_audio_mic(&self) -> Option<String> {
        if !self.bin_exists("pactl").await {
            return None;
        }
        let (ok, out, _) = self
            .run_cmd(
                "pactl",
                &["get-default-source"],
                None,
                Duration::from_secs(2),
            )
            .await
            .ok()?;
        let src = out.trim();
        if ok && !src.is_empty() && !src.ends_with(".monitor") {
            Some(src.to_string())
        } else {
            None
        }
    }

    #[cfg(target_os = "linux")]
    pub(super) async fn linux_audio_backends(&self) -> Vec<&'static str> {
        let mut out = Vec::new();
        for b in ["ffmpeg", "pw-record", "parec", "pactl"] {
            if self.bin_exists(b).await {
                out.push(b);
            }
        }
        out
    }

    #[cfg(not(target_os = "linux"))]
    pub(super) async fn non_linux_audio_backends(&self) -> Vec<&'static str> {
        let mut out = Vec::new();
        if self.bin_exists("ffmpeg").await {
            out.push("ffmpeg");
        }
        out
    }

    async fn capture_audio_file(
        &self,
        source: ListenSource,
        duration_secs: f64,
        format: AudioFormat,
        out_path: &Path,
        cancel: &CancellationToken,
    ) -> Result<&'static str, MusedError> {
        let out_str = out_path.display().to_string();
        let dur_str = format!("{duration_secs:.2}");
        let hard_timeout = Duration::from_secs_f64((duration_secs + 8.0).max(10.0));

        #[cfg(target_os = "linux")]
        {
            let monitor = self
                .linux_default_audio_monitor()
                .await
                .unwrap_or_else(|| "@DEFAULT_MONITOR@".to_string());
            let mic = self
                .linux_default_audio_mic()
                .await
                .unwrap_or_else(|| "@DEFAULT_SOURCE@".to_string());

            if self.bin_exists("ffmpeg").await {
                let mut args: Vec<String> = vec!["-y".into(), "-loglevel".into(), "error".into()];
                match source {
                    ListenSource::System => {
                        args.extend(["-f".into(), "pulse".into(), "-i".into(), monitor.clone()]);
                    }
                    ListenSource::Mic => {
                        args.extend(["-f".into(), "pulse".into(), "-i".into(), mic.clone()]);
                    }
                    ListenSource::Both => {
                        args.extend([
                            "-f".into(),
                            "pulse".into(),
                            "-i".into(),
                            monitor.clone(),
                            "-f".into(),
                            "pulse".into(),
                            "-i".into(),
                            mic.clone(),
                            "-filter_complex".into(),
                            "amix=inputs=2:duration=shortest".into(),
                        ]);
                    }
                }
                args.extend([
                    "-t".into(),
                    dur_str.clone(),
                    "-ac".into(),
                    "1".into(),
                    "-ar".into(),
                    "16000".into(),
                ]);
                match format {
                    AudioFormat::Wav => args.extend(["-c:a".into(), "pcm_s16le".into()]),
                    AudioFormat::Ogg => {
                        args.extend(["-c:a".into(), "libopus".into(), "-b:a".into(), "32k".into()])
                    }
                    AudioFormat::Mp3 => args.extend([
                        "-c:a".into(),
                        "libmp3lame".into(),
                        "-b:a".into(),
                        "48k".into(),
                    ]),
                }
                args.push(out_str.clone());

                let arg_refs: Vec<&str> = args.iter().map(String::as_str).collect();
                let res = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return Err(MusedError::Validation("Cancelled".into())),
                    r = self.run_cmd("ffmpeg", &arg_refs, None, hard_timeout) => r,
                }
                .map_err(MusedError::Validation)?;
                if res.0 && out_path.is_file() {
                    return Ok("ffmpeg-pulse");
                }
                // If ffmpeg failed only on codec (e.g. missing libopus/libmp3lame), return clear error.
                if format != AudioFormat::Wav || source == ListenSource::Both {
                    return Err(MusedError::Validation(format!(
                        "ffmpeg audio capture failed: {}",
                        res.2.trim()
                    )));
                }
            }

            // Pure PipeWire / PulseAudio WAV fallback (zero ffmpeg needed).
            if format != AudioFormat::Wav {
                return Err(MusedError::Validation(format!(
                    "Format '{}' requires `ffmpeg`. Install `ffmpeg` or use `format=\"wav\"`.",
                    format.ext()
                )));
            }
            if source == ListenSource::Both {
                return Err(MusedError::Validation(
                    "`source=\"both\"` requires `ffmpeg` to mix system + mic audio.".into(),
                ));
            }
            let device = match source {
                ListenSource::System => monitor,
                ListenSource::Mic => mic,
                ListenSource::Both => unreachable!(),
            };
            let (prog, prog_args): (&str, Vec<String>) = if self.bin_exists("parec").await {
                (
                    "parec",
                    vec![
                        format!("--device={device}"),
                        "--rate=16000".into(),
                        "--channels=1".into(),
                        "--format=s16le".into(),
                        "--file-format=wav".into(),
                        out_str.clone(),
                    ],
                )
            } else if self.bin_exists("pw-record").await {
                (
                    "pw-record",
                    vec![
                        format!("--target={device}"),
                        "--rate=16000".into(),
                        "--channels=1".into(),
                        "--format=s16".into(),
                        out_str.clone(),
                    ],
                )
            } else {
                return Err(MusedError::Validation(
                    "No Linux audio recorder found. Install `ffmpeg`, `pulseaudio-utils` (`parec`), or `pipewire-bin` (`pw-record`).".into(),
                ));
            };

            let env_map = self.desktop_env().await;
            let mut cmd = Command::new(prog);
            cmd.args(&prog_args)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .envs(&env_map);
            let mut child = cmd
                .spawn()
                .map_err(|e| MusedError::Validation(format!("Failed spawning `{prog}`: {e}")))?;

            let cancelled = tokio::select! {
                biased;
                _ = cancel.cancelled() => true,
                _ = tokio::time::sleep(Duration::from_secs_f64(duration_secs)) => false,
            };
            // Send SIGINT first so parec/pw-record flushes the WAV header cleanly.
            if let Some(pid) = child.id() {
                unsafe {
                    libc::kill(pid as libc::pid_t, libc::SIGINT);
                }
            }
            let _ = tokio::time::timeout(Duration::from_secs(2), child.wait()).await;
            let _ = child.kill().await;
            if cancelled {
                return Err(MusedError::Validation("Cancelled".into()));
            }
            if out_path.is_file() {
                return Ok(if prog == "parec" {
                    "parec"
                } else {
                    "pw-record"
                });
            }
            Err(MusedError::Validation(format!(
                "`{prog}` did not produce an audio file for `{device}`."
            )))
        }

        #[cfg(target_os = "macos")]
        {
            if !self.bin_exists("ffmpeg").await {
                return Err(MusedError::Validation(
                    "Install `ffmpeg` (`brew install ffmpeg`) to use `desktop.listen` on macOS."
                        .into(),
                ));
            }
            if source == ListenSource::System || source == ListenSource::Both {
                return Err(MusedError::Validation(
                    "System loopback audio on macOS requires a virtual loopback device (e.g. BlackHole). Use `source=\"mic\"` or route system audio to BlackHole."
                        .into(),
                ));
            }
            let mut args: Vec<String> = vec![
                "-y".into(),
                "-loglevel".into(),
                "error".into(),
                "-f".into(),
                "avfoundation".into(),
                "-i".into(),
                ":0".into(),
                "-t".into(),
                dur_str.clone(),
                "-ac".into(),
                "1".into(),
                "-ar".into(),
                "16000".into(),
            ];
            match format {
                AudioFormat::Wav => args.extend(["-c:a".into(), "pcm_s16le".into()]),
                AudioFormat::Ogg => {
                    args.extend(["-c:a".into(), "libopus".into(), "-b:a".into(), "32k".into()])
                }
                AudioFormat::Mp3 => args.extend([
                    "-c:a".into(),
                    "libmp3lame".into(),
                    "-b:a".into(),
                    "64k".into(),
                ]),
            }
            args.push(out_str.clone());
            let arg_refs: Vec<&str> = args.iter().map(String::as_str).collect();
            let res = tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(MusedError::Validation("Cancelled".into())),
                r = self.run_cmd("ffmpeg", &arg_refs, None, hard_timeout) => r,
            }
            .map_err(MusedError::Validation)?;
            if res.0 && out_path.is_file() {
                return Ok("ffmpeg-avfoundation");
            }
            Err(MusedError::Validation(format!(
                "macOS audio capture failed: {}. Check Microphone permission.",
                res.2.trim()
            )))
        }

        #[cfg(target_os = "windows")]
        {
            let _ = (source, format, dur_str, hard_timeout, out_str, cancel);
            if !self.bin_exists("ffmpeg").await {
                return Err(MusedError::Validation(
                    "Install `ffmpeg` on PATH to use `desktop.listen` on Windows.".into(),
                ));
            }
            Err(MusedError::Validation(
                "Windows `desktop.listen` requires selecting a dshow/WASAPI audio device name; configure an audio MCP or pass a device in a future release."
                    .into(),
            ))
        }
    }

    pub(super) async fn tool_listen(
        &self,
        args: &Value,
        cancel: CancellationToken,
    ) -> Result<McpCallOutput, MusedError> {
        let source = ListenSource::parse(args.get("source").and_then(|v| v.as_str()))?;
        let format = AudioFormat::parse(args.get("format").and_then(|v| v.as_str()))?;
        let duration_secs = parse_f64_forgiving(args.get("duration_secs"))
            .or_else(|| parse_f64_forgiving(args.get("seconds")))
            .unwrap_or(DEFAULT_LISTEN_DURATION_SECS)
            .clamp(MIN_LISTEN_DURATION_SECS, MAX_LISTEN_DURATION_SECS);
        let stop_on_silence = parse_bool_forgiving(args.get("stop_on_silence"), false);

        let started = Instant::now();
        let tmp_dir = self.scratch_dir()?;
        let out_path = tmp_dir.join(format!("listen.{}", format.ext()));

        let backend = match self
            .capture_audio_file(source, duration_secs, format, &out_path, &cancel)
            .await
        {
            Ok(b) => b,
            Err(e) => {
                let _ = std::fs::remove_dir_all(&tmp_dir);
                return Err(e);
            }
        };

        let mut bytes = std::fs::read(&out_path).map_err(|e| {
            let _ = std::fs::remove_dir_all(&tmp_dir);
            MusedError::Validation(format!("Failed reading captured audio: {e}"))
        })?;
        let _ = std::fs::remove_dir_all(&tmp_dir);

        if bytes.is_empty() {
            return Err(MusedError::Validation(
                "Captured audio file was empty.".into(),
            ));
        }

        let mut trimmed_note = "";
        if format == AudioFormat::Wav && stop_on_silence {
            if let Some(trimmed) = trim_wav_trailing_silence(&bytes) {
                if trimmed.len() < bytes.len() {
                    bytes = trimmed;
                    trimmed_note = " (trailing silence trimmed)";
                }
            }
        }

        let stats = if format == AudioFormat::Wav {
            analyze_wav_pcm16(&bytes)
        } else {
            None
        };
        let elapsed_ms = started.elapsed().as_millis();
        let kb = bytes.len().div_ceil(1024);
        let b64 = base64_encode(&bytes);

        let summary = if let Some(st) = stats {
            format!(
                "Captured {} audio via {backend}{trimmed_note}: {} ({} KB, {}ms, {} Hz mono, peak {:.1} dBFS, rms {:.1} dBFS, {}, listen={}ms).\n\
                 When an `[Attached audio: <path>]` line appears below, inspect/listen to that audio file from your VM workspace.",
                source.as_str(),
                format.mime_type(),
                kb,
                st.duration_ms,
                st.sample_rate,
                st.peak_dbfs,
                st.rms_dbfs,
                if st.is_silent {
                    "silent"
                } else {
                    "audio detected"
                },
                elapsed_ms,
            )
        } else {
            format!(
                "Captured {} audio via {backend}: {} ({} KB, requested {:.1}s, listen={}ms).\n\
                 When an `[Attached audio: <path>]` line appears below, inspect/listen to that audio file from your VM workspace.",
                source.as_str(),
                format.mime_type(),
                kb,
                duration_secs,
                elapsed_ms,
            )
        };

        Ok(McpCallOutput {
            text: summary,
            is_error: false,
            media: vec![McpToolMedia {
                kind: "audio".to_string(),
                mime_type: format.mime_type().to_string(),
                data_base64: std::sync::Arc::from(b64),
            }],
        })
    }
}
