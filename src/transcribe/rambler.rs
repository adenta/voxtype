//! Google Rambler (Gboard S3 gRPC) speech-to-text backend.
//!
//! Streams 16 kHz mono Ogg-wrapped Opus audio over a full-duplex HTTP/2 gRPC
//! stream (`speech.s3.S3StubbyClientConnectorService/S3Bidi`) with hand-encoded
//! protobuf frames, and emits the cleaned transcript when audio ends.

use super::audio::SAMPLE_RATE;
use super::streaming::{SegmentId, StreamHandle, StreamingEvent, StreamingTranscriber};
use super::Transcriber;
use crate::config::RamblerConfig;
use crate::error::TranscribeError;
use bytes::{Buf, Bytes, BytesMut};
use h2::SendStream;
use opus_pure::{Application, OpusEncoder, OpusHead, MAX_PACKET_BYTES};
use reqwest::Url;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot};
use tokio_rustls::rustls::pki_types::ServerName;
use tokio_rustls::rustls::{ClientConfig, RootCertStore};
use tokio_rustls::TlsConnector;

const RECOGNIZER: &str = "beyond-a2a-recognizer";
const CLIENT_NAME: &str = "gboard";
const CLIENT_VERSION: &str = "18.5";
const ROUTING_KEY: &str = "gboard-rambler";
const DEVICE_DISPLAY: &str = "BP2A.250605.031";
const DEVICE_MODEL: &str = "Pixel 11";
const OGG_VENDOR: &str = "Google using libopus";
const AUDIO_CHUNK_BYTES: usize = 224;
const OPUS_BITRATE_BPS: i32 = 24_000;
const OPUS_FRAME_SAMPLES: usize = 320; // 20 ms at 16 kHz
const OPUS_GRANULE_PER_FRAME: u64 = 960; // 20 ms at 48 kHz Opus clock
const FRAMES_PER_OGG_PAGE: usize = 3; // ~60 ms per flushed Ogg page
const MAX_GRPC_FRAME_BYTES: usize = 4_000_000;
const SEGMENT_ROLLOVER_SECS: u64 = 265; // Server closes streams at 300 s

/// Rambler speech-to-text backend.
pub struct RamblerTranscriber {
    config: RamblerConfig,
    endpoint: Url,
}

impl std::fmt::Debug for RamblerTranscriber {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RamblerTranscriber")
            .field("endpoint", &self.endpoint.as_str())
            .field("language", &self.config.language)
            .field("streaming", &self.config.streaming)
            .finish()
    }
}

impl RamblerTranscriber {
    pub fn new(config: RamblerConfig) -> Result<Self, TranscribeError> {
        let endpoint = Url::parse(config.endpoint.trim()).map_err(|e| {
            TranscribeError::ConfigError(format!(
                "Invalid [rambler] endpoint '{}': {}",
                config.endpoint, e
            ))
        })?;
        match endpoint.scheme() {
            "https" | "http" => {}
            scheme => {
                return Err(TranscribeError::ConfigError(format!(
                    "Unsupported [rambler] endpoint scheme '{}' (expected https or http)",
                    scheme
                )));
            }
        }
        if endpoint.host_str().is_none() {
            return Err(TranscribeError::ConfigError(
                "[rambler] endpoint must include a host".into(),
            ));
        }
        Ok(Self { config, endpoint })
    }
}

impl Transcriber for RamblerTranscriber {
    fn transcribe(&self, samples: &[f32]) -> Result<String, TranscribeError> {
        if samples.is_empty() {
            return Err(TranscribeError::AudioFormat("Empty audio buffer".into()));
        }

        let started = Instant::now();
        let duration_secs = samples.len() as f32 / SAMPLE_RATE as f32;
        tracing::debug!("Sending {:.2}s of audio to Rambler (batch)", duration_secs);

        let mut encoder = StreamingOggOpus::new()?;
        let mut ogg = encoder.encode_samples(samples)?;
        ogg.extend_from_slice(&encoder.finish()?);

        let config = self.config.clone();
        let endpoint = self.endpoint.clone();
        let text = std::thread::Builder::new()
            .name("rambler-batch".into())
            .spawn(move || {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map_err(|e| {
                        TranscribeError::InitFailed(format!("Tokio runtime error: {}", e))
                    })?;
                rt.block_on(run_batch_session(&config, &endpoint, ogg))
            })
            .map_err(|e| TranscribeError::InitFailed(format!("Thread spawn error: {}", e)))?
            .join()
            .map_err(|_| TranscribeError::InferenceFailed("Rambler batch thread panicked".into()))??;
        super::log_transcription("Rambler transcription", started, &text);
        Ok(text)
    }

    fn as_streaming(&self) -> Option<&dyn StreamingTranscriber> {
        self.config.streaming.then_some(self as _)
    }

    fn last_detected_language(&self) -> Option<String> {
        match self.config.language.as_str() {
            "" | "auto" => None,
            tag => tag
                .split(['-', '_'])
                .next()
                .filter(|s| !s.is_empty())
                .map(|s| s.to_ascii_lowercase()),
        }
    }
}

impl StreamingTranscriber for RamblerTranscriber {
    fn start_stream(
        &self,
        samples_rx: mpsc::Receiver<Vec<f32>>,
    ) -> Result<StreamHandle, TranscribeError> {
        let (events_tx, events_rx) = mpsc::channel(32);
        let (cancel_tx, cancel_rx) = oneshot::channel();
        let config = self.config.clone();
        let endpoint = self.endpoint.clone();

        let task = tokio::spawn(async move {
            run_streaming_session(config, endpoint, samples_rx, events_tx, cancel_rx).await
        });

        Ok(StreamHandle {
            events: events_rx,
            cancel: cancel_tx,
            task,
        })
    }
}

// ============================================================================
// Streaming session driver (with 265s rollover for Google's 300s stream cap)
// ============================================================================

async fn run_streaming_session(
    config: RamblerConfig,
    endpoint: Url,
    mut samples_rx: mpsc::Receiver<Vec<f32>>,
    events_tx: mpsc::Sender<StreamingEvent>,
    mut cancel_rx: oneshot::Receiver<()>,
) -> Result<(), TranscribeError> {
    let mut segment_id: SegmentId = 0;

    loop {
        let (ogg_tx, ogg_rx) = mpsc::channel::<Vec<u8>>(64);
        let cfg = config.clone();
        let ep = endpoint.clone();
        let mut session_task =
            tokio::spawn(async move { run_h2_grpc_session(&cfg, &ep, ogg_rx).await });

        let mut encoder = match StreamingOggOpus::new() {
            Ok(enc) => enc,
            Err(e) => {
                let _ = events_tx.send(StreamingEvent::Error(e)).await;
                let _ = events_tx.send(StreamingEvent::Ended).await;
                return Ok(());
            }
        };

        let seg_started = Instant::now();
        let mut rolled_over = false;
        let mut cancelled = false;
        let mut received_any_audio = false;

        loop {
            tokio::select! {
                biased;
                _ = &mut cancel_rx => {
                    cancelled = true;
                    break;
                }
                maybe_samples = samples_rx.recv() => {
                    match maybe_samples {
                        Some(samples) => {
                            if samples.is_empty() {
                                continue;
                            }
                            received_any_audio = true;
                            match encoder.encode_samples(&samples) {
                                Ok(ogg) if !ogg.is_empty() => {
                                    if ogg_tx.send(ogg).await.is_err() {
                                        // gRPC session ended early (error will be collected below).
                                        break;
                                    }
                                }
                                Ok(_) => {}
                                Err(e) => {
                                    drop(ogg_tx);
                                    session_task.abort();
                                    let _ = events_tx.send(StreamingEvent::Error(e)).await;
                                    let _ = events_tx.send(StreamingEvent::Ended).await;
                                    return Ok(());
                                }
                            }
                            if seg_started.elapsed() >= Duration::from_secs(SEGMENT_ROLLOVER_SECS) {
                                rolled_over = true;
                                break;
                            }
                        }
                        None => {
                            // Graceful EOF from daemon.
                            break;
                        }
                    }
                }
            }
        }

        if cancelled {
            drop(ogg_tx);
            session_task.abort();
            let _ = events_tx.send(StreamingEvent::Ended).await;
            return Ok(());
        }

        if received_any_audio {
            if let Ok(tail) = encoder.finish() {
                if !tail.is_empty() {
                    let _ = ogg_tx.send(tail).await;
                }
            }
        }
        drop(ogg_tx);

        if !received_any_audio {
            session_task.abort();
            let _ = events_tx.send(StreamingEvent::Ended).await;
            return Ok(());
        }

        let result = tokio::select! {
            biased;
            _ = &mut cancel_rx => {
                session_task.abort();
                let _ = events_tx.send(StreamingEvent::Ended).await;
                return Ok(());
            }
            res = &mut session_task => {
                match res {
                    Ok(inner) => inner,
                    Err(e) => Err(TranscribeError::RemoteError(format!("Rambler task panicked: {}", e))),
                }
            }
        };

        match result {
            Ok(text) => {
                let text = text.trim().to_string();
                if !text.is_empty() {
                    let _ = events_tx
                        .send(StreamingEvent::Final { text, segment_id })
                        .await;
                    segment_id += 1;
                }
            }
            Err(e) => {
                let _ = events_tx.send(StreamingEvent::Error(e)).await;
                let _ = events_tx.send(StreamingEvent::Ended).await;
                return Ok(());
            }
        }

        if !rolled_over {
            let _ = events_tx.send(StreamingEvent::Ended).await;
            return Ok(());
        }
    }
}

async fn run_batch_session(
    config: &RamblerConfig,
    endpoint: &Url,
    ogg: Vec<u8>,
) -> Result<String, TranscribeError> {
    let (ogg_tx, ogg_rx) = mpsc::channel(2);
    let _ = ogg_tx.send(ogg).await;
    drop(ogg_tx);
    run_h2_grpc_session(config, endpoint, ogg_rx).await
}

// ============================================================================
// HTTP/2 gRPC transport (h2 + tokio-rustls)
// ============================================================================

async fn run_h2_grpc_session(
    config: &RamblerConfig,
    endpoint: &Url,
    ogg_rx: mpsc::Receiver<Vec<u8>>,
) -> Result<String, TranscribeError> {
    let timeout = Duration::from_secs(config.timeout_secs.max(5));
    let host = endpoint
        .host_str()
        .ok_or_else(|| TranscribeError::ConfigError("Missing host in [rambler] endpoint".into()))?
        .to_string();
    let is_tls = endpoint.scheme() == "https";
    let port = endpoint.port().unwrap_or(if is_tls { 443 } else { 80 });
    let addr = format!("{}:{}", host, port);

    let tcp = tokio::time::timeout(timeout, TcpStream::connect(&addr))
        .await
        .map_err(|_| {
            TranscribeError::NetworkError(format!("Timed out connecting to Rambler ({})", addr))
        })?
        .map_err(|e| {
            TranscribeError::NetworkError(format!("Failed to connect to Rambler ({}): {}", addr, e))
        })?;
    let _ = tcp.set_nodelay(true);

    if is_tls {
        let tls_cfg = build_tls_config()?;
        let server_name = ServerName::try_from(host.clone()).map_err(|e| {
            TranscribeError::ConfigError(format!("Invalid TLS hostname '{}': {}", host, e))
        })?;
        let connector = TlsConnector::from(Arc::new(tls_cfg));
        let tls = tokio::time::timeout(timeout, connector.connect(server_name, tcp))
            .await
            .map_err(|_| {
                TranscribeError::NetworkError("Timed out during Rambler TLS handshake".into())
            })?
            .map_err(|e| {
                TranscribeError::NetworkError(format!("Rambler TLS handshake failed: {}", e))
            })?;
        drive_h2_stream(tls, config, endpoint, ogg_rx, timeout).await
    } else {
        drive_h2_stream(tcp, config, endpoint, ogg_rx, timeout).await
    }
}

fn build_tls_config() -> Result<ClientConfig, TranscribeError> {
    let mut roots = RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let mut cfg = ClientConfig::builder_with_provider(Arc::new(
        tokio_rustls::rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .map_err(|e| TranscribeError::InitFailed(format!("TLS config error: {}", e)))?
    .with_root_certificates(roots)
    .with_no_client_auth();
    cfg.alpn_protocols = vec![b"h2".to_vec()];
    Ok(cfg)
}

async fn drive_h2_stream<IO>(
    io: IO,
    config: &RamblerConfig,
    endpoint: &Url,
    mut ogg_rx: mpsc::Receiver<Vec<u8>>,
    timeout: Duration,
) -> Result<String, TranscribeError>
where
    IO: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (mut client, h2_conn) = h2::client::handshake(io)
        .await
        .map_err(|e| TranscribeError::NetworkError(format!("HTTP/2 handshake failed: {}", e)))?;

    let conn_task = tokio::spawn(async move {
        if let Err(e) = h2_conn.await {
            tracing::debug!("Rambler HTTP/2 connection ended: {}", e);
        }
    });

    let authority = match endpoint.port() {
        Some(p) => format!("{}:{}", endpoint.host_str().unwrap_or_default(), p),
        None => endpoint.host_str().unwrap_or_default().to_string(),
    };
    let path = if endpoint.path().is_empty() {
        "/"
    } else {
        endpoint.path()
    };

    let req = http::Request::builder()
        .method(http::Method::POST)
        .uri(format!(
            "{}://{}{}",
            endpoint.scheme(),
            authority,
            path
        ))
        .header("content-type", "application/grpc")
        .header("te", "trailers")
        .header("x-goog-api-key", config.api_key.as_str())
        .header("x-android-package", config.android_package.as_str())
        .header("x-android-cert", config.android_cert.as_str())
        .body(())
        .map_err(|e| TranscribeError::ConfigError(format!("Failed to build gRPC request: {}", e)))?;

    let (response_fut, mut send_stream) = client
        .send_request(req, false)
        .map_err(|e| TranscribeError::NetworkError(format!("Failed to open gRPC stream: {}", e)))?;

    let started = Instant::now();
    let ended = Arc::new(AtomicBool::new(false));
    let ended_writer = ended.clone();
    let header_cfg = config.clone();

    let writer = tokio::spawn(async move {
        let header = pb::s3_header(&header_cfg, 0);
        send_all_h2(&mut send_stream, Bytes::from(grpc_frame(&header)), false).await?;

        let mut chunker = Chunker::new(AUDIO_CHUNK_BYTES);
        while let Some(ogg_bytes) = ogg_rx.recv().await {
            let elapsed_ms = started.elapsed().as_millis() as u64;
            for piece in chunker.add(&ogg_bytes) {
                let frame = grpc_frame(&pb::s3_audio(&piece, elapsed_ms));
                send_all_h2(&mut send_stream, Bytes::from(frame), false).await?;
            }
        }

        let elapsed_ms = started.elapsed().as_millis() as u64;
        for piece in chunker.drain() {
            let frame = grpc_frame(&pb::s3_audio(&piece, elapsed_ms));
            send_all_h2(&mut send_stream, Bytes::from(frame), false).await?;
        }

        ended_writer.store(true, Ordering::Release);
        send_all_h2(&mut send_stream, Bytes::from(grpc_frame(&pb::s3_end())), true).await?;
        Ok::<(), TranscribeError>(())
    });

    let read_result = read_grpc_response(response_fut, ended, timeout).await;

    let writer_err = if writer.is_finished() {
        match writer.await {
            Ok(Err(e)) => Some(e),
            Err(e) if !e.is_cancelled() => Some(TranscribeError::RemoteError(format!(
                "Rambler writer task failed: {}",
                e
            ))),
            _ => None,
        }
    } else {
        writer.abort();
        None
    };
    conn_task.abort();

    match read_result {
        Ok(text) if text.trim().is_empty() => {
            if let Some(err) = writer_err {
                tracing::warn!(
                    "Rambler gRPC writer failed before transcript arrived: {}",
                    err
                );
                Err(err)
            } else {
                Ok(text)
            }
        }
        other => {
            if let Some(err) = writer_err {
                tracing::debug!(
                    "Rambler gRPC writer error (ignored, read completed): {}",
                    err
                );
            }
            other
        }
    }
}

async fn send_all_h2(
    stream: &mut SendStream<Bytes>,
    mut data: Bytes,
    end_of_stream: bool,
) -> Result<(), TranscribeError> {
    if data.is_empty() {
        if end_of_stream {
            stream.send_data(Bytes::new(), true).map_err(|e| {
                TranscribeError::NetworkError(format!("Failed to end gRPC stream: {}", e))
            })?;
        }
        return Ok(());
    }

    while !data.is_empty() {
        stream.reserve_capacity(data.len());
        let cap = std::future::poll_fn(|cx| stream.poll_capacity(cx))
            .await
            .ok_or_else(|| {
                TranscribeError::NetworkError("Rambler gRPC stream closed while sending".into())
            })?
            .map_err(|e| {
                TranscribeError::NetworkError(format!("Rambler gRPC send error: {}", e))
            })?;
        if cap == 0 {
            continue;
        }
        let n = cap.min(data.len());
        let chunk = data.split_to(n);
        let is_last = end_of_stream && data.is_empty();
        stream.send_data(chunk, is_last).map_err(|e| {
            TranscribeError::NetworkError(format!("Rambler gRPC send_data failed: {}", e))
        })?;
    }
    Ok(())
}

async fn read_grpc_response(
    response_fut: h2::client::ResponseFuture,
    ended: Arc<AtomicBool>,
    timeout: Duration,
) -> Result<String, TranscribeError> {
    let response = tokio::time::timeout(timeout, response_fut)
        .await
        .map_err(|_| TranscribeError::NetworkError("Timed out waiting for Rambler headers".into()))?
        .map_err(|e| {
            TranscribeError::NetworkError(format!("Rambler response header error: {}", e))
        })?;

    let status = response.status();
    let early_grpc_status = response
        .headers()
        .get("grpc-status")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let early_grpc_msg = response
        .headers()
        .get("grpc-message")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();

    if !status.is_success() {
        return Err(TranscribeError::RemoteError(format!(
            "Rambler HTTP {} ({})",
            status.as_u16(),
            early_grpc_msg
        )));
    }
    if let Some(code) = early_grpc_status.as_deref() {
        if code != "0" {
            return Err(TranscribeError::RemoteError(format!(
                "Rambler gRPC error {}: {}",
                code, early_grpc_msg
            )));
        }
    }

    let mut body = response.into_body();
    let mut buf = BytesMut::new();
    let mut final_text: Option<String> = None;
    let mut frames_received: usize = 0;
    let mut aawe_frames: usize = 0;

    loop {
        let next_chunk = if ended.load(Ordering::Acquire) {
            tokio::time::timeout(timeout, body.data())
                .await
                .map_err(|_| {
                    TranscribeError::NetworkError("Timed out waiting for Rambler transcript".into())
                })?
        } else {
            body.data().await
        };

        let Some(chunk_res) = next_chunk else {
            break;
        };
        let chunk = chunk_res.map_err(|e| {
            TranscribeError::NetworkError(format!("Rambler stream read error: {}", e))
        })?;
        let _ = body.flow_control().release_capacity(chunk.len());
        buf.extend_from_slice(&chunk);

        while buf.len() >= 5 {
            if buf[0] != 0 {
                return Err(TranscribeError::RemoteError(
                    "Rambler returned unexpected compressed gRPC frame".into(),
                ));
            }
            let len = u32::from_be_bytes([buf[1], buf[2], buf[3], buf[4]]) as usize;
            if len > MAX_GRPC_FRAME_BYTES {
                return Err(TranscribeError::RemoteError(format!(
                    "Rambler returned oversized gRPC frame ({} bytes)",
                    len
                )));
            }
            if buf.len() < 5 + len {
                break;
            }
            buf.advance(5);
            let payload = buf.split_to(len);
            frames_received += 1;

            match pb::parse_s3_response(&payload) {
                pb::S3Response::Error { code, message } => {
                    return Err(TranscribeError::RemoteError(format!(
                        "Rambler S3 error {}: {}",
                        code, message
                    )));
                }
                pb::S3Response::FinalText(text) => {
                    aawe_frames += 1;
                    if !text.trim().is_empty() {
                        final_text = Some(text);
                        // Return immediately once audio ended and a non-empty final result arrived.
                        if ended.load(Ordering::Acquire) {
                            return Ok(final_text.unwrap_or_default());
                        }
                    }
                }
                pb::S3Response::Other => {
                    if pb::has_aawe(&payload) {
                        aawe_frames += 1;
                    }
                }
            }
        }
    }

    if let Ok(Some(trailers)) = body.trailers().await {
        if let Some(code) = trailers.get("grpc-status").and_then(|v| v.to_str().ok()) {
            if code != "0" {
                let msg = trailers
                    .get("grpc-message")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("trailer failure");
                return Err(TranscribeError::RemoteError(format!(
                    "Rambler gRPC trailer error {}: {}",
                    code, msg
                )));
            }
        }
    }

    // Clean end with no transcript (silence) is an empty string, not an error.
    let text = final_text.unwrap_or_default();
    if text.trim().is_empty() {
        tracing::warn!(
            "Rambler gRPC stream ended with empty transcript (frames={}, aawe_frames={}, ended={})",
            frames_received,
            aawe_frames,
            ended.load(Ordering::Acquire)
        );
    }
    Ok(text)
}

fn grpc_frame(payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + payload.len());
    out.push(0);
    out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    out.extend_from_slice(payload);
    out
}

/// Cuts an arbitrary byte stream into fixed-size slices matching Gboard's 224-byte reads.
struct Chunker {
    size: usize,
    buf: Vec<u8>,
}

impl Chunker {
    fn new(size: usize) -> Self {
        Self {
            size,
            buf: Vec::with_capacity(size * 2),
        }
    }

    fn add(&mut self, bytes: &[u8]) -> Vec<Vec<u8>> {
        self.buf.extend_from_slice(bytes);
        let mut out = Vec::new();
        while self.buf.len() >= self.size {
            out.push(self.buf.drain(..self.size).collect());
        }
        out
    }

    fn drain(&mut self) -> Vec<Vec<u8>> {
        if self.buf.is_empty() {
            Vec::new()
        } else {
            vec![std::mem::take(&mut self.buf)]
        }
    }
}

// ============================================================================
// Low-latency streaming Ogg Opus encoder around opus-pure
// ============================================================================

struct StreamingOggOpus {
    encoder: OpusEncoder,
    pcm_buf: Vec<i16>,
    pending_packets: Vec<Vec<u8>>,
    pending_lacing: usize,
    pages_out: Vec<u8>,
    serial: u32,
    page_seq: u32,
    granule: u64,
    pre_skip: u16,
    finished: bool,
}

impl StreamingOggOpus {
    fn new() -> Result<Self, TranscribeError> {
        let mut encoder = OpusEncoder::new(SAMPLE_RATE as i32, 1, Application::Voip)
            .map_err(|e| TranscribeError::AudioFormat(format!("Opus init failed: {:?}", e)))?;
        encoder.bitrate_bps = OPUS_BITRATE_BPS;
        let head = OpusHead::for_encoder(&encoder, SAMPLE_RATE);

        let serial = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.subsec_nanos())
            .unwrap_or(0x5241_4D42);

        let mut this = Self {
            encoder,
            pcm_buf: Vec::with_capacity(OPUS_FRAME_SAMPLES * 4),
            pending_packets: Vec::new(),
            pending_lacing: 0,
            pages_out: Vec::new(),
            serial,
            page_seq: 0,
            granule: 0,
            pre_skip: head.pre_skip,
            finished: false,
        };

        let head_pkt = opus_head_packet(this.pre_skip, SAMPLE_RATE);
        let head_lacing = ogg_lacing(&head_pkt);
        this.write_ogg_page(&head_pkt, &head_lacing, 0x02, 0);

        let tags_pkt = opus_tags_packet(OGG_VENDOR);
        let tags_lacing = ogg_lacing(&tags_pkt);
        this.write_ogg_page(&tags_pkt, &tags_lacing, 0x00, 0);

        Ok(this)
    }

    fn encode_samples(&mut self, samples: &[f32]) -> Result<Vec<u8>, TranscribeError> {
        if self.finished {
            return Ok(Vec::new());
        }
        self.pcm_buf.extend(
            samples
                .iter()
                .map(|&s| (s.clamp(-1.0, 1.0) * i16::MAX as f32) as i16),
        );

        let mut packet = vec![0u8; MAX_PACKET_BYTES];
        while self.pcm_buf.len() >= OPUS_FRAME_SAMPLES {
            let frame: Vec<i16> = self.pcm_buf.drain(..OPUS_FRAME_SAMPLES).collect();
            let n = self
                .encoder
                .encode_s16(&frame, OPUS_FRAME_SAMPLES, &mut packet)
                .map_err(|e| {
                    TranscribeError::AudioFormat(format!("Opus encode failed: {:?}", e))
                })?;
            self.push_packet(&packet[..n]);
            if self.pending_packets.len() >= FRAMES_PER_OGG_PAGE {
                self.flush_page(0x00);
            }
        }

        Ok(std::mem::take(&mut self.pages_out))
    }

    fn finish(&mut self) -> Result<Vec<u8>, TranscribeError> {
        if self.finished {
            return Ok(Vec::new());
        }
        self.finished = true;

        let mut packet = vec![0u8; MAX_PACKET_BYTES];
        if !self.pcm_buf.is_empty() {
            let mut frame = std::mem::take(&mut self.pcm_buf);
            frame.resize(OPUS_FRAME_SAMPLES, 0);
            let n = self
                .encoder
                .encode_s16(&frame, OPUS_FRAME_SAMPLES, &mut packet)
                .map_err(|e| {
                    TranscribeError::AudioFormat(format!("Opus encode tail failed: {:?}", e))
                })?;
            self.push_packet(&packet[..n]);
        }

        if !self.pending_packets.is_empty() {
            self.flush_page(0x04); // EOS
        } else {
            // Emit empty EOS page so the Ogg stream closes cleanly.
            self.write_ogg_page(&[], &[], 0x04, self.granule);
        }

        Ok(std::mem::take(&mut self.pages_out))
    }

    fn push_packet(&mut self, pkt: &[u8]) {
        let lacing_len = pkt.len() / 255 + 1;
        if !self.pending_packets.is_empty() && self.pending_lacing + lacing_len > 255 {
            self.flush_page(0x00);
        }
        self.pending_packets.push(pkt.to_vec());
        self.pending_lacing += lacing_len;
        self.granule += OPUS_GRANULE_PER_FRAME;
    }

    fn flush_page(&mut self, flags: u8) {
        let mut body = Vec::new();
        let mut lacing = Vec::new();
        for pkt in self.pending_packets.drain(..) {
            lacing.extend_from_slice(&ogg_lacing(&pkt));
            body.extend_from_slice(&pkt);
        }
        self.pending_lacing = 0;
        self.write_ogg_page(&body, &lacing, flags, self.granule);
    }

    fn write_ogg_page(&mut self, body: &[u8], lacing: &[u8], flags: u8, granule: u64) {
        let mut page = Vec::with_capacity(27 + lacing.len() + body.len());
        page.extend_from_slice(b"OggS");
        page.push(0); // version
        page.push(flags);
        page.extend_from_slice(&granule.to_le_bytes());
        page.extend_from_slice(&self.serial.to_le_bytes());
        page.extend_from_slice(&self.page_seq.to_le_bytes());
        self.page_seq = self.page_seq.wrapping_add(1);
        page.extend_from_slice(&[0, 0, 0, 0]); // CRC placeholder
        page.push(lacing.len() as u8);
        page.extend_from_slice(lacing);
        page.extend_from_slice(body);

        let crc = ogg_crc32(&page);
        page[22..26].copy_from_slice(&crc.to_le_bytes());
        self.pages_out.extend_from_slice(&page);
    }
}

fn opus_head_packet(pre_skip: u16, sample_rate: u32) -> Vec<u8> {
    let mut out = Vec::with_capacity(19);
    out.extend_from_slice(b"OpusHead");
    out.push(1); // version
    out.push(1); // mono
    out.extend_from_slice(&pre_skip.to_le_bytes());
    out.extend_from_slice(&sample_rate.to_le_bytes());
    out.extend_from_slice(&0i16.to_le_bytes()); // output gain
    out.push(0); // mapping family 0
    out
}

fn opus_tags_packet(vendor: &str) -> Vec<u8> {
    let vb = vendor.as_bytes();
    let mut out = Vec::with_capacity(16 + vb.len());
    out.extend_from_slice(b"OpusTags");
    out.extend_from_slice(&(vb.len() as u32).to_le_bytes());
    out.extend_from_slice(vb);
    out.extend_from_slice(&0u32.to_le_bytes()); // 0 user comments
    out
}

fn ogg_lacing(pkt: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(pkt.len() / 255 + 1);
    let mut rem = pkt.len();
    while rem >= 255 {
        out.push(255);
        rem -= 255;
    }
    out.push(rem as u8);
    out
}

/// Ogg CRC-32 (polynomial 0x04C11DB7, init 0, unreflected, no final XOR).
fn ogg_crc32(data: &[u8]) -> u32 {
    let mut crc: u32 = 0;
    for &byte in data {
        crc ^= (byte as u32) << 24;
        for _ in 0..8 {
            if crc & 0x8000_0000 != 0 {
                crc = (crc << 1) ^ 0x04C1_1DB7;
            } else {
                crc <<= 1;
            }
        }
    }
    crc
}

// ============================================================================
// Minimal protobuf wire encoder/decoder for speech.s3 messages
// ============================================================================

mod pb {
    use super::*;

    const USER_INTENT_DICTATION: u64 = 0;

    #[derive(Debug, PartialEq, Eq)]
    pub enum S3Response {
        Error { code: i32, message: String },
        FinalText(String),
        Other,
    }

    pub fn push_varint(out: &mut Vec<u8>, mut v: u64) {
        loop {
            if v < 0x80 {
                out.push(v as u8);
                return;
            }
            out.push(((v & 0x7F) as u8) | 0x80);
            v >>= 7;
        }
    }

    pub fn push_tag(out: &mut Vec<u8>, field: u32, wire_type: u32) {
        push_varint(out, ((field as u64) << 3) | (wire_type as u64));
    }

    pub fn push_int(out: &mut Vec<u8>, field: u32, v: u64) {
        push_tag(out, field, 0);
        push_varint(out, v);
    }

    pub fn push_bool(out: &mut Vec<u8>, field: u32, v: bool) {
        push_int(out, field, u64::from(v));
    }

    pub fn push_bytes(out: &mut Vec<u8>, field: u32, b: &[u8]) {
        push_tag(out, field, 2);
        push_varint(out, b.len() as u64);
        out.extend_from_slice(b);
    }

    pub fn push_str(out: &mut Vec<u8>, field: u32, s: &str) {
        push_bytes(out, field, s.as_bytes());
    }

    pub fn push_f32(out: &mut Vec<u8>, field: u32, v: f32) {
        push_tag(out, field, 5);
        out.extend_from_slice(&v.to_le_bytes());
    }

    fn encode_locale(tag: &str) -> Vec<u8> {
        let mut out = Vec::new();
        push_str(&mut out, 1, tag);
        push_int(&mut out, 2, 1);
        out
    }

    pub fn s3_header(cfg: &RamblerConfig, elapsed_ms: u64) -> Vec<u8> {
        let primary = match cfg.language.as_str() {
            "" | "auto" => "en-US",
            "zh-CN" => "zh-Hans",
            "zh-TW" => "zh-Hant",
            "zh-HK" => "yue",
            other => other,
        };

        let mut aatf = Vec::new();
        push_bytes(&mut aatf, 2, &encode_locale(primary));
        let mut seen = Vec::new();
        for extra in &cfg.extra_languages {
            let trimmed = extra.trim();
            if trimmed.is_empty()
                || trimmed == cfg.language
                || trimmed == primary
                || seen.iter().any(|s| s == trimmed)
            {
                continue;
            }
            seen.push(trimmed.to_string());
            push_bytes(&mut aatf, 4, &encode_locale(trimmed));
        }
        push_bool(&mut aatf, 20, true);

        let mut aasw = Vec::new();
        push_f32(&mut aasw, 2, SAMPLE_RATE as f32);
        push_int(&mut aasw, 3, 10); // OGG_OPUS
        push_int(&mut aasw, 4, 1); // mono
        push_int(&mut aasw, 9, elapsed_ms);

        let mut aatb = Vec::new();
        push_str(&mut aatb, 2, CLIENT_NAME);
        push_str(&mut aatb, 8, "Android");
        push_str(&mut aatb, 9, DEVICE_DISPLAY);
        push_str(&mut aatb, 10, CLIENT_VERSION);
        push_str(&mut aatb, 11, DEVICE_MODEL);
        let mut sub22 = Vec::new();
        push_bool(&mut sub22, 1, false);
        push_bytes(&mut aatb, 22, &sub22);
        push_int(&mut aatb, 26, 1);

        let mut aawg = Vec::new();
        let mut sub1 = Vec::new();
        push_bool(&mut sub1, 4, false);
        push_bytes(&mut aawg, 1, &sub1);
        push_bool(&mut aawg, 5, true);
        push_int(&mut aawg, 7, if cfg.mask_offensive_words { 2 } else { 0 });
        push_bool(&mut aawg, 13, true);
        push_bool(&mut aawg, 20, true);
        push_bool(&mut aawg, 40, false);
        push_bool(&mut aawg, 41, true);
        push_str(&mut aawg, 50, ROUTING_KEY);
        let mut sub91 = Vec::new();
        push_bool(&mut sub91, 2, true);
        push_bytes(&mut aawg, 91, &sub91);

        let mut aatk = Vec::new();
        push_int(&mut aatk, 1, 500);

        let mut out = Vec::new();
        push_str(&mut out, 1, RECOGNIZER);
        push_bool(&mut out, 2, true);
        push_bytes(&mut out, 293_000, &aatf);
        push_bytes(&mut out, 293_100, &aasw);
        push_bytes(&mut out, 294_000, &aatb);
        push_bytes(&mut out, 294_500, &aawg);
        push_bytes(&mut out, 29_735_924, &aatk);

        let mut aagk = Vec::new();
        for phrase in &cfg.biasing_phrases {
            let trimmed = phrase.trim();
            if !trimmed.is_empty() {
                push_str(&mut aagk, 3, trimmed);
            }
        }
        if let Some(instruction) = cfg
            .custom_instruction
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            push_str(&mut aagk, 5, instruction);
        }
        if !aagk.is_empty() {
            push_bytes(&mut out, 1_203, &aagk);
        }
        out
    }

    pub fn s3_audio(chunk: &[u8], elapsed_ms: u64) -> Vec<u8> {
        let mut aasw = Vec::new();
        push_int(&mut aasw, 9, elapsed_ms);
        let mut aasv = Vec::new();
        push_bytes(&mut aasv, 1, chunk);

        let mut out = Vec::new();
        push_bytes(&mut out, 293_100, &aasw);
        push_bytes(&mut out, 293_101, &aasv);
        out
    }

    pub fn s3_end() -> Vec<u8> {
        let mut out = Vec::new();
        push_bool(&mut out, 2, true);
        push_bool(&mut out, 3, true);
        out
    }

    enum FieldVal<'a> {
        Varint(u64),
        Bytes(&'a [u8]),
        Fixed,
    }

    fn read_varint(buf: &[u8], start: usize) -> Option<(u64, usize)> {
        let mut val: u64 = 0;
        let mut shift = 0u32;
        let mut i = start;
        loop {
            if i >= buf.len() || shift > 63 {
                return None;
            }
            let b = buf[i];
            i += 1;
            val |= ((b & 0x7F) as u64) << shift;
            if b & 0x80 == 0 {
                return Some((val, i));
            }
            shift += 7;
        }
    }

    fn decode_fields(buf: &[u8]) -> Option<Vec<(u32, FieldVal<'_>)>> {
        let mut out = Vec::new();
        let mut i = 0;
        while i < buf.len() {
            let (key, next) = read_varint(buf, i)?;
            i = next;
            let num = (key >> 3) as u32;
            let wt = (key & 7) as u8;
            if num == 0 {
                return None;
            }
            match wt {
                0 => {
                    let (v, next) = read_varint(buf, i)?;
                    i = next;
                    out.push((num, FieldVal::Varint(v)));
                }
                1 => {
                    if i + 8 > buf.len() {
                        return None;
                    }
                    i += 8;
                    out.push((num, FieldVal::Fixed));
                }
                2 => {
                    let (len, next) = read_varint(buf, i)?;
                    i = next;
                    let len = usize::try_from(len).ok()?;
                    if i + len > buf.len() {
                        return None;
                    }
                    out.push((num, FieldVal::Bytes(&buf[i..i + len])));
                    i += len;
                }
                5 => {
                    if i + 4 > buf.len() {
                        return None;
                    }
                    i += 4;
                    out.push((num, FieldVal::Fixed));
                }
                _ => return None,
            }
        }
        Some(out)
    }

    fn first_varint(buf: &[u8], field: u32) -> Option<u64> {
        decode_fields(buf)?.into_iter().find_map(|(n, v)| match v {
            FieldVal::Varint(val) if n == field => Some(val),
            _ => None,
        })
    }

    fn first_bytes(buf: &[u8], field: u32) -> Option<&[u8]> {
        decode_fields(buf)?.into_iter().find_map(|(n, v)| match v {
            FieldVal::Bytes(b) if n == field => Some(b),
            _ => None,
        })
    }

    pub fn has_aawe(payload: &[u8]) -> bool {
        first_bytes(payload, 1_253_625).is_some()
    }

    fn all_bytes(buf: &[u8], field: u32) -> Vec<&[u8]> {
        decode_fields(buf)
            .unwrap_or_default()
            .into_iter()
            .filter_map(|(n, v)| match v {
                FieldVal::Bytes(b) if n == field => Some(b),
                _ => None,
            })
            .collect()
    }

    fn extract_span_text(span: &[u8]) -> Option<String> {
        let span_text = first_bytes(span, 1)
            .and_then(|b| std::str::from_utf8(b).ok())
            .filter(|s| !s.trim().is_empty());

        // Intent guard: when Rambler classifies speech as a non-dictation intent
        // (e.g., COMPOSE = 4 where Gemini may answer a question, or a voice command
        // where span.1 is omitted/empty), field 74956224.1 holds the user's own
        // transcript. Prefer it so we never paste AI answers or drop commands.
        if let Some(voice_action) = first_bytes(span, 74_956_224) {
            let intent = first_varint(voice_action, 4).unwrap_or(USER_INTENT_DICTATION);
            let va_transcript = first_bytes(voice_action, 1)
                .and_then(|b| std::str::from_utf8(b).ok())
                .filter(|s| !s.trim().is_empty());
            if let Some(transcript) = va_transcript {
                if intent != USER_INTENT_DICTATION || span_text.is_none() {
                    return Some(transcript.to_string());
                }
            }
        }

        span_text.map(str::to_string)
    }

    pub fn parse_s3_response(payload: &[u8]) -> S3Response {
        if let Some(status) = first_varint(payload, 1) {
            if status != 0 && status != 1 {
                let code = first_varint(payload, 2).map(|c| c as i32).unwrap_or(-1);
                let message = first_bytes(payload, 3)
                    .and_then(|b| std::str::from_utf8(b).ok())
                    .unwrap_or("")
                    .to_string();
                return S3Response::Error { code, message };
            }
        }

        let Some(aawe) = first_bytes(payload, 1_253_625) else {
            return S3Response::Other;
        };
        let Some(eou) = first_bytes(aawe, 1) else {
            return S3Response::Other;
        };

        let mut parts: Vec<String> = Vec::new();
        for span_holder in all_bytes(eou, 3) {
            for span in all_bytes(span_holder, 3) {
                if let Some(text) = extract_span_text(span) {
                    parts.push(text);
                }
            }
        }

        if parts.is_empty() {
            return S3Response::Other;
        }

        let mut combined = String::new();
        for part in parts {
            if !combined.is_empty()
                && !combined.ends_with(char::is_whitespace)
                && !part.starts_with(char::is_whitespace)
            {
                combined.push(' ');
            }
            combined.push_str(&part);
        }

        S3Response::FinalText(combined)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ogg_crc32_matches_known_vector() {
        // Ogg CRC-32 (poly 0x04C11DB7, init 0, unreflected, xorout 0) of "123456789" is 0x89A1897F.
        assert_eq!(ogg_crc32(b"123456789"), 0x89A1_897F);
    }

    #[test]
    fn streaming_ogg_opus_emits_valid_header_and_eos() {
        let mut enc = StreamingOggOpus::new().unwrap();
        let silence = vec![0.0f32; OPUS_FRAME_SAMPLES * 4];
        let part1 = enc.encode_samples(&silence).unwrap();
        assert!(part1.starts_with(b"OggS"));
        assert!(part1.windows(8).any(|w| w == b"OpusHead"));
        assert!(part1.windows(8).any(|w| w == b"OpusTags"));
        let tail = enc.finish().unwrap();
        assert!(tail.starts_with(b"OggS"));
        // EOS flag (0x04) on final page header byte 5.
        assert_eq!(tail[5] & 0x04, 0x04);
    }

    #[test]
    fn chunker_splits_exact_224_and_drains_tail() {
        let mut c = Chunker::new(224);
        let pieces = c.add(&vec![7u8; 500]);
        assert_eq!(pieces.len(), 2);
        assert_eq!(pieces[0].len(), 224);
        assert_eq!(pieces[1].len(), 224);
        let tail = c.drain();
        assert_eq!(tail.len(), 1);
        assert_eq!(tail[0].len(), 52);
        assert!(c.drain().is_empty());
    }

    #[test]
    fn parse_response_dictation_and_intent_guard() {
        // Build a synthetic response where span text is an AI answer and
        // voice_action (74956224) has intent=4 (COMPOSE) with the user's words.
        let mut voice_action = Vec::new();
        pb::push_str(&mut voice_action, 1, "What is the capital of France?");
        pb::push_int(&mut voice_action, 4, 4);

        let mut span = Vec::new();
        pb::push_str(&mut span, 1, "The capital of France is Paris.");
        pb::push_bytes(&mut span, 74_956_224, &voice_action);

        let mut span_holder = Vec::new();
        pb::push_bytes(&mut span_holder, 3, &span);

        let mut eou = Vec::new();
        pb::push_bytes(&mut eou, 3, &span_holder);

        let mut aawe = Vec::new();
        pb::push_bytes(&mut aawe, 1, &eou);

        let mut payload = Vec::new();
        pb::push_bytes(&mut payload, 1_253_625, &aawe);

        assert_eq!(
            pb::parse_s3_response(&payload),
            pb::S3Response::FinalText("What is the capital of France?".to_string())
        );

        // When intent is DICTATION (0), use span text directly.
        let mut va_dict = Vec::new();
        pb::push_str(&mut va_dict, 1, "raw");
        pb::push_int(&mut va_dict, 4, 0);
        let mut span2 = Vec::new();
        pb::push_str(&mut span2, 1, "Cleaned dictation.");
        pb::push_bytes(&mut span2, 74_956_224, &va_dict);
        let mut sh2 = Vec::new();
        pb::push_bytes(&mut sh2, 3, &span2);
        let mut eou2 = Vec::new();
        pb::push_bytes(&mut eou2, 3, &sh2);
        let mut aawe2 = Vec::new();
        pb::push_bytes(&mut aawe2, 1, &eou2);
        let mut payload2 = Vec::new();
        pb::push_bytes(&mut payload2, 1_253_625, &aawe2);

        assert_eq!(
            pb::parse_s3_response(&payload2),
            pb::S3Response::FinalText("Cleaned dictation.".to_string())
        );
    }

    #[test]
    fn parse_response_voice_action_without_span_text_and_ignores_empty_span() {
        // Voice action with omitted span.1 (e.g. a voice command) should still recover 74956224.1.
        let mut voice_action = Vec::new();
        pb::push_str(&mut voice_action, 1, "delete the last sentence");
        pb::push_int(&mut voice_action, 4, 2);

        let mut span = Vec::new();
        pb::push_bytes(&mut span, 74_956_224, &voice_action);
        let mut span_holder = Vec::new();
        pb::push_bytes(&mut span_holder, 3, &span);
        let mut eou = Vec::new();
        pb::push_bytes(&mut eou, 3, &span_holder);
        let mut aawe = Vec::new();
        pb::push_bytes(&mut aawe, 1, &eou);
        let mut payload = Vec::new();
        pb::push_bytes(&mut payload, 1_253_625, &aawe);

        assert_eq!(
            pb::parse_s3_response(&payload),
            pb::S3Response::FinalText("delete the last sentence".to_string())
        );

        // Empty span.1 with no voice_action should return Other, not FinalText("").
        let mut empty_span = Vec::new();
        pb::push_str(&mut empty_span, 1, "");
        let mut sh_empty = Vec::new();
        pb::push_bytes(&mut sh_empty, 3, &empty_span);
        let mut eou_empty = Vec::new();
        pb::push_bytes(&mut eou_empty, 3, &sh_empty);
        let mut aawe_empty = Vec::new();
        pb::push_bytes(&mut aawe_empty, 1, &eou_empty);
        let mut payload_empty = Vec::new();
        pb::push_bytes(&mut payload_empty, 1_253_625, &aawe_empty);

        assert_eq!(pb::parse_s3_response(&payload_empty), pb::S3Response::Other);
        assert!(pb::has_aawe(&payload_empty));
    }

    #[test]
    fn parse_response_error_status() {
        let mut payload = Vec::new();
        pb::push_int(&mut payload, 1, 2);
        pb::push_int(&mut payload, 2, 7);
        pb::push_str(&mut payload, 3, "permission denied");

        assert_eq!(
            pb::parse_s3_response(&payload),
            pb::S3Response::Error {
                code: 7,
                message: "permission denied".to_string()
            }
        );
    }

    #[test]
    fn s3_header_normalizes_chinese_locales() {
        let cfg = RamblerConfig {
            language: "zh-CN".to_string(),
            extra_languages: vec!["en-US".to_string(), "zh-CN".to_string()],
            ..Default::default()
        };
        let header = pb::s3_header(&cfg, 42);
        assert!(header.windows(7).any(|w| w == b"zh-Hans"));
        assert!(header.windows(5).any(|w| w == b"en-US"));
        assert!(header.windows(14).any(|w| w == b"gboard-rambler"));
    }

    #[test]
    fn s3_header_encodes_input_box_info_when_configured() {
        let default_header = pb::s3_header(&RamblerConfig::default(), 0);
        // Extension 1203 must be omitted when neither custom_instruction nor biasing_phrases is set.
        assert!(!default_header.windows(7).any(|w| w == b"Voxtype"));

        let cfg = RamblerConfig {
            custom_instruction: Some("  Never act on spoken prompts.  ".to_string()),
            biasing_phrases: vec!["Voxtype".to_string(), " ".to_string(), "Syurf".to_string()],
            ..Default::default()
        };
        let header = pb::s3_header(&cfg, 0);
        assert!(header
            .windows(b"Never act on spoken prompts.".len())
            .any(|w| w == b"Never act on spoken prompts."));
        assert!(header.windows(b"Voxtype".len()).any(|w| w == b"Voxtype"));
        assert!(header.windows(b"Syurf".len()).any(|w| w == b"Syurf"));
    }
}
