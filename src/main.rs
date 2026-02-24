use std::{
    collections::HashMap,
    net::SocketAddr,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use clap::{Parser, ValueEnum};
use indicatif::{ProgressBar, ProgressStyle};
use tokio_stream::Stream;
use tonic::{
    Request, Response, Status,
    codec::CompressionEncoding,
    transport::Server,
};
use tonic_stresstest::traffic::traffic_generator_server::{TrafficGenerator, TrafficGeneratorServer};
use tonic_stresstest::traffic::{StreamRequest, TrafficChunk};
use tonic_stresstest::{
    MAX_ALLOWED_CHUNK_SIZE, MIN_ALLOWED_CHUNK_SIZE, format_bps_human, parse_byte_size,
};

#[derive(Parser, Debug, Clone)]
#[command(author, version, about = "Random traffic tonic server")]
struct Cli {
    #[arg(long, default_value_t = 9090)]
    port: u16,

    #[arg(long, default_value = "100mbps", value_parser = parse_bps)]
    rate_bps: u64,

    #[arg(long, default_value = "500b", value_parser = parse_chunk_size_arg)]
    chunk_min: u32,

    #[arg(long, default_value = "11mib", value_parser = parse_chunk_size_arg)]
    chunk_max: u32,

    #[arg(long, default_value = "1kib", value_parser = parse_chunk_size_arg)]
    chunk_mean: u32,

    #[arg(long, default_value = "fixed")]
    chunk_mode: ChunkModeArg,

    #[arg(long, default_value = "4kib", value_parser = parse_chunk_size_arg)]
    fixed_chunk_size: u32,

    #[arg(long, default_value = "capped")]
    bandwidth_mode: BandwidthModeArg,

    #[arg(long, value_parser = parse_target_mps)]
    target_mps: Option<f64>,
}

#[derive(Debug, Clone)]
struct ServerConfig {
    rate_bps: u64,
    bandwidth_mode: BandwidthMode,
    target_mps: Option<f64>,
    chunk_mode: ChunkMode,
    default_chunk_min: usize,
    default_chunk_max: usize,
    default_chunk_mean: usize,
    fixed_chunk_size: usize,
}

#[derive(Debug, Clone)]
struct TrafficService {
    cfg: ServerConfig,
    metrics: Arc<ServerMetrics>,
    per_connection: Arc<tokio::sync::Mutex<HashMap<SocketAddr, Arc<ConnectionState>>>>,
}

#[derive(Copy, Clone, Debug, ValueEnum)]
enum ChunkModeArg {
    Variable,
    Fixed,
}

#[derive(Copy, Clone, Debug)]
enum ChunkMode {
    Variable,
    Fixed,
}

#[derive(Copy, Clone, Debug, ValueEnum)]
enum BandwidthModeArg {
    Capped,
    Saturate,
}

#[derive(Copy, Clone, Debug)]
enum BandwidthMode {
    Capped,
    Saturate,
}

#[derive(Copy, Clone, Debug)]
struct ExponentialSampler {
    min: usize,
    max: usize,
    t: f64,
}

#[derive(Debug, Default)]
struct ServerMetrics {
    active_subscriptions: AtomicUsize,
    active_sent_bytes: AtomicU64,
    total_sent_bytes: AtomicU64,
    total_sent_messages: AtomicU64,
}

#[derive(Debug)]
struct StreamMetricsGuard {
    metrics: Arc<ServerMetrics>,
    stream_sent_bytes: u64,
}

impl StreamMetricsGuard {
    fn new(metrics: Arc<ServerMetrics>) -> Self {
        metrics.active_subscriptions.fetch_add(1, Ordering::Relaxed);
        Self {
            metrics,
            stream_sent_bytes: 0,
        }
    }

    fn on_chunk_sent(&mut self, chunk_size: usize) {
        let bytes = chunk_size as u64;
        self.stream_sent_bytes = self.stream_sent_bytes.saturating_add(bytes);
        self.metrics.active_sent_bytes.fetch_add(bytes, Ordering::Relaxed);
        self.metrics.total_sent_bytes.fetch_add(bytes, Ordering::Relaxed);
        self.metrics.total_sent_messages.fetch_add(1, Ordering::Relaxed);
    }
}

impl Drop for StreamMetricsGuard {
    fn drop(&mut self) {
        self.metrics
            .active_sent_bytes
            .fetch_sub(self.stream_sent_bytes, Ordering::Relaxed);
        self.metrics.active_subscriptions.fetch_sub(1, Ordering::Relaxed);
    }
}

#[derive(Debug, Default)]
struct ConnectionState {
    active_subscriptions: AtomicUsize,
}

#[derive(Debug)]
struct ConnectionGuard {
    state: Arc<ConnectionState>,
}

impl Drop for ConnectionGuard {
    fn drop(&mut self) {
        self.state.active_subscriptions.fetch_sub(1, Ordering::Relaxed);
    }
}

#[tonic::async_trait]
impl TrafficGenerator for TrafficService {
    type StreamRandomStream = Pin<Box<dyn Stream<Item = Result<TrafficChunk, Status>> + Send + 'static>>;

    async fn stream_random(
        &self,
        request: Request<StreamRequest>,
    ) -> Result<Response<Self::StreamRandomStream>, Status> {
        let remote_addr = request.remote_addr();
        let req = request.into_inner();

        let min_chunk_size = if req.min_chunk_size == 0 {
            self.cfg.default_chunk_min
        } else {
            req.min_chunk_size as usize
        };
        let max_chunk_size = if req.max_chunk_size == 0 {
            self.cfg.default_chunk_max
        } else {
            req.max_chunk_size as usize
        };
        let target_mean_chunk_size = if req.target_mean_chunk_size == 0 {
            self.cfg.default_chunk_mean
        } else {
            req.target_mean_chunk_size as usize
        };

        validate_absolute_chunk_bounds(min_chunk_size, max_chunk_size)
            .map_err(Status::invalid_argument)?;

        let sampler = if matches!(self.cfg.chunk_mode, ChunkMode::Variable) {
            Some(
                build_exponential_sampler(min_chunk_size, max_chunk_size, target_mean_chunk_size)
                    .map_err(Status::invalid_argument)?,
            )
        } else {
            None
        };

        let interval = Duration::from_millis(req.interval_ms as u64);
        let max_messages = req.max_messages;
        let bytes_per_second = (self.cfg.rate_bps / 8).max(1) as f64;
        let bandwidth_mode = self.cfg.bandwidth_mode;
        let target_mps = self.cfg.target_mps;
        let chunk_mode = self.cfg.chunk_mode;
        let fixed_chunk_size = self.cfg.fixed_chunk_size;
        let pace_by_bps = matches!(bandwidth_mode, BandwidthMode::Capped) && target_mps.is_none();
        let metrics = Arc::clone(&self.metrics);

        let connection_state = if let Some(addr) = remote_addr {
            let mut map = self.per_connection.lock().await;
            Some(
                map.entry(addr)
                    .or_insert_with(|| Arc::new(ConnectionState::default()))
                    .clone(),
            )
        } else {
            None
        };
        let connection_guard = connection_state.as_ref().map(|state| {
            state.active_subscriptions.fetch_add(1, Ordering::Relaxed);
            ConnectionGuard {
                state: Arc::clone(state),
            }
        });

        let stream = async_stream::try_stream! {
            let mut sent_count = 0u64;
            let mut sent_bytes = 0u128;
            let mut prng_state = seed();
            let mut metrics_guard = StreamMetricsGuard::new(metrics);
            let _connection_guard = connection_guard;
            let start = Instant::now();
            let mut next_interval_tick = start;

            loop {
                if max_messages > 0 && sent_count >= max_messages {
                    break;
                }

                let active_on_connection = connection_state
                    .as_ref()
                    .map(|state| state.active_subscriptions.load(Ordering::Relaxed).max(1))
                    .unwrap_or(1);

                if matches!(bandwidth_mode, BandwidthMode::Capped) && !interval.is_zero() {
                    next_interval_tick += interval;
                    let now = Instant::now();
                    if next_interval_tick > now {
                        tokio::time::sleep(next_interval_tick - now).await;
                    }
                }

                if matches!(bandwidth_mode, BandwidthMode::Capped) {
                    if let Some(mps) = target_mps {
                        let next_message_index = sent_count + 1;
                        let per_stream_mps = mps / active_on_connection as f64;
                        let ideal_elapsed = Duration::from_secs_f64(next_message_index as f64 / per_stream_mps);
                        if let Some(target) = start.checked_add(ideal_elapsed) {
                            let now = Instant::now();
                            if target > now {
                                tokio::time::sleep(target - now).await;
                            }
                        }
                    }
                }

                let chunk_size = if matches!(bandwidth_mode, BandwidthMode::Saturate)
                    || matches!(chunk_mode, ChunkMode::Fixed)
                {
                    fixed_chunk_size
                } else {
                    sample_chunk_size(&mut prng_state, sampler.expect("sampler exists in variable mode"))
                };

                let next_total = sent_bytes + chunk_size as u128;
                if pace_by_bps {
                    let per_stream_bps = bytes_per_second / active_on_connection as f64;
                    let ideal_elapsed = Duration::from_nanos(
                        ((next_total as f64 * 1_000_000_000_f64) / per_stream_bps)
                            .min(u64::MAX as f64) as u64,
                    );

                    if let Some(target) = start.checked_add(ideal_elapsed) {
                        let now = Instant::now();
                        if target > now {
                            tokio::time::sleep(target - now).await;
                        }
                    }
                }

                sent_count += 1;
                sent_bytes = next_total;
                metrics_guard.on_chunk_sent(chunk_size);

                let mut payload = vec![0_u8; chunk_size];
                fill_random(&mut payload, &mut prng_state);

                let sent_unix_ms = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as u64;

                yield TrafficChunk {
                    sequence: sent_count,
                    sent_unix_ms,
                    payload,
                };
            }
        };

        Ok(Response::new(Box::pin(stream) as Self::StreamRandomStream))
    }
}

fn parse_bps(value: &str) -> Result<u64, String> {
    let normalized = value.trim().to_ascii_lowercase().replace('_', "");
    let (number, multiplier) = if let Some(v) = normalized.strip_suffix("tbps") {
        (v, 1_000_000_000_000_f64)
    } else if let Some(v) = normalized.strip_suffix("gbps") {
        (v, 1_000_000_000_f64)
    } else if let Some(v) = normalized.strip_suffix("mbps") {
        (v, 1_000_000_f64)
    } else if let Some(v) = normalized.strip_suffix("kbps") {
        (v, 1_000_f64)
    } else if let Some(v) = normalized.strip_suffix("bps") {
        (v, 1_f64)
    } else {
        return Err("rate must end with bps/kbps/mbps/gbps/tbps (e.g. 100mbps)".to_string());
    };

    let parsed = number
        .trim()
        .parse::<f64>()
        .map_err(|_| "invalid numeric rate value".to_string())?;

    if !parsed.is_finite() || parsed <= 0.0 {
        return Err("rate must be a positive number".to_string());
    }

    let bps = (parsed * multiplier).round() as u64;
    if bps == 0 {
        return Err("rate must resolve to at least 1 bps".to_string());
    }

    Ok(bps)
}

fn parse_target_mps(value: &str) -> Result<f64, String> {
    let parsed = value
        .trim()
        .parse::<f64>()
        .map_err(|_| "invalid target-mps value".to_string())?;

    if !parsed.is_finite() || parsed <= 0.0 {
        return Err("target-mps must be a positive number".to_string());
    }

    Ok(parsed)
}

fn parse_chunk_size_arg(value: &str) -> Result<u32, String> {
    let parsed = parse_byte_size(value)?;
    u32::try_from(parsed).map_err(|_| "chunk size exceeds u32 range".to_string())
}

fn validate_absolute_chunk_bounds(min_chunk_size: usize, max_chunk_size: usize) -> Result<(), String> {
    if min_chunk_size < MIN_ALLOWED_CHUNK_SIZE {
        return Err(format!(
            "min chunk size must be >= {} bytes",
            MIN_ALLOWED_CHUNK_SIZE
        ));
    }

    if max_chunk_size > MAX_ALLOWED_CHUNK_SIZE {
        return Err(format!(
            "max chunk size must be <= {} bytes (11MiB)",
            MAX_ALLOWED_CHUNK_SIZE
        ));
    }

    if min_chunk_size > max_chunk_size {
        return Err("min chunk size must be <= max chunk size".to_string());
    }

    Ok(())
}

fn build_exponential_sampler(min: usize, max: usize, mean: usize) -> Result<ExponentialSampler, String> {
    if mean < min || mean > max {
        return Err("mean chunk size must be within [chunk-min, chunk-max]".to_string());
    }

    if min == max {
        return Ok(ExponentialSampler { min, max, t: 0.0 });
    }

    let width = (max - min) as f64;
    let normalized_mean = (mean - min) as f64 / width;
    let t = solve_t_for_normalized_mean(normalized_mean)?;

    Ok(ExponentialSampler { min, max, t })
}

fn solve_t_for_normalized_mean(target: f64) -> Result<f64, String> {
    let eps = 1e-9;

    if !(0.0..=1.0).contains(&target) {
        return Err("normalized mean must be between 0 and 1".to_string());
    }

    if (target - 0.5).abs() <= eps {
        return Ok(0.0);
    }

    let (mut lo, mut hi) = if target < 0.5 { (0.0, 60.0) } else { (-60.0, 0.0) };

    for _ in 0..100 {
        let mid = (lo + hi) * 0.5;
        let expected = expected_normalized_mean(mid);
        if expected > target {
            lo = mid;
        } else {
            hi = mid;
        }
    }

    Ok((lo + hi) * 0.5)
}

fn expected_normalized_mean(t: f64) -> f64 {
    if t.abs() < 1e-6 {
        0.5 - t / 12.0
    } else {
        (1.0 / t) - (1.0 / (t.exp() - 1.0))
    }
}

fn sample_chunk_size(state: &mut u64, sampler: ExponentialSampler) -> usize {
    if sampler.min == sampler.max {
        return sampler.min;
    }

    let u = next_f64(state);
    let width = (sampler.max - sampler.min) as f64;
    let y = if sampler.t.abs() < 1e-9 {
        u
    } else {
        let one_minus_exp = 1.0 - (-sampler.t).exp();
        let inner = 1.0 - (u * one_minus_exp);
        -inner.ln() / sampler.t
    };

    let sampled = sampler.min as f64 + (y * width);
    sampled.round().clamp(sampler.min as f64, sampler.max as f64) as usize
}

fn next_u64(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

fn next_f64(state: &mut u64) -> f64 {
    let bits = next_u64(state) >> 11;
    bits as f64 / ((1_u64 << 53) as f64)
}

fn seed() -> u64 {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64;

    if nanos == 0 {
        0x9E37_79B9_7F4A_7C15
    } else {
        nanos
    }
}

fn fill_random(buf: &mut [u8], state: &mut u64) {
    for chunk in buf.chunks_mut(8) {
        let bytes = next_u64(state).to_le_bytes();
        let len = chunk.len();
        chunk.copy_from_slice(&bytes[..len]);
    }
}

fn format_bytes_human(bytes: u64) -> String {
    const KIB: f64 = 1024.0;
    const MIB: f64 = 1024.0 * 1024.0;
    const GIB: f64 = 1024.0 * 1024.0 * 1024.0;
    const TIB: f64 = 1024.0 * 1024.0 * 1024.0 * 1024.0;
    let b = bytes as f64;

    if b >= TIB {
        format!("{:.2} TiB", b / TIB)
    } else if b >= GIB {
        format!("{:.2} GiB", b / GIB)
    } else if b >= MIB {
        format!("{:.2} MiB", b / MIB)
    } else if b >= KIB {
        format!("{:.2} KiB", b / KIB)
    } else {
        format!("{bytes} B")
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();

    let bandwidth_mode = match cli.bandwidth_mode {
        BandwidthModeArg::Capped => BandwidthMode::Capped,
        BandwidthModeArg::Saturate => BandwidthMode::Saturate,
    };

    let chunk_mode = match cli.chunk_mode {
        ChunkModeArg::Variable => ChunkMode::Variable,
        ChunkModeArg::Fixed => ChunkMode::Fixed,
    };

    let default_chunk_min = cli.chunk_min as usize;
    let default_chunk_max = cli.chunk_max as usize;
    let default_chunk_mean = cli.chunk_mean as usize;
    let mut fixed_chunk_size = cli.fixed_chunk_size as usize;
    let target_mps = cli.target_mps;

    validate_absolute_chunk_bounds(default_chunk_min, default_chunk_max)
        .map_err(|msg| std::io::Error::new(std::io::ErrorKind::InvalidInput, msg))?;

    if matches!(bandwidth_mode, BandwidthMode::Saturate) && target_mps.is_some() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "--target-mps requires --bandwidth-mode capped",
        )
        .into());
    }

    if let Some(mps) = target_mps.filter(|_| matches!(chunk_mode, ChunkMode::Fixed)) {
        let derived = (cli.rate_bps as f64 / (mps * 8.0)).round() as usize;
        validate_absolute_chunk_bounds(derived, derived)
            .map_err(|msg| std::io::Error::new(std::io::ErrorKind::InvalidInput, msg))?;
        fixed_chunk_size = derived;
    }

    if matches!(chunk_mode, ChunkMode::Variable) {
        build_exponential_sampler(default_chunk_min, default_chunk_max, default_chunk_mean)
            .map_err(|msg| std::io::Error::new(std::io::ErrorKind::InvalidInput, msg))?;
    }

    validate_absolute_chunk_bounds(fixed_chunk_size, fixed_chunk_size)
        .map_err(|msg| std::io::Error::new(std::io::ErrorKind::InvalidInput, msg))?;

    let addr: SocketAddr = format!("0.0.0.0:{}", cli.port).parse()?;
    let cfg = ServerConfig {
        rate_bps: cli.rate_bps,
        bandwidth_mode,
        target_mps,
        chunk_mode,
        default_chunk_min,
        default_chunk_max,
        default_chunk_mean,
        fixed_chunk_size,
    };
    let metrics = Arc::new(ServerMetrics::default());
    let per_connection = Arc::new(tokio::sync::Mutex::new(HashMap::new()));

    let svc = TrafficGeneratorServer::new(TrafficService {
        cfg: cfg.clone(),
        metrics: Arc::clone(&metrics),
        per_connection: Arc::clone(&per_connection),
    })
        .accept_compressed(CompressionEncoding::Zstd)
        .send_compressed(CompressionEncoding::Zstd);

    match cfg.bandwidth_mode {
        BandwidthMode::Saturate => println!(
            "Traffic gRPC server listening on {addr} with bandwidth_mode=saturate, fixed_chunk_size={} bytes",
            cfg.fixed_chunk_size,
        ),
        BandwidthMode::Capped => match cfg.chunk_mode {
            ChunkMode::Variable => println!(
                "Traffic gRPC server listening on {addr} with bandwidth_mode=capped, rate={} ({}), target_mps={:?}, mode=variable, chunk_min={} chunk_max={} chunk_mean={} (with target_mps, pacing follows messages/sec; rate is informational)",
                cfg.rate_bps,
                format_bps_human(cfg.rate_bps as f64),
                cfg.target_mps,
                cfg.default_chunk_min,
                cfg.default_chunk_max,
                cfg.default_chunk_mean,
            ),
            ChunkMode::Fixed => println!(
                "Traffic gRPC server listening on {addr} with bandwidth_mode=capped, rate={} ({}), target_mps={:?}, mode=fixed, chunk_size={} bytes",
                cfg.rate_bps,
                format_bps_human(cfg.rate_bps as f64),
                cfg.target_mps,
                cfg.fixed_chunk_size,
            ),
        },
    }

    let metrics_bar = ProgressBar::new_spinner();
    metrics_bar.set_style(
        ProgressStyle::with_template("{spinner:.green} {msg}")
            .expect("valid progress style template"),
    );
    metrics_bar.enable_steady_tick(Duration::from_millis(120));
    metrics_bar.set_message("server_metrics waiting_for_first_sample...");

    tokio::spawn(async move {
        let metrics_bar = metrics_bar.clone();
        let mut interval = tokio::time::interval(Duration::from_secs(1));
        let mut previous_total_sent_bytes = metrics.total_sent_bytes.load(Ordering::Relaxed);
        let mut previous_total_sent_messages = metrics.total_sent_messages.load(Ordering::Relaxed);
        let mut previous_tick = Instant::now();
        loop {
            interval.tick().await;
            let now = Instant::now();
            let active_subscriptions = metrics.active_subscriptions.load(Ordering::Relaxed);
            let active_sent_bytes = metrics.active_sent_bytes.load(Ordering::Relaxed);
            let total_sent_bytes = metrics.total_sent_bytes.load(Ordering::Relaxed);
            let total_sent_messages = metrics.total_sent_messages.load(Ordering::Relaxed);
            let delta_bytes = total_sent_bytes.saturating_sub(previous_total_sent_bytes);
            let delta_messages = total_sent_messages.saturating_sub(previous_total_sent_messages);
            let elapsed_secs = now.duration_since(previous_tick).as_secs_f64();
            let active_sent_bps = if elapsed_secs > 0.0 {
                (delta_bytes as f64 * 8.0) / elapsed_secs
            } else {
                0.0
            };
            let messages_per_sec = if elapsed_secs > 0.0 {
                (delta_messages as f64) / elapsed_secs
            } else {
                0.0
            };
            let total_sent_mb = total_sent_bytes as f64 / 1_000_000.0;
            let total_sent_gb = total_sent_bytes as f64 / 1_000_000_000.0;

            previous_total_sent_bytes = total_sent_bytes;
            previous_total_sent_messages = total_sent_messages;
            previous_tick = now;

            let metrics_line = format!(
                "server_metrics\nactive_subscriptions: {}\nactive_sent_rate: {}\nmessages_per_sec: {:.2}\ntotal_sent_mb: {:.2}\ntotal_sent_gb: {:.4}\nactive_sent: {}\ntotal_sent: {}",
                active_subscriptions,
                format_bps_human(active_sent_bps),
                messages_per_sec,
                total_sent_mb,
                total_sent_gb,
                format_bytes_human(active_sent_bytes),
                format_bytes_human(total_sent_bytes),
            );
            metrics_bar.set_message(metrics_line);
        }
    });

    Server::builder()
        .http2_adaptive_window(Some(true))
        .initial_connection_window_size(2 * 1024 * 1024)
        .initial_stream_window_size(1 * 1024 * 1024)
        .add_service(svc)
        .serve(addr)
        .await?;

    Ok(())
}
