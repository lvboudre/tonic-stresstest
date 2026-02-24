use std::time::{Duration, Instant};

use clap::Parser;
use tokio_stream::StreamExt;
use tonic::{
    Request,
    codec::CompressionEncoding,
    transport::Channel,
};
use tonic_stresstest::traffic::StreamRequest;
use tonic_stresstest::traffic::traffic_generator_client::TrafficGeneratorClient;
use tonic_stresstest::{
    MAX_ALLOWED_CHUNK_SIZE, MIN_ALLOWED_CHUNK_SIZE, format_bps_human, parse_byte_size,
};

#[derive(Parser, Debug, Clone)]
#[command(author, version, about = "Traffic stream test client")]
struct Cli {
    #[arg(long, default_value = "http://127.0.0.1:9090")]
    target: String,

    #[arg(long, default_value = "500b", value_parser = parse_chunk_size_arg)]
    chunk_min: u32,

    #[arg(long, default_value = "11mib", value_parser = parse_chunk_size_arg)]
    chunk_max: u32,

    #[arg(long, default_value = "1kib", value_parser = parse_chunk_size_arg)]
    chunk_mean: u32,

    #[arg(long, default_value_t = 0)]
    interval_ms: u32,

    #[arg(long, default_value_t = 0)]
    max_messages: u64,

    #[arg(long, default_value_t = 1)]
    report_interval_secs: u64,

    #[arg(long, default_value_t = false)]
    zstd: bool,
}

fn parse_chunk_size_arg(value: &str) -> Result<u32, String> {
    let parsed = parse_byte_size(value)?;
    u32::try_from(parsed).map_err(|_| "chunk size exceeds u32 range".to_string())
}

fn validate_chunk_request(min_chunk_size: usize, max_chunk_size: usize, mean_chunk_size: usize) -> Result<(), String> {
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

    if mean_chunk_size < min_chunk_size || mean_chunk_size > max_chunk_size {
        return Err("mean chunk size must be within [chunk-min, chunk-max]".to_string());
    }

    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();

    let mean_chunk_size = cli.chunk_mean as usize;

    validate_chunk_request(
        cli.chunk_min as usize,
        cli.chunk_max as usize,
        mean_chunk_size,
    )
    .map_err(|msg| std::io::Error::new(std::io::ErrorKind::InvalidInput, msg))?;

    let channel = Channel::from_shared(cli.target.clone())?
        .http2_adaptive_window(true)
        .connect()
        .await?;

    let mut client = TrafficGeneratorClient::new(channel);
    if cli.zstd {
        client = client
            .accept_compressed(CompressionEncoding::Zstd)
            .send_compressed(CompressionEncoding::Zstd);
    }
    let request = Request::new(StreamRequest {
        min_chunk_size: cli.chunk_min,
        max_chunk_size: cli.chunk_max,
        interval_ms: cli.interval_ms,
        max_messages: cli.max_messages,
        target_mean_chunk_size: cli.chunk_mean,
    });

    let mut stream = client.stream_random(request).await?.into_inner();

    let started = Instant::now();
    let mut last_report = started;
    let mut messages = 0_u64;
    let mut bytes = 0_u64;

    while let Some(message) = stream.next().await {
        let chunk = message?;
        messages += 1;
        bytes += chunk.payload.len() as u64;

        let now = Instant::now();
        if now.duration_since(last_report) >= Duration::from_secs(cli.report_interval_secs.max(1)) {
            let elapsed = now.duration_since(started).as_secs_f64();
            let bps = if elapsed > 0.0 {
                (bytes as f64 * 8.0) / elapsed
            } else {
                0.0
            };

            println!(
                "messages={} bytes={} avg_rate={}",
                messages,
                bytes,
                format_bps_human(bps)
            );
            last_report = now;
        }
    }

    let elapsed = started.elapsed().as_secs_f64();
    let bps = if elapsed > 0.0 {
        (bytes as f64 * 8.0) / elapsed
    } else {
        0.0
    };

    println!(
        "stream finished: messages={} bytes={} elapsed={:.2}s avg_rate={}",
        messages,
        bytes,
        elapsed,
        format_bps_human(bps)
    );

    Ok(())
}
