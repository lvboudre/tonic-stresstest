pub mod traffic {
    tonic::include_proto!("traffic");
}

pub const MIN_ALLOWED_CHUNK_SIZE: usize = 500;
pub const MAX_ALLOWED_CHUNK_SIZE: usize = 11 * 1024 * 1024;
pub const DEFAULT_MEAN_CHUNK_SIZE: usize = 1024;

pub fn parse_byte_size(value: &str) -> Result<usize, String> {
    let normalized = value.trim().to_ascii_lowercase().replace('_', "");
    if normalized.is_empty() {
        return Err("size cannot be empty".to_string());
    }

    let (number, multiplier) = if let Some(v) = normalized.strip_suffix("gib") {
        (v, 1024_f64 * 1024_f64 * 1024_f64)
    } else if let Some(v) = normalized.strip_suffix("mib") {
        (v, 1024_f64 * 1024_f64)
    } else if let Some(v) = normalized.strip_suffix("kib") {
        (v, 1024_f64)
    } else if let Some(v) = normalized.strip_suffix("gb") {
        (v, 1_000_000_000_f64)
    } else if let Some(v) = normalized.strip_suffix("mb") {
        (v, 1_000_000_f64)
    } else if let Some(v) = normalized.strip_suffix("kb") {
        (v, 1_000_f64)
    } else if let Some(v) = normalized.strip_suffix("b") {
        (v, 1_f64)
    } else {
        (normalized.as_str(), 1_f64)
    };

    let parsed = number
        .trim()
        .parse::<f64>()
        .map_err(|_| "invalid numeric size value".to_string())?;

    if !parsed.is_finite() || parsed <= 0.0 {
        return Err("size must be a positive number".to_string());
    }

    let bytes = (parsed * multiplier).round() as usize;
    if bytes == 0 {
        return Err("size must resolve to at least 1 byte".to_string());
    }

    Ok(bytes)
}

pub fn format_bps_human(bps: f64) -> String {
    let abs = bps.abs();
    if abs >= 1_000_000_000_000.0 {
        format!("{:.2} tbps", bps / 1_000_000_000_000.0)
    } else if abs >= 1_000_000_000.0 {
        format!("{:.2} gbps", bps / 1_000_000_000.0)
    } else if abs >= 1_000_000.0 {
        format!("{:.2} mbps", bps / 1_000_000.0)
    } else if abs >= 1_000.0 {
        format!("{:.2} kbps", bps / 1_000.0)
    } else {
        format!("{:.2} bps", bps)
    }
}
