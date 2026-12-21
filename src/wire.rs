//! One JSON object per line over the private coordinator / worker pipes.
//! Ranges are inclusive. Progress is cumulative within a single request.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Request {
    /// Release an active range, or acknowledge the race with its completion.
    Yield,
    /// Offer the remaining suffix of an active pooled range to another worker.
    /// A terminal response implicitly rejects any unacknowledged split.
    Split,
    Probe {
        url: String,
    },
    Benchmark {
        url: String,
        seconds: u32,
    },
    Range {
        url: String,
        start: u64,
        end: u64,
        size: u64,
        validator: String,
        /// Discard idle HTTP connections for this one recovery attempt.
        #[serde(default)]
        fresh_client: bool,
    },
    Whole {
        url: String,
        size: Option<u64>,
    },
}

impl Request {
    /// Only these commands are allowed a writable file from the daemon.
    pub fn needs_output(&self) -> bool {
        matches!(self, Self::Range { .. } | Self::Whole { .. })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Response {
    /// No further writes for the interrupted request are possible.
    Yielded,
    /// Reduced length from the original range start. Zero means rejected.
    /// Once sent, no write from this request can reach the released suffix.
    Split {
        keep: u64,
    },
    /// The complete, validated probe body. Bounded to 16 KiB before encoding.
    Tiny {
        hex: String,
    },
    Meta {
        size: Option<u64>,
        validator: Option<String>,
        ranges: bool,
    },
    Progress {
        bytes: u64,
        /// The worker validated both Content-Range and an exact body length.
        #[serde(default)]
        bounded: bool,
    },
    Done {
        bytes: u64,
    },
    Error {
        message: String,
        retryable: bool,
    },
}
