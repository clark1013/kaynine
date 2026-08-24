use serde::{Deserialize, Serialize};
use std::fmt;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TokenMeasurementSource {
    ExactProvider,
    ExactLocal,
    UsageCalibrated,
    Heuristic,
}

impl fmt::Display for TokenMeasurementSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = match self {
            TokenMeasurementSource::ExactProvider => "exact_provider",
            TokenMeasurementSource::ExactLocal => "exact_local",
            TokenMeasurementSource::UsageCalibrated => "usage_calibrated",
            TokenMeasurementSource::Heuristic => "heuristic",
        };
        f.write_str(s)
    }
}

impl std::error::Error for TokenMeasurementSource {}
