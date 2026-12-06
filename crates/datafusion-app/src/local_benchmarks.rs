// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! [`ExecutionContext`]: DataFusion based execution context for running SQL queries

use std::time::Duration;

/// Duration summary statistics
#[derive(Debug)]
pub struct DurationsSummary {
    pub min: Duration,
    pub max: Duration,
    pub mean: Duration,
    pub median: Duration,
    pub percent_of_total: f64,
}

impl DurationsSummary {
    pub fn to_csv_fields(&self) -> String {
        format!(
            "{},{},{},{},{:.2}",
            self.min.as_millis(),
            self.max.as_millis(),
            self.mean.as_millis(),
            self.median.as_millis(),
            self.percent_of_total,
        )
    }
}

impl std::fmt::Display for DurationsSummary {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        writeln!(f, "Min: {:?}", self.min)?;
        writeln!(f, "Max: {:?}", self.max)?;
        writeln!(f, "Median: {:?}", self.median)?;
        writeln!(f, "Mean: {:?} ({:.2}%)", self.mean, self.percent_of_total)
    }
}

/// Median and population standard deviation for benchmark durations.
#[derive(Debug, Clone, Copy)]
pub struct ComparisonDuration {
    pub median: Duration,
    pub stddev: Duration,
}

impl ComparisonDuration {
    pub fn from_samples(samples: &[Duration]) -> Self {
        if samples.is_empty() {
            return Self {
                median: Duration::ZERO,
                stddev: Duration::ZERO,
            };
        }
        let mut sorted = samples.to_vec();
        sorted.sort();
        let mean = samples.iter().map(Duration::as_secs_f64).sum::<f64>() / samples.len() as f64;
        let variance = samples
            .iter()
            .map(|d| (d.as_secs_f64() - mean).powi(2))
            .sum::<f64>()
            / samples.len() as f64;
        Self {
            median: sorted[sorted.len() / 2],
            stddev: Duration::from_secs_f64(variance.sqrt()),
        }
    }
}

/// Timing components for one benchmark query.
#[derive(Debug)]
pub struct ComparisonStats {
    pub runs: usize,
    pub mode: BenchmarkMode,
    pub components: Vec<ComparisonDuration>,
    pub rows_match: bool,
}

/// Benchmark execution mode
#[derive(Debug, Default, Clone, Copy, PartialEq)]
pub enum BenchmarkMode {
    #[default]
    Serial,
    Concurrent(usize), // number of concurrent tasks
}

impl std::fmt::Display for BenchmarkMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            BenchmarkMode::Serial => write!(f, "serial"),
            BenchmarkMode::Concurrent(n) => write!(f, "concurrent({})", n),
        }
    }
}

/// Contains stats for all runs of a benchmarked query and provides methods for aggregating
#[derive(Debug, Default)]
pub struct LocalBenchmarkStats {
    query: String,
    runs: usize,
    mode: BenchmarkMode,
    rows: Vec<usize>,
    logical_planning_durations: Vec<Duration>,
    physical_planning_durations: Vec<Duration>,
    execution_durations: Vec<Duration>,
    total_durations: Vec<Duration>,
}

impl LocalBenchmarkStats {
    pub fn new(
        query: String,
        rows: Vec<usize>,
        mode: BenchmarkMode,
        logical_planning_durations: Vec<Duration>,
        physical_planning_durations: Vec<Duration>,
        execution_durations: Vec<Duration>,
        total_durations: Vec<Duration>,
    ) -> Self {
        let runs = logical_planning_durations.len();
        Self {
            query,
            runs,
            mode,
            rows,
            logical_planning_durations,
            physical_planning_durations,
            execution_durations,
            total_durations,
        }
    }

    fn summarize(&self, durations: &[Duration]) -> DurationsSummary {
        if durations.is_empty() {
            return DurationsSummary {
                min: Duration::from_secs(0),
                max: Duration::from_secs(0),
                mean: Duration::from_secs(0),
                median: Duration::from_secs(0),
                percent_of_total: 0.0,
            };
        }
        let mut sorted = durations.to_vec();
        sorted.sort();
        let len = sorted.len();
        let min = *sorted.first().unwrap();
        let max = *sorted.last().unwrap();
        let mean = sorted.iter().sum::<Duration>() / len as u32;
        let median = sorted[len / 2];
        let this_total = durations.iter().map(|d| d.as_nanos()).sum::<u128>();
        let total_duration = self
            .total_durations
            .iter()
            .map(|d| d.as_nanos())
            .sum::<u128>();
        let percent_of_total = (this_total as f64 / total_duration as f64) * 100.0;
        DurationsSummary {
            min,
            max,
            mean,
            median,
            percent_of_total,
        }
    }

    pub fn comparison_stats(&self) -> ComparisonStats {
        ComparisonStats {
            runs: self.runs,
            mode: self.mode,
            components: [
                &self.logical_planning_durations,
                &self.physical_planning_durations,
                &self.execution_durations,
                &self.total_durations,
            ]
            .iter()
            .map(|samples| ComparisonDuration::from_samples(samples))
            .collect(),
            rows_match: is_all_same(&self.rows),
        }
    }

    pub fn to_summary_csv_row(&self) -> String {
        let mut csv = String::new();
        let logical_planning_summary = self.summarize(&self.logical_planning_durations);
        let physical_planning_summary = self.summarize(&self.physical_planning_durations);
        let execution_summary = self.summarize(&self.execution_durations);
        let total_summary = self.summarize(&self.total_durations);

        csv.push_str(&self.query);
        csv.push(',');
        csv.push_str(&self.runs.to_string());
        csv.push(',');
        csv.push_str(logical_planning_summary.to_csv_fields().as_str());
        csv.push(',');
        csv.push_str(physical_planning_summary.to_csv_fields().as_str());
        csv.push(',');
        csv.push_str(execution_summary.to_csv_fields().as_str());
        csv.push(',');
        csv.push_str(total_summary.to_csv_fields().as_str());
        csv.push(',');
        csv.push_str(&self.mode.to_string());
        csv
    }
}

pub(crate) fn is_all_same(arr: &[usize]) -> bool {
    arr.iter().min() == arr.iter().max()
}

impl std::fmt::Display for LocalBenchmarkStats {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        writeln!(f)?;
        writeln!(f, "----------------------------")?;
        writeln!(f, "Benchmark Stats ({} runs, {})", self.runs, self.mode)?;
        writeln!(f, "----------------------------")?;
        writeln!(f, "{}", self.query)?;
        writeln!(f, "----------------------------")?;
        if is_all_same(&self.rows) {
            writeln!(f, "Row counts match across runs")?;
        } else {
            writeln!(f, "\x1b[31mRow counts differ across runs\x1b[0m")?;
        }
        writeln!(f, "----------------------------")?;
        writeln!(f)?;

        let logical_planning_summary = self.summarize(&self.logical_planning_durations);
        writeln!(f, "Logical Planning")?;
        writeln!(f, "{}", logical_planning_summary)?;

        let physical_planning_summary = self.summarize(&self.physical_planning_durations);
        writeln!(f, "Physical Planning")?;
        writeln!(f, "{}", physical_planning_summary)?;

        let execution_summary = self.summarize(&self.execution_durations);
        writeln!(f, "Execution")?;
        writeln!(f, "{}", execution_summary)?;

        let total_summary = self.summarize(&self.total_durations);
        writeln!(f, "Total")?;
        writeln!(f, "{}", total_summary)
    }
}

/// Trait for reporting progress during benchmark execution
pub trait BenchmarkProgressReporter: Send + Sync {
    /// Called after each iteration completes
    fn on_iteration_complete(&self, completed: usize, total: usize, last_duration: Duration);

    /// Called when benchmark completes
    fn finish(&self);
}

#[cfg(test)]
mod comparison_tests {
    use super::*;

    #[test]
    fn comparison_duration_uses_population_standard_deviation() {
        let samples = [1, 2, 3].map(Duration::from_millis);
        let result = ComparisonDuration::from_samples(&samples);
        assert_eq!(result.median, Duration::from_millis(2));
        assert!((result.stddev.as_secs_f64() - 0.0008164966).abs() < 0.00000001);
    }
}
