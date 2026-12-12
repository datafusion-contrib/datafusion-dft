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

//! Command line argument parsing: [`DftArgs`]

use crate::config::get_data_dir;
use clap::{Parser, Subcommand, ValueEnum, ValueHint};
use clap_complete::Shell;
use http::{HeaderName, HeaderValue};
#[cfg(any(feature = "http", feature = "flightsql"))]
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

const LONG_ABOUT: &str = "
dft - Batteries-included DataFusion

CLI and interactive SQL REPL tool using Apache DataFusion as the query
execution engine.

dft provides a CLI, an inline SQL REPL, and optional server interfaces with
pre-integrated data sources and formats for querying and analyzing data.

Environment Variables
RUST_LOG { trace | debug | info | error }: Standard rust logging level.  Default is info.
";

#[derive(Clone, Debug, Parser, Default)]
#[command(author, version, about, long_about = LONG_ABOUT)]
pub struct DftArgs {
    #[clap(
        short,
        long,
        num_args = 0..,
        help = "Execute commands from file(s), then exit",
        value_parser(parse_valid_file),
        value_hint = ValueHint::FilePath
    )]
    pub files: Vec<PathBuf>,

    #[clap(
        short = 'c',
        long,
        num_args = 0..,
        help = "Execute the given SQL string(s), then exit.",
        value_parser(parse_command)
    )]
    pub commands: Vec<String>,

    #[clap(
        long,
        global = true,
        help = "Path to the configuration file",
        value_hint = ValueHint::FilePath
    )]
    pub config: Option<String>,

    #[clap(
        long = "set",
        short = 's',
        global = true,
        help = "Override a config value, e.g. --set flightsql_client.url=http://localhost:50051. Can be repeated.",
        value_parser(parse_config_override),
        action = clap::ArgAction::Append
    )]
    pub set: Option<Vec<(String, String)>>,

    #[clap(
        long,
        short = 'q',
        help = "Use the FlightSQL client defined in your config"
    )]
    pub flightsql: bool,

    #[clap(
        long,
        help = "Start an inline SQL prompt (default when no query or subcommand is given)",
        conflicts_with_all = ["files", "commands", "bench", "analyze", "output", "concat", "save", "run_before", "benchmark_iterations", "concurrent", "append", "print_format_options", "print_headers", "headers_only"]
    )]
    pub repl: bool,

    #[clap(long, help = "Run DDL prior to executing")]
    pub run_ddl: bool,

    #[clap(long, short, help = "Only show how long the query took to run")]
    pub time: bool,

    #[clap(
        long,
        short = 'j',
        help = "Output query results as line-delimited JSON"
    )]
    pub json: bool,

    #[clap(
        long,
        short = 'C',
        help = "Concatenate all result batches into a single batch before printing"
    )]
    pub concat: bool,

    #[clap(long, short, help = "Benchmark the provided query")]
    pub bench: bool,

    #[clap(long, help = "Compare benchmark timings for multiple queries", conflicts_with_all = ["bench", "analyze", "save", "append", "output", "json", "time", "headers_only", "print_headers"])]
    pub bench_compare: bool,

    #[clap(
        long,
        help = "Print a summary of the query's execution plan and statistics"
    )]
    pub analyze: bool,

    #[clap(long, help = "Run the provided query before running the benchmark")]
    pub run_before: Option<String>,

    #[clap(
        long,
        help = "Save the benchmark results to a file",
        value_hint = ValueHint::FilePath
    )]
    pub save: Option<PathBuf>,

    #[clap(long, help = "Append the benchmark results to an existing file")]
    pub append: bool,

    #[clap(short = 'n', help = "Set the number of benchmark iterations to run")]
    pub benchmark_iterations: Option<usize>,

    #[clap(long, help = "Run benchmark iterations concurrently/in parallel")]
    pub concurrent: bool,

    #[clap(
        long,
        help = "Connection URL to query. Only used for FlightSQL",
        value_hint = ValueHint::Url
    )]
    pub url: Option<String>,

    #[clap(
        long,
        help = "Header to add to Flight SQL connection, in 'Name: Value' format. Only used for FlightSQL",
        value_parser(parse_header_line),
        action = clap::ArgAction::Append
    )]
    pub header: Option<Vec<(String, String)>>,

    #[clap(
        long,
        help = "Path to file containing Flight SQL headers. Supports simple format ('Name: Value') and curl config format ('header = Name: Value' or '-H \"Name: Value\"'). Only used for FlightSQL",
        value_hint = ValueHint::FilePath
    )]
    pub headers_file: Option<PathBuf>,

    #[clap(
        long,
        help = "Print the response headers received from the FlightSQL server. Only used for FlightSQL"
    )]
    pub print_headers: bool,

    #[clap(
        long,
        help = "Only print the FlightSQL response headers, trailers, and a summary of the schema and record count, without printing the results. Implies --print-headers. Only used for FlightSQL",
        conflicts_with_all = ["output", "json", "bench"]
    )]
    pub headers_only: bool,

    #[clap(
        long,
        short,
        help = "Path to save output to. Type is inferred from file suffix",
        value_hint = ValueHint::FilePath
    )]
    pub output: Option<PathBuf>,

    #[clap(
        long = "format-option",
        requires = "output",
        help = "Output format option as KEY=VALUE. Can be repeated; the format is inferred from --output",
        value_parser(parse_format_option),
        action = clap::ArgAction::Append
    )]
    pub format_options: Vec<(String, String)>,

    #[clap(
        long,
        value_name = "FORMAT",
        help = "Print the available options for an output format, then exit"
    )]
    pub print_format_options: Option<Format>,

    #[command(subcommand)]
    pub command: Option<Command>,
}

#[derive(Clone, Copy, Debug, ValueEnum)]
pub enum Format {
    Csv,
    Json,
    Parquet,
    #[cfg(feature = "vortex")]
    Vortex,
}

impl std::fmt::Display for Format {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let name = match self {
            Self::Csv => "csv",
            Self::Json => "json",
            Self::Parquet => "parquet",
            #[cfg(feature = "vortex")]
            Self::Vortex => "vortex",
        };
        f.write_str(name)
    }
}

impl DftArgs {
    /// Return the configuration file path explicitly set on the command line.
    pub fn explicit_config_path(&self) -> Option<PathBuf> {
        #[cfg(feature = "flightsql")]
        if let Some(Command::ServeFlightSql {
            config: Some(cfg), ..
        }) = &self.command
        {
            return Some(PathBuf::from(cfg));
        }
        #[cfg(feature = "http")]
        if let Some(Command::ServeHttp {
            config: Some(cfg), ..
        }) = &self.command
        {
            return Some(PathBuf::from(cfg));
        }
        self.config.as_ref().map(PathBuf::from)
    }

    /// Resolve the configuration file path with an optional runner default.
    pub fn config_path_or(&self, default_path: Option<&Path>) -> PathBuf {
        if let Some(path) = self.explicit_config_path() {
            return path;
        }
        if let Some(default_path) = default_path {
            return default_path.to_path_buf();
        }
        let mut config = get_data_dir();
        config.push("config.toml");
        config
    }

    pub fn config_path(&self) -> PathBuf {
        self.config_path_or(None)
    }
}

/// Parameters for each command match to exactly how they are defined in specification (https://arrow.apache.org/docs/format/FlightSql.html#protocol-buffer-definitions)
#[derive(Clone, Debug, Subcommand)]
pub enum FlightSqlCommand {
    /// Executes `CommandStatementQuery` and `DoGet` to return results
    StatementQuery {
        /// The query to execute
        #[clap(long)]
        sql: String,
    },
    /// Executes `CommandGetCatalogs` and `DoGet` to return results
    GetCatalogs,
    /// Executes `CommandGetDbSchemas` and `DoGet` to return results
    GetDbSchemas {
        /// The catalog to retrieve schemas
        #[clap(long)]
        catalog: Option<String>,
        /// Schema filter pattern to apply
        #[clap(long)]
        db_schema_filter_pattern: Option<String>,
    },
    /// Executes `CommandGetDbSchemas` and `DoGet` to return results
    GetTables {
        /// The catalog to retrieve schemas
        #[clap(long)]
        catalog: Option<String>,
        /// Schema filter pattern to apply
        #[clap(long)]
        db_schema_filter_pattern: Option<String>,
        /// Table name filter pattern to apply
        #[clap(long)]
        table_name_filter_pattern: Option<String>,
        /// Specific table types to return
        #[clap(long)]
        table_types: Option<Vec<String>>,
    },
    /// Executes `CommandGetTableTypes` and `DoGet` to return supported table types
    GetTableTypes,
    /// Executes `CommandGetSqlInfo` and `DoGet` to return server SQL capabilities
    GetSqlInfo {
        /// Specific SQL info IDs to retrieve (if not provided, returns all)
        #[clap(long)]
        info: Option<Vec<u32>>,
    },
    /// Executes `CommandGetXdbcTypeInfo` and `DoGet` to return type information
    GetXdbcTypeInfo {
        /// Optional data type to filter by
        #[clap(long)]
        data_type: Option<i32>,
    },
}

#[derive(Clone, Debug, Subcommand)]
pub enum Command {
    /// Start a HTTP server
    #[cfg(feature = "http")]
    ServeHttp {
        #[clap(short, long, value_hint = ValueHint::FilePath)]
        config: Option<String>,
        #[clap(long, help = "Set the port to be used for server")]
        addr: Option<SocketAddr>,
        #[clap(long, help = "Set the port to be used for serving metrics")]
        metrics_addr: Option<SocketAddr>,
    },
    /// Make a request to a FlightSQL server
    #[cfg(feature = "flightsql")]
    #[command(name = "flightsql")]
    FlightSql {
        #[clap(subcommand)]
        command: FlightSqlCommand,
    },
    /// Start a FlightSQL server
    #[cfg(feature = "flightsql")]
    #[command(name = "serve-flightsql")]
    ServeFlightSql {
        #[clap(short, long, value_hint = ValueHint::FilePath)]
        config: Option<String>,
        #[clap(long, help = "Set the port to be used for server")]
        addr: Option<SocketAddr>,
        #[clap(long, help = "Set the port to be used for serving metrics")]
        metrics_addr: Option<SocketAddr>,
    },
    GenerateTpch {
        #[clap(long, default_value = "1.0")]
        scale_factor: f64,
        #[clap(long, default_value = "parquet")]
        format: TpchFormat,
    },
    /// Generate shell completion scripts
    Completions {
        /// Target shell for completion script generation
        #[arg(value_enum)]
        shell: Shell,
    },
    /// View or update configuration values
    Config {
        #[clap(subcommand)]
        command: ConfigCommand,
    },
}

/// Subcommands for reading and updating configuration values.
#[derive(Clone, Debug, Subcommand)]
pub enum ConfigCommand {
    /// Show one or more configuration parameters (or all parameters when omitted)
    Get {
        /// Dot-separated configuration keys to display (for example, `repl.viewport_height`)
        #[arg(value_name = "KEY")]
        keys: Vec<String>,
    },
    /// Update a configuration parameter in the config file
    Set {
        /// Dot-separated configuration key to update (for example, `repl.viewport_height`)
        #[arg(value_name = "KEY")]
        key: String,
        /// Value to assign to the key
        #[arg(value_name = "VALUE", allow_hyphen_values = true)]
        value: String,
    },
}

#[derive(Clone, Debug, clap::ValueEnum)]
pub enum TpchFormat {
    Parquet,
    #[cfg(feature = "vortex")]
    Vortex,
}

fn parse_valid_file(file: &str) -> std::result::Result<PathBuf, String> {
    let path = PathBuf::from(file);
    if !path.exists() {
        Err(format!("File does not exist: '{file}'"))
    } else if !path.is_file() {
        Err(format!("Exists but is not a file: '{file}'"))
    } else {
        Ok(path)
    }
}

fn parse_command(command: &str) -> std::result::Result<String, String> {
    if !command.is_empty() {
        Ok(command.to_string())
    } else {
        Err("-c flag expects only non empty commands".to_string())
    }
}

fn parse_config_override(pair: &str) -> std::result::Result<(String, String), String> {
    let (key, value) = pair.split_once('=').ok_or_else(|| {
        format!(
            "Invalid config override: '{pair}'\n       Expected format: 'section.key=value', e.g. 'flightsql_client.url=http://localhost:50051'"
        )
    })?;
    if key.trim().is_empty() {
        return Err(format!(
            "Invalid config override: '{pair}'\n       Key cannot be empty"
        ));
    }
    Ok((key.trim().to_string(), value.trim().to_string()))
}

fn parse_format_option(pair: &str) -> std::result::Result<(String, String), String> {
    let (key, value) = pair.split_once('=').ok_or_else(|| {
        format!(
            "Invalid format option: '{pair}'\n       Expected format: 'KEY=VALUE', e.g. 'encoding::column=delta_binary_packed'"
        )
    })?;
    if key.trim().is_empty() {
        return Err(format!(
            "Invalid format option: '{pair}'\n       Key cannot be empty"
        ));
    }
    Ok((key.trim().to_string(), value.trim().to_string()))
}

fn parse_header_line(line: &str) -> Result<(String, String), String> {
    let (name, value) = line
        .split_once(':')
        .ok_or_else(|| format!("Invalid header format: '{}'\n       Expected format: 'Header-Name: Header-Value', 'header = Name: Value', or '-H \"Name: Value\"'", line))?;

    let name =
        HeaderName::try_from(name.trim()).map_err(|e| format!("Invalid header name: {}", e))?;
    let value =
        HeaderValue::try_from(value.trim()).map_err(|e| format!("Invalid header value: {}", e))?;

    let value_str = value
        .to_str()
        .map_err(|e| format!("Header value contains invalid characters: {}", e))?;

    Ok((name.to_string(), value_str.to_string()))
}

/// Parse headers from a file supporting both simple and curl config formats
///
/// Supported formats:
/// - Simple: `Header-Name: Header-Value`
/// - Curl config: `header = Name: Value` or `-H "Name: Value"`
/// - Comments: Lines starting with `#`
/// - Blank lines are ignored
///
/// Both formats can be mixed in the same file.
pub fn parse_headers_file(path: &Path) -> Result<Vec<(String, String)>, String> {
    let content = std::fs::read_to_string(path)
        .map_err(|e| format!("Failed to read headers file '{}': {}", path.display(), e))?;

    let mut headers = Vec::new();
    for (line_num, line) in content.lines().enumerate() {
        let line = line.trim();

        // Skip comments and blank lines
        if line.is_empty() || line.starts_with('#') {
            continue;
        }

        // Detect and parse format
        let header_value = if let Some(stripped) = line.strip_prefix("header") {
            // Curl config format: "header = Name: Value" or "header=Name: Value"
            let stripped = stripped.trim_start();
            if let Some(value) = stripped.strip_prefix('=') {
                value.trim()
            } else {
                line // Not curl format, try simple format
            }
        } else if let Some(stripped) = line.strip_prefix("-H") {
            // Curl config format: -H "Name: Value" or -H Name: Value
            let stripped = stripped.trim();
            // Remove surrounding quotes if present
            stripped.trim_matches(|c| c == '"' || c == '\'')
        } else {
            // Simple format: "Name: Value"
            line
        };

        // Parse header line
        match parse_header_line(header_value) {
            Ok(header) => headers.push(header),
            Err(e) => {
                return Err(format!(
                    "Invalid header format at line {} in '{}': '{}'\n{}",
                    line_num + 1,
                    path.display(),
                    line,
                    e
                ));
            }
        }
    }

    Ok(headers)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use tempfile::NamedTempFile;

    #[test]
    fn test_parse_headers_file_simple_format() {
        let mut file = NamedTempFile::new().unwrap();
        writeln!(file, "x-api-key: secret123").unwrap();
        writeln!(file, "database: production").unwrap();
        file.flush().unwrap();

        let headers = parse_headers_file(file.path()).unwrap();
        assert_eq!(headers.len(), 2);
        assert_eq!(
            headers[0],
            ("x-api-key".to_string(), "secret123".to_string())
        );
        assert_eq!(
            headers[1],
            ("database".to_string(), "production".to_string())
        );
    }

    #[test]
    fn test_parse_headers_file_curl_format() {
        let mut file = NamedTempFile::new().unwrap();
        writeln!(file, "header = x-api-key: secret123").unwrap();
        writeln!(file, "-H \"database: production\"").unwrap();
        file.flush().unwrap();

        let headers = parse_headers_file(file.path()).unwrap();
        assert_eq!(headers.len(), 2);
        assert_eq!(
            headers[0],
            ("x-api-key".to_string(), "secret123".to_string())
        );
        assert_eq!(
            headers[1],
            ("database".to_string(), "production".to_string())
        );
    }

    #[test]
    fn test_parse_headers_file_mixed_format() {
        let mut file = NamedTempFile::new().unwrap();
        writeln!(file, "# Simple format").unwrap();
        writeln!(file, "x-test: value1").unwrap();
        writeln!(file).unwrap();
        writeln!(file, "# Curl config format").unwrap();
        writeln!(file, "header = x-api-key: secret123").unwrap();
        writeln!(file, "-H \"database: production\"").unwrap();
        file.flush().unwrap();

        let headers = parse_headers_file(file.path()).unwrap();
        assert_eq!(headers.len(), 3);
        assert_eq!(headers[0], ("x-test".to_string(), "value1".to_string()));
        assert_eq!(
            headers[1],
            ("x-api-key".to_string(), "secret123".to_string())
        );
        assert_eq!(
            headers[2],
            ("database".to_string(), "production".to_string())
        );
    }

    #[test]
    fn test_parse_headers_file_with_comments() {
        let mut file = NamedTempFile::new().unwrap();
        writeln!(file, "# This is a comment").unwrap();
        writeln!(file, "x-api-key: secret123").unwrap();
        writeln!(file, "# Another comment").unwrap();
        writeln!(file, "database: production").unwrap();
        file.flush().unwrap();

        let headers = parse_headers_file(file.path()).unwrap();
        assert_eq!(headers.len(), 2);
        assert_eq!(
            headers[0],
            ("x-api-key".to_string(), "secret123".to_string())
        );
        assert_eq!(
            headers[1],
            ("database".to_string(), "production".to_string())
        );
    }

    #[test]
    fn test_parse_headers_file_blank_lines() {
        let mut file = NamedTempFile::new().unwrap();
        writeln!(file, "x-api-key: secret123").unwrap();
        writeln!(file).unwrap();
        writeln!(file, "   ").unwrap();
        writeln!(file, "database: production").unwrap();
        file.flush().unwrap();

        let headers = parse_headers_file(file.path()).unwrap();
        assert_eq!(headers.len(), 2);
        assert_eq!(
            headers[0],
            ("x-api-key".to_string(), "secret123".to_string())
        );
        assert_eq!(
            headers[1],
            ("database".to_string(), "production".to_string())
        );
    }

    #[test]
    fn test_parse_headers_file_curl_with_quotes() {
        let mut file = NamedTempFile::new().unwrap();
        writeln!(file, "-H \"x-api-key: secret123\"").unwrap();
        writeln!(file, "-H 'database: production'").unwrap();
        file.flush().unwrap();

        let headers = parse_headers_file(file.path()).unwrap();
        assert_eq!(headers.len(), 2);
        assert_eq!(
            headers[0],
            ("x-api-key".to_string(), "secret123".to_string())
        );
        assert_eq!(
            headers[1],
            ("database".to_string(), "production".to_string())
        );
    }

    #[test]
    fn test_parse_headers_file_invalid_format() {
        let mut file = NamedTempFile::new().unwrap();
        writeln!(file, "x-api-key: secret123").unwrap();
        writeln!(file, "invalid-line-without-colon").unwrap();
        file.flush().unwrap();

        let result = parse_headers_file(file.path());
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .contains("Invalid header format at line 2"));
    }

    #[test]
    fn test_parse_headers_file_not_found() {
        let result = parse_headers_file(Path::new("/nonexistent/file.txt"));
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("Failed to read headers file"));
    }
}
