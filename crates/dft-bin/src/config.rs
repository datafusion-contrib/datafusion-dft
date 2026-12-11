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

//! Configuration management handling

use std::path::PathBuf;

#[cfg(any(feature = "flightsql", feature = "http"))]
use std::net::{IpAddr, Ipv4Addr, SocketAddr};

use datafusion_app::config::ExecutionConfig;
use directories::{ProjectDirs, UserDirs};
use lazy_static::lazy_static;
use log::{debug, error};
use serde::Deserialize;

#[cfg(any(feature = "flightsql", feature = "http"))]
use datafusion_app::config::AuthConfig;
use std::collections::HashMap;
use url::Url;

lazy_static! {
    pub static ref PROJECT_NAME: String = env!("CARGO_CRATE_NAME").to_uppercase().to_string();
    pub static ref DATA_FOLDER: Option<PathBuf> =
        std::env::var(format!("{}_DATA", PROJECT_NAME.clone()))
            .ok()
            .map(PathBuf::from);
    pub static ref LOG_ENV: String = format!("{}_LOGLEVEL", PROJECT_NAME.clone());
    pub static ref LOG_FILE: String = format!("{}.log", env!("CARGO_PKG_NAME"));
}

fn project_directory() -> PathBuf {
    if let Some(user_dirs) = UserDirs::new() {
        return user_dirs.home_dir().join(".config").join("dft");
    };

    let maybe_project_dirs = ProjectDirs::from("", "", env!("CARGO_PKG_NAME"));
    if let Some(project_dirs) = maybe_project_dirs {
        project_dirs.data_local_dir().to_path_buf()
    } else {
        panic!("No known data directory")
    }
}

pub fn get_data_dir() -> PathBuf {
    if let Some(data_dir) = DATA_FOLDER.clone() {
        data_dir
    } else {
        project_directory()
    }
}

#[derive(Clone, Debug, Default, Deserialize)]
pub struct CliConfig {
    #[serde(default = "default_execution_config")]
    pub execution: ExecutionConfig,
}

/// Settings for the inline SQL REPL.
#[derive(Clone, Debug, Deserialize)]
pub struct ReplConfig {
    /// Number of terminal rows reserved for the inline editor viewport.
    #[serde(default = "default_repl_viewport_height")]
    pub viewport_height: u16,
}

impl Default for ReplConfig {
    fn default() -> Self {
        Self {
            viewport_height: default_repl_viewport_height(),
        }
    }
}

fn default_repl_viewport_height() -> u16 {
    25
}

#[cfg(feature = "flightsql")]
#[derive(Clone, Debug, Deserialize)]
pub struct FlightSQLServerConfig {
    #[serde(default = "default_execution_config")]
    pub execution: ExecutionConfig,
    #[serde(default = "default_connection_url")]
    pub connection_url: String,
    #[serde(default = "default_server_metrics_addr")]
    pub server_metrics_addr: SocketAddr,
    #[serde(default = "default_auth_config")]
    pub auth: AuthConfig,
    /// Maximum size (in bytes) of a decoded gRPC message received by the server.
    /// Defaults to tonic's default (4MB) when unset.
    #[serde(default)]
    pub max_decoding_message_size: Option<usize>,
    /// Maximum size (in bytes) of an encoded gRPC message sent by the server.
    /// Defaults to tonic's default (4MB) when unset.
    #[serde(default)]
    pub max_encoding_message_size: Option<usize>,
}

#[cfg(feature = "flightsql")]
impl Default for FlightSQLServerConfig {
    fn default() -> Self {
        Self {
            execution: default_execution_config(),
            connection_url: default_connection_url(),
            server_metrics_addr: default_server_metrics_addr(),
            auth: default_auth_config(),
            max_decoding_message_size: None,
            max_encoding_message_size: None,
        }
    }
}

#[cfg(feature = "flightsql")]
#[derive(Clone, Debug, Deserialize)]
pub struct FlightSQLClientConfig {
    /// Connection lifetime for the inline SQL prompt.
    #[serde(default)]
    pub connection_mode: ConnectionMode,
    #[serde(default = "default_connection_url")]
    pub connection_url: String,
    #[serde(default = "default_benchmark_iterations")]
    pub benchmark_iterations: usize,
    #[serde(default = "default_auth_config")]
    pub auth: AuthConfig,
    #[serde(default = "default_headers")]
    pub headers: HashMap<String, String>,
    #[serde(default)]
    pub headers_file: Option<PathBuf>,
    /// Maximum size (in bytes) of a decoded gRPC message received by the client.
    /// Defaults to tonic's default (4MB) when unset.
    #[serde(default)]
    pub max_decoding_message_size: Option<usize>,
    /// Maximum size (in bytes) of an encoded gRPC message sent by the client.
    /// Defaults to tonic's default (4MB) when unset.
    #[serde(default)]
    pub max_encoding_message_size: Option<usize>,
}

#[cfg(feature = "flightsql")]
impl Default for FlightSQLClientConfig {
    fn default() -> Self {
        Self {
            connection_mode: ConnectionMode::default(),
            connection_url: default_connection_url(),
            benchmark_iterations: default_benchmark_iterations(),
            auth: default_auth_config(),
            headers: default_headers(),
            headers_file: None,
            max_decoding_message_size: None,
            max_encoding_message_size: None,
        }
    }
}

/// REPL FlightSQL connection policy. Queries are never automatically retried.
#[cfg(feature = "flightsql")]
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ConnectionMode {
    #[default]
    Persistent,
    PerStatement,
}

#[cfg(feature = "http")]
#[derive(Clone, Debug, Deserialize)]
pub struct HttpServerConfig {
    #[serde(default = "default_execution_config")]
    pub execution: ExecutionConfig,
    #[serde(default = "default_connection_url")]
    pub connection_url: String,
    #[serde(default = "default_server_metrics_addr")]
    pub server_metrics_addr: SocketAddr,
    #[serde(default = "default_auth_config")]
    pub auth: AuthConfig,
    #[serde(default = "default_timeout_seconds")]
    pub timeout_seconds: u64,
    #[serde(default = "default_result_limit")]
    pub result_limit: usize,
}

#[cfg(feature = "http")]
impl Default for HttpServerConfig {
    fn default() -> Self {
        Self {
            execution: default_execution_config(),
            connection_url: default_connection_url(),
            server_metrics_addr: default_server_metrics_addr(),
            auth: default_auth_config(),
            timeout_seconds: default_timeout_seconds(),
            result_limit: default_result_limit(),
        }
    }
}

#[derive(Clone, Debug, Default, Deserialize)]
pub struct AppConfig {
    #[serde(default)]
    pub shared: ExecutionConfig,
    #[serde(default)]
    pub cli: CliConfig,
    #[serde(default)]
    pub repl: ReplConfig,
    #[cfg(feature = "flightsql")]
    #[serde(default)]
    pub flightsql_client: FlightSQLClientConfig,
    #[cfg(feature = "flightsql")]
    #[serde(default)]
    pub flightsql_server: FlightSQLServerConfig,
    #[cfg(feature = "http")]
    #[serde(default)]
    pub http_server: HttpServerConfig,
    #[serde(default = "default_db_config")]
    pub db: DbConfig,
    /// Arbitrary top-level configuration tables for custom downstream extensions.
    /// Unknown top-level keys in `config.toml` (or via `--set key.field=val`) are
    /// captured here and can be deserialized via [`Self::extension_config`].
    #[serde(flatten, default)]
    pub extensions: HashMap<String, toml::Value>,
}

impl AppConfig {
    /// Deserialize a custom extension's top-level configuration table by key, if present.
    pub fn extension_config<T: serde::de::DeserializeOwned>(
        &self,
        key: &str,
    ) -> color_eyre::Result<Option<T>> {
        match self.extensions.get(key) {
            Some(value) => Ok(Some(value.clone().try_into()?)),
            None => Ok(None),
        }
    }
}

fn default_execution_config() -> ExecutionConfig {
    ExecutionConfig::default()
}

#[derive(Debug, Clone, Deserialize)]
pub struct DbConfig {
    #[serde(default = "default_db_path")]
    pub path: Url,
}

impl Default for DbConfig {
    fn default() -> Self {
        default_db_config()
    }
}

fn default_db_config() -> DbConfig {
    DbConfig {
        path: default_db_path(),
    }
}

#[allow(unused)]
fn default_db_path() -> Url {
    let base = directories::BaseDirs::new().expect("Base directories should be available");
    let path = base
        .data_dir()
        .to_path_buf()
        .join("dft/")
        .to_str()
        .unwrap()
        .to_string();
    let with_schema = format!("file://{path}");
    Url::parse(&with_schema).unwrap()
}

#[cfg(feature = "flightsql")]
fn default_benchmark_iterations() -> usize {
    10
}

#[cfg(any(feature = "flightsql", feature = "http"))]
fn default_connection_url() -> String {
    "http://localhost:50051".to_string()
}

#[cfg(feature = "flightsql")]
fn default_headers() -> HashMap<String, String> {
    HashMap::new()
}

#[cfg(any(feature = "flightsql", feature = "http"))]
fn default_server_metrics_addr() -> SocketAddr {
    SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), 9000)
}

#[cfg(any(feature = "flightsql", feature = "http"))]
fn default_auth_config() -> AuthConfig {
    AuthConfig::default()
}

#[cfg(feature = "http")]
fn default_timeout_seconds() -> u64 {
    10
}

#[cfg(feature = "http")]
fn default_result_limit() -> usize {
    1000
}

pub fn create_config(config_path: PathBuf, overrides: &[(String, String)]) -> AppConfig {
    let mut config_value = if config_path.exists() {
        debug!("Config exists");
        match std::fs::read_to_string(&config_path) {
            Ok(config_contents) => match toml::from_str::<toml::Value>(&config_contents) {
                Ok(value) => value,
                Err(err) => {
                    error!("Error parsing config: {:?}", err);
                    toml::Value::Table(Default::default())
                }
            },
            Err(_) => toml::Value::Table(Default::default()),
        }
    } else {
        debug!("No config, using default");
        toml::Value::Table(Default::default())
    };

    for (key, value) in overrides {
        if let Err(err) = apply_config_override(&mut config_value, key, value) {
            error!("Error applying config override '{key}={value}': {err}");
        }
    }

    match config_value.try_into::<AppConfig>() {
        Ok(parsed_config) => {
            debug!("Parsed config: {:?}", parsed_config);
            parsed_config
        }
        Err(err) => {
            error!("Error parsing config after applying overrides: {:?}", err);
            AppConfig::default()
        }
    }
}

/// Apply a single `section.key=value` override onto a parsed TOML document,
/// creating intermediate tables as needed. Values are inferred as bool, int,
/// float, or string (in that order).
fn apply_config_override(
    root: &mut toml::Value,
    key_path: &str,
    raw_value: &str,
) -> Result<(), String> {
    let parts: Vec<&str> = key_path.split('.').filter(|p| !p.is_empty()).collect();
    let (last, ancestors) = parts
        .split_last()
        .ok_or_else(|| format!("empty config override key: '{key_path}'"))?;

    let mut current = root;
    for part in ancestors {
        if current.as_table().is_none() {
            *current = toml::Value::Table(Default::default());
        }
        current = current
            .as_table_mut()
            .expect("just ensured this is a table")
            .entry(part.to_string())
            .or_insert_with(|| toml::Value::Table(Default::default()));
    }
    if current.as_table().is_none() {
        *current = toml::Value::Table(Default::default());
    }
    current
        .as_table_mut()
        .expect("just ensured this is a table")
        .insert(last.to_string(), parse_override_value(raw_value));

    Ok(())
}

fn parse_override_value(raw: &str) -> toml::Value {
    if let Ok(b) = raw.parse::<bool>() {
        toml::Value::Boolean(b)
    } else if let Ok(i) = raw.parse::<i64>() {
        toml::Value::Integer(i)
    } else if let Ok(f) = raw.parse::<f64>() {
        toml::Value::Float(f)
    } else {
        toml::Value::String(raw.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ignores_legacy_tui_config_section() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        std::fs::write(
            &path,
            r#"
            [cli.execution]
            benchmark_iterations = 7

            [tui.display]
            frame_rate = 60.0

            [tui.editor]
            experimental_syntax_highlighting = true
            "#,
        )
        .unwrap();

        let cfg = create_config(path, &[]);
        assert_eq!(cfg.cli.execution.benchmark_iterations, 7);
        assert!(cfg.extensions.contains_key("tui"));
    }

    #[test]
    fn repl_viewport_height_defaults_to_25() {
        assert_eq!(AppConfig::default().repl.viewport_height, 25);
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("missing.toml");
        assert_eq!(create_config(missing, &[]).repl.viewport_height, 25);

        let path = dir.path().join("config.toml");
        std::fs::write(&path, "[repl]\n").unwrap();
        let cfg = create_config(path, &[]);
        assert_eq!(cfg.repl.viewport_height, 25);
        assert!(!cfg.extensions.contains_key("repl"));
    }

    #[test]
    fn repl_viewport_height_reads_file_and_override() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        std::fs::write(&path, "[repl]\nviewport_height = 10\n").unwrap();
        assert_eq!(create_config(path.clone(), &[]).repl.viewport_height, 10);

        let overrides = [("repl.viewport_height".to_owned(), "40".to_owned())];
        assert_eq!(create_config(path, &overrides).repl.viewport_height, 40);
    }

    #[test]
    fn repl_viewport_height_boundaries() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        for (value, expected) in [("0", 0), ("1", 1), ("65535", u16::MAX)] {
            let overrides = [("repl.viewport_height".to_owned(), value.to_owned())];
            assert_eq!(
                create_config(path.clone(), &overrides).repl.viewport_height,
                expected
            );
        }
        // Values out of range or of the wrong type make the config invalid,
        // and the defaults apply.
        for value in ["-1", "65536", "tall"] {
            let overrides = [("repl.viewport_height".to_owned(), value.to_owned())];
            assert_eq!(
                create_config(path.clone(), &overrides).repl.viewport_height,
                25
            );
        }
    }
}
