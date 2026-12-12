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

use std::collections::HashMap;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

#[cfg(any(feature = "flightsql", feature = "http"))]
use std::net::{IpAddr, Ipv4Addr, SocketAddr};

use color_eyre::eyre::{eyre, WrapErr};
use color_eyre::Result;
use datafusion_app::config::ExecutionConfig;
use directories::{ProjectDirs, UserDirs};
use lazy_static::lazy_static;
use log::{debug, error};
use serde::{Deserialize, Serialize};

#[cfg(any(feature = "flightsql", feature = "http"))]
use datafusion_app::config::AuthConfig;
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

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct CliConfig {
    #[serde(default = "default_execution_config")]
    pub execution: ExecutionConfig,
}

/// Settings for the inline SQL REPL.
#[derive(Clone, Debug, Deserialize, Serialize)]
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
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct FlightSQLServerConfig {
    #[serde(default = "default_execution_config")]
    pub execution: ExecutionConfig,
    #[serde(default = "default_server_metrics_addr")]
    pub server_metrics_addr: SocketAddr,
    #[serde(default = "default_auth_config")]
    pub auth: AuthConfig,
    /// Maximum size (in bytes) of a decoded gRPC message received by the server.
    /// Defaults to tonic's default (4MB) when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_decoding_message_size: Option<usize>,
    /// Maximum size (in bytes) of an encoded gRPC message sent by the server.
    /// Defaults to tonic's default (4MB) when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_encoding_message_size: Option<usize>,
}

#[cfg(feature = "flightsql")]
impl Default for FlightSQLServerConfig {
    fn default() -> Self {
        Self {
            execution: default_execution_config(),
            server_metrics_addr: default_server_metrics_addr(),
            auth: default_auth_config(),
            max_decoding_message_size: None,
            max_encoding_message_size: None,
        }
    }
}

#[cfg(feature = "flightsql")]
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct FlightSQLClientConfig {
    /// Connection lifetime for the inline SQL prompt.
    #[serde(default)]
    pub connection_mode: ConnectionMode,
    #[serde(default = "default_url")]
    pub url: String,
    #[serde(default = "default_benchmark_iterations")]
    pub benchmark_iterations: usize,
    #[serde(default = "default_auth_config")]
    pub auth: AuthConfig,
    #[serde(default = "default_headers")]
    pub headers: HashMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub headers_file: Option<PathBuf>,
    /// Maximum size (in bytes) of a decoded gRPC message received by the client.
    /// Defaults to tonic's default (4MB) when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_decoding_message_size: Option<usize>,
    /// Maximum size (in bytes) of an encoded gRPC message sent by the client.
    /// Defaults to tonic's default (4MB) when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_encoding_message_size: Option<usize>,
}

#[cfg(feature = "flightsql")]
impl Default for FlightSQLClientConfig {
    fn default() -> Self {
        Self {
            connection_mode: ConnectionMode::default(),
            url: default_url(),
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
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ConnectionMode {
    #[default]
    Persistent,
    PerStatement,
}

#[cfg(feature = "http")]
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct HttpServerConfig {
    #[serde(default = "default_execution_config")]
    pub execution: ExecutionConfig,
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
            server_metrics_addr: default_server_metrics_addr(),
            auth: default_auth_config(),
            timeout_seconds: default_timeout_seconds(),
            result_limit: default_result_limit(),
        }
    }
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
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

#[derive(Debug, Clone, Deserialize, Serialize)]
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

fn default_db_path() -> Url {
    db_path_for_app(crate::APP_NAME)
}

/// Return the default local DB directory for `app_name`.
///
/// The directory is `<platform data dir>/<app_name>/`. An empty `app_name` uses `dft`.
pub fn db_path_for_app(app_name: &str) -> Url {
    let app_name = if app_name.is_empty() {
        crate::APP_NAME
    } else {
        app_name
    };
    let base = directories::BaseDirs::new().expect("Base directories should be available");
    let path = base.data_dir().join(app_name);
    Url::from_directory_path(&path)
        .unwrap_or_else(|()| panic!("Data directory '{}' must be absolute", path.display()))
}

/// Return the default DDL file path for `config_path`.
///
/// The DDL file is `ddl.sql` in the same directory as the configuration file.
pub fn ddl_path_for_config(config_path: &Path) -> PathBuf {
    config_path
        .parent()
        .unwrap_or_else(|| Path::new(""))
        .join("ddl.sql")
}

/// Set default paths that depend on the configuration file location and the application name.
///
/// `raw` is the configuration document before deserialization. A path that `raw` sets is not
/// changed. If `shared.ddl_path` is not set, it is `ddl.sql` next to `config_path`. If an
/// execution section does not set `ddl_path`, it uses the value of `shared.ddl_path`. If
/// `db.path` is not set, it is the data directory for `app_name`.
fn apply_path_defaults(
    config: &mut AppConfig,
    raw: &toml::Value,
    config_path: &Path,
    app_name: &str,
) {
    let is_set = |path: &[&str]| {
        let segments: Vec<String> = path.iter().map(|s| (*s).to_string()).collect();
        lookup_toml_value(raw, &segments).is_some()
    };

    if !is_set(&["shared", "ddl_path"]) {
        config.shared.ddl_path = Some(ddl_path_for_config(config_path));
    }
    let shared_ddl_path = config.shared.ddl_path.clone();
    #[allow(unused_mut)]
    let mut sections: Vec<(&str, &mut ExecutionConfig)> = vec![("cli", &mut config.cli.execution)];
    #[cfg(feature = "flightsql")]
    sections.push(("flightsql_server", &mut config.flightsql_server.execution));
    #[cfg(feature = "http")]
    sections.push(("http_server", &mut config.http_server.execution));
    for (section, execution) in sections {
        if !is_set(&[section, "execution", "ddl_path"]) {
            execution.ddl_path = shared_ddl_path.clone();
        }
    }

    if !is_set(&["db", "path"]) {
        config.db.path = db_path_for_app(app_name);
    }
}

#[cfg(feature = "flightsql")]
fn default_benchmark_iterations() -> usize {
    10
}

#[cfg(feature = "flightsql")]
fn default_url() -> String {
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
    create_config_for_app(config_path, overrides, crate::APP_NAME)
}

/// Load the configuration from `config_path` and apply `overrides`.
///
/// Default paths that the file does not set depend on `config_path` and `app_name`.
/// See [`ddl_path_for_config`] and [`db_path_for_app`].
pub fn create_config_for_app(
    config_path: PathBuf,
    overrides: &[(String, String)],
    app_name: &str,
) -> AppConfig {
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

    let (mut config, raw) = match config_value.clone().try_into::<AppConfig>() {
        Ok(parsed_config) => (parsed_config, config_value),
        Err(err) => {
            error!("Error parsing config after applying overrides: {:?}", err);
            (AppConfig::default(), toml::Value::Table(Default::default()))
        }
    };
    apply_path_defaults(&mut config, &raw, &config_path, app_name);
    debug!("Parsed config: {:?}", config);
    config
}

/// Parse a dotted configuration key path into ordered key segments.
///
/// Segments split on `.` outside single or double quotes. Quoted segments
/// allow literal dots in key names.
pub fn parse_key_path(key_path: &str) -> std::result::Result<Vec<String>, String> {
    if key_path.is_empty() {
        return Err("Config key cannot be empty".to_string());
    }

    let mut segments = Vec::new();
    let mut chars = key_path.chars().peekable();

    loop {
        let segment = match chars.peek().copied() {
            Some('"') => {
                chars.next();
                let mut buf = String::new();
                let mut closed = false;
                while let Some(ch) = chars.next() {
                    if ch == '"' {
                        closed = true;
                        break;
                    }
                    if ch == '\\' {
                        match chars.next() {
                            Some('"') => buf.push('"'),
                            Some('\\') => buf.push('\\'),
                            Some(other) => {
                                return Err(format!(
                                    "Invalid escape '\\{other}' in config key '{key_path}'"
                                ));
                            }
                            None => {
                                return Err(format!(
                                    "Unterminated quote in config key '{key_path}'"
                                ));
                            }
                        }
                    } else {
                        buf.push(ch);
                    }
                }
                if !closed {
                    return Err(format!("Unterminated quote in config key '{key_path}'"));
                }
                if buf.is_empty() {
                    return Err(format!("Empty segment in config key '{key_path}'"));
                }
                match chars.peek().copied() {
                    None | Some('.') => {}
                    Some(other) => {
                        return Err(format!(
                            "Unexpected character '{other}' after quoted segment in config key '{key_path}'"
                        ));
                    }
                }
                buf
            }
            Some('\'') => {
                chars.next();
                let mut buf = String::new();
                let mut closed = false;
                for ch in chars.by_ref() {
                    if ch == '\'' {
                        closed = true;
                        break;
                    }
                    buf.push(ch);
                }
                if !closed {
                    return Err(format!("Unterminated quote in config key '{key_path}'"));
                }
                if buf.is_empty() {
                    return Err(format!("Empty segment in config key '{key_path}'"));
                }
                match chars.peek().copied() {
                    None | Some('.') => {}
                    Some(other) => {
                        return Err(format!(
                            "Unexpected character '{other}' after quoted segment in config key '{key_path}'"
                        ));
                    }
                }
                buf
            }
            Some('.') | None => {
                return Err(format!("Empty segment in config key '{key_path}'"));
            }
            Some(_) => {
                let mut buf = String::new();
                while let Some(ch) = chars.peek().copied() {
                    if ch == '.' {
                        break;
                    }
                    if ch == '"' || ch == '\'' {
                        return Err(format!(
                            "Unexpected quote in unquoted segment of config key '{key_path}'"
                        ));
                    }
                    buf.push(ch);
                    chars.next();
                }
                if buf.is_empty() {
                    return Err(format!("Empty segment in config key '{key_path}'"));
                }
                buf
            }
        };

        segments.push(segment);

        match chars.next() {
            None => break,
            Some('.') => {
                if chars.peek().is_none() {
                    return Err(format!("Trailing dot in config key '{key_path}'"));
                }
            }
            Some(_) => unreachable!("segment parser stops only at '.' or end"),
        }
    }

    Ok(segments)
}

/// Apply a single `section.key=value` override onto a parsed TOML document.
///
/// Missing intermediate tables are created. Non-table ancestors are replaced.
fn apply_config_override(
    root: &mut toml::Value,
    key_path: &str,
    raw_value: &str,
) -> std::result::Result<(), String> {
    let segments = parse_key_path(key_path)?;
    insert_toml_path(root, &segments, parse_override_value(raw_value), true)
}

/// Insert a value at `segments` in a TOML document using iterative traversal.
fn insert_toml_path(
    root: &mut toml::Value,
    segments: &[String],
    value: toml::Value,
    overwrite_non_table: bool,
) -> std::result::Result<(), String> {
    let (last, ancestors) = segments
        .split_last()
        .ok_or_else(|| "Config key cannot be empty".to_string())?;

    let mut current = root;
    let mut visited = Vec::with_capacity(ancestors.len());
    for part in ancestors {
        if current.as_table().is_none() {
            if overwrite_non_table {
                *current = toml::Value::Table(Default::default());
            } else {
                return Err(format!(
                    "Cannot traverse '{}': value is not a table",
                    visited.join(".")
                ));
            }
        }
        visited.push(part.as_str());
        current = current
            .as_table_mut()
            .expect("table verified above")
            .entry(part.clone())
            .or_insert_with(|| toml::Value::Table(Default::default()));
    }

    if current.as_table().is_none() {
        if overwrite_non_table {
            *current = toml::Value::Table(Default::default());
        } else {
            return Err(format!(
                "Cannot traverse '{}': value is not a table",
                visited.join(".")
            ));
        }
    }

    current
        .as_table_mut()
        .expect("table verified above")
        .insert(last.clone(), value);

    Ok(())
}

/// Look up a value at `segments` in a TOML document using iterative traversal.
fn lookup_toml_value<'a>(root: &'a toml::Value, segments: &[String]) -> Option<&'a toml::Value> {
    let mut current = root;
    for part in segments {
        current = current.as_table()?.get(part)?;
    }
    Some(current)
}

fn parse_override_value(raw: &str) -> toml::Value {
    if let Ok(b) = raw.parse::<bool>() {
        toml::Value::Boolean(b)
    } else if let Ok(i) = raw.parse::<i64>() {
        toml::Value::Integer(i)
    } else if let Ok(f) = raw.parse::<f64>() {
        if f.is_finite() {
            toml::Value::Float(f)
        } else {
            toml::Value::String(raw.to_string())
        }
    } else {
        toml::Value::String(raw.to_string())
    }
}

/// Read and parse a TOML config file strictly.
///
/// Returns an empty TOML table when the file does not exist.
pub fn load_config_toml(config_path: &Path) -> Result<toml::Value> {
    if !config_path.exists() {
        return Ok(toml::Value::Table(Default::default()));
    }

    let contents = std::fs::read_to_string(config_path)
        .wrap_err_with(|| format!("Failed to read config file '{}'", config_path.display()))?;
    let value: toml::Value = toml::from_str(&contents)
        .wrap_err_with(|| format!("Failed to parse config file '{}'", config_path.display()))?;
    if !value.is_table() {
        return Err(eyre!(
            "Config file '{}' must contain a TOML table",
            config_path.display()
        ));
    }
    Ok(value)
}

/// Format one or more effective configuration parameters from `config_path`.
///
/// When `keys` is empty, formats the complete effective configuration as TOML.
/// Applies `overrides` before deserializing into [`AppConfig`].
pub fn get_config_values(
    config_path: &Path,
    overrides: &[(String, String)],
    keys: &[String],
) -> Result<String> {
    get_config_values_for_app(config_path, overrides, keys, crate::APP_NAME)
}

/// Format effective configuration parameters, with default paths for `app_name`.
///
/// See [`get_config_values`] and [`create_config_for_app`].
pub fn get_config_values_for_app(
    config_path: &Path,
    overrides: &[(String, String)],
    keys: &[String],
    app_name: &str,
) -> Result<String> {
    let mut raw_doc = load_config_toml(config_path)?;
    for (key, value) in overrides {
        apply_config_override(&mut raw_doc, key, value)
            .map_err(|err| eyre!("Invalid config override '{key}={value}': {err}"))?;
    }

    let mut app_config: AppConfig = raw_doc.clone().try_into().wrap_err_with(|| {
        format!(
            "Failed to deserialize config from '{}'",
            config_path.display()
        )
    })?;
    apply_path_defaults(&mut app_config, &raw_doc, config_path, app_name);
    let effective = toml::Value::try_from(&app_config)
        .wrap_err("Failed to serialize effective configuration")?;

    if keys.is_empty() {
        let rendered = toml::to_string_pretty(&effective)
            .wrap_err("Failed to format configuration as TOML")?;
        return Ok(rendered.trim_end_matches('\n').to_string());
    }

    let mut parsed_keys = Vec::with_capacity(keys.len());
    for key in keys {
        let segments = parse_key_path(key).map_err(|err| eyre!(err))?;
        parsed_keys.push((key.as_str(), segments));
    }

    let mut missing = Vec::new();
    let mut resolved = Vec::with_capacity(parsed_keys.len());
    for (key, segments) in &parsed_keys {
        match lookup_toml_value(&effective, segments) {
            Some(value) => resolved.push((*key, segments.as_slice(), value)),
            None => missing.push(*key),
        }
    }

    if !missing.is_empty() {
        return Err(eyre!("Config key not found: {}", missing.join(", ")));
    }

    let mut rendered_entries: Vec<(bool, String)> = Vec::with_capacity(resolved.len());
    for (key, segments, value) in resolved {
        let is_table_array = value
            .as_array()
            .is_some_and(|arr| !arr.is_empty() && arr.iter().all(toml::Value::is_table));
        if value.is_table() || is_table_array {
            let mut wrapped = value.clone();
            for segment in segments.iter().rev() {
                let mut map = toml::map::Map::new();
                map.insert(segment.clone(), wrapped);
                wrapped = toml::Value::Table(map);
            }
            let block = toml::to_string_pretty(&wrapped)
                .wrap_err_with(|| format!("Failed to format config section '{key}'"))?;
            rendered_entries.push((true, block.trim_end_matches('\n').to_string()));
        } else {
            rendered_entries.push((false, format!("{key} = {value}")));
        }
    }

    let mut output = String::new();
    for (idx, (is_block, text)) in rendered_entries.iter().enumerate() {
        if idx > 0 {
            let prev_is_block = rendered_entries[idx - 1].0;
            if prev_is_block || *is_block {
                output.push_str("\n\n");
            } else {
                output.push('\n');
            }
        }
        output.push_str(text);
    }

    Ok(output)
}

/// Update a single configuration parameter in `config_path` and persist the file.
///
/// Validates the updated document against [`AppConfig`] before writing.
/// Returns the stored TOML value.
pub fn set_config_value(config_path: &Path, key: &str, raw_value: &str) -> Result<toml::Value> {
    let segments = parse_key_path(key).map_err(|err| eyre!(err))?;
    let existing = load_config_toml(config_path)?;
    let parsed = parse_override_value(raw_value);

    let mut candidate = existing.clone();
    insert_toml_path(&mut candidate, &segments, parsed.clone(), false)
        .map_err(|err| eyre!("Cannot set '{key}': {err}"))?;

    let (final_doc, stored_value) = match candidate.clone().try_into::<AppConfig>() {
        Ok(_) => (candidate, parsed),
        Err(primary_err) => {
            if !parsed.is_str() {
                let string_value = toml::Value::String(raw_value.to_string());
                let mut fallback = existing;
                insert_toml_path(&mut fallback, &segments, string_value.clone(), false)
                    .map_err(|err| eyre!("Cannot set '{key}': {err}"))?;
                if fallback.clone().try_into::<AppConfig>().is_ok() {
                    (fallback, string_value)
                } else {
                    return Err(eyre!("Invalid value for '{key}': {primary_err}"));
                }
            } else {
                return Err(eyre!("Invalid value for '{key}': {primary_err}"));
            }
        }
    };

    let serialized =
        toml::to_string_pretty(&final_doc).wrap_err("Failed to serialize updated configuration")?;
    write_file_atomically(config_path, serialized.as_bytes())?;
    Ok(stored_value)
}

fn write_file_atomically(path: &Path, contents: &[u8]) -> Result<()> {
    static TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

    let file_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| eyre!("Invalid config file path '{}'", path.display()))?;

    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent).wrap_err_with(|| {
                format!("Failed to create config directory '{}'", parent.display())
            })?;
        }
    }

    let existing_permissions = std::fs::metadata(path).ok().map(|meta| meta.permissions());
    let seq = TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let temp_name = format!(".{file_name}.{}.{seq}.tmp", std::process::id());
    let temp_path = match path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent.join(temp_name),
        _ => PathBuf::from(temp_name),
    };

    let write_result = (|| -> std::io::Result<()> {
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temp_path)?;
        file.write_all(contents)?;
        file.sync_all()?;
        drop(file);
        if let Some(permissions) = existing_permissions {
            let _ = std::fs::set_permissions(&temp_path, permissions);
        }
        std::fs::rename(&temp_path, path)?;
        Ok(())
    })();

    if let Err(err) = write_result {
        let _ = std::fs::remove_file(&temp_path);
        return Err(err)
            .wrap_err_with(|| format!("Failed to write config file '{}'", path.display()));
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ddl_path_defaults_to_config_directory() {
        let dir = tempfile::tempdir().unwrap();
        let config_dir = dir.path().join("my app ü");
        let path = config_dir.join("config.toml");
        let expected = Some(config_dir.join("ddl.sql"));

        // Missing file.
        let cfg = create_config(path.clone(), &[]);
        assert_eq!(cfg.shared.ddl_path, expected);
        assert_eq!(cfg.cli.execution.ddl_path, expected);
        #[cfg(feature = "flightsql")]
        assert_eq!(cfg.flightsql_server.execution.ddl_path, expected);
        #[cfg(feature = "http")]
        assert_eq!(cfg.http_server.execution.ddl_path, expected);

        // Empty file.
        std::fs::create_dir_all(&config_dir).unwrap();
        std::fs::write(&path, "").unwrap();
        assert_eq!(
            create_config(path.clone(), &[]).cli.execution.ddl_path,
            expected
        );

        // Bare file name: the DDL file is in the current directory.
        assert_eq!(
            ddl_path_for_config(Path::new("config.toml")),
            PathBuf::from("ddl.sql")
        );
        assert_eq!(ddl_path_for_config(Path::new("")), PathBuf::from("ddl.sql"));
    }

    #[test]
    fn explicit_ddl_paths_are_kept_and_shared_flows_to_sections() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        std::fs::write(&path, "[shared]\nddl_path = \"/shared/ddl.sql\"\n").unwrap();
        let cfg = create_config(path.clone(), &[]);
        assert_eq!(cfg.shared.ddl_path, Some(PathBuf::from("/shared/ddl.sql")));
        // A section without ddl_path uses the shared value.
        assert_eq!(
            cfg.cli.execution.ddl_path,
            Some(PathBuf::from("/shared/ddl.sql"))
        );

        std::fs::write(
            &path,
            "[shared]\nddl_path = \"/shared/ddl.sql\"\n[cli.execution]\nddl_path = \"/cli/ddl.sql\"\n",
        )
        .unwrap();
        let cfg = create_config(path.clone(), &[]);
        assert_eq!(cfg.shared.ddl_path, Some(PathBuf::from("/shared/ddl.sql")));
        assert_eq!(
            cfg.cli.execution.ddl_path,
            Some(PathBuf::from("/cli/ddl.sql"))
        );

        // An override counts as an explicit value.
        let overrides = [(
            "cli.execution.ddl_path".to_string(),
            "/override/ddl.sql".to_string(),
        )];
        let cfg = create_config(path, &overrides);
        assert_eq!(
            cfg.cli.execution.ddl_path,
            Some(PathBuf::from("/override/ddl.sql"))
        );
    }

    #[test]
    fn invalid_config_still_uses_config_directory_for_ddl() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        std::fs::write(&path, "[repl]\nviewport_height = \"not a number\"\n").unwrap();
        let cfg = create_config(path, &[]);
        assert_eq!(cfg.shared.ddl_path, Some(dir.path().join("ddl.sql")));
    }

    #[test]
    fn db_path_defaults_to_app_name() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        let base = directories::BaseDirs::new().unwrap();

        let dft = create_config(path.clone(), &[]);
        assert_eq!(
            dft.db.path,
            Url::from_directory_path(base.data_dir().join("dft")).unwrap()
        );
        assert_eq!(dft.db.path, default_db_path());

        let custom = create_config_for_app(path.clone(), &[], "my-app");
        assert_eq!(
            custom.db.path,
            Url::from_directory_path(base.data_dir().join("my-app")).unwrap()
        );
        assert!(custom.db.path.as_str().ends_with('/'));

        // Empty app name uses dft.
        assert_eq!(
            create_config_for_app(path.clone(), &[], "").db.path,
            dft.db.path
        );

        // Spaces and Unicode are percent-encoded and round-trip.
        let unicode = db_path_for_app("my app ü");
        assert_eq!(
            unicode.to_file_path().unwrap(),
            base.data_dir().join("my app ü")
        );

        // An explicit db.path is kept.
        std::fs::write(&path, "[db]\npath = \"file:///explicit/db/\"\n").unwrap();
        assert_eq!(
            create_config_for_app(path, &[], "my-app").db.path.as_str(),
            "file:///explicit/db/"
        );
    }

    #[test]
    fn config_get_shows_path_defaults() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        let output = get_config_values_for_app(
            &path,
            &[],
            &["shared.ddl_path".to_string(), "db.path".to_string()],
            "my-app",
        )
        .unwrap();
        assert!(output.contains(&dir.path().join("ddl.sql").display().to_string()));
        assert!(output.contains("my-app/"));
    }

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

    #[test]
    fn parse_key_path_valid_and_invalid_inputs() {
        assert_eq!(parse_key_path("repl").unwrap(), vec!["repl"]);
        assert_eq!(
            parse_key_path("cli.execution.benchmark_iterations").unwrap(),
            vec!["cli", "execution", "benchmark_iterations"]
        );
        assert_eq!(
            parse_key_path(r#"shared.datafusion."datafusion.execution.batch_size""#).unwrap(),
            vec!["shared", "datafusion", "datafusion.execution.batch_size"]
        );
        assert_eq!(
            parse_key_path("shared.datafusion.'datafusion.execution.batch_size'").unwrap(),
            vec!["shared", "datafusion", "datafusion.execution.batch_size"]
        );
        assert_eq!(
            parse_key_path(r#"ext."a\"b\\c".日本語"#).unwrap(),
            vec!["ext", r#"a"b\c"#, "日本語"]
        );

        for invalid in [
            "",
            ".",
            "..",
            ".a",
            "a.",
            "a..b",
            r#""""#,
            "''",
            r#"a."unclosed"#,
            "a.'unclosed",
            r#"a."b"c"#,
            "a.'b'c",
            r#"a"b"#,
            "a'b",
            r#"a."\x""#,
        ] {
            assert!(
                parse_key_path(invalid).is_err(),
                "expected invalid key path: {invalid}"
            );
        }
    }

    #[test]
    fn get_config_values_handles_missing_and_empty_files() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("missing.toml");

        let full = get_config_values(&missing, &[], &[]).unwrap();
        assert!(full.contains("[repl]"));
        assert!(full.contains("viewport_height = 25"));

        let single =
            get_config_values(&missing, &[], &["repl.viewport_height".to_string()]).unwrap();
        assert_eq!(single, "repl.viewport_height = 25");

        let empty = dir.path().join("empty.toml");
        std::fs::write(&empty, "").unwrap();
        let multi = get_config_values(
            &empty,
            &[],
            &[
                "repl.viewport_height".to_string(),
                "cli.execution.benchmark_iterations".to_string(),
                "repl.viewport_height".to_string(),
            ],
        )
        .unwrap();
        assert_eq!(
            multi,
            "repl.viewport_height = 25\ncli.execution.benchmark_iterations = 10\nrepl.viewport_height = 25"
        );
    }

    #[test]
    fn get_config_values_formats_sections_overrides_and_errors() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        std::fs::write(
            &path,
            r#"
            [repl]
            viewport_height = 12

            [custom_ext]
            tags = ["a", "b"]
            "#,
        )
        .unwrap();

        let mixed = get_config_values(
            &path,
            &[("cli.execution.benchmark_iterations".into(), "7".into())],
            &[
                "repl".to_string(),
                "cli.execution.benchmark_iterations".to_string(),
                "custom_ext.tags".to_string(),
            ],
        )
        .unwrap();
        assert_eq!(
            mixed,
            "[repl]\nviewport_height = 12\n\ncli.execution.benchmark_iterations = 7\ncustom_ext.tags = [\"a\", \"b\"]"
        );

        let err = get_config_values(
            &path,
            &[],
            &[
                "repl.viewport_height".to_string(),
                "missing.one".to_string(),
                "repl.viewport_height.nested".to_string(),
            ],
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("missing.one"));
        assert!(err.contains("repl.viewport_height.nested"));

        let broken = dir.path().join("broken.toml");
        std::fs::write(&broken, "[repl\nviewport_height = ").unwrap();
        assert!(get_config_values(&broken, &[], &[]).is_err());

        // Passing a directory as config file returns an error.
        assert!(get_config_values(dir.path(), &[], &[]).is_err());
    }

    #[test]
    fn set_config_value_creates_updates_and_preserves_siblings() {
        let dir = tempfile::tempdir().unwrap();
        let nested_path = dir.path().join("nested").join("dir").join("config.toml");

        let stored = set_config_value(&nested_path, "repl.viewport_height", "40").unwrap();
        assert_eq!(stored, toml::Value::Integer(40));
        assert!(nested_path.exists());

        let stored =
            set_config_value(&nested_path, "cli.execution.benchmark_iterations", "3").unwrap();
        assert_eq!(stored, toml::Value::Integer(3));

        // Verify both values persist and unrelated keys are preserved.
        let out = get_config_values(
            &nested_path,
            &[],
            &[
                "repl.viewport_height".to_string(),
                "cli.execution.benchmark_iterations".to_string(),
            ],
        )
        .unwrap();
        assert_eq!(
            out,
            "repl.viewport_height = 40\ncli.execution.benchmark_iterations = 3"
        );
    }

    #[test]
    fn set_config_value_handles_types_boundaries_unicode_and_quoted_keys() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");

        // Boundary integers for u16.
        assert_eq!(
            set_config_value(&path, "repl.viewport_height", "0").unwrap(),
            toml::Value::Integer(0)
        );
        assert_eq!(
            set_config_value(&path, "repl.viewport_height", "65535").unwrap(),
            toml::Value::Integer(65535)
        );

        // Numeric string fallback for string-typed fields.
        assert_eq!(
            set_config_value(&path, "cli.execution.catalog.name", "12345").unwrap(),
            toml::Value::String("12345".to_string())
        );
        assert_eq!(
            set_config_value(
                &path,
                r#"shared.datafusion."datafusion.execution.batch_size""#,
                "4096"
            )
            .unwrap(),
            toml::Value::String("4096".to_string())
        );

        // Booleans, floats, i64 limits, non-finite float strings, empty/whitespace, Unicode.
        assert_eq!(
            set_config_value(&path, "ext.flag", "true").unwrap(),
            toml::Value::Boolean(true)
        );
        assert_eq!(
            set_config_value(&path, "ext.min_i64", &i64::MIN.to_string()).unwrap(),
            toml::Value::Integer(i64::MIN)
        );
        assert_eq!(
            set_config_value(&path, "ext.max_i64", &i64::MAX.to_string()).unwrap(),
            toml::Value::Integer(i64::MAX)
        );
        assert_eq!(
            set_config_value(&path, "ext.ratio", "-1.25").unwrap(),
            toml::Value::Float(-1.25)
        );
        for non_finite in ["nan", "NaN", "inf", "-inf", "infinity"] {
            assert_eq!(
                set_config_value(&path, "ext.special", non_finite).unwrap(),
                toml::Value::String(non_finite.to_string())
            );
        }
        assert_eq!(
            set_config_value(&path, "ext.empty", "").unwrap(),
            toml::Value::String(String::new())
        );
        assert_eq!(
            set_config_value(&path, "ext.spaces", "   ").unwrap(),
            toml::Value::String("   ".to_string())
        );
        assert_eq!(
            set_config_value(&path, "ext.unicode", "café\n日本語\t\u{0007}").unwrap(),
            toml::Value::String("café\n日本語\t\u{0007}".to_string())
        );

        let batch_size = get_config_values(
            &path,
            &[],
            &[r#"shared.datafusion."datafusion.execution.batch_size""#.to_string()],
        )
        .unwrap();
        assert_eq!(
            batch_size,
            r#"shared.datafusion."datafusion.execution.batch_size" = "4096""#
        );
    }

    #[test]
    fn set_config_value_rejects_invalid_updates_without_modifying_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        let original = "[repl]\nviewport_height = 25\n\n[ext]\nleaf = \"keep\"\n";
        std::fs::write(&path, original).unwrap();

        for (key, value) in [
            ("repl.viewport_height", "-1"),
            ("repl.viewport_height", "65536"),
            ("repl.viewport_height", "tall"),
            ("repl", "123"),
            ("db.path", "not a valid url"),
            ("ext.leaf.child", "1"),
            ("", "1"),
            ("a..b", "1"),
        ] {
            assert!(
                set_config_value(&path, key, value).is_err(),
                "expected error for {key}={value}"
            );
            assert_eq!(std::fs::read_to_string(&path).unwrap(), original);
        }

        // Corrupt existing file must not be overwritten.
        let corrupt = dir.path().join("corrupt.toml");
        let bad_toml = "[repl\nviewport_height = 25";
        std::fs::write(&corrupt, bad_toml).unwrap();
        assert!(set_config_value(&corrupt, "repl.viewport_height", "10").is_err());
        assert_eq!(std::fs::read_to_string(&corrupt).unwrap(), bad_toml);

        // Directory target must fail cleanly.
        assert!(set_config_value(dir.path(), "repl.viewport_height", "10").is_err());
    }

    #[test]
    fn config_handles_deep_nesting_large_key_counts_and_concurrency() {
        let dir = tempfile::tempdir().unwrap();

        // Deeply nested extension path (50 levels).
        let deep_path = dir.path().join("deep.toml");
        let deep_key = (0..50)
            .map(|i| format!("l{i}"))
            .collect::<Vec<_>>()
            .join(".");
        set_config_value(&deep_path, &deep_key, "42").unwrap();
        let got = get_config_values(&deep_path, &[], std::slice::from_ref(&deep_key)).unwrap();
        assert_eq!(got, format!("{deep_key} = 42"));

        // Large config with 1000 keys queried in a single call.
        let large_path = dir.path().join("large.toml");
        let mut toml_text = String::from("[bulk]\n");
        let mut keys = Vec::with_capacity(1000);
        for i in 0..1000 {
            toml_text.push_str(&format!("k{i} = {i}\n"));
            keys.push(format!("bulk.k{i}"));
        }
        std::fs::write(&large_path, toml_text).unwrap();
        let rendered = get_config_values(&large_path, &[], &keys).unwrap();
        assert_eq!(rendered.lines().count(), 1000);
        assert!(rendered.starts_with("bulk.k0 = 0\n"));
        assert!(rendered.ends_with("bulk.k999 = 999"));

        // Concurrent atomic writes leave a valid TOML file with no temp leftovers.
        let concurrent_path = dir.path().join("concurrent.toml");
        std::fs::write(&concurrent_path, "[repl]\nviewport_height = 25\n").unwrap();
        std::thread::scope(|scope| {
            for i in 0..8u16 {
                let path_ref = &concurrent_path;
                scope.spawn(move || {
                    set_config_value(path_ref, "repl.viewport_height", &(20 + i).to_string())
                        .unwrap();
                });
            }
        });
        let parsed = load_config_toml(&concurrent_path).unwrap();
        let height = parsed["repl"]["viewport_height"].as_integer().unwrap();
        assert!((20..28).contains(&height));
    }
}
