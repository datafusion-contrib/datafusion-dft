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

//! [`DftRunner`]: extensible application runner for `dft` and downstream wrappers.

use std::future::Future;
use std::path::PathBuf;
use std::sync::Arc;

use clap::{CommandFactory, Parser};
use color_eyre::Result;
use datafusion::prelude::SessionContext;
use datafusion_app::config::ExecutionConfig;
use datafusion_app::extensions::Extension;
use datafusion_app::local::ExecutionContext;
#[cfg(feature = "http")]
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

use crate::args::{Command, ConfigCommand, DftArgs};
use crate::config::{
    create_config_for_app, get_config_values_for_app, set_config_value, AppConfig,
};
use crate::execution::ExecutionCustomizer;
use crate::repl::{ReplCommand, ReplCommandContext, ReplCommandOutput};
#[cfg(any(feature = "flightsql", feature = "http"))]
use crate::server;
use crate::{cli, repl, tpch};

/// Extensible entrypoint for running `dft` across all supported interfaces
/// (CLI, inline REPL, FlightSQL server, and HTTP server).
///
/// Downstream crates can embed the full `dft` binary experience while adding
/// custom DataFusion extensions, UDFs/UDTFs, catalogs, or object stores:
///
/// ```no_run
/// use std::sync::Arc;
/// use datafusion_dft::DftRunner;
///
/// fn main() -> color_eyre::Result<()> {
///     DftRunner::new()
///         .with_session_hook(|ctx, _cfg| {
///             // Register custom UDFs, UDTFs, tables, or catalogs on `ctx`
///             let _ = ctx;
///             Ok(())
///         })
///         .run()
/// }
/// ```
#[derive(Clone, Default)]
pub struct DftRunner {
    customizer: ExecutionCustomizer,
    config_path: Option<PathBuf>,
}

impl DftRunner {
    /// Create a new runner with default settings (`app_name = "dft"`).
    pub fn new() -> Self {
        Self::default()
    }

    /// Override the application name used for shell completions, the inline REPL
    /// prompt/banner, and the internal application metadata table.
    ///
    /// The default local DB directory is `<platform data dir>/<name>/`. The default
    /// config file stays at `~/.config/dft/config.toml` unless you call
    /// [`Self::with_config_path`] or pass `--config`.
    pub fn with_app_name(mut self, name: impl Into<String>) -> Self {
        self.customizer.app_name = name.into();
        self
    }

    /// Set the default configuration file path for this runner.
    ///
    /// Wrappers can point to any application-specific file instead of
    /// `~/.config/dft/config.toml`. An explicit `--config` CLI flag still overrides
    /// this path. The default DDL file is `ddl.sql` in the same directory.
    pub fn with_config_path(mut self, path: impl Into<PathBuf>) -> Self {
        self.config_path = Some(path.into());
        self
    }

    /// Resolve the effective configuration file path for `cli`.
    ///
    /// Precedence: explicit `--config` argument, then [`Self::with_config_path`],
    /// then the default `<data_dir>/config.toml`.
    pub fn resolve_config_path(&self, cli: &DftArgs) -> PathBuf {
        cli.config_path_or(self.config_path.as_deref())
    }

    /// Register a custom [`Extension`] that will be applied in every execution mode
    /// (CLI, REPL, FlightSQL server, and HTTP server).
    pub fn with_extension(mut self, extension: Arc<dyn Extension>) -> Self {
        self.customizer.extensions.push(extension);
        self
    }

    /// Register multiple custom [`Extension`] implementations.
    pub fn with_extensions(
        mut self,
        extensions: impl IntoIterator<Item = Arc<dyn Extension>>,
    ) -> Self {
        self.customizer.extensions.extend(extensions);
        self
    }

    /// Register a hook invoked after [`SessionContext`] creation and extension
    /// registration in every execution mode.
    pub fn with_session_hook<F>(mut self, hook: F) -> Self
    where
        F: Fn(&mut SessionContext, &AppConfig) -> Result<()> + Send + Sync + 'static,
    {
        self.customizer.session_hooks.push(Arc::new(hook));
        self
    }

    /// Register a custom inline REPL command invoked as `\\name [args]`.
    ///
    /// The handler receives the text after the command name and the REPL's
    /// [`AppExecution`](crate::AppExecution), and returns text to print, SQL to
    /// execute, or SQL to place in the editor for review. `description` is listed by `\\?`. Registering a name twice
    /// replaces the earlier command.
    ///
    /// ```no_run
    /// use datafusion_dft::{DftRunner, ReplCommandOutput};
    ///
    /// fn main() -> color_eyre::Result<()> {
    ///     DftRunner::new()
    ///         .with_repl_command("tables", "List tables", |_ctx| async {
    ///             Ok(ReplCommandOutput::Sql("SHOW TABLES".into()))
    ///         })?
    ///         .run()
    /// }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns an error if `name` is empty, contains whitespace or `;`, or is
    /// the name of a built-in command (`q`, `?` or `update`).
    pub fn with_repl_command<F, Fut>(
        mut self,
        name: impl Into<String>,
        description: impl Into<String>,
        handler: F,
    ) -> Result<Self>
    where
        F: Fn(ReplCommandContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<ReplCommandOutput>> + Send + 'static,
    {
        self.customizer
            .repl_commands
            .push(ReplCommand::try_new(name, description, handler)?);
        Ok(self)
    }

    /// Build a local [`ExecutionContext`] configured with all built-in extensions,
    /// custom extensions, and session hooks registered on this runner.
    pub async fn build_execution_ctx(
        &self,
        exec_config: &ExecutionConfig,
        app_config: &AppConfig,
    ) -> Result<ExecutionContext> {
        self.customizer
            .build_execution_ctx(exec_config, app_config)
            .await
    }

    /// Parse [`DftArgs`] from process arguments, load config, and run the application.
    pub fn run(self) -> Result<()> {
        let cli = DftArgs::parse();
        self.run_with_args(cli)
    }

    /// Load config for pre-parsed [`DftArgs`] and run the application.
    ///
    /// Useful when a downstream wrapper flattens [`DftArgs`] into its own
    /// `#[derive(clap::Parser)]` struct.
    pub fn run_with_args(self, cli: DftArgs) -> Result<()> {
        if cli.repl && cli.command.is_some() {
            return Err(color_eyre::eyre::eyre!(
                "--repl cannot be combined with a subcommand"
            ));
        }

        if let Some(Command::Config { command }) = &cli.command {
            return self.run_config_command(&cli, command);
        }

        let cfg = create_config_for_app(
            self.resolve_config_path(&cli),
            cli.set.as_deref().unwrap_or_default(),
            &self.customizer.app_name,
        );
        self.run_with_args_and_config(cli, cfg)
    }

    /// Run the application with pre-parsed [`DftArgs`] and [`AppConfig`],
    /// creating the standard Tokio IO runtime.
    pub fn run_with_args_and_config(self, cli: DftArgs, cfg: AppConfig) -> Result<()> {
        if cli.repl && cli.command.is_some() {
            return Err(color_eyre::eyre::eyre!(
                "--repl cannot be combined with a subcommand"
            ));
        }

        if let Some(format) = cli.print_format_options {
            cli::print_format_options(format);
            return Ok(());
        }

        if let Some(Command::Config { command }) = &cli.command {
            return self.run_config_command(&cli, command);
        }

        if let Some(Command::Completions { shell }) = cli.command {
            clap_complete::generate(
                shell,
                &mut DftArgs::command(),
                &self.customizer.app_name,
                &mut std::io::stdout(),
            );
            return Ok(());
        }

        // With Runtimes configured correctly the main Tokio runtime should only be used for
        // network IO, in which a single thread should be sufficient.
        //
        // Ref: https://github.com/datafusion-contrib/datafusion-dft/pull/247#discussion_r1848270250
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()?;

        runtime.block_on(self.run_async(cli, cfg))
    }

    fn run_config_command(&self, cli: &DftArgs, command: &ConfigCommand) -> Result<()> {
        let config_path = self.resolve_config_path(cli);
        match command {
            ConfigCommand::Get { keys } => {
                let output = get_config_values_for_app(
                    &config_path,
                    cli.set.as_deref().unwrap_or_default(),
                    keys,
                    &self.customizer.app_name,
                )?;
                if !output.is_empty() {
                    println!("{output}");
                }
                Ok(())
            }
            ConfigCommand::Set { key, value } => {
                let stored = set_config_value(&config_path, key, value)?;
                println!("Updated {}: {key} = {stored}", config_path.display());
                Ok(())
            }
        }
    }

    /// Run the application asynchronously inside an existing Tokio runtime.
    pub async fn run_async(self, cli: DftArgs, cfg: AppConfig) -> Result<()> {
        if let Some(Command::Config { command }) = &cli.command {
            return self.run_config_command(&cli, command);
        }
        if should_init_env_logger(&cli) {
            let _ = env_logger::try_init();
        }

        // Start tokio metrics collection for IO runtime when running servers
        #[cfg(any(feature = "flightsql", feature = "http"))]
        let _io_metrics_collector = {
            use datafusion_app::observability::TokioMetricsCollector;
            use std::time::Duration;

            let is_server = match &cli.command {
                #[cfg(feature = "http")]
                Some(Command::ServeHttp { .. }) => true,
                #[cfg(feature = "flightsql")]
                Some(Command::ServeFlightSql { .. }) => true,
                _ => false,
            };

            if is_server {
                Some(TokioMetricsCollector::start_current(
                    "io_runtime".to_string(),
                    Duration::from_secs(10),
                ))
            } else {
                None
            }
        };

        if let Some(Command::GenerateTpch {
            scale_factor,
            format,
        }) = cli.command
        {
            tpch::generate_with_customizer(cfg.clone(), scale_factor, format, &self.customizer)
                .await?;
            return Ok(());
        }

        #[cfg(feature = "flightsql")]
        {
            if matches!(cli.command, Some(Command::FlightSql { .. })) {
                cli::try_run_with_customizer(cli, cfg, &self.customizer).await?;
                return Ok(());
            } else if let Some(Command::ServeFlightSql { .. }) = cli.command {
                server::flightsql::try_run_with_customizer(
                    cli.clone(),
                    cfg.clone(),
                    &self.customizer,
                )
                .await?;
                return Ok(());
            }
        }

        #[cfg(feature = "http")]
        {
            if let Some(Command::ServeHttp { .. }) = cli.command {
                let _ = tracing_subscriber::registry()
                    .with(
                        tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(
                            |_| {
                                format!(
                                    "{}=debug,tower_http=debug,axum=trace",
                                    env!("CARGO_CRATE_NAME")
                                )
                                .into()
                            },
                        ),
                    )
                    .with(tracing_subscriber::fmt::layer().without_time())
                    .try_init();
                server::http::try_run_with_customizer(cli.clone(), cfg.clone(), &self.customizer)
                    .await?;
                return Ok(());
            }
        }

        if !cli.files.is_empty() || !cli.commands.is_empty() {
            cli::try_run_with_customizer(cli, cfg, &self.customizer).await?;
        } else {
            let config_path = self.resolve_config_path(&cli);
            repl::try_run_with_customizer(cli, cfg, &self.customizer, &config_path).await?;
        }

        Ok(())
    }
}

// TODO: FlightSQL should use tracing
fn should_init_env_logger(cli: &DftArgs) -> bool {
    #[cfg(feature = "flightsql")]
    if let Some(Command::ServeFlightSql { .. }) = cli.command {
        return true;
    }

    if let Some(Command::GenerateTpch { .. }) = cli.command {
        return true;
    }
    if !cli.files.is_empty() || !cli.commands.is_empty() {
        return true;
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::create_config;
    use datafusion::arrow::array::Int64Array;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::datasource::MemTable;
    use futures::TryStreamExt;
    use serde::Deserialize;

    #[derive(Debug, Deserialize)]
    struct SampleExtConfig {
        answer: i64,
    }

    #[derive(Debug)]
    struct SampleTableExtension;

    #[crate::async_trait]
    impl Extension for SampleTableExtension {
        async fn register_on_ctx(
            &self,
            config: &ExecutionConfig,
            ctx: &mut SessionContext,
        ) -> datafusion::common::Result<()> {
            let answer = config
                .extension_config::<SampleExtConfig>("sample_ext")
                .ok()
                .flatten()
                .map(|c| c.answer)
                .unwrap_or(1);
            let schema = Arc::new(Schema::new(vec![Field::new(
                "answer",
                DataType::Int64,
                false,
            )]));
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int64Array::from(vec![answer]))],
            )?;
            let table = MemTable::try_new(schema, vec![vec![batch]])?;
            ctx.register_table("sample_ext_table", Arc::new(table))?;
            Ok(())
        }
    }

    #[tokio::test]
    async fn runner_applies_custom_extension_and_session_hook() {
        let dir = tempfile::tempdir().unwrap();
        let cfg_path = dir.path().join("config.toml");
        std::fs::write(
            &cfg_path,
            r#"
            [shared.sample_ext]
            answer = 42

            [top_level_ext]
            answer = 99
            "#,
        )
        .unwrap();

        let cfg = create_config(cfg_path, &[]);
        let top_cfg: SampleExtConfig = cfg
            .extension_config("top_level_ext")
            .unwrap()
            .expect("top-level extension config should be captured");
        assert_eq!(top_cfg.answer, 99);

        let runner = DftRunner::new()
            .with_app_name("custom-dft")
            .with_extension(Arc::new(SampleTableExtension))
            .with_session_hook(|ctx, app_cfg| {
                let val = app_cfg
                    .extension_config::<SampleExtConfig>("top_level_ext")?
                    .map(|c| c.answer)
                    .unwrap_or(0);
                let schema = Arc::new(Schema::new(vec![Field::new(
                    "hook_val",
                    DataType::Int64,
                    false,
                )]));
                let batch = RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![Arc::new(Int64Array::from(vec![val]))],
                )?;
                let table = MemTable::try_new(schema, vec![vec![batch]])?;
                ctx.register_table("hook_table", Arc::new(table))?;
                Ok(())
            });

        let exec_ctx = runner
            .build_execution_ctx(&cfg.shared, &cfg)
            .await
            .expect("build_execution_ctx should succeed");

        let batches: Vec<RecordBatch> = exec_ctx
            .execute_sql("SELECT answer, hook_val FROM sample_ext_table, hook_table")
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(batches.len(), 1);
        let answers = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let hook_vals = batches[0]
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(answers.value(0), 42);
        assert_eq!(hook_vals.value(0), 99);

        // Also confirm custom app_name was registered as the metadata catalog
        assert!(exec_ctx.session_ctx().catalog("dft").is_some());
    }

    #[test]
    fn dft_args_can_be_flattened_into_wrapper_parser() {
        #[derive(Parser)]
        struct WrapperArgs {
            #[arg(long)]
            custom_flag: bool,
            #[command(flatten)]
            dft: DftArgs,
        }

        let parsed =
            WrapperArgs::try_parse_from(["my-dft", "--custom-flag", "-c", "SELECT 1"]).unwrap();
        assert!(parsed.custom_flag);
        assert_eq!(parsed.dft.commands, vec!["SELECT 1"]);
    }

    #[test]
    fn runner_with_config_path_resolution_and_config_subcommand() {
        let dir = tempfile::tempdir().unwrap();
        let custom_path = dir.path().join("my-app").join("settings.toml");
        let cli_override_path = dir.path().join("override.toml");

        let runner = DftRunner::new()
            .with_app_name("my-app")
            .with_config_path(&custom_path);

        // Without --config, runner resolves to with_config_path.
        let args = DftArgs::try_parse_from(["my-app", "config", "get"]).unwrap();
        assert_eq!(runner.resolve_config_path(&args), custom_path);

        // Explicit --config overrides with_config_path.
        let args_override = DftArgs::try_parse_from([
            "my-app",
            "--config",
            cli_override_path.to_str().unwrap(),
            "config",
            "get",
        ])
        .unwrap();
        assert_eq!(
            runner.resolve_config_path(&args_override),
            cli_override_path
        );

        // Default runner without with_config_path uses DftArgs::config_path.
        let default_runner = DftRunner::new();
        assert_eq!(
            default_runner.resolve_config_path(&args),
            args.config_path()
        );

        // Running `config set` writes to the configured runner path.
        let set_args =
            DftArgs::try_parse_from(["my-app", "config", "set", "repl.viewport_height", "33"])
                .unwrap();
        runner.clone().run_with_args(set_args).unwrap();
        assert!(custom_path.exists());
        assert!(!cli_override_path.exists());
        assert_eq!(
            create_config(custom_path.clone(), &[]).repl.viewport_height,
            33
        );

        // Running `config get` via runner succeeds against the configured path.
        let get_args = DftArgs::try_parse_from([
            "my-app",
            "config",
            "get",
            "repl.viewport_height",
            "cli.execution.benchmark_iterations",
        ])
        .unwrap();
        runner.clone().run_with_args(get_args).unwrap();

        // --repl combined with config subcommand returns an error.
        let invalid_args = DftArgs::try_parse_from(["my-app", "--repl", "config", "get"]).unwrap();
        assert!(runner.run_with_args(invalid_args).is_err());
    }
}
