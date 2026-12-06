# Extending `dft`

`datafusion-dft` can be used as a library to build a custom binary that inherits all of `dft`'s interfaces (CLI, inline REPL, TUI, FlightSQL server, HTTP server, benchmarking, and shell completions) while registering your own DataFusion extensions.

Use this pattern when you want private or domain-specific catalogs, table providers, object stores, file formats, UDFs/UDTFs, or optimizer rules without forking the `dft` repository.

## Quickstart

Add `datafusion-dft` to your `Cargo.toml` and enable the features you want:

```toml
[dependencies]
color-eyre = "0.6"
datafusion-dft = { version = "0.4", features = ["tui", "s3", "flightsql", "http"] }
serde = { version = "1", features = ["derive"] }
```

`datafusion-dft` re-exports `datafusion`, `datafusion_app`, `DftRunner`, `DftArgs`, `AppConfig`, `ExecutionConfig`, `Extension`, `DftSessionStateBuilder`, `AppExecution`, `SessionHook`, and `async_trait` at the crate root so you do not need separate dependencies to match versions.

Create a minimal `src/main.rs`:

```rust
use std::sync::Arc;
use datafusion_dft::DftRunner;

fn main() -> color_eyre::Result<()> {
    DftRunner::new()
        .with_app_name("my-dft")
        .with_extension(Arc::new(MyCatalogExtension))
        .run()
}
```

## Implementing `Extension`

Implement the `Extension` trait to plug into session initialization across every interface:

- `register(&self, config: &ExecutionConfig, builder: &mut DftSessionStateBuilder)` runs before `SessionContext` creation. Use it to register object stores (`builder.runtime_env()`), table factories (`add_table_factory`), file formats (`add_file_format_factory`), catalog providers (`add_catalog_provider`), or low-level DataFusion `SessionStateBuilder` hooks (`add_session_state_hook`).
- `register_on_ctx(&self, config: &ExecutionConfig, ctx: &mut SessionContext)` runs after `SessionContext` creation. Use it to register UDFs, UDTFs, UDAFs, UDWFs, tables, or async catalogs directly on the context.

Both methods are `async` and have default no-op implementations, so you only need to implement the one(s) you use. Catalogs added through `builder.add_catalog_provider` are registered alongside DataFusion's default `datafusion` catalog without replacing it.

```rust
use std::sync::Arc;
use datafusion_dft::datafusion::catalog::MemoryCatalogProvider;
use datafusion_dft::datafusion::common::Result;
use datafusion_dft::datafusion::prelude::SessionContext;
use datafusion_dft::{DftSessionStateBuilder, ExecutionConfig, Extension};
use serde::Deserialize;

#[derive(Debug, Deserialize)]
struct MyExtConfig {
    catalog_name: String,
}

#[derive(Debug)]
struct MyCatalogExtension;

#[datafusion_dft::async_trait]
impl Extension for MyCatalogExtension {
    async fn register(
        &self,
        config: &ExecutionConfig,
        builder: &mut DftSessionStateBuilder,
    ) -> Result<()> {
        if let Ok(Some(ext_cfg)) = config.extension_config::<MyExtConfig>("my_ext") {
            let catalog = Arc::new(MemoryCatalogProvider::new());
            builder.add_catalog_provider(&ext_cfg.catalog_name, catalog);
        }
        Ok(())
    }

    async fn register_on_ctx(
        &self,
        _config: &ExecutionConfig,
        ctx: &mut SessionContext,
    ) -> Result<()> {
        // Register custom UDFs, UDTFs, tables, or async catalogs on `ctx`.
        let _ = ctx;
        Ok(())
    }
}
```

### Customizing DataFusion's `SessionStateBuilder`

If your extension needs to install custom `AnalyzerRule`, `OptimizerRule`, `PhysicalOptimizerRule`, `QueryPlanner`, or `ConfigExtension` values, register a hook inside `Extension::register`:

```rust
builder.add_session_state_hook(|state_builder| {
    state_builder.with_analyzer_rule(Arc::new(MyAnalyzerRule))
});
```

## Lightweight Session Hooks

For simple registrations that do not need a full `Extension` struct — or when you need access to the full `AppConfig` — use `DftRunner::with_session_hook`:

```rust
use datafusion_dft::DftRunner;

fn main() -> color_eyre::Result<()> {
    DftRunner::new()
        .with_session_hook(|ctx, app_cfg| {
            let _ = (ctx, app_cfg);
            // Register UDFs, UDTFs, or tables directly on `ctx`.
            Ok(())
        })
        .run()
}
```

Session hooks run after built-in extensions, custom `Extension` implementations, and the local DB catalog (`register_db`).

## Custom Extension Configuration

Unknown TOML tables in `config.toml` are preserved on both `ExecutionConfig` and `AppConfig` so extensions can define their own configuration schema:

```toml
# Shared across CLI, REPL, TUI, and servers (can be overridden per mode)
[shared.my_ext]
catalog_name = "internal"
timeout_secs = 30

# Mode-specific override (deep-merged with [shared.my_ext])
[cli.execution.my_ext]
timeout_secs = 5

# Top-level section accessible via AppConfig::extension_config
[top_level_ext]
enabled = true
```

Values can also be overridden from the command line with `--set`:

```sh
my-dft --set shared.my_ext.timeout_secs=10 -c "SELECT 1"
```

Read typed config structs inside your extension or hook:

```rust
let ext_cfg: Option<MyExtConfig> = config.extension_config("my_ext")?;
```

## Adding Custom CLI Flags

`DftArgs` can be flattened into your own `clap::Parser` struct so you can add wrapper-specific flags while keeping all `dft` flags and subcommands:

```rust
use clap::Parser;
use datafusion_dft::{DftArgs, DftRunner};

#[derive(Parser)]
struct MyArgs {
    /// Custom wrapper flag
    #[arg(long)]
    profile: Option<String>,

    #[command(flatten)]
    dft: DftArgs,
}

fn main() -> color_eyre::Result<()> {
    let args = MyArgs::parse();
    // Inspect `args.profile` and configure extensions accordingly.
    DftRunner::new().run_with_args(args.dft)
}
```

Use `DftRunner::run_with_args_and_config` if you also want to modify `AppConfig` before startup, or `DftRunner::run_async` if you already manage your own Tokio runtime.

## Application Name

`DftRunner::with_app_name("my-dft")` updates:

- The binary name used by `completions <shell>`.
- The inline REPL prompt (`my-dft> `) and startup banner.
- The application name recorded in the internal metadata catalog.

Default config and data paths remain under `~/.config/dft` unless overridden via `--config` or config settings.

## Execution Modes and Lower-Level Embedding

Extensions registered on `DftRunner` are applied across all execution paths:

| Mode | `Extension` (`register` + `register_on_ctx`) | `with_session_hook` |
|------|----------------------------------------------|---------------------|
| CLI (`-c`, `-f`, `--bench`) | Yes | Yes |
| Inline REPL (`--repl`) | Yes | Yes |
| TUI (`tui` feature) | Yes | Yes |
| FlightSQL Server (`serve-flightsql`) | Yes | Yes |
| HTTP Server (`serve-http`) | Yes | Yes |
| TPC-H Generator (`generate-tpch`) | Yes (object stores / builders) | No |

If you want to embed an individual interface directly rather than using `DftRunner::run`, call `DftRunner::build_execution_ctx` to build a configured `ExecutionContext`, wrap it in `AppExecution::new`, and pass it to `cli::CliApp::new`, `repl::run_with_execution`, `tui::App::new`, `server::flightsql::FlightSqlApp::try_new`, or `server::http::HttpApp::try_new`.
