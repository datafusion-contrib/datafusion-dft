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

//! `datafusion-dft` (`dft`): a batteries-included, extensible Apache DataFusion
//! application suite providing CLI, inline REPL, TUI, FlightSQL server, and HTTP
//! server interfaces.
//!
//! # Extending `dft`
//!
//! Downstream crates can embed the full `dft` binary experience while adding
//! custom DataFusion extensions (catalogs, table providers, object stores,
//! UDFs/UDTFs, or `SessionStateBuilder` hooks) via [`DftRunner`]:
//!
//! ```no_run
//! use std::sync::Arc;
//! use datafusion_dft::{DftRunner, ExecutionConfig, Extension};
//!
//! fn main() -> color_eyre::Result<()> {
//!     DftRunner::new()
//!         .with_session_hook(|ctx, _cfg| {
//!             let _ = ctx;
//!             Ok(())
//!         })
//!         .run()
//! }
//! ```

pub mod args;
pub mod cli;
pub mod config;
pub mod db;
pub mod execution;
pub mod repl;
pub mod runner;
#[cfg(any(feature = "flightsql", feature = "http"))]
pub mod server;
#[cfg(feature = "tui")]
#[doc(hidden)]
pub mod telemetry;
#[doc(hidden)]
pub mod test_utils;
pub mod tpch;
#[cfg(feature = "tui")]
pub mod tui;

pub use args::DftArgs;
pub use config::AppConfig;
pub use datafusion;
pub use datafusion_app;
pub use datafusion_app::async_trait;
pub use datafusion_app::config::ExecutionConfig;
pub use datafusion_app::extensions::{DftSessionStateBuilder, Extension};
pub use execution::{AppExecution, SessionHook};
pub use runner::DftRunner;

pub const APP_NAME: &str = "dft";
