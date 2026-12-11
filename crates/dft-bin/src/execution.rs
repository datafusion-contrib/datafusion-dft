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

pub use datafusion_app::{collect_plan_io_stats, ExecutionStats};

use crate::config::AppConfig;
use crate::db::register_db;
use color_eyre::Result;
use datafusion::prelude::*;
use datafusion_app::config::ExecutionConfig;
use datafusion_app::extensions::{DftSessionStateBuilder, Extension};
#[cfg(feature = "flightsql")]
use datafusion_app::flightsql::{FlightSQLClient, FlightSQLContext};
use datafusion_app::{local::ExecutionContext, ExecOptions, ExecResult};
use std::sync::Arc;

/// Callback invoked after the [`SessionContext`] and built-in/custom extensions
/// have been initialized, allowing downstream wrappers to register UDFs, UDTFs,
/// tables, or catalogs directly against the session.
pub type SessionHook = Arc<dyn Fn(&mut SessionContext, &AppConfig) -> Result<()> + Send + Sync>;

/// Customizes how `dft` builds its [`ExecutionContext`] across all modes
/// (CLI, REPL, FlightSQL server, and HTTP server).
#[derive(Clone)]
pub(crate) struct ExecutionCustomizer {
    pub(crate) app_name: String,
    pub(crate) extensions: Vec<Arc<dyn Extension>>,
    pub(crate) session_hooks: Vec<SessionHook>,
    pub(crate) repl_commands: Vec<crate::repl::ReplCommand>,
}

impl Default for ExecutionCustomizer {
    fn default() -> Self {
        Self {
            app_name: crate::APP_NAME.to_string(),
            extensions: Vec::new(),
            session_hooks: Vec::new(),
            repl_commands: Vec::new(),
        }
    }
}

impl ExecutionCustomizer {
    /// Build a local [`ExecutionContext`] with built-in and custom [`Extension`]
    /// implementations registered, without scanning the local DB directory.
    pub(crate) async fn build_execution_ctx_base(
        &self,
        exec_config: &ExecutionConfig,
    ) -> Result<ExecutionContext> {
        let session_state = DftSessionStateBuilder::try_new(Some(exec_config.clone()))?
            .with_extensions()
            .await?
            .with_additional_extensions(&self.extensions)
            .await?
            .build()?;
        let mut execution_ctx = ExecutionContext::try_new(
            exec_config,
            session_state,
            &self.app_name,
            env!("CARGO_PKG_VERSION"),
        )?;
        execution_ctx.register_enabled_extensions().await?;
        execution_ctx.register_extensions(&self.extensions).await?;
        Ok(execution_ctx)
    }

    /// Build a local [`ExecutionContext`] with all built-in extensions, custom
    /// [`Extension`] implementations, database catalog, and session hooks applied.
    pub(crate) async fn build_execution_ctx(
        &self,
        exec_config: &ExecutionConfig,
        app_config: &AppConfig,
    ) -> Result<ExecutionContext> {
        let mut execution_ctx = self.build_execution_ctx_base(exec_config).await?;
        register_db(execution_ctx.session_ctx(), &app_config.db).await?;
        for hook in &self.session_hooks {
            hook(execution_ctx.session_ctx_mut(), app_config)?;
        }
        Ok(execution_ctx)
    }
}

/// Provides all core execution functionality for execution queries from either a local
/// `SessionContext` or a remote `FlightSQL` service
#[derive(Clone, Debug)]
pub struct AppExecution {
    local: ExecutionContext,
    #[cfg(feature = "flightsql")]
    flightsql: FlightSQLContext,
}

impl AppExecution {
    pub fn new(local: ExecutionContext) -> Self {
        Self {
            local,
            #[cfg(feature = "flightsql")]
            flightsql: FlightSQLContext::default(),
        }
    }

    pub fn execution_ctx(&self) -> &ExecutionContext {
        &self.local
    }

    pub fn session_ctx(&self) -> &SessionContext {
        self.local.session_ctx()
    }

    #[cfg(feature = "flightsql")]
    pub fn flightsql_client(&self) -> &FlightSQLClient {
        self.flightsql.client()
    }

    #[cfg(feature = "flightsql")]
    pub fn flightsql_ctx(&self) -> &FlightSQLContext {
        &self.flightsql
    }

    #[cfg(feature = "flightsql")]
    pub fn with_flightsql_ctx(&mut self, flightsql_ctx: FlightSQLContext) {
        self.flightsql = flightsql_ctx;
    }

    pub async fn execute_sql_with_opts(&self, sql: &str, opts: ExecOptions) -> Result<ExecResult> {
        #[cfg(feature = "flightsql")]
        if opts.flightsql {
            return self
                .flightsql
                .execute_sql_with_opts(sql, opts)
                .await
                .map_err(|e| e.into());
        }

        // If flightsql is not enabled or `opts.flightsql` is false, fall back to local:
        self.local
            .execute_sql_with_opts(sql, opts)
            .await
            .map_err(|e| e.into())
    }
}
