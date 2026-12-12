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

//! Custom `\name` commands registered by downstream wrappers.
use std::{fmt, future::Future, sync::Arc};

use color_eyre::{eyre::eyre, Result};
use futures::future::BoxFuture;

use crate::execution::AppExecution;

/// What the REPL does after a custom command's handler returns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplCommandOutput {
    /// Print nothing.
    None,
    /// Print text above the prompt.
    Text(String),
    /// Place text (typically SQL) in the prompt's editor without executing it,
    /// so the user can review, edit and submit it.
    Edit(String),
    /// Execute SQL as if it had been typed at the prompt (locally, or against
    /// the FlightSQL server in `--flightsql` mode). Multiple statements are
    /// separated with `;`; a trailing `;` is optional.
    Sql(String),
}

/// Input passed to a custom command's handler.
#[derive(Debug, Clone)]
pub struct ReplCommandContext {
    args: String,
    execution: AppExecution,
}

impl ReplCommandContext {
    pub(super) fn new(args: String, execution: AppExecution) -> Self {
        Self { args, execution }
    }

    /// Text following the command name, trimmed, without a trailing `;`.
    pub fn args(&self) -> &str {
        &self.args
    }

    /// The REPL's execution state, including its local `SessionContext`.
    pub fn execution(&self) -> &AppExecution {
        &self.execution
    }
}

type Handler =
    Arc<dyn Fn(ReplCommandContext) -> BoxFuture<'static, Result<ReplCommandOutput>> + Send + Sync>;

/// Names of the built-in commands (`\q`, `\?`, `\update`). A custom command
/// cannot use these names.
const RESERVED: [&str; 3] = ["q", "?", "update"];

/// A custom REPL command invoked as `\name [args]`.
#[derive(Clone)]
pub struct ReplCommand {
    name: String,
    description: String,
    handler: Handler,
}

impl fmt::Debug for ReplCommand {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReplCommand")
            .field("name", &self.name)
            .field("description", &self.description)
            .finish_non_exhaustive()
    }
}

impl ReplCommand {
    /// Create a command. `name` may be given with or without the leading `\`
    /// and must be non-empty, without whitespace or `;`. `name` must not be
    /// the name of a built-in command (`q`, `?` or `update`). `description`
    /// is shown by `\?`.
    ///
    /// The handler runs on a background task; Ctrl+C cancels it.
    pub fn try_new<F, Fut>(
        name: impl Into<String>,
        description: impl Into<String>,
        handler: F,
    ) -> Result<Self>
    where
        F: Fn(ReplCommandContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<ReplCommandOutput>> + Send + 'static,
    {
        let name = name.into();
        let name = name.strip_prefix('\\').unwrap_or(&name).to_owned();
        if name.is_empty() || name.contains(|c: char| c.is_whitespace() || c == ';') {
            return Err(eyre!("Invalid REPL command name: {name:?}"));
        }
        if RESERVED.contains(&name.as_str()) {
            return Err(eyre!("REPL command name is reserved: {name:?}"));
        }
        Ok(Self {
            name,
            description: description.into(),
            handler: Arc::new(move |ctx| Box::pin(handler(ctx))),
        })
    }

    /// The command name, without the leading `\`.
    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn description(&self) -> &str {
        &self.description
    }

    pub(super) fn call(
        &self,
        ctx: ReplCommandContext,
    ) -> BoxFuture<'static, Result<ReplCommandOutput>> {
        (self.handler)(ctx)
    }
}

/// Split `\name args;` into `(name, args)`. Built-in commands are handled
/// before this function is called.
pub(super) fn parse(input: &str) -> Option<(&str, &str)> {
    let rest = input.strip_prefix('\\')?;
    let rest = rest.trim_end().trim_end_matches(';').trim_end();
    Some(match rest.split_once(char::is_whitespace) {
        Some((name, args)) => (name, args.trim_start()),
        None => (rest, ""),
    })
}

/// Later registrations override earlier ones with the same name.
pub(super) fn find<'a>(commands: &'a [ReplCommand], name: &str) -> Option<&'a ReplCommand> {
    commands.iter().rev().find(|command| command.name == name)
}

/// Help lines for `\?`, or `None` when no commands are registered.
pub(super) fn help(commands: &[ReplCommand]) -> Option<String> {
    let lines: Vec<String> = commands
        .iter()
        .enumerate()
        .filter(|(i, command)| !commands[i + 1..].iter().any(|c| c.name == command.name))
        .map(|(_, command)| format!("\\{}: {}", command.name, command.description))
        .collect();
    (!lines.is_empty()).then(|| lines.join("\n"))
}
