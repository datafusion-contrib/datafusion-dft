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

use assert_cmd::Command;
use predicates::prelude::*;

#[test]
fn test_completions_all_supported_shells() {
    let shells = ["bash", "elvish", "fish", "powershell", "zsh"];

    for shell in shells {
        let mut cmd = Command::cargo_bin("dft").unwrap();
        let output = cmd.args(["completions", shell]).assert().success();
        let stdout = String::from_utf8(output.get_output().stdout.clone()).unwrap();

        assert!(
            !stdout.is_empty(),
            "Completion script for {shell} must not be empty"
        );
        assert!(
            stdout.contains("dft"),
            "Completion script for {shell} must reference binary name"
        );
        assert!(
            stdout.contains("completions"),
            "Completion script for {shell} must include completions subcommand"
        );
        assert!(
            stdout.contains("config"),
            "Completion script for {shell} must include config subcommand"
        );
        assert!(
            stdout.contains("generate-tpch"),
            "Completion script for {shell} must include generate-tpch subcommand"
        );
        assert!(
            stdout.contains("format-option"),
            "Completion script for {shell} must include format-option flag"
        );
        assert!(
            stdout.contains("print-format-options"),
            "Completion script for {shell} must include print-format-options flag"
        );

        #[cfg(feature = "http")]
        assert!(
            stdout.contains("serve-http"),
            "Completion script for {shell} must include serve-http when http feature is enabled"
        );

        #[cfg(feature = "flightsql")]
        {
            assert!(
                stdout.contains("serve-flightsql"),
                "Completion script for {shell} must include serve-flightsql when flightsql feature is enabled"
            );
            assert!(
                stdout.contains("flightsql"),
                "Completion script for {shell} must include flightsql when flightsql feature is enabled"
            );
        }

        // Only bash, fish, and zsh generators in clap_complete emit option value enums.
        #[cfg(feature = "vortex")]
        if matches!(shell, "bash" | "fish" | "zsh") {
            assert!(
                stdout.contains("vortex"),
                "Completion script for {shell} must include vortex when vortex feature is enabled"
            );
        }
    }
}

#[test]
fn test_completions_missing_shell_fails() {
    let mut cmd = Command::cargo_bin("dft").unwrap();
    cmd.arg("completions")
        .assert()
        .failure()
        .stderr(predicate::str::contains("<SHELL>"));
}

#[test]
fn test_completions_empty_shell_fails() {
    let mut cmd = Command::cargo_bin("dft").unwrap();
    cmd.args(["completions", ""])
        .assert()
        .failure()
        .stderr(predicate::str::contains(
            "a value is required for '<SHELL>'",
        ));
}

#[test]
fn test_completions_invalid_shell_fails() {
    for invalid in ["tcsh", "invalid-shell", "BASH"] {
        let mut cmd = Command::cargo_bin("dft").unwrap();
        cmd.args(["completions", invalid])
            .assert()
            .failure()
            .stderr(predicate::str::contains("invalid value"));
    }
}

#[test]
fn test_completions_rejects_repl_flag() {
    let mut cmd = Command::cargo_bin("dft").unwrap();
    cmd.args(["--repl", "completions", "bash"])
        .assert()
        .failure()
        .stderr(predicate::str::contains(
            "--repl cannot be combined with a subcommand",
        ));
}
