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

//! Tests for the CLI (e.g. run from files) to make sure config works as expected

use crate::config::TestConfigBuilder;
use assert_cmd::Command;
use std::io::Write;

use super::contains_str;

#[test]
fn test_custom_config() {
    let tempdir = tempfile::tempdir().unwrap();
    let ddl_path = tempdir.path().join("my_ddl.sql");
    let mut file = std::fs::File::create(ddl_path.clone()).unwrap();
    let ddl = "CREATE TABLE x AS VALUES (1)";
    file.write_all(ddl.as_bytes()).unwrap();
    file.flush().unwrap();
    let mut config_builder = TestConfigBuilder::default();
    config_builder.with_ddl_path("cli", ddl_path);
    let config = config_builder.build("my_config.toml");

    let assert = Command::cargo_bin("dft")
        .unwrap()
        .arg("--config")
        .arg(config.path)
        .arg("--run-ddl")
        .arg("-c")
        .arg("SELECT * FROM x")
        .assert()
        .success();

    let expected = r#"
+---------+
| column1 |
+---------+
| 1       |
+---------+"#;

    assert.stdout(contains_str(expected));
}

#[test]
fn test_custom_config_multiple_ddl() {
    let tempdir = tempfile::tempdir().unwrap();
    let ddl_path = tempdir.path().join("my_ddl.sql");
    let mut file = std::fs::File::create(ddl_path.clone()).unwrap();
    let ddl = "CREATE TABLE x AS VALUES (1);\nCREATE TABLE y AS VALUES (2)";
    file.write_all(ddl.as_bytes()).unwrap();
    file.flush().unwrap();
    let mut config_builder = TestConfigBuilder::default();
    config_builder.with_ddl_path("cli", ddl_path);
    let config = config_builder.build("my_config.toml");

    let assert = Command::cargo_bin("dft")
        .unwrap()
        .arg("--config")
        .arg(config.path)
        .arg("--run-ddl")
        .arg("-c")
        .arg("SELECT table_name FROM information_schema.tables WHERE table_schema = 'public' AND table_name IN ('x', 'y') ORDER BY table_name ASC")
        .assert()
        .success();

    let expected = r##"+------------+
| table_name |
+------------+
| x          |
| y          |
+------------+
"##;

    assert.stdout(contains_str(expected));
}

#[test]
fn test_custom_config_benchmark_iterations() {
    let mut config_builder = TestConfigBuilder::default();
    config_builder.with_benchmark_iterations("cli", 5);
    let config = config_builder.build("my_config.toml");

    let assert = Command::cargo_bin("dft")
        .unwrap()
        .arg("--config")
        .arg(config.path)
        .arg("-c")
        .arg("SELECT 1")
        .arg("--bench")
        .assert()
        .success();

    let expected = "5 runs";

    assert.stdout(contains_str(expected));
}

#[test]
fn test_flightsql_url_option_replaces_host() {
    Command::cargo_bin("dft")
        .unwrap()
        .arg("--help")
        .assert()
        .success()
        .stdout(contains_str("--url <URL>"));
    Command::cargo_bin("dft")
        .unwrap()
        .args(["--host", "http://localhost:50051"])
        .assert()
        .failure()
        .stderr(contains_str("unexpected argument '--host'"));
}

#[test]
fn test_config_subcommand_get_and_set() {
    let tempdir = tempfile::tempdir().unwrap();
    let cfg_path = tempdir.path().join("custom").join("config.toml");

    // Get defaults when the file does not exist yet.
    Command::cargo_bin("dft")
        .unwrap()
        .args([
            "--config",
            cfg_path.to_str().unwrap(),
            "config",
            "get",
            "repl.viewport_height",
            "cli.execution.benchmark_iterations",
        ])
        .assert()
        .success()
        .stdout(contains_str(
            "repl.viewport_height = 25\ncli.execution.benchmark_iterations = 10",
        ));

    // Set updates and creates the file and missing parent directories.
    Command::cargo_bin("dft")
        .unwrap()
        .args([
            "config",
            "set",
            "--config",
            cfg_path.to_str().unwrap(),
            "repl.viewport_height",
            "42",
        ])
        .assert()
        .success()
        .stdout(contains_str("repl.viewport_height = 42"));

    // Set a second parameter and negative extension value; previous keys remain intact.
    Command::cargo_bin("dft")
        .unwrap()
        .args([
            "--config",
            cfg_path.to_str().unwrap(),
            "config",
            "set",
            "my_ext.offset",
            "-5",
        ])
        .assert()
        .success()
        .stdout(contains_str("my_ext.offset = -5"));

    // Verify multiple keys via `config get`.
    Command::cargo_bin("dft")
        .unwrap()
        .args([
            "--config",
            cfg_path.to_str().unwrap(),
            "config",
            "get",
            "repl.viewport_height",
            "my_ext.offset",
        ])
        .assert()
        .success()
        .stdout(contains_str(
            "repl.viewport_height = 42\nmy_ext.offset = -5",
        ));

    // Verify full config output when no keys are given.
    Command::cargo_bin("dft")
        .unwrap()
        .args(["--config", cfg_path.to_str().unwrap(), "config", "get"])
        .assert()
        .success()
        .stdout(contains_str("[repl]\nviewport_height = 42"))
        .stdout(contains_str("[my_ext]\noffset = -5"));

    // Verify `--set` overrides apply to `config get` without mutating the file.
    Command::cargo_bin("dft")
        .unwrap()
        .args([
            "--config",
            cfg_path.to_str().unwrap(),
            "--set",
            "repl.viewport_height=19",
            "config",
            "get",
            "repl.viewport_height",
        ])
        .assert()
        .success()
        .stdout(contains_str("repl.viewport_height = 19"));

    Command::cargo_bin("dft")
        .unwrap()
        .args([
            "--config",
            cfg_path.to_str().unwrap(),
            "config",
            "get",
            "repl.viewport_height",
        ])
        .assert()
        .success()
        .stdout(contains_str("repl.viewport_height = 42"));
}

#[test]
fn test_config_subcommand_errors() {
    let tempdir = tempfile::tempdir().unwrap();
    let cfg_path = tempdir.path().join("config.toml");
    std::fs::write(&cfg_path, "[repl]\nviewport_height = 25\n").unwrap();

    // Missing key returns failure.
    Command::cargo_bin("dft")
        .unwrap()
        .args([
            "--config",
            cfg_path.to_str().unwrap(),
            "config",
            "get",
            "does.not.exist",
        ])
        .assert()
        .failure()
        .stderr(contains_str("Config key not found: does.not.exist"));

    // Invalid value fails and leaves file untouched.
    Command::cargo_bin("dft")
        .unwrap()
        .args([
            "--config",
            cfg_path.to_str().unwrap(),
            "config",
            "set",
            "repl.viewport_height",
            "not_a_number",
        ])
        .assert()
        .failure()
        .stderr(contains_str("Invalid value for 'repl.viewport_height'"));
    assert_eq!(
        std::fs::read_to_string(&cfg_path).unwrap(),
        "[repl]\nviewport_height = 25\n"
    );

    // Combining --repl with config subcommand fails.
    Command::cargo_bin("dft")
        .unwrap()
        .args(["--repl", "config", "get"])
        .assert()
        .failure()
        .stderr(contains_str("--repl cannot be combined with a subcommand"));
}
