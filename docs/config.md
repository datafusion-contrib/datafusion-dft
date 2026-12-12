# Configuration Reference

`dft` is configured through a TOML file located at `~/.config/dft/config.toml` by default. The configuration system uses a hierarchical approach:

1. **Default values** built into the application
2. **Shared configuration** applied to all interfaces
3. **App-specific configuration** for each interface (CLI, FlightSQL server, HTTP server, etc.)

The final configuration for each interface is a merge of these three layers, with app-specific settings taking precedence over shared settings.

## Configuration Structure

```toml
# Settings applied to all interfaces
[shared]
# ...shared settings...

# CLI-specific settings (also used by the inline REPL)
[cli]
# ...CLI settings...

# Inline REPL display settings
[repl]
# ...REPL settings...

# FlightSQL client settings
[flightsql_client]
# ...FlightSQL client settings...

# FlightSQL server settings
[flightsql_server]
# ...FlightSQL server settings...

# HTTP server settings
[http_server]
# ...HTTP server settings...
```

You can specify a different config file with the `--config` parameter:

```bash
dft --config /path/to/custom/config.toml
```

### Reading and Updating Config Values

Use the `config` subcommand to inspect effective settings or update the config file:

```bash
# Show the full effective configuration
dft config get

# Show one or more configuration parameters
dft config get repl.viewport_height cli.execution.benchmark_iterations

# Show a full section
dft config get repl

# Update a parameter in the config file (creates the file and parent directories if needed)
dft config set repl.viewport_height 40
```

Pass `--config /path/to/config.toml` to read or update a non-default config file. Use quoted segments for keys that contain literal dots (for example, `dft config set 'shared.datafusion."datafusion.execution.batch_size"' 4096`).

### Overriding Config Values on the Command Line

Individual config values can be overridden without editing the config file using the `--set` (or `-s`) parameter. It takes a `section.key=value` pair and can be repeated to override multiple values:

```bash
dft --set flightsql_client.url=http://localhost:50051 --set flightsql_client.max_decoding_message_size=16777216
```

Overrides are applied on top of the config file (creating any missing sections), then the merged result is parsed. Values are inferred as booleans, integers, or floats where possible, falling back to strings.

## Execution Config

The execution config defines query execution properties for each app (such as `shared`, `cli`, `flightsql_server`, or `http_server`; the FlightSQL client does not execute queries locally and has no execution config). You can configure `ObjectStore`s and the path of a DDL file to run with `--run-ddl`. The examples below use `[shared]`. To set a value for one app only, use that app's `execution` table, for example `[cli.execution]`, `[flightsql_server.execution]` or `[[http_server.execution.object_store.s3]]`.

### S3 Object Store Configuration

There are multiple ways to configure S3 credentials:

#### Option 1: Static Credentials (Existing behavior)

```toml
[[shared.object_store.s3]]
bucket_name = "my_bucket"
object_store_url = "s3://my_bucket"
aws_endpoint = "https://s3.amazonaws.com"
aws_access_key_id = "MY_ACCESS_KEY"
aws_secret_access_key = "MY_SECRET"
aws_session_token = "MY_SESSION"
aws_allow_http = false
```

#### Option 2: AWS Credential Chain (New)

Enable automatic credential resolution from environment variables, `~/.aws/credentials`, IAM roles, or EKS service accounts:

```toml
[[shared.object_store.s3]]
bucket_name = "my_bucket"
object_store_url = "s3://my_bucket"
use_credential_chain = true
aws_allow_http = false
```

When `use_credential_chain = true`, credentials are resolved in this order:
1. TOML static credentials (if provided, override environment)
2. `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` environment variables
3. `AWS_WEB_IDENTITY_TOKEN_FILE` (for EKS/IRSA)
4. ECS container credentials
5. EC2 instance profile (via IMDSv2)

#### Option 3: Hybrid Approach

Use credential chain but override specific settings like endpoint:

```toml
[[shared.object_store.s3]]
bucket_name = "my_bucket"
object_store_url = "s3://my_bucket"
use_credential_chain = true
aws_endpoint = "https://custom-s3.example.com"
aws_allow_http = false
```

**Security Note:** Credential chain is opt-in via the `use_credential_chain` flag. When false (default), only TOML credentials are used, preventing accidental exposure of unintended AWS accounts

And define a custom DDL path like so. The default is `ddl.sql` in the same directory as the config file (`~/.config/dft/ddl.sql` for the default config). A section-specific `execution` table without `ddl_path` uses the `[shared]` value.

```toml
[shared]
ddl_path = "/path/to/my/ddl.sql"
```

Multiple `ObjectStore`s can be defined in the config file. In the future datafusion `SessionContext` and `SessionState` options can be configured here.

Set the number of iterations for benchmarking queries (10 is the default).

```toml
[shared]
benchmark_iterations = 10
```

With the `net` feature enabled, the MaxMind-format (`.mmdb`) database used by the single-argument form of the `geoip` function can be configured (the `GEOIP_DB` environment variable takes precedence over this value).

```toml
[shared.net]
geoip_db_path = "/path/to/GeoLite2-City.mmdb"
```

## FlightSQL Config

The FlightSQL config sets the server URL for the FlightSQL client and the metrics address for the FlightSQL server. The server bind address is set with `dft serve-flightsql --addr`.

```toml
[flightsql_client]
url = "http://localhost:50051"
benchmark_iterations = 10

[flightsql_server]
server_metrics_addr = "0.0.0.0:9000"
```

### Max Message Size

By default, `tonic` (the gRPC library used for FlightSQL) limits decoded and encoded messages
to 4MB. Queries that return large record batches can exceed this and fail with a "Decoded
message too large" error. `max_decoding_message_size` and `max_encoding_message_size` (in bytes)
can be set on the client and/or server to raise (or lower) these limits. Leave them unset to
keep the tonic default.

```toml
[flightsql_client]
url = "http://localhost:50051"
max_decoding_message_size = 16777216 # 16MB
max_encoding_message_size = 16777216 # 16MB

[flightsql_server]
max_decoding_message_size = 16777216 # 16MB
max_encoding_message_size = 16777216 # 16MB
```

## Custom Extension Config

Downstream binaries built on `datafusion-dft` can define custom configuration tables in `config.toml` without modifying `dft`.

- Tables placed under `[shared.<name>]` or a mode-specific execution section (such as `[cli.execution.<name>]`) are captured on `ExecutionConfig::extensions`, deep-merged across `[shared]` and mode sections, and read via `ExecutionConfig::extension_config::<T>("<name>")`.
- Top-level tables (`[<name>]`) are captured on `AppConfig::extensions` and read via `AppConfig::extension_config::<T>("<name>")`.
- Both support `--set` overrides (for example, `--set shared.my_ext.timeout_secs=5`).

See the [Extensibility Guide](extensibility.md) for examples.


