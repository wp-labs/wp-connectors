# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.28.1] - 2026-12-31

### Fixed

- **不合法的 Prometheus 标签名不再导致整条记录被丢弃**：输入字段名中 `[A-Za-z0-9_]` 之外的字符归一化为 `_`（数字开头补 `_` 前缀，归一化后开头的多个 `_` 收成单个 `_`），例如全局 tag `wist-gw_id` 现在输出为 `wist_gw_id` 标签，不再报 `'wist-gw_id' is not a valid label name` 并丢失记录。归一化后与其它字段冲突，或字段名带保留前缀 `__`，仍返回明确错误；`keep_labels` / `drop_labels` 继续按原始字段名匹配。

## [0.28.0] - 2026-12-24

### Changed

- **破坏性：VictoriaMetrics sink 改为单记录单样本的通用指标导出**。每条输入记录从 `__name__` / `values` 生成一个样本，指标类型和 HELP 通过可选的 `[[metrics]]` 声明；条件筛选、指标改名和样本拆分上移到上游 OML。旧按 `stage` 硬编码的 WParse/WFusion 分发、本机 CPU/内存采样以及 `mapping` / `match_fields` / `match_name` / `output_name` / `label_aliases` / `time_format` / `time_zone` / `time_unit` / `compat` 等参数已移除；`time_field` 只接受非零 Unix 毫秒整数，Counter 只接受非负增量。
- **兼容模式**：历史 `insert_url` / `flush_interval_secs` 会自动映射为 `endpoint` + `api_path` / `flush_secs`（告警、显式新键优先），`batch_size` 告警后忽略；配置错误时只记录告警并禁用该 sink，不再阻塞进程启动（`validate_spec` 仍返回错误供显式校验使用）。
- 同名 sink 共享指标状态，传输配置相同的 worker 共用推送任务；Gauge 取最新值、Counter 累加，失败自动退避重试，最后一个 worker 停止时执行带超时的最终推送。

### Added

- VictoriaMetrics 通用配置与自监控示例：`examples/victoriametrics/fields.toml`、`examples/victoriametrics/monitoring.toml` 及使用说明。

## [0.27.0] - 2026-12-02

### Removed

- **破坏性：UDP Sink 已迁至 `wp-core-connectors`**（`kind = "udp"` / `UdpFactory`）。本仓库删除 `udp` feature、`src/udp/` 与可选依赖 `socket2`；调用方请改为注册 `wp_core_connectors::sinks::udp::UdpFactory`，配置项与原来基本一致（新增 `fmt` / `send_buffer_size`）。

## [0.26.0] - 2026-11-29

### Added

- **OML 脱敏统计指标**：VictoriaMetrics / Prometheus 导出端新增 `oml_privacy_handled_total`
  （标签 `oml_name`、`op`、`kind`、`outcome`、`reason`）与 `oml_privacy_fragments_total`，
  可以直接回答「每个模型实际安全处理了多少条数据、抹掉了多少敏感片段、有没有走 fail-closed」，
  并能在 Grafana 上对「配了但一条都没跑」的模型告警。数据由 `wp-motor` 的 monitor 以
  `stage="Privacy"` 的统计记录推送，无需用户额外配置。

### Fixed

- **VictoriaMetrics 样本时间戳未生效**：导入 URL 的参数名写成了 `time_stamp`（VM 只认 `timestamp`），
  所有样本都会落到入库时间，回填、补数和多实例时序对齐因此错位。顺带补上
  `Content-Type: text/plain; version=0.0.4`，并在端点自带 query 参数时用 `&` 拼接（不再出现两个 `?`）。

## [0.25.0] - 2026-11-26

### Added

- **Kafka Source 支持 SASL_SSL**：`kafka` 特性默认开启 SSL / SASL 能力，在 source 的 `config` 里设置
  `security.protocol`、`sasl.mechanism`、`sasl.username`、`sasl.password` 等参数即可连接带认证的集群。

### Changed

- Kafka 自动建 topic 失败不再中断启动，改为记录错误日志后继续消费；topic 已存在时仍按原逻辑继续。
- `kafka` 特性现在编入 SASL，从源码构建需要本机具备 SASL 开发库（Debian/Ubuntu 为 `libsasl2-dev`）。

### Fixed

- Kafka 自定义参数的值中含 `=` 时（例如 base64 编码的 SASL 凭据）不再被截断。
- Kafka 自定义参数同时作用于自动建 topic 的管理客户端，此前只作用于消费端，开启认证后建 topic 会失败。

## [0.24.0] - 2026-11-08

### Added

- **指标新增 `tenant_id` 标签**：`wparse` 侧的 `wparse_receive_data`、`wparse_parse_all`、`wparse_send_to_sink`
  以及 `warp-fusion` 侧的 `wf_*` 记录级指标，都会带上数据中的 `tenant_id`，多租户部署可直接在
  VM / Grafana 上按租户拆分与聚合。
- 数据中缺少 `tenant_id` 时标签取空串，且不再因此把这些指标判为无效，旧数据与既有看板可继续使用。

### Changed

- 测试依赖 `wp-connector-test-utils` 0.3 → 0.4。

## [0.23.1] - 2026-10-12

### Fixed

- **`wf-connector-api` 0.3 → 0.4**：`orion-error` 0.9 的对齐是以 `wf-connector-api 0.4` 发布的，本 crate 仍写 `^0.3`。与已升到 `^0.4` 的 `wp-core-connectors 0.10.1` / warp-fusion 同处一张依赖图时，会同时装入 `wf-connector-api` 的 0.3 与 0.4 两份，`SourceReason` / `StructError` 类型随之分裂。本次对齐到 `^0.4`。

## [0.23.0] - 2026-10-12

### Changed
- **依赖 `wp-specs` 0.12 → 0.13**：随 `wp-specs` 0.13（其公开 `ParamMap` 升级到 `wp-connector-api` 0.14），消除依赖图中重复的 `wp-connector-api`。消费方须一同升级。

## [0.22.0] - 2026-10-12

### Changed
- **升级到 orion-error 0.9 世代**：`orion-error` 0.8 → 0.9、`orion_conf` 0.7 → 0.8（公共 API 兼容）。
- 依赖升级：`wp-connector-api` 0.13 → 0.14、`wp-connector-utils` 0.3 → 0.5、`wp-error` 0.12 → 0.13、`wp-conf-base` 0.6 → 0.7、`wp-log` 0.4 → 0.5。消费方须一同升级以避免跨版本类型冲突。

## [0.21.0] - 2026-09-19

### Changed

- **破坏性依赖升级（消费方须一同升）**：`arrow` 59 → 60、`wf-connector-api` 0.2 → 0.3、`wp-connector-api` 0.12 → 0.13、`wp-connector-utils` 0.2 → 0.3、`wp-model-core` 0.9 → 0.10、`wp-parse-api` 0.11 → 0.12、`wp-error` 0.11 → 0.12、`wp-specs` 0.11 → 0.12、`wp-conf-base` 0.5 → 0.6、`wp-data-fmt` 0.9 → 0.10。
  `arrow` 与 `wf-connector-api` 必须同时升：前者决定 `RecordBatch` 的类型身份，后者的
  `BatchSource::receive_batch` 就落在这条 trait 签名上；漏升任一个都会出现「依赖图里两个
  arrow 版本」或 trait 签名不匹配。升级后依赖图内 `arrow` 只剩一个版本。
- **`wp-connector-test-utils` 改为 crates.io 版本依赖**：由 git tag `v0.2.4` 改为 `"0.3"`
  （该版本已随 `wp-connector-api` 0.13 / `wp-model-core` 0.10 对齐）。
- 跟进 `wp-model-core` 0.10 的整型正名：`DataField::from_digit` → `from_int`、
  `Value::Digit` → `Value::Int`、`DataType::Digit` → `DataType::Int`（共 67 处；源码级改名，无行为变化）。

## [0.20.0] - 2026-09-07

### Added

- Kafka Source 批量接收参数可配置：
  - `batch_max_bytes`（默认 256KiB，主参）：单个 `SourceBatch` 最大字节数，`0` = 不限；
  - `batch_size`（默认 0 = 不限条数）：显式设 ≥1 时按条数限制，与字节上限谁先到谁触发
    （防止极小消息把单批事件数/派发量子撑得过大）；
  - `batch_timeout_ms`（默认 1，≥0）：凑批时单次读取最长等待，`0` = 不等待（逐条返回）；
    `batch_size` 与 `batch_max_bytes` 同时为 `0` 且 `batch_timeout_ms > 0` 时报错（批无大小上限）。
  - `recv_impl` 先阻塞等待第一条（空闲不加延迟），随后在读取窗口内持续凑批，
    到达任一上限即作为一个 `SourceBatch` 交给上层；凑批错误顺延下一轮暴露、
    不丢已 poll 消息、partition 内顺序不变（关联 warp-parse#356）。

### Changed

- Kafka Source 批量默认行为调整：由固定 `512 条 / 1ms`（上一版实现）改为**按字节凑批**
  —— 默认 `batch_size = 0`（不限条数）+ `batch_max_bytes = 256KiB`，小事件自动多装、
  大事件按字节控制单批内存；需要固定派发量子时显式设置 `batch_size`。
  纯字节/纯条数/组合上限均可通过参数组合表达。

## [0.19.x] - 2026-07-12 ~ 2026-09-01

### Fixed

- `wp-model-core` 0.9.0 兼容：`data_type_to_arrow` 新增 `_ => ArrowType::Utf8` 覆盖 `BigInt` 等新变体
- `wp-model-core` 0.9.0 兼容：`JsonFieldValue::serialize` 新增 `BigUint` 序列化为字符串（修复数据丢失）

### Changed

- WFusion 监控数据新增 stage 阶段支持

## [0.17.0] - 2026-06-26

### Changed

- 升级 `wp-connector-api` 从 0.10 到 0.11：`Tags::from_parse` 替换为手动 `split_once('='/'：')` 解析
- 接入 `wp-connector-utils` v0.1.0，复用共享实现：
  - `arrow_decode.rs`：decode 函数改为薄 wrapper，委托到 `wp_connector_utils::arrow::decode_*`
  - `WireFormat` / `SUPPORTED_DATA_FORMATS`：重导出自 `wp_connector_utils::arrow`
- `KafkaSink` 实现 `sink_records_with_meta`：Arrow 路径用 `resolve_frame_tag` 解析 tag，text 路径用 `inject_oml_name` 注入 `wp_oml_name` 字段

## [0.15.8] - 2026-06-26

### Added

- Kafka source 重构为原生 rdkafka `StreamConsumer`，支持 consumer lag 指标采集
- warp-fusion 全链路指标采集
- UDP sink 支持

### Changed

- 依赖更新：educe 0.6→0.7，actions/checkout 6→7，codecov/codecov-action 6→7

## [0.15.6] - 2026-06-18

### Added

- `utils::arrow_fmt::records_to_arrow_ipc_frame`：编码 `DataRecord` → wp_arrow frame `[tag_len][tag][IPC]`，与 source 侧 `decode_arrow_framed_batches` 对称
- KafkaSink 支持 `data_format` 参数（`arrow_ipc` / `arrow_framed`）：`sink_records` 按格式分派编码；`sink_record` Arrow 路径委托 `sink_records`，单条记录也走 Arrow 编码
- `KafkaSink::set_data_format` 方法与 `data_format`/`tag` 字段

### Changed

- `KafkaSinkFactory::build` 解析 `data_format`/`tag` 传入 sink；`data_format` 默认值根据 `protocol` 调整：Arrow → `ArrowStream`，Text → `Ndjson`
- `data_format` 校验仅在 `protocol == Arrow` 时生效，text 协议忽略
- KafkaSink builtin def 增加 `data_format`（默认 `arrow_ipc`）和 `tag` 到 `allow_override`

## [0.15.5] - 2026-06-18

### Added

- 新增 Source 方向 Arrow 解码能力：`utils::arrow_decode`（`WireFormat` 枚举 + `decode_arrow_ipc_batches` / `decode_arrow_framed_batches`）
- 新增 `utils::arrow_batch_source::ArrowBatchSource`：包装任意原始字节 `DataSource`，按 `data_format` 解码为 Arrow `RecordBatch`（对应 `wp-core-connectors` 的 `TcpBatchSource` / `FileBatchSource`）；构造期拒绝 `Ndjson`，Arrow 专用
- Kafka source、HTTP source 支持 `data_format` 参数（`ndjson` / `arrow_ipc` / `arrow_framed`），并在 spec 解析期严格校验（拒绝未知值）
- Kafka source / HTTP source 的 builtin 定义补上 `data_format` 默认值与 `allow_override`

### Documentation

- README（中英双语）新增 "Source 方向（Arrow 解码）" 章节

## [0.15.4] - 2026-06-13

### Changed

- 与 wp-core-connectors 对齐：Port→Int32、Ignore 过滤、Obj/Array→JSON、Hex→原始字节
- `arrow_fmt` 新增 Int32 列 builder、`format_utf8_value`、`to_raw_bytes`

## [0.15.3] - 2026-06-13

### Changed

- Arrow 输出 schema 类型化：Time 系列改为 `Timestamp(Nanosecond)`，数值/布尔列支持 Chars 自动转换

## [0.15.2] - 2026-06-13

### Fixed

- ClickHouse、Doris sink def 的 `allow_override` 补充 `"protocol"` 参数

## [0.15.1] - 2026-06-13

### Changed

- 去掉 `wf` Cargo feature，`arrow` 和 `wf-connector-api` 改为直接依赖，`protocol: arrow` 无需额外 feature

## [0.15.0] - 2026-06-12

### Added

- Kafka source 支持 Arrow `RecordBatch` 输出，对接 warp-fusion CEP 引擎
- Kafka、ClickHouse、Doris sink 新增 `protocol` 参数，设置 `protocol: arrow` 可输出 Arrow IPC Stream 格式
- 不支持的 sink 上设置 `protocol: arrow` 会返回明确的校验错误

## [0.14.1] - 2026-05-09

### Added

- Add `dmdb` connector support with dedicated Source and Sink implementations
- Add `DmdbSourceFactory` and `DmdbSinkFactory` with dedicated connection and config parsing support
- Add DMDB source checkpoint/cursor handling for incremental reads

### Changed

- Bump project version to `0.14.1`
- Enable the `dmdb` connector in the default and `full` feature sets
- Configure `odbc-api` with ODBC 3.5 compatibility to support older unixODBC / Driver Manager environments

## [0.14.0] - 2026-05-08

### Changed

- Migrate component testing infrastructure from `anyhow::Result` to OrionError system
- Migrate sink and HTTP source constructors from `anyhow::Result` to `SinkResult`/`SourceResult`
- Adapt connector error handling for `wp-connector-api` `0.10.1` unit `SinkReason`/`SourceReason` variants
- Store connector error messages on `StructError.detail` instead of reason variant payloads
- Preserve raw external errors with `source_raw_err(...)`/`with_source(...)` where supported
- Replace runtime `anyhow::Result` constructors with `SourceResult`/`SinkResult` and structured Postgres `PgReason`/`PgResult` internals
- Move `anyhow` out of runtime dependencies and keep it only for test helpers
- Restore `Tags::from_parse(...)` for source metadata tags to keep existing tag parsing semantics
- Extract test infrastructure to `wp-connector-test-utils` crate
- Extract `dmdb` connector into separate `wp-connectors-labs` crate
- Remove doc examples from `clickhouse`, `elasticsearch`, `http` module docs
- Remove flaky timing assertion from `send_with_retry_exponential_backoff_timing` test

### Fixed

- Update unit tests to assert reason classification separately from `StructError.detail`
- Fix test assertions for OrionError Display format changes
- Fix `ErrorOweBase` and `ToStructError` import paths for orion-error 0.7.2
- Fix `StdError` conversion in Kafka source `create_topics()`
- Fix doctest compilation for `SinkError`/`SourceError` in doc examples

## [0.12.0] - 2026-04-11

### Changed

- Bump project version to `0.12.0`
- Rework VictoriaMetrics exporter metrics collection and labels compared with `0.10.0`
- Add process CPU and memory gauges for the current connector process via `sysinfo`
- Align VictoriaMetrics source/parse/sink labels with pipeline fields such as `wp_source_type`, `wp_package_name`, `wp_rule_name`, and `wp_sink_group`
- Simplify VictoriaMetrics parse counting to export total parsed records through `wparse_parse_all`
- Clean `Cargo.toml` dependencies by removing unused `wp-schema` and `urlencoding`
- Move test-only `rand` and `sqlx` dependencies into `dev-dependencies`
- Drop duplicated `chrono` dev dependency while keeping runtime usage unchanged

## [0.10.0] - 2026-03-12

### Added

- Add HTTP sink connector with configurable `endpoint`, `method`, `headers`, basic auth, batching, retries, and optional gzip compression
- Add HTTP sink examples and a local test server under `examples/http/`
- Add Postgres sink support with dedicated `postgres` connector module, factory, config parser, and sink implementation

### Changed

- Upgrade core WP dependencies to 0.8 series (`wp-connector-api`, `wp-parse-api`, `wp-error`, `wp-specs`, `wp-conf-base`, `wp-log`)
- Upgrade Orion dependencies (`orion-error` to 0.6, `orion_conf` to 0.5)
- Bump project version to `0.10.0`
- Clarify Elasticsearch connector support in 0.10 (`elasticsearch` feature, included in default features)
- Adopt version channel policy: odd `minor` for integration, even `minor` for stable, `patch` for fixes only
- Enable the `http` connector in the default feature set
- Change ClickHouse sink configuration from `host` to `endpoint` and support explicit HTTP(S) endpoints
- Enable the `postgres` connector in the default and `full` feature sets
- Add Postgres connection support in shared database dependencies (`sqlx-postgres` via SeaORM)

### Fixed

- Fix Kafka/MySQL build breaks after dependency upgrades
- Align `RawData` import with new public path (`wp_model_core::raw::RawData`)
- Align error handling with `orion-error` 0.6 (`ErrorOweBase`, `from_validation()`, `UvsReason::data_error()`)
- Refine HTTP sink JSON payload handling and related examples
- Correct a Postgres sink test case
- Harden Doris Stream Load handling for `Publish Timeout`, `Label Already Exists`, filtered-row partial success, and non-retryable `Fail` responses
- Generate deterministic Doris load labels from batch payloads so caller-level retries can preserve Stream Load idempotency
- Make Doris sink shutdown terminal and validate retry configuration values more strictly
- Add Doris unit and `httpmock` coverage for retry, conflict, and partial-failure paths

## [0.7.8] - 2026-02-27

### Changed

- Change license from Elastic License 2.0 to Apache License 2.0
- Update LICENSE file with Apache 2.0 full text
- Update `license` field in Cargo.toml to `Apache-2.0`
- Update reqwest requirement from 0.12 to 0.13 (#45)
- Update env_logger requirement from 0.10 to 0.11 (#46)
- Refactor Doris connector: migrate from MySQL protocol to Stream Load API (#49)

### Added

- Add CONTRIBUTING.md with branch strategy and contribution guidelines (bilingual EN/CN)
- Add comprehensive README.md with connector overview, features, and project structure (bilingual EN/CN)

### Fixed

- Remove absolute reliance on the field `wp_event_id` in MySQL sink (#53)
- Fix Clippy warnings in VictoriaLogs sink

## [0.7.6] - 2026-01-12

### Added

- Add version setting in Cargo.toml workspace configuration

### Fixed

- Fix abnormal rescue data handling in MySQL sink ([#36](https://github.com/wp-labs/wp-connectors/issues/36))

### Changed

- Update dependencies to latest versions

## [0.7.4-alpha] - 2026-01-10

### Changed

- Update dependencies

## [0.7.3-alpha] - Previous Release

### Changed

- Bump version to 0.7.3
- Update dependencies to latest versions

## [0.7.2-alpha] - Previous Release

### Changed

- Update dependencies and version to 0.7.2

## [0.7.2-beta] - Previous Release

### Added

- Add Doris connector support
- Add VictoriaMetrics sink support

### Changed

- Update CI configuration
- Remove Cargo.lock from version control

### Security

- Add security audit configuration (audit.toml)
- Add security decision record for RSA vulnerability
- Downgrade reqwest to address security concerns
- Remove unused dependencies with security issues

## [0.7.1-alpha] - Previous Release

### Changed

- Update CI and Codecov badge URLs to new repository location

## [0.7.0-alpha] - Previous Release

Initial 0.7.x series release.

[Unreleased]: https://github.com/wp-labs/wp-connectors/compare/v0.21.0...HEAD
[0.21.0]: https://github.com/wp-labs/wp-connectors/compare/v0.20.0...v0.21.0
[0.19.1]: https://github.com/wp-labs/wp-connectors/compare/v0.19.0...v0.19.1
[0.19.0]: https://github.com/wp-labs/wp-connectors/compare/v0.17.0...v0.19.0
[0.17.0]: https://github.com/wp-labs/wp-connectors/compare/v0.15.8...v0.17.0
[0.15.8]: https://github.com/wp-labs/wp-connectors/compare/v0.15.6...v0.15.8
[0.15.6]: https://github.com/wp-labs/wp-connectors/compare/v0.15.5...v0.15.6
[0.15.5]: https://github.com/wp-labs/wp-connectors/compare/v0.15.4...v0.15.5
[0.15.4]: https://github.com/wp-labs/wp-connectors/compare/v0.15.3...v0.15.4
[0.15.3]: https://github.com/wp-labs/wp-connectors/compare/v0.14.1...v0.15.3
[0.14.1]: https://github.com/wp-labs/wp-connectors/compare/v0.14.0...v0.14.1
[0.14.0]: https://github.com/wp-labs/wp-connectors/compare/v0.12.0...v0.14.0
[0.12.0]: https://github.com/wp-labs/wp-connectors/compare/v0.10.0...v0.12.0
[0.10.0]: https://github.com/wp-labs/wp-connectors/compare/v0.7.8...v0.10.0
[0.7.8]: https://github.com/wp-labs/wp-connectors/compare/v0.7.7...v0.7.8
[0.7.6]: https://github.com/wp-labs/wp-connectors/compare/v0.7.5...v0.7.6
[0.7.4-alpha]: https://github.com/wp-labs/wp-connectors/compare/v0.7.3-alpha...v0.7.4-alpha
[0.7.3-alpha]: https://github.com/wp-labs/wp-connectors/compare/v0.7.2-beta...v0.7.3-alpha
[0.7.2-alpha]: https://github.com/wp-labs/wp-connectors/compare/v0.7.2-alpha...v0.7.2-beta
[0.7.2-beta]: https://github.com/wp-labs/wp-connectors/compare/v0.7.1-alpha...v0.7.2-beta
[0.7.1-alpha]: https://github.com/wp-labs/wp-connectors/compare/v0.7.0-alpha...v0.7.1-alpha
[0.7.0-alpha]: https://github.com/wp-labs/wp-connectors/releases/tag/v0.7.0-alpha
