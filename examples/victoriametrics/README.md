# 通用 VictoriaMetrics sink

本目录 TOML 文件的内容直接作为 `SinkSpec.params`，不要将它当成 engine 根配置。工厂会通过 `sink_def()` 注册全部映射参数。

详细配置语义、错误处理、运行时行为和迁移说明见[开发说明](../../docs/victoriametrics-generic-json-sink.md)。

## 配置文件

迁移旧配置时，仅替换 `[[metrics]]` 中的规则键。将 `input` 或 `input_name` 改为 `match_name`，`name` 改为 `output_name`，`match` 改为 `match_fields`，`value` 和 `time` 分别改为 `value_field` 和 `time_field`。保留原始数据字段名，例如 `value_field = "value"` 仍读取记录中的 `value`。

- `fields.toml`：通用字段输入，默认 Gauge，requests 显式声明为 Counter。
- `monitoring.toml`：WParse 5 项（含两项 OML 隐私计数器）和 WFusion 12 项兼容规则，用 JSON Pointer `match_fields` 映射旧 stage/name 配对。

## 配置与输入校验

- `rules` 模式下，`match_fields = { stage = "Pick" }` 和 `match_fields = { "/stage" = "Pick" }` 等价。完整条件相同的两条规则会导致启动失败，错误会列出两处 `metrics[i].match_fields`、指标名和规范化路径。下标从 0 开始。同一条规则内也不能重复指定等价路径。
- 最终输出的标签名不能以 `__` 开头。自动采集或使用 `keep_labels` 时，可用 `label_aliases = { __internal = "internal" }` 重命名，或用 `drop_labels = ["__internal"]` 排除。作为指标名来源的 `__name__` 不属于输出标签。
- 时间文本包含格式指定的偏移时，由 Chrono 校验偏移。`+2500` 等非法偏移会导致批次被拒绝，配置的 `time_zone` 或本地时区不会替代非法偏移。

## 接入示例

将 TOML 装入 `SinkSpec.params` 后交给 factory 校验并构建 sink：

```rust,ignore
use wp_connector_api::{ParamMap, SinkFactory};
use wp_connectors::victoriametrics::VictoriaMetricFactory;

let params: ParamMap = toml::from_str(include_str!("fields.toml"))?;
// spec 为上游构建的 SinkSpec，ctx 为其 SinkBuildCtx。
spec.params = params;
VictoriaMetricFactory.validate_spec(&spec)?;
let mut handle = VictoriaMetricFactory.build(&spec, &ctx).await?;
handle.sink.sink_str(r#"{"__name__":"requests","values":3,"host":"node-a"}"#).await?;
handle.sink.stop().await?;
```

## 输入示例

### 通用字段映射

```json
[{"__name__":"requests","values":3,"host":"node-a"},{"__name__":"queue_depth","values":8,"host":"node-a"}]
```

同一 label set 的 requests 会按增量累加，queue_depth 保留最新值。不要把已经累计的 total 直接配置为 Counter 增量；若输入是累计快照，应在上游转换为增量，或将其作为 Gauge 输出。Counter/Gauge 都使用 Prometheus 浮点值，要求有限数值，Counter 还必须非负。

### WParse/WFusion 规则映射

```json
{"stage":"Pick","name":"pick_stat","total":3,"wp_source_type":"kafka","wp_access_ip":"10.0.0.1","tenant_id":"t1"}
```

这一条只输出 wparse_receive_data。若来自 WPL/OML，请按上游 engine 的模型路由把对应 DataRecord 交给 sink，并保留所需业务字段；不要让两个不同结构的 sink 接收同一组全部模型。未知 stage/name 配对会跳过；命中规则但指标值或已配置的时间字段缺失会报错，缺少标签源字段则省略对应标签。兼容规则不包含本机 CPU/进程内存，保留窗口业务内存；Alert 的输出标签仍为 machine_name。

嵌套 JSON 若使用 `match_fields = { "/event/kind" = "http" }`，输入记录需要保留 `event.kind` 对象结构。WPL 的 `chars@event/kind` 会抽出顶层字段 `event/kind`，不能直接拿 `/event/kind` 去匹配。应在 WPL 中写成 `chars@event/kind:kind`，再由 OML `object` 还原 `event.kind`。

## 时间戳

时间字段和解析方式由配置显式指定，sink 不会根据字段名或内容猜测。单条 `metrics` 可用 `time_field` 选择不同时间字段；解析格式、单位和时区统一使用全局设置。

Unix 时间戳：

```toml
time_field = "ts"
time_unit = "ms" # 可选 s / ms / us / ns；默认 ms
```

```json
{"__name__":"requests","values":3,"ts":1732000001000}
```

无偏移文本时间：

```toml
time_field = "ts"
time_format = "%Y-%m-%d %H:%M:%S%.f"
time_zone = "+08:00" # 可选；省略时使用运行机器的本地时区
```

```json
{"__name__":"requests","values":3,"ts":"2026-01-01 08:00:00.123"}
```

带偏移的文本时间：

```toml
time_field = "ts"
time_format = "%Y-%m-%dT%H:%M:%S%:z"
```

```json
{"__name__":"requests","values":3,"ts":"2026-01-01T08:00:00+08:00"}
```

`time_format` 使用 Chrono 格式。小数秒写 `%.f`，带冒号偏移写 `%:z`。`time_zone` 使用固定偏移，例如 `+08:00`。

## 指标状态与实例生命周期

同名 sink 共用指标状态；Gauge 保留最新有效值，Counter 按输入增量累加。每个传输配置按 `flush_secs` gather 状态并发送当前快照，因此同名 sink 可以把同一份指标状态发送到不同 VM 库。Gauge 和 Counter 都可配置 `time_field`，每条序列保留已收到的最大显式时间戳。该序列自本传输任务上次成功推送后有有效更新时，快照带上这个事件时间；之后的空闲周期省略时间戳，由 VM 使用接收时间。同一 POST 可以混合这两类样本。序列已有显式时间戳后，迟到或无时间戳的 Gauge 更新会被忽略；Counter 仍累加这些增量，且不会回退或清除已有时间戳。期间的每条输入不会逐条排队。epoch 0 明确拒绝。

HTTP 失败时指标状态中的当前值仍保留，后台按 1、2、4 秒递增、最高 30 秒重试，并重新 gather 最新快照；最终停止使用 HTTP timeout 限制最后一次推送，失败返回 sink 错误。指标状态不会自动删除长期未更新的指标序列，因此应通过标签白名单避免高基数标签。

同名 worker 共享指标状态；传输配置相同的 worker 共用推送任务，传输配置不同时分别运行推送任务。发送到不同 VM 库时，各任务会独立发送同一份状态快照。相同传输任务的最后一个 worker 正常 stop 才执行最终推送，直接 Drop 只取消任务。指标状态不保证进程崩溃后的恢复，也不承诺 exactly-once。
