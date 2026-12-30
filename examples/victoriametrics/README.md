# 通用 VictoriaMetrics sink

本目录 TOML 文件的内容直接作为 `SinkSpec.params`，不要将它当成 engine 根配置。工厂会通过 `sink_def()` 注册全部映射参数。

## 输入约定

- [fields.toml](fields.toml) 从 `__name__` 和 `values` 读取指标名和值，每条记录生成一个样本。用全局 `name_field` 和 `value_field` 可指定其他字段名或 JSON Pointer。
- [monitoring.toml](monitoring.toml) 展示 wparse / wfusion 自监控已输出 `__name__`、`values`、`ts` 和 `instance` 时的配置。`[[metrics]]` 可省略。声明时 `name` 必须唯一且与输入名一致，`type` 默认 `gauge`，`counter` 只接受非负增量，`help` 可选。未声明的指标仍按 Gauge 写入。
- 除当前映射的样本字段外，顶层标量作为标签。标签名按 Prometheus 规则归一化：`[A-Za-z0-9_]` 之外的字符替换为 `_`，数字开头补 `_`，归一化后开头的多个 `_` 收成单个 `_`；例如 `wist-gw_id` 输出为 `wist_gw_id`。归一化后与其他字段冲突会报错，可改用 OML 改名或 `drop_labels` 排除。对象、数组和 null 跳过。请在 OML 中选择字段、改名、补充实例信息并去掉以 `__` 开头的保留标签。建议一条输入只携带一个样本值，以免其他数值成为标签。

## 标签过滤

过滤只影响标签，不影响样本读取。支持顶层字段名，`host` 与 `/host` 等价。嵌套字段请先在 OML 中展开。

- 省略 `keep_labels` 时保留所有可用标签。配置白名单后仍默认保留 `instance`；设为 `[]` 时只保留 `instance`。
- 上游提供的 `instance` 不受白名单和排除列表限制，未提供时 sink 不补充。其他标签按 `drop_labels` 优先于 `keep_labels` 处理。指标元数据不作为标签。
- 删除区分实例的标签可能使多个序列合并，Counter 会累加，Gauge 会覆盖。

## 事件时间

在全局参数中设置 `time_field = "ts"`。省略时使用接收时间。配置后必须提供非零 i64 Unix 毫秒整数。缺失、字符串、浮点数、日期文本和越界值都会报错。sink 不推断单位，秒或微秒整数也会被当成毫秒。

若上游 event_time 为时间类型，可在 OML 中使用以下转换。源时区由上游指定，以下使用 OML 默认东八区。

```oml
ts = pipe read(event_time) | Time::to_ts_ms ;
```

对应的输入示例如下。

```json
{"__name__":"requests","values":3,"ts":1739000000123,"instance":"node-a"}
```

升级时将条件筛选、指标改名和样本拆分移到上游。删除 `mapping`、`match_fields`、`match_name`、`output_name` 和单项字段路径覆盖。用最终指标名填写 `[[metrics]].name`。同时删除全局 `time_format`、`time_zone`、`time_unit`、`label_aliases` 和规则中的 `labels`、`compat`。旧参数不生效；`validate_spec` 会报错，但 `build` 只告警并返回禁用的空操作 sink，不阻塞引擎启动。

## 兼容模式

- 历史传输参数会被兼容：`insert_url` 映射为 `endpoint` + `api_path`，`flush_interval_secs` 映射为 `flush_secs`，`batch_size` 忽略；均会输出告警，显式配置的新键优先。
- `validate_spec` 仍严格校验；`build` 遇到配置错误时只输出告警并返回空操作 sink，引擎可以正常启动，但该 sink 不生效（不会建立连接或启动后台任务）。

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

## 指标状态与实例生命周期

同名 sink 共用指标状态；Gauge 保留最新有效值，Counter 按输入增量累加。每个传输配置按 `flush_secs` gather 状态并发送当前快照，因此同名 sink 可以把同一份指标状态发送到不同 VM 库。Gauge 和 Counter 都可配置 `time_field`，每条序列保留已收到的最大显式时间戳。该序列自本传输任务上次成功推送后有有效更新时，快照带上这个事件时间；之后的空闲周期省略时间戳，由 VM 使用接收时间。同一 POST 可以混合这两类样本。序列已有显式时间戳后，迟到或无时间戳的 Gauge 更新会被忽略；Counter 仍累加这些增量，且不会回退或清除已有时间戳。期间的每条输入不会逐条排队。epoch 0 明确拒绝。

HTTP 失败时指标状态中的当前值仍保留，后台按 1、2、4 秒递增、最高 30 秒重试，并重新 gather 最新快照；最终停止使用 HTTP timeout 限制最后一次推送，失败返回 sink 错误。指标状态不会自动删除长期未更新的指标序列，因此应在上游选择字段以避免高基数标签。

同名 worker 共享指标状态；传输配置相同的 worker 共用推送任务，传输配置不同时分别运行推送任务。发送到不同 VM 库时，各任务会独立发送同一份状态快照。相同传输任务的最后一个 worker 正常 stop 才执行最终推送，直接 Drop 只取消任务。指标状态不保证进程崩溃后的恢复，也不承诺 exactly-once。
