//! 通用指标映射配置；默认值与校验由工厂和运行实例共用。
use std::time::Duration;

use serde::{Deserialize, Serialize};
use wp_connector_api::{ParamMap, SinkReason, SinkResult};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
/// Prometheus 指标类型。
pub enum MetricKind {
    /// 表示可增可减的当前值。
    #[default]
    Gauge,
    /// 表示单调增加的累计值。
    Counter,
}
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
/// 可选的指标类型和说明，按输入指标原名查找。
pub struct MetricSpec {
    /// 上游输出的指标名。
    pub name: String,
    /// 输出指标类型；序列化配置键名为 type。
    #[serde(rename = "type")]
    pub kind: MetricKind,
    /// Prometheus HELP 文本；省略时不输出 HELP 行。
    pub help: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
/// VictoriaMetrics sink 的传输、映射和时间配置。
pub struct VictoriaMetric {
    /// VictoriaMetrics 服务根地址。
    pub endpoint: String,
    /// Prometheus 文本导入 API 路径，可包含查询参数。
    pub api_path: String,
    /// 定时发送间隔，单位为秒。
    pub flush_secs: f64,
    /// HTTP 请求和停止时最终 flush 的超时，单位为秒。
    pub timeout_secs: f64,
    /// 读取输入指标名的字段路径。
    pub name_field: String,
    /// 默认数值字段路径。
    pub value_field: String,
    /// Unix 毫秒时间戳字段路径。
    pub time_field: Option<String>,
    /// 允许作为标签的顶层字段。省略时全部保留，空列表仅保留 instance。
    pub keep_labels: Option<Vec<String>>,
    /// 排除的顶层标签，优先于 keep_labels。instance 不受这两项限制。
    pub drop_labels: Vec<String>,
    /// 未声明的指标使用 Gauge。
    pub metrics: Vec<MetricSpec>,
}
impl Default for VictoriaMetric {
    /// 返回本地 VictoriaMetrics 地址和定时推送的默认配置。
    fn default() -> Self {
        Self {
            endpoint: "http://127.0.0.1:8428".into(),
            api_path: "/api/v1/import/prometheus".into(),
            flush_secs: 1.0,
            timeout_secs: 5.0,
            name_field: "__name__".into(),
            value_field: "values".into(),
            time_field: None,
            keep_labels: None,
            drop_labels: Vec::new(),
            metrics: Vec::new(),
        }
    }
}

/// 将配置问题包装成 sink 错误。
pub(crate) fn invalid(message: impl Into<String>) -> wp_connector_api::SinkError {
    SinkReason::sink(message.into())
}

/// 将秒数转换为有效的正时长，并检查系统计时器是否可表示。
pub(crate) fn duration(duration_seconds: f64, duration_key: &str) -> SinkResult<Duration> {
    if !duration_seconds.is_finite() || duration_seconds <= 0.0 {
        return Err(invalid(format!("{duration_key} 必须是有限正数")));
    }
    let parsed_duration = Duration::try_from_secs_f64(duration_seconds)
        .map_err(|_| invalid(format!("{duration_key} 超出有效范围")))?;
    if parsed_duration.is_zero()
        || std::time::Instant::now()
            .checked_add(parsed_duration)
            .is_none()
    {
        return Err(invalid(format!("{duration_key} 超出有效范围")));
    }
    Ok(parsed_duration)
}

/// 将 JSON 数字或兼容的数字字符串规范化为有限秒数。
fn normalize_seconds(
    configured_value: &serde_json::Value,
    parameter_name: &str,
) -> SinkResult<serde_json::Value> {
    let duration_seconds = configured_value
        .as_f64()
        .or_else(|| configured_value.as_str()?.parse::<f64>().ok())
        .filter(|duration_seconds| duration_seconds.is_finite())
        .ok_or_else(|| invalid(format!("{parameter_name} 必须是有限数值")))?;
    Ok(serde_json::json!(duration_seconds))
}

/// 校验普通字段名或 JSON Pointer 路径的语法。
pub(crate) fn path_valid(field_path: &str) -> bool {
    if field_path.is_empty() {
        return false;
    }
    // 无前导斜杠时按字面顶层字段名处理；带斜杠时交由 jsonptr 校验 RFC 6901 语法。
    !field_path.starts_with('/') || jsonptr::Pointer::parse(field_path).is_ok()
}

/// 检查 Prometheus 指标名是否合法。
pub(crate) fn metric_name_valid(metric_name: &str) -> bool {
    // Desc::new 要求非空 HELP；校验只创建临时描述符，不注册指标。
    prometheus::core::Desc::new(
        metric_name.into(),
        "validation".into(),
        Vec::new(),
        std::collections::HashMap::new(),
    )
    .is_ok()
}
impl VictoriaMetric {
    pub(crate) fn from_params(params: &ParamMap) -> SinkResult<Self> {
        let mut config_fields: serde_json::Map<String, serde_json::Value> = params
            .iter()
            .map(|(parameter_name, parameter_value)| {
                (parameter_name.clone(), parameter_value.clone())
            })
            .collect();

        Self::normalize_legacy_params(&mut config_fields)?;
        for duration_parameter in ["flush_secs", "timeout_secs"] {
            if let Some(configured_value) = config_fields.get(duration_parameter).cloned() {
                config_fields.insert(
                    duration_parameter.into(),
                    normalize_seconds(&configured_value, duration_parameter)?,
                );
            }
        }

        let mut sink_config: Self =
            serde_json::from_value(serde_json::Value::Object(config_fields))
                .map_err(|error| invalid(format!("VictoriaMetrics 配置错误: {error}")))?;
        sink_config.endpoint = sink_config.endpoint.trim_end_matches('/').into();
        sink_config.api_path = format!("/{}", sink_config.api_path.trim_start_matches('/'));
        // 参数解析仅负责规范化；完整配置校验统一由 Mapper::new 执行。
        Ok(sink_config)
    }

    /// 兼容历史版本参数：旧键映射为新键并告警，显式指定的新键优先。
    fn normalize_legacy_params(
        config_fields: &mut serde_json::Map<String, serde_json::Value>,
    ) -> SinkResult<()> {
        if let Some(legacy_flush_secs) = config_fields.remove("flush_interval_secs") {
            log::warn!("victoriametrics: 参数 `flush_interval_secs` 已弃用，请改用 `flush_secs`");
            if !config_fields.contains_key("flush_secs") {
                config_fields.insert("flush_secs".into(), legacy_flush_secs);
            }
        }
        if let Some(legacy_insert_url) = config_fields.remove("insert_url") {
            log::warn!("victoriametrics: 参数 `insert_url` 已弃用，请改用 `endpoint` + `api_path`");
            let insert_url = legacy_insert_url
                .as_str()
                .ok_or_else(|| invalid("insert_url 必须是 HTTP URL 字符串"))?;
            let parsed_url = reqwest::Url::parse(insert_url)
                .map_err(|_| invalid(format!("insert_url 不是有效的 HTTP URL: {insert_url}")))?;
            if !matches!(parsed_url.scheme(), "http" | "https")
                || parsed_url.host_str().is_none()
                || parsed_url.fragment().is_some()
            {
                return Err(invalid(format!(
                    "insert_url 必须是不包含片段的 HTTP URL: {insert_url}"
                )));
            }
            if !config_fields.contains_key("endpoint") {
                config_fields.insert(
                    "endpoint".into(),
                    serde_json::Value::String(parsed_url.origin().ascii_serialization()),
                );
            }
            if !config_fields.contains_key("api_path") {
                let url_path = parsed_url.path();
                if !url_path.is_empty() && url_path != "/" {
                    let mut api_path = url_path.to_string();
                    if let Some(query) = parsed_url.query() {
                        api_path.push('?');
                        api_path.push_str(query);
                    }
                    config_fields.insert("api_path".into(), serde_json::Value::String(api_path));
                } else if let Some(query) = parsed_url.query() {
                    config_fields.insert(
                        "api_path".into(),
                        serde_json::Value::String(format!("/?{query}")),
                    );
                }
            }
        }
        if config_fields.remove("batch_size").is_some() {
            log::warn!("victoriametrics: 参数 `batch_size` 已不再使用，已忽略");
        }
        Ok(())
    }

    pub(crate) fn validate(&self) -> SinkResult<()> {
        let endpoint_url = reqwest::Url::parse(&self.endpoint)
            .map_err(|_| invalid("endpoint 必须是有效的 HTTP URL"))?;
        if !matches!(endpoint_url.scheme(), "http" | "https")
            || endpoint_url.host_str().is_none()
            || endpoint_url.query().is_some()
            || endpoint_url.fragment().is_some()
        {
            return Err(invalid(
                "endpoint 必须是无查询参数和片段的 HTTP 地址，查询参数请写入 api_path",
            ));
        }
        if self.api_path.trim_matches('/').trim().is_empty() {
            return Err(invalid("api_path 不能为空"));
        }
        // 分别检查根地址和拼接后的写入地址，避免路径或查询参数组合出无效 URL。
        let write_endpoint = crate::http_utils::join_endpoint_path(&self.endpoint, &self.api_path);
        let write_url = reqwest::Url::parse(&write_endpoint)
            .map_err(|_| invalid("endpoint/api_path 不能组成有效的 HTTP URL"))?;
        if write_url.fragment().is_some() {
            return Err(invalid("api_path 不允许 URL 片段"));
        }

        duration(self.flush_secs, "flush_secs")?;
        duration(self.timeout_secs, "timeout_secs")?;
        for field_path in [&self.name_field, &self.value_field]
            .into_iter()
            .chain(self.time_field.iter())
        {
            if !path_valid(field_path) {
                return Err(invalid(format!("字段路径无效: {field_path}")));
            }
        }
        for field in self.keep_labels.iter().flatten().chain(&self.drop_labels) {
            let name = field.strip_prefix('/').unwrap_or(field);
            if name.trim().is_empty() || name.contains('/') || !path_valid(field) {
                return Err(invalid(format!("标签过滤仅支持顶层字段: {field}")));
            }
        }
        Ok(())
    }
}
