use std::sync::Arc;

use super::config::VictoriaMetric;
use super::exporter::VictoriaMetricExporter;
use super::mapper::Mapper;
use async_trait::async_trait;
use wp_connector_api::{
    AsyncCtrl, AsyncRawDataSink, AsyncRecordSink, ConnectorDef, ConnectorScope, ParamMap,
    SinkBuildCtx, SinkDefProvider, SinkFactory, SinkHandle, SinkResult, SinkSpec,
};
use wp_model_core::model::DataRecord;

/// VictoriaMetrics sink 的配置校验、构建和参数注册工厂。
pub struct VictoriaMetricFactory;
#[async_trait]
impl SinkFactory for VictoriaMetricFactory {
    /// 返回此工厂注册的 connector 类型名。
    fn kind(&self) -> &'static str {
        "victoriametrics"
    }
    /// 解析配置并校验指标定义及 sink 名称。
    fn validate_spec(&self, spec: &SinkSpec) -> SinkResult<()> {
        let sink_config = VictoriaMetric::from_params(&spec.params)?;
        // Mapper 构造会统一校验配置、字段路径及指标定义；工厂只补充 spec.name 校验。
        Mapper::new(&sink_config)?;
        if spec.name.trim().is_empty() {
            return Err(super::config::invalid("sink.name 不能为空"));
        }
        Ok(())
    }
    /// 根据 SinkSpec 创建 sink 句柄并共享同名指标状态。
    ///
    /// 兼容模式：配置错误时只告警并返回空操作 sink，不阻塞引擎启动，但该 sink 不生效。
    async fn build(&self, spec: &SinkSpec, _ctx: &SinkBuildCtx) -> SinkResult<SinkHandle> {
        match Self::build_exporter(spec) {
            Ok(exporter) => Ok(SinkHandle::new(Box::new(exporter))),
            Err(error) => {
                log::warn!(
                    "victoriametrics sink '{}' 配置不可用，已禁用（告警但继续启动）: {error}",
                    spec.name
                );
                Ok(SinkHandle::new(Box::new(DisabledVictoriaMetricSink)))
            }
        }
    }
}
impl VictoriaMetricFactory {
    /// 严格解析并构建 exporter；错误由调用方决定是报错还是降级。
    fn build_exporter(spec: &SinkSpec) -> SinkResult<VictoriaMetricExporter> {
        let sink_config = VictoriaMetric::from_params(&spec.params)?;
        VictoriaMetricExporter::for_name(&spec.name, sink_config)
    }
}
impl SinkDefProvider for VictoriaMetricFactory {
    /// 注册可覆盖参数，并返回 VictoriaMetrics sink 的默认参数定义。
    fn sink_def(&self) -> ConnectorDef {
        ConnectorDef {
            id: "victoriametrics_sink".into(),
            kind: self.kind().into(),
            scope: ConnectorScope::Sink,
            allow_override: [
                "endpoint",
                "api_path",
                "flush_secs",
                "timeout_secs",
                "name_field",
                "value_field",
                "time_field",
                "keep_labels",
                "drop_labels",
                "metrics",
                "insert_url",
                "flush_interval_secs",
            ]
            .into_iter()
            .map(str::to_string)
            .collect(),
            default_params: victoriametric_defaults(),
            origin: Some("wp-connectors:victoriametrics_sink".into()),
        }
    }
}
/// 配置不可用时的空操作 sink：接受并丢弃数据，不建立连接、不启动后台任务。
struct DisabledVictoriaMetricSink;
#[async_trait]
impl AsyncRecordSink for DisabledVictoriaMetricSink {
    async fn sink_record(&mut self, _data: &DataRecord) -> SinkResult<()> {
        Ok(())
    }
    async fn sink_records(&mut self, _data: Vec<Arc<DataRecord>>) -> SinkResult<()> {
        Ok(())
    }
}
#[async_trait]
impl AsyncRawDataSink for DisabledVictoriaMetricSink {
    async fn sink_str(&mut self, _data: &str) -> SinkResult<()> {
        Ok(())
    }
    async fn sink_bytes(&mut self, _data: &[u8]) -> SinkResult<()> {
        Ok(())
    }
    async fn sink_str_batch(&mut self, _data: Vec<&str>) -> SinkResult<()> {
        Ok(())
    }
    async fn sink_bytes_batch(&mut self, _data: Vec<&[u8]>) -> SinkResult<()> {
        Ok(())
    }
}
#[async_trait]
impl AsyncCtrl for DisabledVictoriaMetricSink {
    async fn stop(&mut self) -> SinkResult<()> {
        Ok(())
    }
    async fn reconnect(&mut self) -> SinkResult<()> {
        Ok(())
    }
}
/// 序列化默认配置，并省略未设置的可选字段。
fn victoriametric_defaults() -> ParamMap {
    // Option::None 对应的键不注入 null，保持可选参数真正省略的语义。
    let serde_json::Value::Object(mut default_params) =
        serde_json::to_value(VictoriaMetric::default()).expect("内置配置可序列化")
    else {
        unreachable!()
    };
    default_params.retain(|_, parameter_value| !parameter_value.is_null());
    default_params.into_iter().collect()
}
