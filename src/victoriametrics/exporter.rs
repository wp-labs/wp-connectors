use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use orion_error::prelude::SourceRawErr;

use prometheus::{Encoder, TextEncoder};
use std::sync::Arc;
use sysinfo::System;
use tokio::{sync::oneshot, task::JoinHandle};
use wp_connector_api::{SinkReason, SinkResult};
use wp_log::{debug_data, error_data, info_data};
use wp_model_core::model::{DataRecord, Value};

#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::EnumString, strum::Display)]
#[strum(ascii_case_insensitive)]
enum Stage {
    Pick,
    Parse,
    Sink,
    Receiver,
    Router,
    Window,
    Rule,
    Alert,
    Event,
    Evictor,
    /// wfusion runtime 的分配器统计阶段。
    Alloc,
    /// OML 隐私算子（mask / mask_text / hash / tokenize）的统计。
    Privacy,
}

use crate::victoriametrics::wfusion_metrics::{
    alert_dispatch_failed_stat, alert_emitted_total_stat, event_e2e_latency_second_p99_stat,
    receive_total_stat, route_errors_stat, rule_events_total_stat, rule_instances_stat,
    rule_matches_total_stat, window_late_stat, window_memory_capacity_stat, window_memory_stat,
    window_rows_stat,
};

use super::wparse_metrics::{
    parse_all_stat, privacy_stat, receive_data_stat, sink_stat, system_usage_stat,
};
pub(crate) struct VictoriaMetricExporter {
    write_url: String,
    client: reqwest::Client,
    flush_interval: Duration,
    stop_tx: Option<oneshot::Sender<()>>,
    flush_handle: Option<JoinHandle<()>>,
    system: System,
}

fn duration_millis_i64(duration: Duration) -> i64 {
    i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
}

/// VM 的导入 URL：时间戳必须用 `timestamp`（毫秒）传递，且要兼容端点自带 query 参数。
fn import_url(write_url: &str, ts: i64) -> String {
    let separator = if write_url.contains('?') { '&' } else { '?' };
    format!("{write_url}{separator}timestamp={ts}")
}

impl Clone for VictoriaMetricExporter {
    fn clone(&self) -> Self {
        Self {
            system: System::new(),
            write_url: self.write_url.clone(),
            client: self.client.clone(),
            flush_interval: self.flush_interval,
            stop_tx: None,
            flush_handle: None,
        }
    }
}

impl VictoriaMetricExporter {
    pub(crate) fn new(
        write_url: String,
        client: reqwest::Client,
        flush_interval: Duration,
    ) -> Self {
        Self {
            write_url,
            flush_interval,
            stop_tx: None,
            flush_handle: None,
            client,
            system: System::new(),
        }
    }

    pub(crate) async fn save_metric_to_victoriametric(&self, ts_ms: Option<i64>) -> SinkResult<()> {
        Self::push_metrics(&self.client, &self.write_url, ts_ms).await
    }

    pub(crate) fn start_flush_task(&mut self) {
        if self.flush_interval.is_zero() {
            error_data!("VictoriaMetric flush interval is zero; skip scheduling.");
            return;
        }
        let (stop_tx, mut stop_rx) = oneshot::channel();
        let mut runner = self.clone();
        let interval = self.flush_interval;
        let handle = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            // flush task 自己维护已推送的毫秒级时间戳，避免纳秒时间戳
            // 转 i64 后再放大导致溢出。
            let mut last_pushed_ms: i64 = 0;
            loop {
                tokio::select! {
                    _ = ticker.tick() => {
                        let curr_ms = SystemTime::now()
                            .duration_since(UNIX_EPOCH)
                            .map(duration_millis_i64)
                            .unwrap_or(0);
                        if curr_ms <= last_pushed_ms {
                            continue;
                        }
                        last_pushed_ms = curr_ms;
                        // CPU/内存统计在此统一刷新，避免在每条 DataRecord 中触发
                        // sysinfo 系统调用（flush 间隔即采样间隔）。
                        system_usage_stat(&mut runner.system);
                        if let Err(err) = runner.save_metric_to_victoriametric(Some(curr_ms)).await {
                            error_data!("VictoriaMetric periodic push failed: {}", err);
                        }
                    }
                    _ = &mut stop_rx => break,
                }
            }
        });
        self.stop_tx = Some(stop_tx);
        self.flush_handle = Some(handle);
    }

    async fn stop_flush_task(&mut self) {
        if let Err(err) = self.save_metric_to_victoriametric(None).await {
            error_data!("VictoriaMetric periodic push failed: {}", err);
        }
        self.stop_now();
        if let Some(handle) = self.flush_handle.take()
            && let Err(err) = handle.await
        {
            error_data!("VictoriaMetric flush task join error: {}", err);
        }
    }

    fn stop_now(&mut self) {
        if let Some(tx) = self.stop_tx.take() {
            let _ = tx.send(());
        }
        if let Some(handle) = self.flush_handle.take() {
            handle.abort();
            self.flush_handle = None;
        }
    }

    async fn push_metrics(
        client: &reqwest::Client,
        write_url: &str,
        ts_ms: Option<i64>,
    ) -> SinkResult<()> {
        let encoder = TextEncoder::new();
        let metric_families = prometheus::gather();
        if metric_families.is_empty() {
            info_data!("No metrics to export");
            return Ok(());
        }
        let mut buffer = Vec::new();
        if let Err(e) = encoder.encode(&metric_families, &mut buffer) {
            return Err(SinkReason::sink("prometheus encode error").with_detail(e.to_string()));
        }
        // 优先使用调用方提供的时间戳（来自 DataRecord.end_time），否则退回到当前时间。
        let ts = ts_ms.unwrap_or_else(|| {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_millis() as i64)
                .unwrap_or(0)
        });
        // VM 的导入接口只认 `timestamp`（毫秒）这个 query 参数；写成 `time_stamp` 会被忽略，
        // 样本会一律落到入库时间，导致回填/补数与跨实例对齐错位。
        let url = import_url(write_url, ts);
        let response = client
            .post(&url)
            // VM 不校验 Content-Type，但兼容性更好的网关（或换成 Prometheus）会要求它。
            .header(reqwest::header::CONTENT_TYPE, "text/plain; version=0.0.4")
            .body(buffer)
            .send()
            .await
            .source_raw_err(SinkReason::Sink, "reqwest send error")?;

        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            info_data!("VictoriaMetrics API error: {} - {}", status, body);
            return Err(SinkReason::sink(format!(
                "VictoriaMetrics API error: {} - {}",
                status, body
            )));
        }
        Ok(())
    }
}

#[async_trait]
impl wp_connector_api::AsyncRecordSink for VictoriaMetricExporter {
    /// 只负责按 stage 更新 Prometheus counter，不再触发推送。
    /// 推送完全交由 start_flush_task 启动的定时任务处理，
    /// 解耦"数据收集"与"数据上报"，消除事件驱动推送与定时推送的时序冲突。
    async fn sink_record(&mut self, data: &DataRecord) -> SinkResult<()> {
        if let Some(Value::Chars(field)) = data.get2("stage").map(|x| x.get_value()) {
            match field.as_str().parse::<Stage>() {
                Ok(stage) => match stage {
                    Stage::Pick => {
                        receive_data_stat(data);
                    }
                    Stage::Parse => {
                        parse_all_stat(data);
                    }
                    Stage::Sink => {
                        sink_stat(data);
                    }
                    Stage::Receiver => {
                        receive_total_stat(data);
                    }
                    Stage::Router => {
                        route_errors_stat(data);
                    }
                    Stage::Window => {
                        window_rows_stat(data);
                        window_memory_stat(data);
                        window_memory_capacity_stat(data);
                        window_late_stat(data);
                    }

                    Stage::Rule => {
                        rule_events_total_stat(data);
                        rule_matches_total_stat(data);
                        rule_instances_stat(data);
                    }
                    Stage::Alert => {
                        alert_emitted_total_stat(data);
                        alert_dispatch_failed_stat(data);
                    }
                    Stage::Event => {
                        event_e2e_latency_second_p99_stat(data);
                    }
                    Stage::Privacy => {
                        privacy_stat(data);
                    }
                    Stage::Evictor | Stage::Alloc => {}
                },
                Err(_) => {
                    debug_data!("Invalid stage value: {}", field);
                }
            }
        }
        Ok(())
    }

    async fn sink_records(&mut self, data: Vec<Arc<DataRecord>>) -> SinkResult<()> {
        for record in data {
            self.sink_record(record.as_ref()).await?;
        }
        Ok(())
    }
}

#[async_trait]
impl wp_connector_api::AsyncCtrl for VictoriaMetricExporter {
    async fn stop(&mut self) -> SinkResult<()> {
        self.stop_flush_task().await;
        Ok(())
    }
    async fn reconnect(&mut self) -> SinkResult<()> {
        Ok(())
    }
}

#[async_trait]
impl wp_connector_api::AsyncRawDataSink for VictoriaMetricExporter {
    async fn sink_str(&mut self, _data: &str) -> SinkResult<()> {
        Err(SinkReason::sink(
            "VictoriaMetric exporter does not support raw input; route TDC metrics only",
        ))
    }

    async fn sink_bytes(&mut self, _data: &[u8]) -> SinkResult<()> {
        Err(SinkReason::sink(
            "VictoriaMetric exporter does not support raw bytes; route TDC metrics only",
        ))
    }

    async fn sink_str_batch(&mut self, _data: Vec<&str>) -> SinkResult<()> {
        Err(SinkReason::sink(
            "VictoriaMetric exporter does not support raw input; route TDC metrics only",
        ))
    }

    async fn sink_bytes_batch(&mut self, _data: Vec<&[u8]>) -> SinkResult<()> {
        Err(SinkReason::sink(
            "VictoriaMetric exporter does not support raw bytes; route TDC metrics only",
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::victoriametrics::wfusion_metrics::{
        Labels, RECEIVE_TOTAL, ROUTE_ERRORS_TOTAL, RULE_MATCHES_TOTAL, ReceiveTotalMetrics,
        RouteErrorsTotal, RuleMatchesTotal, WINDOW_ROWS_TOTAL, WindowRowsTotal,
    };
    use crate::victoriametrics::wparse_metrics::{
        PARSE_ALL, PRIVACY_FRAGMENTS, PRIVACY_HANDLED, PrivacyFragmentsMetrics, PrivacyMetrics,
        RECV_FROM_SOURCE, SEND_TO_SINK, parse_all, send_sink, source_values,
    };
    use wp_connector_api::AsyncRecordSink;
    use wp_model_core::model::{DataField, DataRecord};

    #[test]
    fn duration_millis_i64_saturates_instead_of_overflowing() {
        let huge = Duration::from_millis(u64::MAX);
        assert_eq!(duration_millis_i64(huge), i64::MAX);
    }

    #[test]
    fn privacy_metric_names_match_record_contract() {
        use crate::victoriametrics::wparse_metrics::{
            PRIVACY_FRAGMENTS_METRIC, PRIVACY_HANDLED_METRIC,
        };
        use prometheus::core::Collector;

        // 注册名与“记录 name → 指标”分发用的常量必须是同一个字符串。
        let handled: Vec<String> = PRIVACY_HANDLED
            .desc()
            .iter()
            .map(|d| d.fq_name.clone())
            .collect();
        assert_eq!(handled, vec![PRIVACY_HANDLED_METRIC.to_string()]);
        let fragments: Vec<String> = PRIVACY_FRAGMENTS
            .desc()
            .iter()
            .map(|d| d.fq_name.clone())
            .collect();
        assert_eq!(fragments, vec![PRIVACY_FRAGMENTS_METRIC.to_string()]);
    }

    #[test]
    fn import_url_uses_timestamp_and_keeps_existing_query() {
        assert_eq!(
            import_url("http://h:8428/api/v1/import/prometheus", 123),
            "http://h:8428/api/v1/import/prometheus?timestamp=123"
        );
        assert_eq!(
            import_url("http://h:8428/api/v1/import/prometheus?extra_label=a=b", 7),
            "http://h:8428/api/v1/import/prometheus?extra_label=a=b&timestamp=7"
        );
    }

    #[test]
    fn stage_parse_all_variants_and_reject_invalid() {
        let cases = &[
            "Pick", "Parse", "Sink", "Receiver", "Router", "Window", "Rule", "Alert", "Event",
            "Evictor", "Alloc", "Privacy",
        ];
        for &s in cases {
            assert!(s.parse::<Stage>().is_ok(), "stage '{}' should parse", s);
        }
        assert!("pick".parse::<Stage>().is_ok());
        assert!("alloc".parse::<Stage>().is_ok());
        assert!("Unknown".parse::<Stage>().is_err());
    }

    fn test_exporter() -> VictoriaMetricExporter {
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(1))
            .build()
            .expect("client");
        VictoriaMetricExporter::new(
            "http://127.0.0.1:8428/insert".into(),
            client,
            Duration::from_secs(1),
        )
    }

    /// 测试 sink_record 更新指标
    #[tokio::test]
    async fn privacy_zero_count_still_materializes_the_series() {
        use crate::victoriametrics::wparse_metrics::privacy_stat;

        // 0 值行必须落成 0 序列，否则「配了但没跑」在面板上根本不可见。
        let oml = "oml-privacy-zero-line";
        let mut record = DataRecord::default();
        record.append(DataField::from_chars("name", "oml_privacy_handled_total"));
        record.append(DataField::from_chars("wp_oml_name", oml));
        record.append(DataField::from_chars("op", "mask"));
        record.append(DataField::from_chars("kind", "mobile"));
        record.append(DataField::from_chars("outcome", "applied"));
        record.append(DataField::from_chars("reason", "none"));
        record.append(DataField::from_int("total", 0));
        privacy_stat(&record);

        let series_exists = prometheus::gather()
            .iter()
            .find(|f| f.name() == "oml_privacy_handled_total")
            .map(|f| {
                f.get_metric().iter().any(|m| {
                    m.get_label()
                        .iter()
                        .any(|l| l.name() == "oml_name" && l.value() == oml)
                })
            })
            .unwrap_or(false);
        assert!(series_exists, "0-value row must create the series");
    }

    #[tokio::test]
    async fn privacy_unknown_name_is_ignored() {
        use crate::victoriametrics::wparse_metrics::privacy_stat;

        let oml = "oml-privacy-unknown-name";
        let mut record = DataRecord::default();
        record.append(DataField::from_chars("name", "not_a_privacy_metric"));
        record.append(DataField::from_chars("wp_oml_name", oml));
        record.append(DataField::from_chars("op", "mask"));
        record.append(DataField::from_chars("kind", "mobile"));
        record.append(DataField::from_chars("outcome", "applied"));
        record.append(DataField::from_chars("reason", "none"));
        record.append(DataField::from_int("total", 5));
        privacy_stat(&record);

        let leaked = prometheus::gather()
            .iter()
            .find(|f| f.name() == "oml_privacy_handled_total")
            .map(|f| {
                f.get_metric().iter().any(|m| {
                    m.get_label()
                        .iter()
                        .any(|l| l.name() == "oml_name" && l.value() == oml)
                })
            })
            .unwrap_or(false);
        assert!(!leaked, "records with an unknown name must be ignored");
    }

    #[tokio::test]
    async fn sink_record_updates_privacy_metrics() {
        let mut exporter = test_exporter();

        // 标签值全局共享，用独占名字避免与其它用例（并行）互相污染。
        let oml = "oml-privacy-exporter-test";
        let mut handled = PrivacyMetrics::new();
        handled.oml_name = oml.into();
        handled.op = "mask_text".into();
        handled.kind = "pii".into();
        handled.outcome = "applied".into();
        handled.reason = "none".into();
        let counter = PRIVACY_HANDLED.with_label_values(&handled.values());
        let before = counter.get();

        let mut record = DataRecord::default();
        record.append(DataField::from_chars("stage", "Privacy"));
        record.append(DataField::from_chars("name", "oml_privacy_handled_total"));
        record.append(DataField::from_chars("wp_oml_name", oml));
        record.append(DataField::from_chars("op", "mask_text"));
        record.append(DataField::from_chars("kind", "pii"));
        record.append(DataField::from_chars("outcome", "applied"));
        record.append(DataField::from_chars("reason", "none"));
        record.append(DataField::from_int("total", 4));
        exporter.sink_record(&record).await.unwrap();
        assert_eq!(counter.get(), before + 4);

        // fragments 指标：只带 3 个维度。
        let mut frag = PrivacyFragmentsMetrics::new();
        frag.oml_name = oml.into();
        frag.op = "mask_text".into();
        frag.kind = "pii".into();
        let frag_counter = PRIVACY_FRAGMENTS.with_label_values(&frag.values());
        let frag_before = frag_counter.get();

        let mut record = DataRecord::default();
        record.append(DataField::from_chars("stage", "Privacy"));
        record.append(DataField::from_chars("name", "oml_privacy_fragments_total"));
        record.append(DataField::from_chars("wp_oml_name", oml));
        record.append(DataField::from_chars("op", "mask_text"));
        record.append(DataField::from_chars("kind", "pii"));
        record.append(DataField::from_int("total", 9));
        exporter.sink_record(&record).await.unwrap();
        assert_eq!(frag_counter.get(), frag_before + 9);
    }

    #[tokio::test]
    async fn privacy_record_with_empty_reason_is_dropped() {
        use crate::victoriametrics::wparse_metrics::privacy_stat;

        // is_valid() 要求标签非空：reason 为空的记录必须整条丢弃（而不是给出误导性的空标签）。
        let oml = "oml-privacy-empty-reason";
        let mut handled = PrivacyMetrics::new();
        handled.oml_name = oml.into();
        handled.op = "mask".into();
        handled.kind = "mobile".into();
        handled.outcome = "applied".into();
        handled.reason = "".into();
        let counter = PRIVACY_HANDLED.with_label_values(&handled.values());
        let before = counter.get();

        let mut record = DataRecord::default();
        record.append(DataField::from_chars("name", "oml_privacy_handled_total"));
        record.append(DataField::from_chars("wp_oml_name", oml));
        record.append(DataField::from_chars("op", "mask"));
        record.append(DataField::from_chars("kind", "mobile"));
        record.append(DataField::from_chars("outcome", "applied"));
        record.append(DataField::from_chars("reason", ""));
        record.append(DataField::from_int("total", 7));
        privacy_stat(&record);
        assert_eq!(counter.get(), before, "empty reason must not be exported");
    }

    #[tokio::test]
    async fn sink_record_updates_metrics() {
        let mut exporter = test_exporter();

        // Pick stage
        let pick_key = "pick-target";
        let mut pick_record = DataRecord::default();
        pick_record.append(DataField::from_chars("stage", "Pick"));
        pick_record.append(DataField::from_chars("target", pick_key));
        pick_record.append(DataField::from_int("total", 2));
        pick_record.append(DataField::from_chars("wp_source_type", "kafka"));
        pick_record.append(DataField::from_chars("wp_access_ip", "127.0.0.1"));
        let (pick_values, _) = source_values(&pick_record);
        let pick_labels = pick_values.values();
        let pick_counter = RECV_FROM_SOURCE.with_label_values(&pick_labels);
        let pick_before = pick_counter.get();
        exporter.sink_record(&pick_record).await.unwrap();
        assert_eq!(pick_counter.get(), pick_before + 2);

        // Parse stage
        let parse_key = "parse-target";
        let mut parse_record = DataRecord::default();
        parse_record.append(DataField::from_chars("stage", "Parse"));
        parse_record.append(DataField::from_chars("target", parse_key));
        parse_record.append(DataField::from_int("success", 5));
        parse_record.append(DataField::from_int("total", 5));
        parse_record.append(DataField::from_chars("wp_package_name", "pkg-a"));
        parse_record.append(DataField::from_chars("wp_rule_name", parse_key));
        let (parse_values, _) = parse_all(&parse_record);
        let parse_labels = parse_values.values();
        let parse_all_counter = PARSE_ALL.with_label_values(&parse_labels);
        let parse_all_before = parse_all_counter.get();
        exporter.sink_record(&parse_record).await.unwrap();
        assert_eq!(parse_all_counter.get(), parse_all_before + 5);

        // Sink stage
        let sink_name = "sink-target";
        let sink_category = "sink-category";
        let sink_business = "sink-business";
        let log_business = "log-biz";
        let mut sink_record_data = DataRecord::default();
        sink_record_data.append(DataField::from_chars("stage", "Sink"));
        sink_record_data.append(DataField::from_chars("target", sink_name)); // 使用 sink_name
        sink_record_data.append(DataField::from_chars("sink_category", sink_category));
        sink_record_data.append(DataField::from_chars("sink_business", sink_business));
        sink_record_data.append(DataField::from_chars("log_business", log_business));
        sink_record_data.append(DataField::from_int("success", 1));
        sink_record_data.append(DataField::from_chars("wp_sink_group", sink_business));
        sink_record_data.append(DataField::from_chars("wp_sink_name", sink_name));
        let (sink_values, _) = send_sink(&sink_record_data);
        let sink_labels = sink_values.values();
        let sink_counter = SEND_TO_SINK.with_label_values(&sink_labels);
        let sink_before = sink_counter.get();
        exporter.sink_record(&sink_record_data).await.unwrap();
        assert_eq!(sink_counter.get(), sink_before + 1);
    }

    /// 覆盖 Receiver/Router/Window/Rule 四个新 stage 的指标分发
    #[tokio::test]
    async fn sink_record_updates_wfusion_metrics() {
        let mut exporter = test_exporter();

        // Receiver → receive_total_stat
        let mut r = DataRecord::default();
        r.append(DataField::from_chars("stage", "Receiver"));
        r.append(DataField::from_chars("name", "rows_total"));
        r.append(DataField::from_chars("label", "src-1"));
        r.append(DataField::from_int("value", 10));
        let mut m = ReceiveTotalMetrics::new();
        m.source_name = "src-1".into();
        let labels = m.values();
        let before = RECEIVE_TOTAL.with_label_values(&labels).get();
        exporter.sink_record(&r).await.unwrap();
        assert_eq!(RECEIVE_TOTAL.with_label_values(&labels).get(), before + 10);

        // Router → route_errors_stat
        let mut r = DataRecord::default();
        r.append(DataField::from_chars("stage", "Router"));
        r.append(DataField::from_chars("name", "route_errors_total"));
        r.append(DataField::from_chars("label", "src-2"));
        r.append(DataField::from_int("value", 1));
        let mut m = RouteErrorsTotal::new();
        m.source_name = "src-2".into();
        let labels = m.values();
        let before = ROUTE_ERRORS_TOTAL.with_label_values(&labels).get();
        exporter.sink_record(&r).await.unwrap();
        assert_eq!(
            ROUTE_ERRORS_TOTAL.with_label_values(&labels).get(),
            before + 1
        );

        // Window → window_rows_stat
        let mut r = DataRecord::default();
        r.append(DataField::from_chars("stage", "Window"));
        r.append(DataField::from_chars("name", "rows"));
        r.append(DataField::from_chars("label", "win-fusion-test"));
        r.append(DataField::from_int("value", 7));
        let mut m = WindowRowsTotal::new();
        m.window_name = "win-fusion-test".into();
        let labels = m.values();
        WINDOW_ROWS_TOTAL.with_label_values(&labels).set(0.0);
        exporter.sink_record(&r).await.unwrap();
        assert_eq!(WINDOW_ROWS_TOTAL.with_label_values(&labels).get(), 7.0);

        // Rule → rule_matches_total_stat
        //
        // 标签值必须与本 crate 其它测试**不重叠**：这些是进程级全局计数器，
        // 断言又是 `before + delta` 差值。`wfusion_metrics::all_other_stats` 也写
        // `RULE_MATCHES_TOTAL{rule_name="rule-1"}` 且同样是 +3，并行时两边会互污
        // （实测表现为 `left: 6, right: 3`），所以这里用独占名。
        let rule_name = "rule-1-exporter";
        let mut r = DataRecord::default();
        r.append(DataField::from_chars("stage", "Rule"));
        r.append(DataField::from_chars("name", "matches_total"));
        r.append(DataField::from_chars("label", rule_name));
        r.append(DataField::from_int("value", 3));
        let mut m = RuleMatchesTotal::new();
        m.rule_name = rule_name.into();
        let labels = m.values();
        let before = RULE_MATCHES_TOTAL.with_label_values(&labels).get();
        exporter.sink_record(&r).await.unwrap();
        assert_eq!(
            RULE_MATCHES_TOTAL.with_label_values(&labels).get(),
            before + 3
        );
    }

    // #[tokio::test]
    // async fn flush_task_start_and_stop_transitions() {
    //     let mut exporter = test_exporter();
    //     assert!(exporter.flush_handle.is_none());
    //     exporter.start_flush_task();
    //     assert!(exporter.flush_handle.is_some());
    //     assert!(exporter.stop_tx.is_some());
    //     exporter.stop().await.unwrap();
    //     assert!(exporter.flush_handle.is_none());
    //     assert!(exporter.stop_tx.is_none());
    // }
}
