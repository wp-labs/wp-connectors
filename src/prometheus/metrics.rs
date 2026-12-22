#![allow(dead_code)] // Prometheus 指标辅助函数仅在特定集成开启

use lazy_static::lazy_static;
use orion_exp::ValueGet0;
use prometheus::GaugeVec;
use prometheus::register_gauge_vec;
use sysinfo::ProcessRefreshKind;
use sysinfo::ProcessesToUpdate;
use sysinfo::System;
use wp_model_core::model::FieldStorage;

// 本地轻薄封装：将 Option<&FieldStorage> 包成本地类型，
// 以便实现 orion_exp::ValueGet0（避免孤儿规则限制）。
pub(crate) struct OptField<'a>(Option<&'a FieldStorage>);

impl<'a> ValueGet0<Value> for OptField<'a> {
    fn get_value(&self) -> Option<&Value> {
        self.0.map(|f| f.get_value())
    }
}

pub(crate) trait IntoOptField<'a> {
    fn opt(self) -> OptField<'a>;
}

impl<'a> IntoOptField<'a> for Option<&'a FieldStorage> {
    fn opt(self) -> OptField<'a> {
        OptField(self)
    }
}
use prometheus::{IntCounterVec, register_int_counter_vec};
use wp_model_core::model::DataRecord;
use wp_model_core::model::Value;

// ------------- metrics helpers -------------

/// 隐私指标名（与 VM 导出端、`wp-motor` 的记录名保持一致）。
pub const PRIVACY_HANDLED_METRIC: &str = "oml_privacy_handled_total";
pub const PRIVACY_FRAGMENTS_METRIC: &str = "oml_privacy_fragments_total";

pub(crate) fn cpu_usage_stat(data: &DataRecord, system: &mut System) {
    let (values, usage) = cpu_usage_values(data, system);
    CPU_USAGE.with_label_values(&values.values()).set(usage);
}

pub fn cpu_usage_values(_data: &DataRecord, system: &mut System) -> (CpuMetrics, f64) {
    let cpu_metrics = CpuMetrics::new();
    let cpu_usage = current_process_usage(system)
        .map(|(cpu, _)| cpu)
        .unwrap_or(0.0);
    (cpu_metrics, cpu_usage)
}

pub fn memory_usage_values(_data: &DataRecord, system: &mut System) -> (MemoryMetrics, f64) {
    let memory_metrics = MemoryMetrics::new();
    let memory_usage = current_process_usage(system)
        .map(|(_, memory)| memory)
        .unwrap_or(0.0);
    (memory_metrics, memory_usage)
}

fn current_process_usage(system: &mut System) -> Option<(f64, f64)> {
    let pid = sysinfo::get_current_pid().ok()?;
    system.refresh_processes_specifics(
        ProcessesToUpdate::Some(&[pid]),
        true,
        ProcessRefreshKind::nothing().with_cpu().with_memory(),
    );
    let process = system.process(pid)?;
    Some((
        process.cpu_usage() as f64,
        process.memory() as f64 / 1024.0 / 1024.0,
    ))
}

pub(crate) fn memory_usage_stat(data: &DataRecord, system: &mut System) {
    let (values, usage) = memory_usage_values(data, system);
    MEMORY_USAGE.with_label_values(&values.values()).set(usage);
}

pub(crate) fn source_values(data: &DataRecord) -> (RecvMetrics, i64) {
    let mut recv_metrics = RecvMetrics::new();
    let mut count = 0;
    if let Some(Value::Chars(f)) = data.get2("wp_source_type").map(|x| x.get_value()) {
        recv_metrics.source_type = f.to_string();
    }
    if let Some(Value::Chars(f)) = data.get2("target").map(|x| x.get_value()) {
        recv_metrics.source_name = f.to_string();
    }
    if let Some(Value::Chars(f)) = data.get2("wp_access_ip").map(|x| x.get_value()) {
        recv_metrics.source_name = f.to_string();
    }
    if let Some(Value::Int(f)) = data.get2("total").map(|x| x.get_value()) {
        count = *f;
    }
    (recv_metrics, count)
}

pub(crate) fn parse_all(data: &DataRecord) -> (ParseAllMetrics, u64) {
    let mut parse_metrics = ParseAllMetrics::new();
    if let Some(Value::Chars(f)) = data.get2("wp_package_name").map(|x| x.get_value()) {
        parse_metrics.package_name = f.to_string();
    }
    if let Some(Value::Chars(f)) = data.get2("wp_rule_name").map(|x| x.get_value()) {
        parse_metrics.rule_name = f.to_string();
    }
    let mut count = 0;
    if let Some(Value::Int(total)) = data.get2("total").opt().get_value() {
        count = *total
    }
    (parse_metrics, count as u64)
}

pub(crate) fn send_sink(data: &DataRecord) -> (SinkMetrics, u64) {
    let mut sink_metrics = SinkMetrics::new();
    if let Some(Value::Chars(f)) = data.get2("wp_sink_group").opt().get_value() {
        sink_metrics.sink_group = f.to_string();
    }
    if let Some(Value::Chars(f)) = data.get2("wp_sink_name").opt().get_value() {
        sink_metrics.sink_name = f.to_string();
    }
    let mut count = 0;
    if let Some(Value::Int(f)) = data.get2("success").opt().get_value() {
        count = *f;
    }
    (sink_metrics, count as u64)
}

pub fn receive_data_stat(data: &DataRecord) {
    let (values, total) = source_values(data);
    if values.is_valid() {
        RECV_FROM_SOURCE
            .with_label_values(&values.values())
            .inc_by(total as u64);
    }
}
pub fn parse_all_stat(data: &DataRecord) {
    let (values, all) = parse_all(data);
    if values.is_valid() {
        PARSE_ALL.with_label_values(&values.values()).inc_by(all);
    }
}
pub fn sink_stat(data: &DataRecord) {
    let (values, count) = send_sink(data);
    if values.is_valid() {
        SEND_TO_SINK
            .with_label_values(&values.values())
            .inc_by(count);
    }
}

macro_rules! generate_metrics {
    ($name:ident; $($field:ident), *) => {
        #[derive(Default, Debug)] pub struct $name { $(pub $field: String,)* }
        impl $name {
            pub fn new() -> $name {
                let mut metrics = $name::default();
                metrics.pid = PID.to_string();
                metrics
            }
            pub fn labels() -> Vec<&'static str> { vec![ $( stringify!($field), )* ] }
            pub fn values(&self) -> Vec<&str> { vec![ $( self.$field.as_str(), )* ] }
            // 检查所有字段是否非空
            #[allow(dead_code)]
            pub fn is_valid(&self) -> bool {
                self.values().iter().all(|x| !x.is_empty())
            }
        }
    };
}

generate_metrics!(CpuMetrics; pid);
generate_metrics!(MemoryMetrics; pid);

generate_metrics!(RecvMetrics; pid, source_type, source_name);
generate_metrics!(ParseAllMetrics; pid, package_name, rule_name);
generate_metrics!(SinkMetrics; pid, sink_group, sink_name);
generate_metrics!(PrivacyMetrics; pid, oml_name, op, kind, outcome, reason);
generate_metrics!(PrivacyFragmentsMetrics; pid, oml_name, op, kind);

lazy_static! {
    pub static ref PID: String = sysinfo::get_current_pid()
        .expect("获取当前进程 PID 失败")
        .to_string();
    pub static ref RECV_FROM_SOURCE: IntCounterVec = register_int_counter_vec!(
        "wparse_receive_data",
        "Number of logs obtained from the data source.",
        &RecvMetrics::labels()
    )
    .expect("register wparse_receive_data fail");
    pub static ref PARSE_ALL: IntCounterVec = register_int_counter_vec!(
        "wparse_parse_all",
        "Number of logs parse.",
        &ParseAllMetrics::labels()
    )
    .expect("register wparse_parse_all fail");
    pub static ref SEND_TO_SINK: IntCounterVec = register_int_counter_vec!(
        "wparse_send_to_sink",
        "The count of send to sink.",
        &SinkMetrics::labels()
    )
    .expect("register wparse_send_to_sink fail");
    pub static ref CPU_USAGE: GaugeVec =
        register_gauge_vec!("wparse_cpu_usage", "The CPU usage.", &CpuMetrics::labels())
            .expect("register wparse_cpu_usage fail");
    pub static ref MEMORY_USAGE: GaugeVec = register_gauge_vec!(
        "wparse_memory_usage",
        "The memory usage.",
        &MemoryMetrics::labels()
    )
    .expect("register wparse_memory_usage fail");
    /// OML 隐私算子安全处理的数据条数（mask / mask_text / hash / tokenize）。
    pub static ref PRIVACY_HANDLED: IntCounterVec = register_int_counter_vec!(
        PRIVACY_HANDLED_METRIC,
        "Number of values safely handled by OML privacy operators.",
        &PrivacyMetrics::labels()
    )
    .expect("register oml_privacy_handled_total fail");
    /// 实际抹掉的敏感片段数（仅 mask_text 有意义）。
    pub static ref PRIVACY_FRAGMENTS: IntCounterVec = register_int_counter_vec!(
        PRIVACY_FRAGMENTS_METRIC,
        "Number of sensitive fragments actually masked by OML privacy operators.",
        &PrivacyFragmentsMetrics::labels()
    )
    .expect("register oml_privacy_fragments_total fail");
}

fn record_count(data: &DataRecord) -> u64 {
    match data.get2("total").opt().get_value() {
        Some(Value::Int(n)) if *n > 0 => *n as u64,
        _ => 0,
    }
}

fn text_field(data: &DataRecord, name: &str) -> String {
    match data.get2(name).opt().get_value() {
        Some(Value::Chars(v)) => v.to_string(),
        _ => String::new(),
    }
}

/// OML 隐私统计：按统计记录的 `name` 分发到两个指标族（与 VM 导出端同语义）。
pub fn privacy_stat(data: &DataRecord) {
    let name = text_field(data, "name");
    let count = record_count(data);
    match name.as_str() {
        PRIVACY_HANDLED_METRIC => {
            let mut values = PrivacyMetrics::new();
            values.oml_name = text_field(data, "wp_oml_name");
            values.op = text_field(data, "op");
            values.kind = text_field(data, "kind");
            values.outcome = text_field(data, "outcome");
            values.reason = text_field(data, "reason");
            if values.is_valid() {
                PRIVACY_HANDLED
                    .with_label_values(&values.values())
                    .inc_by(count);
            }
        }
        PRIVACY_FRAGMENTS_METRIC => {
            let mut values = PrivacyFragmentsMetrics::new();
            values.oml_name = text_field(data, "wp_oml_name");
            values.op = text_field(data, "op");
            values.kind = text_field(data, "kind");
            if values.is_valid() {
                PRIVACY_FRAGMENTS
                    .with_label_values(&values.values())
                    .inc_by(count);
            }
        }
        _ => {}
    }
}
