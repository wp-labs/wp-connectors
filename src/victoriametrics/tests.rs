use super::super::config::MetricSpec;
use super::super::factory::VictoriaMetricFactory;
use super::*;
use serde_json::json;
use std::sync::atomic::{AtomicUsize, Ordering};
use wp_connector_api::{
    AsyncCtrl, AsyncRawDataSink, AsyncRecordSink, ParamMap, SinkBuildCtx, SinkDefProvider,
    SinkFactory, SinkSpec,
};
use wp_model_core::model::DataField;
use wp_model_core::model::types::value::ObjectValue;

fn config() -> VictoriaMetric {
    VictoriaMetric::default()
}
fn monitoring() -> VictoriaMetric {
    toml::from_str(include_str!(
        "../../examples/victoriametrics/monitoring.toml"
    ))
    .unwrap()
}
fn make_sink(config: VictoriaMetric) -> VictoriaMetricExporter {
    config.validate().unwrap();
    let mapper = Mapper::new(&config).unwrap();
    VictoriaMetricExporter {
        runtime: Some(Arc::new(SinkRuntime {
            transport_config: SharedSinkConfig::from(&config),
            http_client: reqwest::Client::builder()
                .no_proxy()
                .timeout(duration(config.timeout_secs, "timeout_secs").unwrap())
                .build()
                .unwrap(),
            metric_store: Arc::new(SharedMetricStore::new()),
            flush_progress: Arc::new(Mutex::new(BTreeMap::new())),
            flush_task: None,
        })),
        mapper,
    }
}
fn map_json_record(mapper: &Mapper, input: &Value) -> SinkResult<Vec<MetricUpdate>> {
    mapper.map_batch(vec![input.clone()])
}
fn map_data_record(mapper: &Mapper, input: &DataRecord) -> SinkResult<Vec<MetricUpdate>> {
    mapper.map_records(std::iter::once(input))
}
fn first_update(mapper: &Mapper, input: &Value) -> MetricUpdate {
    map_json_record(mapper, input)
        .unwrap()
        .into_iter()
        .next()
        .unwrap()
}
fn first_data_record_update(mapper: &Mapper, input: &DataRecord) -> MetricUpdate {
    map_data_record(mapper, input)
        .unwrap()
        .into_iter()
        .next()
        .unwrap()
}
fn named(config: VictoriaMetric) -> VictoriaMetricExporter {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    VictoriaMetricExporter::for_name(
        &format!("vm-test-{}", NEXT.fetch_add(1, Ordering::Relaxed)),
        config,
    )
    .unwrap()
}
fn update(conf: &VictoriaMetric, value: Value) -> MetricUpdate {
    first_update(&Mapper::new(conf).unwrap(), &value)
}
fn counter() -> VictoriaMetric {
    let mut conf = config();
    conf.metrics.push(MetricSpec {
        name: "requests".into(),
        kind: MetricKind::Counter,
        ..Default::default()
    });
    conf
}
fn timed() -> VictoriaMetric {
    VictoriaMetric {
        time_field: Some("ts".into()),
        ..config()
    }
}
fn snapshots(sink: &VictoriaMetricExporter) -> Vec<MetricUpdate> {
    sink.runtime()
        .unwrap()
        .metric_store
        .lock()
        .unwrap()
        .gather()
        .into_iter()
        .flat_map(|family| {
            let name = family.name().to_owned();
            let kind = match family.get_field_type() {
                prometheus::proto::MetricType::GAUGE => MetricKind::Gauge,
                prometheus::proto::MetricType::COUNTER => MetricKind::Counter,
                _ => return Vec::new(),
            };
            family
                .get_metric()
                .iter()
                .map(|metric| MetricUpdate {
                    name: name.clone(),
                    labels: metric
                        .get_label()
                        .iter()
                        .map(|label| (label.name().to_owned(), label.value().to_owned()))
                        .collect(),
                    value: match kind {
                        MetricKind::Gauge => metric.get_gauge().value(),
                        MetricKind::Counter => metric.get_counter().value(),
                    },
                    timestamp: (metric.timestamp_ms() != 0).then_some(metric.timestamp_ms()),
                    kind,
                    help: (!family.help().is_empty()).then(|| family.help().to_owned()),
                })
                .collect::<Vec<_>>()
        })
        .collect()
}
fn spec(params: Value) -> SinkSpec {
    SinkSpec {
        name: "test".into(),
        group: "g".into(),
        kind: "victoriametrics".into(),
        connector_id: "victoriametrics_sink".into(),
        params: serde_json::from_value(params).unwrap(),
        filter: None,
    }
}

#[test]
fn defaults_and_factory_register_every_parameter() {
    let conf = VictoriaMetric::from_params(&ParamMap::new()).unwrap();
    assert!(conf.metrics.is_empty());
    assert_eq!(
        (conf.name_field.as_str(), conf.value_field.as_str()),
        ("__name__", "values")
    );
    let def = VictoriaMetricFactory.sink_def();
    for key in [
        "name_field",
        "value_field",
        "metrics",
        "time_field",
        "keep_labels",
        "drop_labels",
    ] {
        assert!(def.allow_override.contains(&key.to_string()));
    }
    VictoriaMetricFactory
        .validate_spec(&spec(json!({})))
        .unwrap();
}

#[tokio::test]
async fn invalid_durations_fail_validation_but_build_returns_disabled_sink() {
    let ctx = SinkBuildCtx::new(".".into());
    for key in ["flush_secs", "timeout_secs"] {
        for value in [
            json!(0),
            json!(-1),
            json!("0"),
            json!("-1"),
            json!("NaN"),
            json!("inf"),
            json!(1e100),
            json!(1e19),
            json!(1e-20),
            json!(true),
            Value::Null,
            json!([]),
            json!("bad"),
        ] {
            let mut input = json!({});
            input[key] = value;
            let spec = spec(input);
            assert!(VictoriaMetricFactory.validate_spec(&spec).is_err(), "{key}");
            let mut handle = VictoriaMetricFactory
                .build(&spec, &ctx)
                .await
                .unwrap_or_else(|error| panic!("{key} build 应降级为禁用 sink: {error}"));
            handle
                .sink
                .sink_str(r#"{"__name__":"a","values":1}"#)
                .await
                .unwrap();
            handle.sink.stop().await.unwrap();
            handle.sink.reconnect().await.unwrap();
        }
    }
    assert_eq!(
        VictoriaMetric::from_params(&spec(json!({"flush_secs":"0.25"})).params)
            .unwrap()
            .flush_secs,
        0.25
    );
}

#[test]
fn legacy_transport_keys_are_aliased_to_new_config() {
    let params = spec(json!({
        "insert_url":"http://127.0.0.1:8428/api/v1/import/prometheus?extra_label=source%3Dtest",
        "flush_interval_secs":"2.5",
        "batch_size":128
    }));
    let conf = VictoriaMetric::from_params(&params.params).unwrap();
    assert_eq!(conf.endpoint, "http://127.0.0.1:8428");
    assert_eq!(
        conf.api_path,
        "/api/v1/import/prometheus?extra_label=source%3Dtest"
    );
    assert_eq!(conf.flush_secs, 2.5);
    assert!(VictoriaMetricFactory.validate_spec(&params).is_ok());

    let explicit_params = spec(json!({
        "insert_url":"http://legacy:8428/api/v1/import/prometheus",
        "endpoint":"http://preferred:8428",
        "api_path":"/preferred",
        "flush_interval_secs":9,
        "flush_secs":1
    }));
    let explicit = VictoriaMetric::from_params(&explicit_params.params).unwrap();
    assert_eq!(explicit.endpoint, "http://preferred:8428");
    assert_eq!(explicit.api_path, "/preferred");
    assert_eq!(explicit.flush_secs, 1.0);
}

#[test]
fn legacy_transport_keys_cover_root_paths_query_and_invalid_urls() {
    // 只有根路径时保留默认 api_path。
    let root_url = spec(json!({"insert_url":"http://127.0.0.1:8428"}));
    let conf = VictoriaMetric::from_params(&root_url.params).unwrap();
    assert_eq!(conf.endpoint, "http://127.0.0.1:8428");
    assert_eq!(conf.api_path, "/api/v1/import/prometheus");

    // 根路径加查询参数时把查询参数带入 api_path。
    let root_query = spec(json!({"insert_url":"http://127.0.0.1:8428/?extra_label=a%3Db"}));
    let conf = VictoriaMetric::from_params(&root_query.params).unwrap();
    assert_eq!(conf.endpoint, "http://127.0.0.1:8428");
    assert_eq!(conf.api_path, "/?extra_label=a%3Db");

    // 只使用旧刷新间隔键，其余参数保持默认。
    let only_flush = spec(json!({
        "endpoint":"http://127.0.0.1:8428",
        "flush_interval_secs":3
    }));
    let conf = VictoriaMetric::from_params(&only_flush.params).unwrap();
    assert_eq!(conf.flush_secs, 3.0);
    assert_eq!(conf.api_path, "/api/v1/import/prometheus");

    for invalid_url in [
        json!(123),
        json!("not-a-url"),
        json!("file:///tmp/metrics"),
        json!("http://127.0.0.1:8428/api/v1/import/prometheus#fragment"),
    ] {
        let invalid_spec = spec(json!({"insert_url":invalid_url}));
        assert!(
            VictoriaMetricFactory.validate_spec(&invalid_spec).is_err(),
            "{invalid_url}"
        );
    }
}

#[tokio::test]
async fn invalid_configs_build_disabled_sink_without_registering_runtime() {
    let ctx = SinkBuildCtx::new(".".into());
    let invalid_configs = [
        json!({"mapping":"rules"}),
        json!({"time_format":"%s"}),
        json!({"metrics":[{"name":"bad-name"}]}),
        json!({"unknown":true}),
        json!({"insert_url":"file:///tmp/metrics"}),
        json!({"keep_labels":["/nested/key"]}),
        json!({"flush_secs":0}),
    ];
    for (index, params) in invalid_configs.into_iter().enumerate() {
        let mut sink_spec = spec(params);
        let sink_name = format!("vm-disabled-{}-{index}", std::process::id());
        sink_spec.name = sink_name.clone();
        let mut handle = VictoriaMetricFactory
            .build(&sink_spec, &ctx)
            .await
            .unwrap_or_else(|error| panic!("invalid config should degrade: {error}"));
        let mut record = DataRecord::default();
        record.append(DataField::from_chars("__name__", "a"));
        handle.sink.sink_record(&record).await.unwrap();
        handle
            .sink
            .sink_records(vec![Arc::new(record)])
            .await
            .unwrap();
        handle
            .sink
            .sink_str(r#"{"__name__":"a","values":1}"#)
            .await
            .unwrap();
        handle
            .sink
            .sink_bytes(br#"{"__name__":"a","values":1}"#)
            .await
            .unwrap();
        handle
            .sink
            .sink_str_batch(vec![r#"{"__name__":"a","values":1}"#])
            .await
            .unwrap();
        handle
            .sink
            .sink_bytes_batch(vec![br#"{"__name__":"a","values":1}"#])
            .await
            .unwrap();
        handle.sink.stop().await.unwrap();
        handle.sink.reconnect().await.unwrap();
        assert!(
            !RUNTIMES.lock().unwrap().contains_key(&sink_name),
            "{sink_name} 不应注册 runtime"
        );
    }
    let mut empty_name = spec(json!({}));
    empty_name.name.clear();
    let mut handle = VictoriaMetricFactory
        .build(&empty_name, &ctx)
        .await
        .unwrap();
    handle.sink.stop().await.unwrap();
}

#[tokio::test]
async fn legacy_transport_config_builds_enabled_runtime() {
    let ctx = SinkBuildCtx::new(".".into());
    let sink_name = format!("vm-legacy-enabled-{}", std::process::id());
    let mut sink_spec = spec(json!({
        "insert_url":"http://127.0.0.1:1/api/v1/import/prometheus?extra_label=source%3Dtest",
        "flush_interval_secs":60,
        "batch_size":16
    }));
    sink_spec.name = sink_name.clone();
    assert!(VictoriaMetricFactory.validate_spec(&sink_spec).is_ok());
    let mut handle = VictoriaMetricFactory.build(&sink_spec, &ctx).await.unwrap();
    {
        let registrations = RUNTIMES.lock().unwrap();
        let named = registrations
            .get(&sink_name)
            .expect("合法历史配置应注册真实 runtime");
        let runtime = named
            .runtimes
            .iter()
            .filter_map(|runtime| runtime.upgrade())
            .next()
            .expect("runtime weak ref should upgrade");
        assert_eq!(runtime.transport_config.endpoint, "http://127.0.0.1:1");
        assert_eq!(
            runtime.transport_config.api_path,
            "/api/v1/import/prometheus?extra_label=source%3Dtest"
        );
        assert_eq!(runtime.transport_config.flush_secs, 60.0);
    }
    handle.sink.stop().await.unwrap();
}

#[test]
fn legacy_mapping_keys_are_rejected() {
    let def = VictoriaMetricFactory.sink_def();
    assert!(!def.allow_override.iter().any(|key| key == "mapping"));
    assert!(!def.default_params.contains_key("mapping"));
    for mode in ["fields", "rules"] {
        assert!(
            VictoriaMetricFactory
                .validate_spec(&spec(json!({"mapping":mode})))
                .is_err()
        );
    }
    for key in [
        "match_name",
        "match_fields",
        "output_name",
        "value_field",
        "time_field",
        "labels",
        "compat",
    ] {
        let params = json!({"metrics":[{"name":"load",(key):"v"}]});
        assert!(
            VictoriaMetricFactory.validate_spec(&spec(params)).is_err(),
            "{key}"
        );
    }
}

#[test]
fn global_paths_and_optional_definitions_apply_to_every_sample() {
    let conf = VictoriaMetric::from_params(
        &spec(json!({
            "name_field":"/metric/name","value_field":"/metric/value","time_field":"/ts",
            "metrics":[{"name":"load","help":"当前负载"}]
        }))
        .params,
    )
    .unwrap();
    let sample = update(
        &conf,
        json!({"metric":{"name":"load","value":2},"ts":123,"host":"a"}),
    );
    assert_eq!(sample.name, "load");
    assert_eq!(sample.kind, MetricKind::Gauge);
    assert_eq!(sample.help.as_deref(), Some("当前负载"));
    assert_eq!(sample.timestamp, Some(123));
    assert_eq!(sample.labels, BTreeMap::from([("host".into(), "a".into())]));
}

#[test]
fn label_filters_preserve_metadata_and_apply_drop_first() {
    let row = json!({"__name__":"load","values":1,"ts":123,"host":"a","region":"cn","extra":2,"__internal":true});
    let mut conf = timed();
    conf.drop_labels = vec!["__internal".into(), "/region".into()];
    assert_eq!(update(&conf, row.clone()).labels.len(), 2);
    conf.keep_labels = Some(
        ["__name__", "values", "ts", "/host", "region", "missing"]
            .map(String::from)
            .to_vec(),
    );
    let sample = update(&conf, row.clone());
    assert_eq!(sample.timestamp, Some(123));
    assert_eq!(sample.labels, BTreeMap::from([("host".into(), "a".into())]));
    let record = DataRecord::from(vec![
        DataField::from_chars("__name__", "load"),
        DataField::from_int("values", 1),
        DataField::from_int("ts", 123),
        DataField::from_chars("host", "a"),
        DataField::from_chars("region", "cn"),
        DataField::from_int("extra", 2),
    ]);
    assert_eq!(
        first_data_record_update(&Mapper::new(&conf).unwrap(), &record).labels,
        sample.labels
    );
    conf.keep_labels = Some(vec![]);
    assert!(update(&conf, row).labels.is_empty());
    let with_instance =
        json!({"__name__":"load","values":1,"ts":123,"host":"a","instance":"12345","region":"cn"});
    conf.keep_labels = Some(vec!["host".into()]);
    conf.drop_labels.clear();
    assert_eq!(
        update(&conf, with_instance.clone()).labels,
        BTreeMap::from([
            ("host".into(), "a".into()),
            ("instance".into(), "12345".into())
        ])
    );
    conf.keep_labels = Some(vec![]);
    assert_eq!(
        update(&conf, with_instance.clone()).labels,
        BTreeMap::from([("instance".into(), "12345".into())])
    );
    conf.keep_labels = Some(vec!["host".into()]);
    for key in ["instance", "/instance"] {
        conf.drop_labels = vec![key.into(), "host".into()];
        assert_eq!(
            update(&conf, with_instance.clone()).labels,
            BTreeMap::from([("instance".into(), "12345".into())])
        );
    }
    let mut conf = config();
    conf.drop_labels = vec!["stage".into()];
    let sample = update(
        &conf,
        json!({"__name__":"received","values":2,"stage":"receive","host":"a"}),
    );
    assert_eq!(sample.labels, BTreeMap::from([("host".into(), "a".into())]));
    for params in [
        json!({"keep_labels":[""]}),
        json!({"drop_labels":["/nested/key"]}),
    ] {
        assert!(VictoriaMetricFactory.validate_spec(&spec(params)).is_err());
    }
}

#[test]
fn retired_options_and_reserved_labels_are_rejected() {
    for (key, value) in [
        ("time_format", json!("%s")),
        ("time_zone", json!("+08:00")),
        ("time_unit", json!("ms")),
        ("label_aliases", json!({})),
    ] {
        assert!(
            !VictoriaMetricFactory
                .sink_def()
                .allow_override
                .iter()
                .any(|k| k == key)
        );
        assert!(
            VictoriaMetricFactory
                .validate_spec(&spec(json!({(key): value})))
                .is_err()
        );
    }
    let mapper = Mapper::new(&config()).unwrap();
    assert!(
        map_json_record(
            &mapper,
            &json!({"__name__":"a","values":1,"__internal":"x"})
        )
        .is_err()
    );
}

#[test]
fn label_names_are_normalized_to_prometheus_rules() {
    let mapper = Mapper::new(&config()).unwrap();
    let sample = first_update(
        &mapper,
        &json!({
            "__name__":"load",
            "values":1,
            "wist-gw_id":"gw-1",
            "9lives":2,
            "a.b:c":"d",
            "--flag":"on",
            "正常":"x",
            "host":"h"
        }),
    );
    assert_eq!(
        sample.labels,
        BTreeMap::from([
            ("_".into(), "x".into()),
            ("_9lives".into(), "2".into()),
            ("_flag".into(), "on".into()),
            ("a_b_c".into(), "d".into()),
            ("host".into(), "h".into()),
            ("wist_gw_id".into(), "gw-1".into()),
        ])
    );
    // 归一化后的标签可通过 prometheus crate 的标签名校验。
    SharedMetricStore::new()
        .lock()
        .unwrap()
        .apply(std::slice::from_ref(&sample))
        .unwrap();
    // 归一化后与其它字段冲突、空名称和保留前缀仍然报错。
    for object in [
        json!({"__name__":"load","values":1,"a-b":"x","a_b":"y"}),
        json!({"__name__":"load","values":1,"":"empty"}),
        json!({"__name__":"load","values":1,"__internal":"x"}),
    ] {
        assert!(map_json_record(&mapper, &object).is_err(), "{object}");
    }
    // keep_labels / drop_labels 仍按原始字段名匹配。
    let mut conf = config();
    conf.drop_labels = vec!["wist-gw_id".into()];
    let sample = update(
        &conf,
        json!({"__name__":"load","values":1,"wist-gw_id":"gw","host":"h"}),
    );
    assert_eq!(sample.labels, BTreeMap::from([("host".into(), "h".into())]));
}

#[test]
fn example_preserves_input_name() {
    let conf: VictoriaMetric =
        toml::from_str(include_str!("../../examples/victoriametrics/fields.toml")).unwrap();
    let sample = update(&conf, json!({"__name__":"requests","values":3}));
    assert_eq!(sample.name, "requests");
    assert_eq!(sample.kind, MetricKind::Counter);
    let other = update(&conf, json!({"__name__":"load","values":1}));
    assert_eq!(other.name, "load");
}

#[test]
fn configuration_rejects_invalid_contracts() {
    for input in [
        json!({"metrics":[{}]}),
        json!({"metrics":[{"name":"bad-name"}]}),
        json!({"metrics":[{"name":"a","type":"invalid"}]}),
        json!({"metrics":[{"name":"a"},{"name":"a","type":"counter"}]}),
        json!({"unknown":true}),
        json!({"stage_field":"stage"}),
        json!({"rule_field":"name"}),
        json!({"endpoint":"file:///tmp/metrics"}),
        json!({"api_path":""}),
        json!({"api_path":"/metrics#ignored"}),
        json!({"time_field":"ts","time_format":"%Q","time_zone":"+08:00"}),
        json!({"time_field":"ts","time_format":"%Y-%m-%d","time_zone":"Asia/Shanghai"}),
        json!({"name_field":"/bad~2path"}),
        json!({"time_field":""}),
    ] {
        assert!(
            VictoriaMetricFactory
                .validate_spec(&spec(input.clone()))
                .is_err(),
            "{input}"
        );
    }
    let mut conf = monitoring();
    let duplicate = conf.metrics[0].clone();
    conf.metrics.push(duplicate);
    assert!(Mapper::new(&conf).is_err());
}

#[test]
fn one_record_produces_one_sample() {
    let conf = config();
    let value = update(
        &conf,
        json!({"__name__":"temperature","values":"23.5","other":99}),
    );
    assert_eq!(value.kind, MetricKind::Gauge);
    assert_eq!(value.value, 23.5);
    assert_eq!(value.timestamp, None);
    assert_eq!(value.labels["other"], "99");
    for object in [
        json!({"stage":"Pick","total":3}),
        json!({"__name__":"" ,"values":1}),
        json!({"__name__":"a","values":[1,2]}),
        json!({"__name__":"a","values":"NaN"}),
        json!({"__name__":"a","values":"inf"}),
        json!({"__name__":"a"}),
    ] {
        assert!(map_json_record(&Mapper::new(&conf).unwrap(), &object).is_err());
    }
    let invalid_name_update = map_json_record(
        &Mapper::new(&conf).unwrap(),
        &json!({"__name__":"bad-name","values":1}),
    )
    .unwrap();
    assert!(
        SharedMetricStore::new()
            .lock()
            .unwrap()
            .apply(&invalid_name_update)
            .is_err()
    );
    let conf = counter();
    assert_eq!(
        update(&conf, json!({"__name__":"requests","values":2})).name,
        "requests"
    );
    assert_eq!(
        update(&conf, json!({"__name__":"unlisted","values":2})).kind,
        MetricKind::Gauge
    );
}

#[test]
fn timestamp_is_integer_milliseconds_for_json_and_records() {
    let conf = timed();
    let mapper = Mapper::new(&conf).unwrap();
    let sample = first_update(
        &mapper,
        &json!({"__name__":"load","values":1,"ts":1739000000123_i64,"host":"a","nested":{"x":1}}),
    );
    assert_eq!(sample.timestamp, Some(1739000000123));
    assert_eq!(sample.labels, BTreeMap::from([("host".into(), "a".into())]));
    let mut record = DataRecord::default();
    record.append(DataField::from_chars("__name__", "a"));
    record.append(DataField::from_int("values", 1));
    record.append(DataField::from_int("ts", 1739000000123));
    assert_eq!(
        first_data_record_update(&mapper, &record).timestamp,
        sample.timestamp
    );
    for ts in [
        json!(0),
        json!(1.5),
        json!(true),
        json!(null),
        json!(u64::MAX),
        json!("1739000000123"),
        json!("2026-01-01T00:00:00Z"),
    ] {
        assert!(map_json_record(&mapper, &json!({"__name__":"a","values":1,"ts":ts})).is_err());
    }
    assert!(map_json_record(&mapper, &json!({"__name__":"a","values":1})).is_err());
}

#[test]
fn data_record_mapping_reads_first_duplicate_field() {
    let mut record = DataRecord::default();
    record.append(DataField::from_chars("__name__", "load"));
    record.append(DataField::from_float("values", 1.25));
    record.append(DataField::from_bool("up", true));
    record.append(DataField::from_bool("up", false));
    let auto = Mapper::new(&VictoriaMetric::default()).unwrap();
    assert_eq!(
        first_data_record_update(&auto, &record).labels["up"],
        "true"
    );
    let mut nested = ObjectValue::new();
    nested.insert("value", DataField::from_int("value", 3));
    record.append(DataField::from_obj("nested", nested));
    let mapper = Mapper::new(&config()).unwrap();
    let sample = first_data_record_update(&mapper, &record);
    assert_eq!(sample.name, "load");
    assert_eq!(sample.value, 1.25);
    record.append(DataField::from_chars("__name__", "duplicate"));
    let sample = first_data_record_update(&mapper, &record);
    assert_eq!(sample.name, "load");
    let mut record = DataRecord::default();
    record.append(DataField::from_float("values", f64::NAN));
    record.append(DataField::from_chars("__name__", "load"));
    assert!(map_data_record(&mapper, &record).is_err());
}

#[test]
fn late_gauge_is_ignored_while_late_counter_still_accumulates() {
    for (kind, late_value, untimed_value) in [
        (MetricKind::Gauge, 3.0, 3.0),
        (MetricKind::Counter, 8.0, 10.0),
    ] {
        let mut sample = update(&timed(), json!({"__name__":"a","values":3,"ts":2000}));
        sample.kind = kind;
        let sink = make_sink(timed());
        let store = &sink.runtime().unwrap().metric_store;
        for (ts, value, expected) in [
            (Some(2000), 3.0, 3.0),
            (Some(1000), 5.0, late_value),
            (None, 2.0, untimed_value),
            (
                Some(2000),
                4.0,
                if kind == MetricKind::Gauge { 4.0 } else { 14.0 },
            ),
            (
                Some(3000),
                6.0,
                if kind == MetricKind::Gauge { 6.0 } else { 20.0 },
            ),
        ] {
            sample.timestamp = ts;
            sample.value = value;
            store
                .lock()
                .unwrap()
                .apply(std::slice::from_ref(&sample))
                .unwrap();
            let snapshot = snapshots(&sink);
            assert_eq!(snapshot[0].value, expected, "{kind:?} {ts:?}");
            assert_eq!(
                snapshot[0].timestamp,
                Some(if ts == Some(3000) { 3000 } else { 2000 }),
                "{kind:?} {ts:?}"
            );
        }
    }
}

#[tokio::test]
async fn gauge_and_counter_state_semantics() {
    let mut sink = make_sink(config());
    sink.sink_str(r#"[{"__name__":"load","values":12},{"__name__":"load","values":8}]"#)
        .await
        .unwrap();
    assert_eq!(snapshots(&sink)[0].value, 8.0);
    let mut sink = make_sink(counter());
    sink.sink_str(r#"[{"__name__":"requests","values":3},{"__name__":"requests","values":5}]"#)
        .await
        .unwrap();
    assert_eq!(snapshots(&sink)[0].value, 8.0);
    let before = snapshots(&sink)[0].value;
    for value in ["-1", "NaN", "inf", "bad"] {
        let input = json!({"__name__":"requests","values":value}).to_string();
        assert!(sink.sink_str(&input).await.is_err());
        assert_eq!(snapshots(&sink)[0].value, before);
    }
}

#[tokio::test]
async fn batches_fail_atomically_for_every_input_interface() {
    let mut sink = make_sink(config());
    assert!(
        sink.sink_str(r#"[{"__name__":"a","values":1},{"__name__":"b","values":"bad"}]"#)
            .await
            .is_err()
    );
    assert!(snapshots(&sink).is_empty());
    assert!(
        sink.sink_str_batch(vec![r#"{"__name__":"a","values":1}"#, "bad-json"])
            .await
            .is_err()
    );
    assert!(
        sink.sink_bytes_batch(vec![br#"{"__name__":"a","values":1}"#, b"[] trailing"])
            .await
            .is_err()
    );
    assert!(sink.sink_bytes(&[0xff]).await.is_err());
    assert!(
        sink.sink_str(r#"[{"__name__":"a","values":1},2]"#)
            .await
            .is_err()
    );
    assert!(snapshots(&sink).is_empty());
    let mut valid = DataRecord::default();
    valid.append(DataField::from_chars("__name__", "a"));
    valid.append(DataField::from_int("values", 1));
    let mut duplicate = valid.clone();
    duplicate.append(DataField::from_chars("__name__", "duplicate"));
    sink.sink_records(vec![Arc::new(valid.clone()), Arc::new(duplicate)])
        .await
        .unwrap();
    assert_eq!(snapshots(&sink).len(), 1);
    sink.sink_record(&valid).await.unwrap();
    assert_eq!(snapshots(&sink).len(), 1);
}

#[tokio::test]
async fn different_label_sets_coexist_and_snapshots_keep_latest_value() {
    let conf = config();
    let mut sink = make_sink(conf);
    sink.sink_str(r#"{"__name__":"a","values":1,"host":"x"}"#)
        .await
        .unwrap();
    sink.sink_str(
        r#"[{"__name__":"a","values":3,"host":"x","region":"cn"},{"__name__":"a","values":4,"host":"x","region":""}]"#,
    )
    .await
    .unwrap();
    let series = snapshots(&sink);
    assert_eq!(series.len(), 2);
    assert!(
        series
            .iter()
            .any(|sample| sample.value == 3.0 && sample.labels["region"] == "cn")
    );
    assert!(
        series
            .iter()
            .any(|sample| sample.value == 4.0 && !sample.labels.contains_key("region"))
    );
    let mut sink = make_sink(timed());
    sink.sink_str(
        r#"[{"__name__":"a","values":1,"ts":1000},{"__name__":"a","values":2,"ts":1000}]"#,
    )
    .await
    .unwrap();
    assert_eq!(snapshots(&sink)[0].value, 2.0);
    assert_eq!(snapshots(&sink)[0].timestamp, Some(1000));
    let metric_store = &sink.runtime().unwrap().metric_store;
    let mut conflict = update(&timed(), json!({"__name__":"a","values":2,"ts":2000}));
    conflict.kind = MetricKind::Counter;
    let other = update(&timed(), json!({"__name__":"b","values":2,"ts":2000}));
    assert!(
        metric_store
            .lock()
            .unwrap()
            .apply(&[other, conflict])
            .is_err()
    );
    assert_eq!(snapshots(&sink).len(), 1);
}

#[tokio::test]
async fn monitoring_example_accumulates_only_declared_counters() {
    let mut sink = make_sink(monitoring());
    for value in [3, 4] {
        for name in ["wparse_receive_data", "load"] {
            sink.sink_str(
                &json!({"__name__":name,"values":value,"ts":1798020001234_i64,"instance":"12345","source_name":"source-a"}).to_string(),
            )
            .await
            .unwrap();
        }
    }
    let samples = snapshots(&sink);
    assert_eq!(samples.len(), 2);
    for s in &samples {
        assert_eq!(s.timestamp, Some(1798020001234));
        assert_eq!(s.labels["instance"], "12345");
        assert_eq!(s.labels["source_name"], "source-a");
        assert_eq!(s.labels.len(), 2);
    }
    assert!(
        samples
            .iter()
            .any(|s| s.name == "wparse_receive_data" && s.value == 7.0)
    );
    assert!(samples.iter().any(|s| s.name == "load" && s.value == 4.0));
}

#[tokio::test]
async fn counter_overflow_uses_prometheus_behavior() {
    let mut sink = make_sink(counter());
    sink.sink_str(&json!({"__name__":"requests","values":f64::MAX}).to_string())
        .await
        .unwrap();
    sink.sink_str(&json!({"__name__":"requests","values":f64::MAX}).to_string())
        .await
        .unwrap();
    assert_eq!(snapshots(&sink)[0].value, f64::INFINITY);
}

#[test]
fn registry_snapshot_encoding_preserves_schema_labels_and_latest_timestamp() {
    let conf = timed();
    let mut first = update(
        &conf,
        json!({"__name__":"sample","values":3,"ts":1000,"host":"line\n\"\\"}),
    );
    first.help = Some("help\ntext".into());
    let mut second = first.clone();
    second.timestamp = Some(2000);
    second.value = 7.0;
    let metric_store = SharedMetricStore::new();
    metric_store
        .lock()
        .unwrap()
        .apply(&[first.clone(), second.clone()])
        .unwrap();
    let families = metric_store.lock().unwrap().gather();
    let text = String::from_utf8(encode(&families).unwrap()).unwrap();
    assert!(text.contains("# HELP sample help\\ntext\n# TYPE sample gauge\n"));
    assert!(text.contains("host=\"line\\n\\\"\\\\\""));
    assert!(text.contains(" 7 2000\n"));
    assert!(!text.contains(" 3 1000\n"));
    let counter_shared = SharedMetricStore::new();
    counter_shared
        .lock()
        .unwrap()
        .apply(&[update(
            &counter(),
            json!({"__name__":"requests","values":1.5}),
        )])
        .unwrap();
    let text =
        String::from_utf8(encode(&counter_shared.lock().unwrap().gather()).unwrap()).unwrap();
    assert!(text.contains("# TYPE requests counter"));
    assert!(!text.contains("# HELP"));
}

#[tokio::test]
async fn same_name_shares_metrics_and_transport_config_controls_runtime_reuse() {
    let conf = config();
    let mut a = named(conf.clone());
    let name = RUNTIMES
        .lock()
        .unwrap()
        .iter()
        .find(|(_, named)| {
            named.runtimes.iter().any(|weak| {
                weak.upgrade()
                    .is_some_and(|runtime| Arc::ptr_eq(&runtime, a.runtime.as_ref().unwrap()))
            })
        })
        .unwrap()
        .0
        .clone();
    let mut b = VictoriaMetricExporter::for_name(&name, conf.clone()).unwrap();
    let mut other = named(conf.clone());
    assert!(Arc::ptr_eq(
        a.runtime.as_ref().unwrap(),
        b.runtime.as_ref().unwrap()
    ));
    assert_eq!(
        a.runtime().unwrap().flush_task.as_ref().unwrap().id(),
        b.runtime().unwrap().flush_task.as_ref().unwrap().id()
    );
    a.sink_str(r#"{"__name__":"a","values":3}"#).await.unwrap();
    other
        .sink_str(r#"{"__name__":"a","values":7}"#)
        .await
        .unwrap();
    assert_eq!(snapshots(&b)[0].value, 3.0);
    assert_eq!(snapshots(&other)[0].value, 7.0);
    let changed_sinks: Vec<_> = [
        VictoriaMetric {
            flush_secs: 2.0,
            ..conf.clone()
        },
        VictoriaMetric {
            timeout_secs: 2.0,
            ..conf.clone()
        },
        VictoriaMetric {
            endpoint: "http://127.0.0.1:8429".into(),
            ..conf.clone()
        },
    ]
    .into_iter()
    .map(|changed| VictoriaMetricExporter::for_name(&name, changed).unwrap())
    .collect();
    for changed in changed_sinks {
        assert!(!Arc::ptr_eq(
            changed.runtime.as_ref().unwrap(),
            a.runtime.as_ref().unwrap()
        ));
        assert!(Arc::ptr_eq(
            &changed.runtime().unwrap().metric_store,
            &a.runtime().unwrap().metric_store
        ));
    }
    a.stop().await.unwrap();
    b.sink_str(r#"{"__name__":"a","values":5}"#).await.unwrap();
    assert_eq!(snapshots(&b)[0].value, 5.0);
    let weak = Arc::downgrade(b.runtime.as_ref().unwrap());
    let abort = b
        .runtime()
        .unwrap()
        .flush_task
        .as_ref()
        .unwrap()
        .abort_handle();
    drop(b);
    tokio::task::yield_now().await;
    assert!(weak.upgrade().is_none());
    assert!(abort.is_finished());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_builds_share_one_runtime() {
    let name = format!("concurrent-{}", std::process::id());
    let tasks: Vec<_> = (0..8)
        .map(|_| {
            let name = name.clone();
            tokio::spawn(async move { VictoriaMetricExporter::for_name(&name, config()).unwrap() })
        })
        .collect();
    let mut sinks = Vec::new();
    for task in tasks {
        sinks.push(task.await.unwrap());
    }
    for sink in &sinks[1..] {
        assert!(Arc::ptr_eq(
            sinks[0].runtime.as_ref().unwrap(),
            sink.runtime.as_ref().unwrap()
        ));
    }
}

#[tokio::test]
async fn successful_flush_repeats_the_current_snapshot_and_preserves_query() {
    let server = httpmock::MockServer::start_async().await;
    let sent = server
        .mock_async(|when, then| {
            when.method(httpmock::Method::POST)
                .path("/metrics")
                .query_param("extra_label", "source=test")
                .query_param_missing("time_stamp");
            then.status(204);
        })
        .await;
    let conf = VictoriaMetric {
        endpoint: server.base_url(),
        api_path: "/metrics?extra_label=source%3Dtest".into(),
        ..timed()
    };
    let mut sink = make_sink(conf.clone());
    sink.sink_str(r#"[{"__name__":"a","values":1,"ts":1},{"__name__":"a","values":2,"ts":2}]"#)
        .await
        .unwrap();
    let runtime = sink.runtime().unwrap();
    flush(
        &runtime.metric_store,
        &runtime.http_client,
        &SharedSinkConfig::from(&conf),
        &runtime.flush_progress,
    )
    .await
    .unwrap();
    assert_eq!(snapshots(&sink).len(), 1);
    flush(
        &runtime.metric_store,
        &runtime.http_client,
        &SharedSinkConfig::from(&conf),
        &runtime.flush_progress,
    )
    .await
    .unwrap();
    sent.assert_calls_async(2).await;
    let conf = VictoriaMetric {
        endpoint: server.base_url(),
        api_path: conf.api_path.clone(),
        ..config()
    };
    let mut sink = make_sink(conf.clone());
    sink.sink_str(r#"{"__name__":"a","values":1}"#)
        .await
        .unwrap();
    sink.sink_str(r#"{"__name__":"b","values":2}"#)
        .await
        .unwrap();
    let runtime = sink.runtime().unwrap();
    flush(
        &runtime.metric_store,
        &runtime.http_client,
        &SharedSinkConfig::from(&conf),
        &runtime.flush_progress,
    )
    .await
    .unwrap();
    assert_eq!(snapshots(&sink).len(), 2);
    sent.assert_calls_async(3).await;
}

#[tokio::test]
async fn http_failures_keep_registry_state_for_retry() {
    let server = httpmock::MockServer::start_async().await;
    let failed = server
        .mock_async(|when, then| {
            when.path("/metrics");
            then.status(503).body("unavailable");
        })
        .await;
    let conf = VictoriaMetric {
        endpoint: server.base_url(),
        api_path: "/metrics".into(),
        ..timed()
    };
    let mut sink = make_sink(conf.clone());
    sink.sink_str(r#"{"__name__":"a","values":1,"ts":1000}"#)
        .await
        .unwrap();
    let runtime = sink.runtime().unwrap();
    let error = flush(
        &runtime.metric_store,
        &runtime.http_client,
        &SharedSinkConfig::from(&conf),
        &runtime.flush_progress,
    )
    .await
    .unwrap_err();
    assert!(error.to_string().contains("503"));
    assert!(error.to_string().contains("unavailable"));
    assert_eq!(snapshots(&sink).len(), 1);
    failed.delete_async().await;
    let sent = server
        .mock_async(|when, then| {
            when.path("/metrics").body_includes("a 1 1000\n");
            then.status(204);
        })
        .await;
    flush(
        &runtime.metric_store,
        &runtime.http_client,
        &SharedSinkConfig::from(&conf),
        &runtime.flush_progress,
    )
    .await
    .unwrap();
    assert_eq!(snapshots(&sink).len(), 1);
    sent.assert_calls_async(1).await;
}

#[tokio::test]
async fn in_flight_http_success_does_not_delete_new_writes() {
    let server = httpmock::MockServer::start_async().await;
    let sent = server
        .mock_async(|when, then| {
            when.path("/metrics").body_includes("a 1 1\n");
            then.status(204).delay(Duration::from_millis(100));
        })
        .await;
    let conf = VictoriaMetric {
        endpoint: server.base_url(),
        api_path: "/metrics".into(),
        ..timed()
    };
    let mut sink = make_sink(conf.clone());
    sink.sink_str(r#"{"__name__":"a","values":1,"ts":1}"#)
        .await
        .unwrap();
    let metric_store = sink.runtime().unwrap().metric_store.clone();
    let client = sink.runtime().unwrap().http_client.clone();
    let flush_progress = sink.runtime().unwrap().flush_progress.clone();
    let sending = tokio::spawn(async move {
        flush(
            &metric_store,
            &client,
            &SharedSinkConfig::from(&conf),
            &flush_progress,
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        while sent.calls_async().await == 0 {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .unwrap();
    sink.sink_str(r#"{"__name__":"a","values":2,"ts":2}"#)
        .await
        .unwrap();
    sending.await.unwrap().unwrap();
    assert_eq!(snapshots(&sink).len(), 1);
    assert_eq!(snapshots(&sink)[0].timestamp, Some(2));
    sent.delete_async().await;
    let pending = server
        .mock_async(|when, then| {
            when.path("/metrics").body_includes("a 2 2\n");
            then.status(204);
        })
        .await;
    let runtime = sink.runtime().unwrap();
    flush(
        &runtime.metric_store,
        &runtime.http_client,
        &runtime.transport_config,
        &runtime.flush_progress,
    )
    .await
    .unwrap();
    pending.assert_calls_async(1).await;
}

#[tokio::test]
async fn final_stop_is_shared_and_reports_http_failure() {
    let server = httpmock::MockServer::start_async().await;
    let sent = server
        .mock_async(|when, then| {
            when.path("/metrics");
            then.status(204);
        })
        .await;
    let conf = VictoriaMetric {
        endpoint: server.base_url(),
        api_path: "/metrics".into(),
        ..config()
    };
    let mut first = named(conf.clone());
    let mut last = VictoriaMetricExporter {
        runtime: first.runtime.clone(),
        mapper: Mapper::new(&conf).unwrap(),
    };
    first
        .sink_str(r#"{"__name__":"a","values":3}"#)
        .await
        .unwrap();
    first.stop().await.unwrap();
    last.stop().await.unwrap();
    sent.assert_calls_async(1).await;
    last.stop().await.unwrap();
    assert!(
        last.sink_str(r#"{"__name__":"a","values":2}"#)
            .await
            .is_err()
    );
    let server = httpmock::MockServer::start_async().await;
    server
        .mock_async(|when, then| {
            when.any_request();
            then.status(500).body("failed");
        })
        .await;
    let mut sink = make_sink(VictoriaMetric {
        endpoint: server.base_url(),
        ..config()
    });
    sink.sink_str(r#"{"__name__":"a","values":1}"#)
        .await
        .unwrap();
    sink.sink_str(r#"{"__name__":"b","values":2}"#)
        .await
        .unwrap();
    let error = sink.stop().await.unwrap_err().to_string();
    assert!(error.contains("最终快照推送失败"), "{error}");
    assert!(error.contains("500"));
}

#[tokio::test]
async fn request_timeout_keeps_samples_and_final_stop_is_bounded() {
    let server = httpmock::MockServer::start_async().await;
    server
        .mock_async(|when, then| {
            when.any_request();
            then.status(204).delay(Duration::from_millis(200));
        })
        .await;
    let conf = VictoriaMetric {
        endpoint: server.base_url(),
        timeout_secs: 0.02,
        ..timed()
    };
    let mut sink = make_sink(conf.clone());
    sink.sink_str(r#"{"__name__":"a","values":1,"ts":1000}"#)
        .await
        .unwrap();
    let runtime = sink.runtime().unwrap();
    assert!(
        flush(
            &runtime.metric_store,
            &runtime.http_client,
            &SharedSinkConfig::from(&conf),
            &runtime.flush_progress,
        )
        .await
        .is_err()
    );
    assert_eq!(snapshots(&sink).len(), 1);
    let error = tokio::time::timeout(Duration::from_secs(1), sink.stop())
        .await
        .unwrap()
        .unwrap_err()
        .to_string();
    assert!(error.contains("最终快照推送失败"));
}

#[tokio::test]
async fn periodic_worker_retries_registry_snapshot_after_failure() {
    let server = httpmock::MockServer::start_async().await;
    let failed = server
        .mock_async(|when, then| {
            when.any_request();
            then.status(503);
        })
        .await;
    let mut sink = named(VictoriaMetric {
        endpoint: server.base_url(),
        flush_secs: 0.01,
        ..timed()
    });
    sink.sink_str(r#"{"__name__":"a","values":1,"ts":1000}"#)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while failed.calls_async().await == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(snapshots(&sink).len(), 1);
    failed.delete_async().await;
    let sent = server
        .mock_async(|when, then| {
            when.any_request();
            then.status(204);
        })
        .await;
    tokio::time::timeout(Duration::from_secs(3), async {
        while sent.calls_async().await == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(snapshots(&sink).len(), 1);
    sink.stop().await.unwrap();
}

#[tokio::test]
async fn idle_flush_omits_event_timestamp_after_successful_push() {
    let server = httpmock::MockServer::start_async().await;
    let first = server
        .mock_async(|when, then| {
            when.path("/metrics").body_includes("a 1 1000\n");
            then.status(204);
        })
        .await;
    let conf = VictoriaMetric {
        endpoint: server.base_url(),
        api_path: "/metrics".into(),
        ..timed()
    };
    let mut sink = make_sink(conf.clone());
    sink.sink_str(r#"{"__name__":"a","values":1,"ts":1000}"#)
        .await
        .unwrap();
    let metric_store = sink.runtime().unwrap().metric_store.clone();
    let client = sink.runtime().unwrap().http_client.clone();
    let flush_progress = sink.runtime().unwrap().flush_progress.clone();
    flush(
        &metric_store,
        &client,
        &SharedSinkConfig::from(&conf),
        &flush_progress,
    )
    .await
    .unwrap();
    first.assert_calls_async(1).await;
    first.delete_async().await;
    let idle = server
        .mock_async(|when, then| {
            when.path("/metrics").body_includes("a 1\n");
            then.status(204);
        })
        .await;
    flush(
        &metric_store,
        &client,
        &SharedSinkConfig::from(&conf),
        &flush_progress,
    )
    .await
    .unwrap();
    idle.assert_calls_async(1).await;
    assert_eq!(snapshots(&sink)[0].timestamp, Some(1000));
    sink.sink_str(r#"{"__name__":"a","values":2,"ts":2000}"#)
        .await
        .unwrap();
    idle.delete_async().await;
    let updated = server
        .mock_async(|when, then| {
            when.path("/metrics").body_includes("a 2 2000\n");
            then.status(204);
        })
        .await;
    flush(
        &metric_store,
        &client,
        &SharedSinkConfig::from(&conf),
        &flush_progress,
    )
    .await
    .unwrap();
    updated.assert_calls_async(1).await;
}

#[tokio::test]
async fn idle_series_omits_timestamp_while_updated_series_keeps_event_time() {
    let server = httpmock::MockServer::start_async().await;
    let first = server
        .mock_async(|when, then| {
            when.path("/metrics");
            then.status(204);
        })
        .await;
    let conf = VictoriaMetric {
        endpoint: server.base_url(),
        api_path: "/metrics".into(),
        ..timed()
    };
    let mut sink = make_sink(conf.clone());
    sink.sink_str(
        r#"[{"__name__":"a","values":1,"ts":1000},{"__name__":"b","values":2,"ts":1000}]"#,
    )
    .await
    .unwrap();
    let metric_store = sink.runtime().unwrap().metric_store.clone();
    let client = sink.runtime().unwrap().http_client.clone();
    let flush_progress = sink.runtime().unwrap().flush_progress.clone();
    flush(
        &metric_store,
        &client,
        &SharedSinkConfig::from(&conf),
        &flush_progress,
    )
    .await
    .unwrap();
    first.delete_async().await;
    sink.sink_str(r#"{"__name__":"b","values":3,"ts":2000}"#)
        .await
        .unwrap();
    let mixed = server
        .mock_async(|when, then| {
            when.path("/metrics")
                .body_includes("a 1\n")
                .body_includes("b 3 2000\n");
            then.status(204);
        })
        .await;
    flush(
        &metric_store,
        &client,
        &SharedSinkConfig::from(&conf),
        &flush_progress,
    )
    .await
    .unwrap();
    mixed.assert_calls_async(1).await;
}

#[tokio::test]
async fn failed_idle_retry_still_sends_event_timestamp() {
    let server = httpmock::MockServer::start_async().await;
    let failed = server
        .mock_async(|when, then| {
            when.path("/metrics").body_includes("a 1 1000\n");
            then.status(503);
        })
        .await;
    let conf = VictoriaMetric {
        endpoint: server.base_url(),
        api_path: "/metrics".into(),
        ..timed()
    };
    let mut sink = make_sink(conf.clone());
    sink.sink_str(r#"{"__name__":"a","values":1,"ts":1000}"#)
        .await
        .unwrap();
    let runtime = sink.runtime().unwrap();
    assert!(
        flush(
            &runtime.metric_store,
            &runtime.http_client,
            &SharedSinkConfig::from(&conf),
            &runtime.flush_progress,
        )
        .await
        .is_err()
    );
    failed.assert_calls_async(1).await;
    failed.delete_async().await;
    let retry = server
        .mock_async(|when, then| {
            when.path("/metrics").body_includes("a 1 1000\n");
            then.status(204);
        })
        .await;
    flush(
        &runtime.metric_store,
        &runtime.http_client,
        &SharedSinkConfig::from(&conf),
        &runtime.flush_progress,
    )
    .await
    .unwrap();
    retry.assert_calls_async(1).await;
}

#[tokio::test]
async fn shared_metric_store_tracks_event_timestamps_per_transport() {
    let first_server = httpmock::MockServer::start_async().await;
    let second_server = httpmock::MockServer::start_async().await;
    first_server
        .mock_async(|when, then| {
            when.path("/metrics").body_includes("a 1 1000\n");
            then.status(204);
        })
        .await;
    second_server
        .mock_async(|when, then| {
            when.path("/metrics").body_includes("a 1 1000\n");
            then.status(204);
        })
        .await;
    let first_conf = VictoriaMetric {
        endpoint: first_server.base_url(),
        api_path: "/metrics".into(),
        ..timed()
    };
    let second_conf = VictoriaMetric {
        endpoint: second_server.base_url(),
        api_path: "/metrics".into(),
        ..timed()
    };
    let metric_store = Arc::new(SharedMetricStore::new());
    let mut first = make_sink(first_conf.clone());
    let first_runtime = Arc::get_mut(first.runtime.as_mut().unwrap()).unwrap();
    first_runtime.metric_store = metric_store.clone();
    let mut second = make_sink(second_conf.clone());
    let second_runtime = Arc::get_mut(second.runtime.as_mut().unwrap()).unwrap();
    second_runtime.metric_store = metric_store;
    first
        .sink_str(r#"{"__name__":"a","values":1,"ts":1000}"#)
        .await
        .unwrap();
    let first_runtime = first.runtime().unwrap();
    flush(
        &first_runtime.metric_store,
        &first_runtime.http_client,
        &SharedSinkConfig::from(&first_conf),
        &first_runtime.flush_progress,
    )
    .await
    .unwrap();
    let second_runtime = second.runtime().unwrap();
    flush(
        &second_runtime.metric_store,
        &second_runtime.http_client,
        &SharedSinkConfig::from(&second_conf),
        &second_runtime.flush_progress,
    )
    .await
    .unwrap();
}
