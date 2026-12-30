//! 显式字段映射；raw JSON 与 DataRecord 共用同一条校验管线。
use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap, HashSet};

use serde_json::Value;
use wp_connector_api::SinkResult;
use wp_model_core::model::{DataRecord, Value as FieldValue};

use super::config::{MetricKind, VictoriaMetric, invalid, metric_name_valid};

#[derive(Debug, Clone, PartialEq, Eq)]
/// 同一 Prometheus 指标族必须保持一致的类型和 HELP。
pub(crate) struct MetricFamilyDefinition {
    pub kind: MetricKind,
    pub help: Option<String>,
}
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
/// 由输出指标名和完整标签集合组成的时间序列键。
pub(crate) struct SeriesKey {
    pub name: String,
    pub labels: BTreeMap<String, String>,
}
#[derive(Debug, Clone)]
/// 单条输入记录映射出的指标样本。
pub(crate) struct MetricUpdate {
    pub name: String,
    pub labels: BTreeMap<String, String>,
    pub value: f64,
    pub timestamp: Option<i64>,
    pub kind: MetricKind,
    pub help: Option<String>,
}

/// 仅借用输入记录，不复制或物化整条记录。
#[derive(Clone, Copy)]
pub(crate) enum InputRecord<'a> {
    Json(&'a Value),
    DataRecord(&'a DataRecord),
}

/// 仅借用输入字段值；字段最终进入 MetricUpdate 时才转换为自有值。
#[derive(Clone, Copy)]
enum InputValue<'a> {
    Json(&'a Value),
    DataRecord(&'a FieldValue),
}

impl<'a> From<&'a Value> for InputRecord<'a> {
    /// 将 JSON 值包装为借用输入记录。
    fn from(json_value: &'a Value) -> Self {
        Self::Json(json_value)
    }
}

impl<'a> From<&'a DataRecord> for InputRecord<'a> {
    /// 将 DataRecord 包装为借用输入记录。
    fn from(data_record: &'a DataRecord) -> Self {
        Self::DataRecord(data_record)
    }
}

impl<'a> InputRecord<'a> {
    /// 输入必须是 JSON object；DataRecord 本身始终表示 object。
    fn is_object(self) -> bool {
        matches!(self, Self::DataRecord(_) | Self::Json(Value::Object(_)))
    }

    /// 检查 DataRecord 中的非有限浮点数，不构造中间 JSON 树。
    fn validate(self) -> SinkResult<()> {
        let Self::DataRecord(data_record) = self else {
            return Ok(());
        };
        for data_field in &data_record.items {
            validate_field_value(data_field.get_value())?;
        }
        Ok(())
    }

    /// 遍历顶层字段，用于收集标量标签。
    fn for_each_field(
        self,
        mut visit: impl FnMut(&str, InputValue<'a>) -> SinkResult<()>,
    ) -> SinkResult<()> {
        match self {
            Self::Json(Value::Object(object)) => {
                for (field_name, field_value) in object {
                    visit(field_name, InputValue::Json(field_value))?;
                }
            }
            Self::DataRecord(data_record) => {
                // 与按路径查找一致，首个同名字段即使不是标量也不向后回退。
                let mut seen = HashSet::with_capacity(data_record.items.len());
                for data_field in &data_record.items {
                    if !seen.insert(data_field.get_name()) {
                        continue;
                    }
                    visit(
                        data_field.get_name(),
                        InputValue::DataRecord(data_field.get_value()),
                    )?;
                }
            }
            Self::Json(_) => {}
        }
        Ok(())
    }
}

impl<'a> InputValue<'a> {
    /// 返回输入文本；字符串字段借用原值，领域值临时格式化。
    fn as_text(self) -> Option<Cow<'a, str>> {
        match self {
            Self::Json(Value::String(value)) => Some(Cow::Borrowed(value)),
            Self::DataRecord(FieldValue::Chars(value)) => Some(Cow::Borrowed(value.as_str())),
            Self::DataRecord(
                FieldValue::Null
                | FieldValue::Bool(_)
                | FieldValue::Float(_)
                | FieldValue::Int(_)
                | FieldValue::Obj(_)
                | FieldValue::Array(_),
            ) => None,
            Self::DataRecord(value) => Some(Cow::Owned(value.to_string())),
            Self::Json(_) => None,
        }
    }

    /// 沿一个对象键或数组下标读取子值。
    fn child(self, path_segment: &PathSegment) -> Option<Self> {
        // JSON Pointer token 同时保留键和值为数字的数组下标；访问对象时用 key，访问数组时用 index。
        match self {
            Self::Json(Value::Object(object)) => {
                object.get(&path_segment.object_key).map(Self::Json)
            }
            Self::Json(Value::Array(array)) => array.get(path_segment.array_index?).map(Self::Json),
            Self::DataRecord(FieldValue::Obj(object)) => object
                .get(&path_segment.object_key)
                .map(|field| Self::DataRecord(field.get_value())),
            Self::DataRecord(FieldValue::Array(array)) => array
                .get(path_segment.array_index?)
                .map(|field| Self::DataRecord(field.get_value())),
            _ => None,
        }
    }

    /// 沿已编译路径片段逐级读取。
    fn descend(mut self, path_segments: &[PathSegment]) -> Option<Self> {
        for path_segment in path_segments {
            self = self.child(path_segment)?;
        }
        Some(self)
    }

    /// 将标量转换成标签文本。
    fn scalar(self) -> Option<String> {
        match self {
            Self::Json(Value::String(value)) => Some(value.clone()),
            Self::Json(Value::Number(value)) => Some(value.to_string()),
            Self::Json(Value::Bool(value)) => Some(value.to_string()),
            Self::DataRecord(FieldValue::Float(value)) => {
                serde_json::Number::from_f64(*value).map(|value| value.to_string())
            }
            Self::DataRecord(FieldValue::Null | FieldValue::Obj(_) | FieldValue::Array(_)) => None,
            Self::DataRecord(value) => Some(value.to_string()),
            Self::Json(_) => None,
        }
    }

    /// 读取有限数值，DataRecord 的领域标量按文本解析。
    fn number(self) -> Option<f64> {
        match self {
            Self::Json(Value::Number(value)) => value.as_f64(),
            Self::Json(Value::String(value)) => value.parse().ok(),
            Self::DataRecord(FieldValue::Int(value)) => Some(*value as f64),
            Self::DataRecord(FieldValue::Float(value)) => Some(*value),
            Self::DataRecord(FieldValue::Chars(value)) => value.parse().ok(),
            Self::DataRecord(
                FieldValue::Null | FieldValue::Bool(_) | FieldValue::Obj(_) | FieldValue::Array(_),
            ) => None,
            Self::DataRecord(value) => value.to_string().parse().ok(),
            Self::Json(_) => None,
        }
    }
}

/// 检查 DataRecord 值中不能由 serde_json 表示的非有限浮点数。
fn validate_field_value(field_value: &FieldValue) -> SinkResult<()> {
    match field_value {
        FieldValue::Float(float_value) if !float_value.is_finite() => {
            Err(invalid("DataRecord 包含非有限浮点数"))
        }
        FieldValue::Obj(fields_by_name) => {
            for nested_field in fields_by_name.values() {
                validate_field_value(nested_field.get_value())?;
            }
            Ok(())
        }
        FieldValue::Array(array_items) => {
            for array_item in array_items {
                validate_field_value(array_item.get_value())?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}
impl MetricUpdate {
    /// 生成时间序列键。Prometheus 将空标签值视为标签不存在。
    pub fn series_key(&self) -> SeriesKey {
        SeriesKey {
            name: self.name.clone(),
            labels: self
                .labels
                .iter()
                .filter(|(_, label_value)| !label_value.is_empty())
                .map(|(label_name, label_value)| (label_name.clone(), label_value.clone()))
                .collect(),
        }
    }
    /// 提取同名指标共享的类型和 HELP。
    pub fn family_definition(&self) -> MetricFamilyDefinition {
        MetricFamilyDefinition {
            kind: self.kind,
            help: self.help.clone(),
        }
    }
}

/// JSON Pointer 路径片段，提前解析数组下标以免每条记录重复解析。
#[derive(Debug, Clone)]
struct PathSegment {
    object_key: String,
    array_index: Option<usize>,
}

/// 区分普通字段名和 JSON Pointer 路径。
#[derive(Debug, Clone)]
enum PathAccess {
    Field,
    Pointer(Vec<PathSegment>),
}

/// 已编译的输入字段路径。
#[derive(Debug, Clone)]
struct CompiledPath {
    /// 用户配置中的原始写法，用于错误信息和普通顶层字段读取。
    expression: String,
    /// 预先解析的读取方式，避免每条记录重复解析 JSON Pointer。
    access: PathAccess,
}
impl CompiledPath {
    /// 在 Mapper 初始化时缓存比较键和读取方式，热路径只执行字段查找。
    fn new(configured_path: &str) -> Self {
        Self {
            expression: configured_path.into(),
            access: if configured_path.starts_with('/') {
                PathAccess::Pointer(pointer_segments(configured_path))
            } else {
                PathAccess::Field
            },
        }
    }

    /// 按字段名或已编译的 JSON Pointer 读取借用值。
    fn read<'a>(&self, input: InputRecord<'a>) -> Option<InputValue<'a>> {
        match (input, &self.access) {
            (InputRecord::Json(object), PathAccess::Field) => {
                object.get(&self.expression).map(InputValue::Json)
            }
            (InputRecord::Json(object), PathAccess::Pointer(segments)) => {
                InputValue::Json(object).descend(segments)
            }
            (InputRecord::DataRecord(record), PathAccess::Field) => record
                .items
                .iter()
                .find(|field| field.get_name() == self.expression)
                .map(|field| InputValue::DataRecord(field.get_value())),
            (InputRecord::DataRecord(record), PathAccess::Pointer(segments)) => {
                // DataRecord 的根对象由 items 表示，先查首段，再由 InputValue 读取嵌套对象/数组。
                let (first_segment, remaining_segments) = segments.split_first()?;
                let first_field_value = record
                    .items
                    .iter()
                    .find(|data_field| data_field.get_name() == first_segment.object_key)?
                    .get_value();
                InputValue::DataRecord(first_field_value).descend(remaining_segments)
            }
        }
    }
}

/// 使用 jsonptr 解析并预编译 JSON Pointer 片段。
fn pointer_segments(json_pointer: &str) -> Vec<PathSegment> {
    jsonptr::Pointer::parse(json_pointer)
        .expect("JSON Pointer 在 Mapper 初始化时已校验")
        .tokens()
        .map(|token| {
            let decoded_token = token.decoded().into_owned();
            // 同一片段既保留对象键，也缓存数组访问时需要的数字下标。
            let array_index = token
                .to_index()
                .ok()
                .and_then(|parsed_index| match parsed_index {
                    jsonptr::index::Index::Num(array_index) => Some(array_index),
                    jsonptr::index::Index::Next => None,
                });
            PathSegment {
                object_key: decoded_token,
                array_index,
            }
        })
        .collect()
}

/// 一条输入记录生成一个样本，按原名查询类型和 HELP。
pub(crate) struct Mapper {
    definitions: HashMap<String, MetricFamilyDefinition>,
    name_field: CompiledPath,
    value_field: CompiledPath,
    time_field: Option<CompiledPath>,
    keep_labels: Option<HashSet<String>>,
    drop_labels: HashSet<String>,
}

/// 将输入字段名归一化为合法的 Prometheus 标签名。
///
/// 标签名只允许 `[a-zA-Z_][a-zA-Z0-9_]*`：其余字符替换为 `_`，
/// 数字开头补 `_` 前缀；归一化后开头的多个 `_` 收成单个 `_`，
/// 避免归一化结果落入保留的 `__` 前缀。空名称和原始字段名带 `__` 保留前缀会报错。
fn normalize_label_name(name: &str) -> SinkResult<String> {
    if name.is_empty() {
        return Err(invalid("标签名不能为空"));
    }
    if name.starts_with("__") {
        return Err(invalid(format!(
            "标签 {name} 使用保留前缀，请在上游 OML 中处理"
        )));
    }
    let mut normalized = String::with_capacity(name.len() + 1);
    for (position, character) in name.chars().enumerate() {
        let character = if character.is_ascii_alphanumeric() || character == '_' {
            character
        } else {
            '_'
        };
        if position == 0 && character.is_ascii_digit() {
            normalized.push('_');
        }
        normalized.push(character);
    }
    if normalized.starts_with('_') {
        let body = normalized.trim_start_matches('_');
        normalized = format!("_{body}");
    }
    Ok(normalized)
}

/// 将普通字段名转换为 JSON Pointer，并转义路径中的特殊字符。
fn pointer(field_path: &str) -> String {
    // 不带前导斜杠的是字面顶层字段名；转义斜杠和波浪号以生成稳定的比较键。
    if field_path.starts_with('/') {
        field_path.into()
    } else {
        jsonptr::PointerBuf::from_tokens([field_path])
            .as_str()
            .to_owned()
    }
}
/// 按已编译路径读取非空字符串。
fn path_text<'a>(input: InputRecord<'a>, field_path: &CompiledPath) -> SinkResult<Cow<'a, str>> {
    field_path
        .read(input)
        .and_then(InputValue::as_text)
        .filter(|text_value| !text_value.is_empty())
        .ok_or_else(|| invalid(format!("字段 {} 必须是非空字符串", field_path.expression)))
}

/// 按已编译路径读取有限数值。
fn number(input: InputRecord<'_>, field_path: &CompiledPath) -> SinkResult<f64> {
    field_path
        .read(input)
        .and_then(InputValue::number)
        .filter(|numeric_value| numeric_value.is_finite())
        .ok_or_else(|| invalid(format!("字段 {} 必须是有限数值", field_path.expression)))
}
impl Mapper {
    /// 启动时校验指标定义并预编译字段路径。
    pub(crate) fn new(config: &VictoriaMetric) -> SinkResult<Self> {
        config.validate()?;
        let mut definitions = HashMap::with_capacity(config.metrics.len());
        for metric in &config.metrics {
            if !metric_name_valid(&metric.name) {
                return Err(invalid(format!("指标名无效: {}", metric.name)));
            }
            let definition = MetricFamilyDefinition {
                kind: metric.kind,
                help: metric.help.clone(),
            };
            if definitions
                .insert(metric.name.clone(), definition)
                .is_some()
            {
                return Err(invalid(format!("指标名重复: {}", metric.name)));
            }
        }
        // 样本字段始终排除，即使显式列入 keep_labels。
        let drop_labels = config
            .drop_labels
            .iter()
            // 上游提供的 instance 免于标签过滤，样本字段仍按下方配置排除。
            .filter(|field| !matches!(field.as_str(), "instance" | "/instance"))
            .chain([&config.name_field, &config.value_field])
            .chain(config.time_field.iter())
            .map(|field| pointer(field))
            .collect();
        Ok(Self {
            definitions,
            name_field: CompiledPath::new(&config.name_field),
            value_field: CompiledPath::new(&config.value_field),
            time_field: config.time_field.as_deref().map(CompiledPath::new),
            keep_labels: config.keep_labels.as_ref().map(|fields| {
                // 配置白名单时默认保留 instance。
                let mut keep: HashSet<String> = fields.iter().map(|field| pointer(field)).collect();
                keep.insert(pointer("instance"));
                keep
            }),
            drop_labels,
        })
    }

    fn map_record(&self, input: InputRecord<'_>) -> SinkResult<MetricUpdate> {
        input.validate()?;
        if !input.is_object() {
            return Err(invalid("输入必须是 JSON object 或 object 数组"));
        }
        let name = path_text(input, &self.name_field)?;
        let definition = self.definitions.get(name.as_ref());
        let kind = definition.map(|d| d.kind).unwrap_or_default();
        let value = number(input, &self.value_field)?;
        if kind == MetricKind::Counter && value < 0.0 {
            return Err(invalid("Counter 值必须非负"));
        }
        Ok(MetricUpdate {
            name: name.into_owned(),
            value,
            kind,
            help: definition.and_then(|d| d.help.clone()),
            timestamp: Self::read_timestamp_ms(input, self.time_field.as_ref())?,
            labels: self.map_labels(input)?,
        })
    }

    /// 先排除样本元数据和被过滤的字段，再按归一化后的名字写入标量标签。
    fn map_labels(&self, input: InputRecord<'_>) -> SinkResult<BTreeMap<String, String>> {
        let mut labels = BTreeMap::new();
        input.for_each_field(|name, value| {
            let path = pointer(name);
            if self.drop_labels.contains(&path)
                || self
                    .keep_labels
                    .as_ref()
                    .is_some_and(|keep| !keep.contains(&path))
            {
                return Ok(());
            }
            if let Some(value) = value.scalar() {
                let label_name = normalize_label_name(name)?;
                if labels.insert(label_name.clone(), value).is_some() {
                    return Err(invalid(format!(
                        "标签 {name} 归一化为 {label_name} 后与其它字段冲突，请在上游 OML 中改名或加入 drop_labels"
                    )));
                }
            }
            Ok(())
        })?;
        Ok(labels)
    }

    /// 消费 JSON 对象并映射，逐条释放已处理的输入对象。
    pub(crate) fn map_batch(&self, input_objects: Vec<Value>) -> SinkResult<Vec<MetricUpdate>> {
        input_objects
            .into_iter()
            .map(|object| self.map_record((&object).into()))
            .collect()
    }

    /// 直接从借用的 DataRecord 映射，不构造对应的 serde_json::Value 树。
    pub(crate) fn map_records<'a>(
        &self,
        input_records: impl IntoIterator<Item = &'a DataRecord>,
    ) -> SinkResult<Vec<MetricUpdate>> {
        input_records
            .into_iter()
            .map(|record| self.map_record(record.into()))
            .collect()
    }

    /// 直接读取 OML Time::to_ts_ms 输出的有符号整数，不猜测单位。
    fn read_timestamp_ms(
        input: InputRecord<'_>,
        timestamp_path: Option<&CompiledPath>,
    ) -> SinkResult<Option<i64>> {
        let Some(timestamp_path) = timestamp_path else {
            return Ok(None);
        };
        let timestamp_value = timestamp_path
            .read(input)
            .ok_or_else(|| invalid(format!("缺少时间字段: {}", timestamp_path.expression)))?;
        let timestamp_ms = match timestamp_value {
            InputValue::Json(value) => value.as_i64(),
            InputValue::DataRecord(FieldValue::Int(value)) => Some(*value),
            _ => None,
        }
        .ok_or_else(|| invalid("时间字段必须是 i64 类型的 Unix 毫秒时间戳"))?;
        if timestamp_ms == 0 {
            return Err(invalid("epoch 0 无法由当前 TextEncoder 区分于无时间戳"));
        }
        Ok(Some(timestamp_ms))
    }
}
