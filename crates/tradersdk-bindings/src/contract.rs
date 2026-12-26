//! The contract the packages are generated from: every call, every stream and
//! every type, as JSON.
//!
//! Types are JSON Schema (draft 7), with a few conventions. The format `decimal`
//! is an exact number as text and `uint64` a whole number as text. A name that
//! ends in `_us` is a time in microseconds. `writeOnly` marks a secret, which is
//! never printed. `propertyOrder` lists the fields in the order of the arguments.

use schemars::gen::{SchemaGenerator, SchemaSettings};
use schemars::schema::{InstanceType, Schema, SchemaObject};
use schemars::visit::{visit_schema_object, Visitor};
use serde_json::{json, Map, Value};
use std::collections::BTreeSet;

use crate::{events, methods, params, wire, METHODS, STREAMS};

/// Raised when a package of an older contract could misread the answers.
pub const CONTRACT_VERSION: u32 = 1;

/// A number of an exchange that can be above 2^53.
pub(crate) fn sequence(_: &mut SchemaGenerator) -> Schema {
    SchemaObject {
        instance_type: Some(vec![InstanceType::String, InstanceType::Null].into()),
        format: Some("uint64".to_owned()),
        ..Default::default()
    }
    .into()
}

/// Text that a package never prints.
pub(crate) fn secret(types: &mut SchemaGenerator) -> Schema {
    hidden(types.subschema_for::<String>())
}

/// As [`secret`], where it may be absent.
pub(crate) fn maybe_secret(types: &mut SchemaGenerator) -> Schema {
    hidden(types.subschema_for::<Option<String>>())
}

fn hidden(schema: Schema) -> Schema {
    let mut schema = schema.into_object();
    schema.metadata().write_only = true;
    schema.into()
}

/// The contract of this version.
pub fn contract() -> Value {
    let mut types = SchemaGenerator::new(SchemaSettings::draft07());
    let config = types.subschema_for::<params::ExchangeConfig>();
    let info = types.subschema_for::<wire::ExchangeInfo>();
    let error = types.subschema_for::<wire::ErrorInfo>();
    let methods: Vec<Value> = METHODS
        .iter()
        .zip(methods::schemas(&mut types))
        .map(|(method, (params, returns))| {
            json!({
                "name": method.name,
                "doc": text(method.doc),
                "writes": method.writes,
                "capability": method.capability,
                "params": arguments(params),
                "returns": returns,
            })
        })
        .collect();
    let streams: Vec<Value> = STREAMS
        .iter()
        .zip(events::schemas(&mut types))
        .map(|(stream, (params, event))| {
            json!({
                "name": stream.name,
                "doc": text(stream.doc),
                "capability": stream.capability,
                "params": arguments(params),
                "event": event,
            })
        })
        .collect();
    let mut definitions = types.take_definitions();
    for definition in definitions.values_mut() {
        PropertyOrder.visit_schema(definition);
    }
    let mut contract = json!({
        "contract": CONTRACT_VERSION,
        "version": crate::VERSION,
        "exchanges": crate::exchanges(),
        "config": config,
        "info": info,
        "error": error,
        "methods": methods,
        "streams": streams,
        "definitions": definitions,
    });
    tidy(&mut contract);
    let answers = reached(&contract, |place| place != "params" && place != "config");
    complete(&mut contract, &answers);
    contract
}

/// JSON does not keep the order of the fields. The packages need it: it is the
/// order of the arguments.
#[derive(Debug, Clone)]
struct PropertyOrder;

impl Visitor for PropertyOrder {
    fn visit_schema_object(&mut self, schema: &mut SchemaObject) {
        if let Some(object) = &schema.object {
            let names: Vec<&String> = object.properties.keys().collect();
            let names = json!(names);
            schema.extensions.insert("propertyOrder".to_owned(), names);
        }
        visit_schema_object(self, schema);
    }
}

/// The parameters of a call: its properties, without the name of the Rust type.
fn arguments(mut params: Schema) -> Value {
    PropertyOrder.visit_schema(&mut params);
    let mut params = json!(params);
    if let Some(params) = params.as_object_mut() {
        params.remove("description");
        params.entry("properties").or_insert_with(|| json!({}));
    }
    params
}

/// The lines of a doc comment without the space each begins with.
fn text(doc: &str) -> String {
    let lines: Vec<&str> = doc
        .lines()
        .map(|line| line.strip_prefix(' ').unwrap_or(line))
        .collect();
    lines.join("\n").trim().to_owned()
}

/// Say what schemars cannot: exact numbers, and documentation without Rust.
fn tidy(value: &mut Value) {
    match value {
        Value::Array(items) => items.iter_mut().for_each(tidy),
        Value::Object(fields) => {
            if fields.get("pattern").is_some_and(Value::is_string) {
                fields.remove("pattern");
                fields.insert("format".to_owned(), json!("decimal"));
            }
            if fields.get("default").is_some_and(Value::is_null) {
                fields.remove("default");
            }
            for name in ["description", "doc"] {
                if let Some(Value::String(doc)) = fields.get_mut(name) {
                    *doc = unlinked(doc);
                }
            }
            fields.values_mut().for_each(tidy);
        }
        _ => {}
    }
}

/// Documentation without the links of rustdoc: `[\`a\`](b)` and `[\`a\`]` read
/// `\`a\``.
fn unlinked(doc: &str) -> String {
    let mut plain = String::with_capacity(doc.len());
    let mut rest = doc;
    while let Some(start) = rest.find("[`") {
        let Some(end) = rest[start..].find("`]").map(|end| start + end + 1) else {
            break;
        };
        plain.push_str(&rest[..start]);
        plain.push_str(&rest[start + 1..end]);
        rest = &rest[end + 1..];
        if rest.starts_with('(') {
            rest = rest.find(')').map_or(rest, |end| &rest[end + 1..]);
        }
    }
    plain.push_str(rest);
    plain
}

/// Names of the types that the wanted parts of the contract use.
fn reached(contract: &Value, wanted: fn(&str) -> bool) -> BTreeSet<String> {
    fn collect(value: &Value, wanted: fn(&str) -> bool, names: &mut Vec<String>) {
        match value {
            Value::Array(items) => items.iter().for_each(|item| collect(item, wanted, names)),
            Value::Object(fields) => {
                for (name, value) in fields {
                    match value {
                        Value::String(target) if name == "$ref" => {
                            names.extend(target.strip_prefix("#/definitions/").map(str::to_owned));
                        }
                        _ if wanted(name) => collect(value, wanted, names),
                        _ => {}
                    }
                }
            }
            _ => {}
        }
    }
    let mut waiting = Vec::new();
    for (name, part) in contract.as_object().into_iter().flatten() {
        if name != "definitions" && wanted(name) {
            collect(part, wanted, &mut waiting);
        }
    }
    let mut found = BTreeSet::new();
    while let Some(name) = waiting.pop() {
        collect(&contract["definitions"][&name], |_| true, &mut waiting);
        if !found.insert(name) {
            // Already followed. The types have no cycles, so this ends.
            continue;
        }
    }
    found
}

/// Every field of an answer is present, with null where there is no value.
fn complete(contract: &mut Value, answers: &BTreeSet<String>) {
    fn all_required(schema: &mut Map<String, Value>) {
        if let Some(properties) = schema.get("properties").and_then(Value::as_object) {
            let names: Vec<&String> = properties.keys().collect();
            let names = json!(names);
            schema.insert("required".to_owned(), names);
        }
        for variant in schema
            .get_mut("oneOf")
            .and_then(Value::as_array_mut)
            .into_iter()
            .flatten()
        {
            if let Some(variant) = variant.as_object_mut() {
                all_required(variant);
            }
        }
    }
    for name in answers {
        if let Some(schema) = contract["definitions"][name].as_object_mut() {
            all_required(schema);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every text of the contract, with its path.
    fn texts(value: &Value, path: &str, found: &mut Vec<(String, String)>) {
        match value {
            Value::Array(items) => {
                for (index, item) in items.iter().enumerate() {
                    texts(item, &format!("{path}/{index}"), found);
                }
            }
            Value::Object(fields) => {
                for (name, value) in fields {
                    match value {
                        Value::String(text) if name == "description" || name == "doc" => {
                            found.push((path.to_owned(), text.clone()));
                        }
                        _ => texts(value, &format!("{path}/{name}"), found),
                    }
                }
            }
            _ => {}
        }
    }

    #[test]
    fn no_type_is_sent_and_received() {
        let contract = contract();
        let sent = reached(&contract, |place| {
            !["returns", "event", "info", "error"].contains(&place)
        });
        let received = reached(&contract, |place| place != "params" && place != "config");
        for name in sent.intersection(&received) {
            let schema = &contract["definitions"][name];
            assert!(schema.get("properties").is_none(), "{name} goes both ways");
        }
        let all: BTreeSet<String> = sent.union(&received).cloned().collect();
        let defined = contract["definitions"].as_object().unwrap();
        assert_eq!(all, defined.keys().cloned().collect());
    }

    #[test]
    fn the_documentation_reads_without_rust() {
        let mut found = Vec::new();
        texts(&contract(), "", &mut found);
        for (path, text) in &found {
            for rust in ["::", "](", "[`", "`None`", "`Some", "Decimal", "Vec<"] {
                assert!(!text.contains(rust), "{path}: {text}");
            }
        }
        assert!(found.len() > 200);
    }

    #[test]
    fn everything_has_documentation() {
        let contract = contract();
        let mut bare = Vec::new();
        let mut look = |path: String, schema: &Value| {
            for (name, field) in schema["properties"].as_object().into_iter().flatten() {
                let tag = field.get("enum").is_some();
                if field.get("description").is_none() && !tag {
                    bare.push(format!("{path}.{name}"));
                }
            }
        };
        for (name, schema) in contract["definitions"].as_object().unwrap() {
            look(name.clone(), schema);
            for variant in schema["oneOf"].as_array().into_iter().flatten() {
                look(name.clone(), variant);
            }
        }
        for call in ["methods", "streams"] {
            for call in contract[call].as_array().unwrap() {
                look(call["name"].to_string(), &call["params"]);
            }
        }
        assert_eq!(bare, Vec::<String>::new());
    }
}
