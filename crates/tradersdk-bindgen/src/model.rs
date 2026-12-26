//! The contract as the writers of the languages use it.

use anyhow::{bail, Context, Result};
use serde_json::Value;
use std::collections::BTreeSet;

use crate::text::pascal;

/// Everything a package has.
pub struct Api {
    pub version: String,
    /// Names of the exchanges.
    pub exchanges: Vec<String>,
    /// In the order in which the calls use them.
    pub types: Vec<Type>,
    pub calls: Vec<Call>,
    pub streams: Vec<Stream>,
}

pub struct Type {
    pub name: String,
    pub doc: String,
    /// Whether the package sends it. The others it receives.
    pub sent: bool,
    pub shape: Shape,
}

pub enum Shape {
    Record(Vec<Field>),
    /// One of a few words.
    Choice(Vec<Word>),
    /// One of a few records. The field `type` says which.
    Union(Vec<Variant>),
}

pub struct Word {
    pub word: String,
    pub doc: String,
}

pub struct Variant {
    /// The value of `type`.
    pub tag: String,
    /// Such as `MarketTradeEvent` for the `trade` of a `MarketEvent`.
    pub name: String,
    pub doc: String,
    pub fields: Vec<Field>,
}

/// A field of a record or a parameter of a call.
#[derive(Clone)]
pub struct Field {
    pub name: String,
    pub doc: String,
    pub kind: Kind,
    /// Whether it can be null.
    pub nullable: bool,
    /// Whether it can be left out.
    pub optional: bool,
    /// What the library takes when it is left out, unless that is null.
    pub default: Option<Value>,
    /// Never print it.
    pub secret: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Kind {
    Flag,
    Text,
    /// An exact number, as text.
    Decimal,
    /// A number of 64 bits without a sign, as text.
    Sequence,
    /// A number of 32 bits without a sign.
    Count,
    /// A number of 64 bits.
    Integer,
    /// A type of the contract.
    Named(String),
    List(Box<Kind>),
}

pub struct Call {
    pub name: String,
    pub doc: String,
    /// Whether it changes something at the exchange.
    pub writes: bool,
    pub params: Vec<Field>,
    /// `None` when it returns nothing.
    pub returns: Option<Answer>,
}

pub struct Answer {
    pub kind: Kind,
    pub nullable: bool,
}

pub struct Stream {
    pub name: String,
    pub doc: String,
    pub params: Vec<Field>,
    /// Type of its events.
    pub event: String,
}

impl Field {
    /// What a comment should say about leaving it out. That a flag is off then goes
    /// without saying.
    pub fn shown_default(&self) -> Option<String> {
        let default = self.default.as_ref()?;
        (*default != Value::Bool(false)).then(|| default.to_string())
    }
}

/// The parameters that must be given, then the ones that can be left out.
pub fn split(params: &[Field]) -> (Vec<&Field>, Vec<&Field>) {
    params.iter().partition(|field| !field.optional)
}

impl Api {
    pub fn read(contract: &Value) -> Result<Self> {
        let definitions = &contract["definitions"];
        let sent = sent(contract);
        let mut calls = Vec::new();
        for call in list(&contract["methods"])? {
            let returns = &call["returns"];
            calls.push(Call {
                name: word(&call["name"])?,
                doc: word(&call["doc"])?,
                writes: call["writes"] == true,
                params: fields(&call["params"])?,
                returns: match returns["type"] == "null" {
                    true => None,
                    false => Some(Answer {
                        kind: kind(returns)?,
                        nullable: nullable(returns),
                    }),
                },
            });
        }
        let mut streams = Vec::new();
        for stream in list(&contract["streams"])? {
            streams.push(Stream {
                name: word(&stream["name"])?,
                doc: word(&stream["doc"])?,
                params: fields(&stream["params"])?,
                event: reference(&stream["event"]).context("an event has a name")?,
            });
        }
        let mut api = Self {
            version: word(&contract["version"])?,
            exchanges: list(&contract["exchanges"])?
                .iter()
                .map(word)
                .collect::<Result<_>>()?,
            types: Vec::new(),
            calls,
            streams,
        };
        for name in in_order(contract) {
            let schema = &definitions[&name];
            let doc = schema["description"]
                .as_str()
                .unwrap_or_default()
                .to_owned();
            let shape = shape(&name, schema).with_context(|| name.clone())?;
            let sent = sent.contains(&name);
            api.types.push(Type {
                name,
                doc,
                sent,
                shape,
            });
        }
        Ok(api)
    }

    /// A type by its name.
    pub fn shape(&self, name: &str) -> &Shape {
        let known = self.types.iter().find(|known| known.name == name);
        &known
            .expect("the contract defines every type it uses")
            .shape
    }
}

/// Names of the types that a package sends.
fn sent(contract: &Value) -> BTreeSet<String> {
    let mut found = Vec::new();
    let definitions = &contract["definitions"];
    follow(definitions, &contract["config"], &mut found);
    for calls in ["methods", "streams"] {
        for call in contract[calls].as_array().into_iter().flatten() {
            follow(definitions, &call["params"], &mut found);
        }
    }
    found.into_iter().collect()
}

/// Names of all types, in the order in which a reader meets them.
fn in_order(contract: &Value) -> Vec<String> {
    let mut found = Vec::new();
    let definitions = &contract["definitions"];
    for part in ["config", "info", "error"] {
        follow(definitions, &contract[part], &mut found);
    }
    for (calls, answer) in [("methods", "returns"), ("streams", "event")] {
        for call in contract[calls].as_array().into_iter().flatten() {
            follow(definitions, &call["params"], &mut found);
            follow(definitions, &call[answer], &mut found);
        }
    }
    found
}

fn follow(definitions: &Value, value: &Value, found: &mut Vec<String>) {
    if let Some(name) = reference(value) {
        if !found.contains(&name) {
            found.push(name.clone());
            follow(definitions, &definitions[&name], found);
        }
        return;
    }
    match value {
        Value::Array(items) => items
            .iter()
            .for_each(|item| follow(definitions, item, found)),
        Value::Object(object) => match value["propertyOrder"].as_array() {
            Some(names) => {
                for name in names.iter().filter_map(Value::as_str) {
                    follow(definitions, &value["properties"][name], found);
                }
            }
            None => object
                .values()
                .for_each(|value| follow(definitions, value, found)),
        },
        _ => {}
    }
}

fn reference(schema: &Value) -> Option<String> {
    let name = schema["$ref"].as_str()?.strip_prefix("#/definitions/")?;
    Some(name.to_owned())
}

fn word(value: &Value) -> Result<String> {
    Ok(value.as_str().context("a text is expected")?.to_owned())
}

fn list(value: &Value) -> Result<&Vec<Value>> {
    value.as_array().context("a list is expected")
}

fn shape(name: &str, schema: &Value) -> Result<Shape> {
    if schema["properties"].is_object() {
        return Ok(Shape::Record(fields(schema)?));
    }
    let Some(options) = schema["oneOf"].as_array() else {
        return Ok(Shape::Choice(words(schema)?));
    };
    if options.iter().all(|option| option["enum"].is_array()) {
        let words = options.iter().map(words).collect::<Result<Vec<_>>>()?;
        return Ok(Shape::Choice(words.into_iter().flatten().collect()));
    }
    let (start, last) = name.split_at(name.rfind(char::is_uppercase).context("a name")?);
    let variants = options.iter().map(|option| {
        let tag = word(&option["properties"]["type"]["enum"][0])?;
        Ok(Variant {
            name: format!("{start}{}{last}", pascal(&tag)),
            tag,
            doc: word(&option["description"])?,
            fields: fields(option)?,
        })
    });
    Ok(Shape::Union(variants.collect::<Result<_>>()?))
}

fn words(schema: &Value) -> Result<Vec<Word>> {
    let doc = schema["description"].as_str().filter(|doc| {
        // The capabilities are called what they are.
        !(doc.starts_with('`') && doc.ends_with('`'))
    });
    let doc = match schema["enum"].as_array() {
        Some(words) if words.len() == 1 => doc.unwrap_or_default(),
        _ => "",
    };
    let words = list(&schema["enum"])?.iter().map(|text| {
        Ok(Word {
            word: word(text)?,
            doc: doc.to_owned(),
        })
    });
    words.collect()
}

fn fields(schema: &Value) -> Result<Vec<Field>> {
    let Some(names) = schema["propertyOrder"].as_array() else {
        let empty = schema["properties"]
            .as_object()
            .is_none_or(|all| all.is_empty());
        anyhow::ensure!(empty, "propertyOrder is missing");
        return Ok(Vec::new());
    };
    let required = schema["required"].as_array().cloned().unwrap_or_default();
    let mut fields = Vec::new();
    for name in names {
        let field = &schema["properties"][word(name)?];
        // The tag of a variant.
        if name == "type" && field["enum"].is_array() {
            continue;
        }
        fields.push(Field {
            name: word(name)?,
            doc: word(&field["description"])?,
            kind: kind(field).with_context(|| name.to_string())?,
            nullable: nullable(field),
            optional: !required.contains(name),
            default: field.get("default").cloned(),
            secret: field["writeOnly"] == true,
        });
    }
    Ok(fields)
}

fn nullable(schema: &Value) -> bool {
    let null = |options: &Value| {
        let options = options.as_array().into_iter().flatten();
        options
            .into_iter()
            .any(|option| option == "null" || option["type"] == "null")
    };
    null(&schema["type"]) || null(&schema["anyOf"])
}

fn kind(schema: &Value) -> Result<Kind> {
    if let Some(name) = reference(schema) {
        return Ok(Kind::Named(name));
    }
    if let Some(options) = schema["anyOf"].as_array() {
        let named = options.iter().find_map(reference);
        return named.map(Kind::Named).context("a type that may be absent");
    }
    let name = match &schema["type"] {
        Value::Array(names) => names.iter().find(|name| *name != "null"),
        name => Some(name),
    };
    let name = name.and_then(Value::as_str).context("a type")?;
    Ok(match (name, schema["format"].as_str()) {
        ("boolean", None) => Kind::Flag,
        ("string", None) => Kind::Text,
        ("string", Some("decimal")) => Kind::Decimal,
        ("string", Some("uint64")) => Kind::Sequence,
        ("integer", Some("uint32")) => Kind::Count,
        ("integer", Some("int64")) => Kind::Integer,
        ("array", None) => Kind::List(Box::new(kind(&schema["items"])?)),
        (name, format) => bail!("{name} with the format {format:?} is not known here"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn api() -> Api {
        Api::read(&tradersdk_bindings::contract::contract()).unwrap()
    }

    #[test]
    fn arguments_keep_their_order() {
        let api = api();
        let candles = api
            .calls
            .iter()
            .find(|call| call.name == "candles")
            .unwrap();
        let (required, optional) = split(&candles.params);
        let names = |fields: Vec<&Field>| -> Vec<String> {
            fields.iter().map(|field| field.name.clone()).collect()
        };
        assert_eq!(names(required), ["symbol", "interval"]);
        assert_eq!(names(optional), ["since_us", "limit"]);
        assert_eq!(candles.params[3].default, Some(100.into()));
    }

    #[test]
    fn variants_have_names_of_their_own() {
        let api = api();
        let names = |union: &str| -> Vec<String> {
            let Shape::Union(variants) = api.shape(union) else {
                panic!("{union} is no union");
            };
            variants
                .iter()
                .map(|variant| variant.name.clone())
                .collect()
        };
        assert_eq!(names("MarketEvent")[0], "MarketTradeEvent");
        assert_eq!(names("PriceRule")[1], "PriceSignificantDigitsRule");
        assert_eq!(names("ExitLeg")[2], "ExitPlacedLeg");
    }

    #[test]
    fn secrets_are_marked() {
        let api = api();
        let mut secrets = Vec::new();
        for known in &api.types {
            if let Shape::Record(fields) = &known.shape {
                for field in fields.iter().filter(|field| field.secret) {
                    secrets.push(format!("{}.{}", known.name, field.name));
                }
            }
        }
        let expected = [
            "Credentials.key",
            "Credentials.secret",
            "Credentials.passphrase",
            "Partner.key",
        ];
        assert_eq!(secrets, expected);
    }
}
