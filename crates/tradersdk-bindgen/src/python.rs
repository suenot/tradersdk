//! The Python package: `bindings/python`.

use serde_json::Value;

use crate::model::{split, Answer, Api, Call, Field, Kind, Shape, Stream, Type};
use crate::text::{prefixed, snake, wrap};
use crate::File;

const HEADER: &str =
    "# Written by tradersdk-bindgen. Do not edit: run `cargo run -p tradersdk-bindgen`.\n";

pub fn files(api: &Api) -> [File; 3] {
    [
        ("bindings/python/tradersdk/_types.py".into(), types(api)),
        ("bindings/python/tradersdk/_read.py".into(), readers(api)),
        ("bindings/python/tradersdk/_calls.py".into(), calls(api)),
    ]
}

/// A documentation text of a class or a function.
fn doc(text: &str, indent: &str) -> String {
    let lines = wrap(text, 86 - indent.len());
    match lines.as_slice() {
        [] => String::new(),
        [line] => format!("{indent}\"\"\"{line}\"\"\"\n"),
        lines => {
            let mut lines = lines.to_vec();
            lines[0] = format!("\"\"\"{}", lines[0]);
            lines.push("\"\"\"".to_owned());
            prefixed(indent, &lines)
        }
    }
}

/// `from` is a word of the language.
fn name(field: &Field) -> String {
    match field.name.as_str() {
        "from" => "from_".to_owned(),
        name => name.to_owned(),
    }
}

/// The type of a value. One that is sent may be any exact number.
fn annotation(kind: &Kind, sent: bool) -> String {
    match kind {
        Kind::Flag => "bool".to_owned(),
        Kind::Text => "str".to_owned(),
        Kind::Decimal if sent => "Number".to_owned(),
        Kind::Decimal => "Decimal".to_owned(),
        Kind::Sequence | Kind::Count | Kind::Integer => "int".to_owned(),
        Kind::Named(name) => name.clone(),
        Kind::List(item) if sent => format!("Sequence[{}]", annotation(item, sent)),
        Kind::List(item) => format!("list[{}]", annotation(item, sent)),
    }
}

fn optional(kind: String, nullable: bool) -> String {
    match nullable {
        true => format!("Optional[{kind}]"),
        false => kind,
    }
}

fn literal(value: Option<&Value>) -> String {
    match value {
        None | Some(Value::Null) => "None".to_owned(),
        Some(Value::Bool(true)) => "True".to_owned(),
        Some(Value::Bool(false)) => "False".to_owned(),
        Some(other) => other.to_string(),
    }
}

fn types(api: &Api) -> String {
    let mut text = format!(
        "{HEADER}\"\"\"The types of the library.\"\"\"

from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal
from typing import Literal, Optional, Union

Number = Union[Decimal, int, str]
\"\"\"An exact number. A float is refused: 0.1 + 0.2 is not 0.3 there.\"\"\"

ExchangeName = Literal[
{}]
\"\"\"Names of the exchanges.\"\"\"
",
        words(api.exchanges.iter().map(|name| (name.as_str(), "")))
    );
    let mut public = vec!["ExchangeName", "Number"];
    // An alias of a union needs its members first.
    let settings = |known: &&Type| known.name != "ExchangeConfig";
    for known in api.types.iter().filter(settings) {
        public.push(&known.name);
        match &known.shape {
            Shape::Choice(choice) => {
                let words = words(
                    choice
                        .iter()
                        .map(|word| (word.word.as_str(), word.doc.as_str())),
                );
                text += &format!("\n\n{} = Literal[\n{words}]\n", known.name);
                text += &doc(&known.doc, "");
            }
            Shape::Record(fields) => {
                text += &class(&known.name, &known.doc, None, fields, known.sent);
            }
            Shape::Union(variants) => {
                for variant in variants {
                    public.push(&variant.name);
                    let tag = Some(variant.tag.as_str());
                    text += &class(
                        &variant.name,
                        &variant.doc,
                        tag,
                        &variant.fields,
                        known.sent,
                    );
                }
                let names = variants
                    .iter()
                    .map(|variant| format!("    {},\n", variant.name));
                text += &format!(
                    "\n\n{} = Union[\n{}]\n",
                    known.name,
                    names.collect::<String>()
                );
                text += &doc(&known.doc, "");
            }
        }
    }
    public.sort_unstable();
    let public = words(public.into_iter().map(|name| (name, "")));
    text + &format!("\n\n__all__ = [\n{public}]\n")
}

fn words<'a>(words: impl Iterator<Item = (&'a str, &'a str)>) -> String {
    let word = |(word, about): (&str, &str)| {
        let about = match about {
            "" => Vec::new(),
            about => wrap(about, 80),
        };
        prefixed("    # ", &about) + &format!("    \"{word}\",\n")
    };
    words.map(word).collect()
}

fn class(name: &str, about: &str, tag: Option<&str>, fields: &[Field], sent: bool) -> String {
    let mut text = format!(
        "\n\n@dataclass(frozen=True)\nclass {name}:\n{}",
        doc(about, "    ")
    );
    if let Some(tag) = tag {
        text += &format!("\n    type: Literal[\"{tag}\"] = field(default=\"{tag}\", init=False)\n");
    }
    let (required, rest) = split(fields);
    for one in required.into_iter().chain(rest) {
        let kind = optional(annotation(&one.kind, sent), one.nullable);
        let default = match (one.optional && sent, one.secret) {
            (true, true) => format!(
                " = field(default={}, repr=False)",
                literal(one.default.as_ref())
            ),
            (true, false) => format!(" = {}", literal(one.default.as_ref())),
            (false, true) => " = field(repr=False)".to_owned(),
            (false, false) => String::new(),
        };
        text += &format!(
            "\n    {}: {kind}{default}\n{}",
            self::name(one),
            doc(&one.doc, "    ")
        );
    }
    text
}

/// How a value of the answer is read.
fn read(kind: &Kind, nullable: bool, value: &str) -> String {
    let convert = match kind {
        Kind::Flag | Kind::Text | Kind::Count | Kind::Integer => return value.to_owned(),
        Kind::Decimal => "Decimal".to_owned(),
        Kind::Sequence => "int".to_owned(),
        Kind::Named(name) => format!("read_{}", snake(name)),
        Kind::List(item) => {
            let one = read(item, false, "one");
            // A list of words is read as it is.
            return match one == "one" {
                true => value.to_owned(),
                false => format!("[{one} for one in {value}]"),
            };
        }
    };
    match nullable {
        true => format!("maybe({convert}, {value})"),
        false => format!("{convert}({value})"),
    }
}

/// A word is read as it is, so its type is no type to read.
fn plain(api: &Api, kind: &Kind) -> Kind {
    match kind {
        Kind::Named(name) if matches!(api.shape(name), Shape::Choice(_)) => Kind::Text,
        Kind::List(item) => Kind::List(Box::new(plain(api, item))),
        other => other.clone(),
    }
}

fn readers(api: &Api) -> String {
    let mut text = format!(
        "{HEADER}\"\"\"From the answers of the library to its types.\"\"\"

from __future__ import annotations

from collections.abc import Callable
from decimal import Decimal
from typing import Any, Optional, TypeVar

from . import _types as t

T = TypeVar(\"T\")


def maybe(read: Callable[[Any], T], value: Any) -> Optional[T]:
    return None if value is None else read(value)
"
    );
    for known in api.types.iter().filter(|known| !known.sent) {
        let function = snake(&known.name);
        let build = |class: &str, fields: &[Field], indent: &str| {
            if fields.is_empty() {
                return format!("{indent}return t.{class}()\n");
            }
            let fields = fields.iter().map(|field| {
                let value = format!("row[\"{}\"]", field.name);
                let value = read(&plain(api, &field.kind), field.nullable, &value);
                format!("{indent}    {}={value},\n", name(field))
            });
            format!(
                "{indent}return t.{class}(\n{}{indent})\n",
                fields.collect::<String>()
            )
        };
        match &known.shape {
            Shape::Choice(_) => {}
            Shape::Record(fields) => {
                text += &format!("\n\ndef read_{function}(row: Any) -> t.{}:\n", known.name);
                text += &build(&known.name, fields, "    ");
            }
            Shape::Union(variants) => {
                text += &format!("\n\ndef read_{function}(row: Any) -> t.{}:\n", known.name);
                text += "    kind = row[\"type\"]\n";
                for variant in variants {
                    text += &format!("    if kind == \"{}\":\n", variant.tag);
                    text += &build(&variant.name, &variant.fields, "        ");
                }
                text += &format!(
                    "    raise ValueError(f\"unknown {} {{kind}}\")\n",
                    known.name
                );
            }
        }
    }
    text
}

fn calls(api: &Api) -> String {
    let mut text = format!(
        "{HEADER}\"\"\"The calls of the library.\"\"\"

from __future__ import annotations

from collections.abc import Sequence
from typing import Optional, Union

from . import _read as r
from ._runtime import Connection, Stream
from ._types import (
{})


class Exchange(Connection):
",
        imports(api)
    );
    text += &constructor(api);
    api.calls.iter().for_each(|call| text += &method(api, call));
    api.streams
        .iter()
        .for_each(|stream| text += &self::stream(stream));
    text
}

/// The types that the calls name.
fn imports(api: &Api) -> String {
    let mut names = std::collections::BTreeSet::from(["ExchangeName".to_owned()]);
    let mut note = |kind: &Kind, sent: bool| {
        let mut kind = kind;
        while let Kind::List(item) = kind {
            kind = item;
        }
        match kind {
            Kind::Named(name) => {
                names.insert(name.clone());
            }
            Kind::Decimal if sent => {
                names.insert("Number".to_owned());
            }
            _ => {}
        }
    };
    let Shape::Record(settings) = api.shape("ExchangeConfig") else {
        unreachable!("the settings are a record");
    };
    let params = api.calls.iter().flat_map(|call| &call.params);
    let params = params.chain(api.streams.iter().flat_map(|stream| &stream.params));
    settings
        .iter()
        .chain(params)
        .for_each(|field| note(&field.kind, true));
    for returns in api.calls.iter().filter_map(|call| call.returns.as_ref()) {
        note(&returns.kind, false);
    }
    names.extend(api.streams.iter().map(|stream| stream.event.clone()));
    names.iter().map(|name| format!("    {name},\n")).collect()
}

/// The parameters of a function, one in a line.
fn signature(params: &[Field]) -> String {
    let (required, rest) = split(params);
    let mut text = String::from("        self,\n");
    let line = |field: &Field, default: &str| {
        let kind = optional(annotation(&field.kind, true), field.nullable);
        format!("        {}: {kind}{default},\n", field.name)
    };
    for field in required {
        text += &line(field, "");
    }
    if !rest.is_empty() {
        text += "        *,\n";
    }
    for field in rest {
        text += &line(field, &format!(" = {}", literal(field.default.as_ref())));
    }
    text
}

/// The parameters as they are sent.
fn values(params: &[Field], indent: &str) -> String {
    if params.is_empty() {
        return "{}".to_owned();
    }
    let values = params
        .iter()
        .map(|field| format!("{indent}    \"{0}\": {0},\n", field.name));
    format!("{{\n{}{indent}}}", values.collect::<String>())
}

/// What a function does and what its parameters are.
fn about(text: &str, params: &[Field]) -> String {
    let mut lines = wrap(text, 78);
    if !params.is_empty() {
        lines.extend([String::new(), "Args:".to_owned()]);
    }
    for field in params {
        let mut about = wrap(&format!("{}: {}", field.name, field.doc), 70);
        about.retain(|line| !line.is_empty());
        for (place, line) in about.iter().enumerate() {
            lines.push(format!(
                "{}{line}",
                if place == 0 { "    " } else { "        " }
            ));
        }
    }
    if lines.len() == 1 {
        return format!("        \"\"\"{}\"\"\"\n", lines[0]);
    }
    lines[0] = format!("\"\"\"{}", lines[0]);
    lines.push("\"\"\"".to_owned());
    prefixed("        ", &lines)
}

fn constructor(api: &Api) -> String {
    let config = api
        .types
        .iter()
        .find(|known| known.name == "ExchangeConfig");
    let config = config.expect("the settings are a type");
    let Shape::Record(settings) = &config.shape else {
        unreachable!("the settings are a record");
    };
    let text = "One market of one exchange. It connects when it is first used.";
    let signature = signature(settings).replace("name: str,", "name: Union[ExchangeName, str],");
    format!(
        "    \"\"\"{text}\"\"\"\n\n    def __init__(\n{signature}    ) -> None:\n{}        super().__init__(\n            {}\n        )\n",
        about(&config.doc, settings),
        values(settings, "            ")
    )
}

fn method(api: &Api, call: &Call) -> String {
    let returns = match &call.returns {
        None => "None".to_owned(),
        Some(answer) => optional(annotation(&answer.kind, false), answer.nullable),
    };
    let send = format!(
        "await self._call(\"{}\", {})",
        call.name,
        values(&call.params, "        ")
    );
    let body = match &call.returns {
        None => format!("        {send}\n"),
        Some(answer) => {
            let Answer { kind, nullable } = answer;
            let value = read(&plain(api, kind), *nullable, "answer").replace("read_", "r.read_");
            let value = value.replace("maybe(", "r.maybe(");
            let known = format!("        answer = {send}\n");
            match value == "answer" {
                true => format!("        answer: {returns} = {send}\n        return answer\n"),
                false => format!("{known}        return {value}\n"),
            }
        }
    };
    format!(
        "\n    async def {}(\n{}    ) -> {returns}:\n{}{body}",
        call.name,
        signature(&call.params),
        about(&call.doc, &call.params)
    )
}

fn stream(stream: &Stream) -> String {
    format!(
        "\n    def {0}(\n{1}    ) -> Stream[{2}]:\n{3}        return self._stream(\n            \"{0}\",\n            {4},\n            r.read_{5},\n        )\n",
        stream.name,
        signature(&stream.params),
        stream.event,
        about(&stream.doc, &stream.params),
        values(&stream.params, "            "),
        snake(&stream.event)
    )
}
