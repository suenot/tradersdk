//! The npm package: `bindings/node`.

use crate::model::{split, Answer, Api, Call, Field, Kind, Shape, Stream, Type};
use crate::text::{camel, pascal, prefixed, wrap};
use crate::File;

const HEADER: &str =
    "// Written by tradersdk-bindgen. Do not edit: run `cargo run -p tradersdk-bindgen`.\n";

pub fn files(api: &Api) -> [File; 2] {
    [
        ("bindings/node/src/types.ts".into(), types(api)),
        ("bindings/node/src/calls.ts".into(), calls(api)),
    ]
}

/// A comment that editors show.
fn doc(lines: Vec<String>, indent: &str) -> String {
    match lines.as_slice() {
        [] => String::new(),
        [line] => format!("{indent}/** {line} */\n"),
        lines => {
            let lines = prefixed(&format!("{indent} * "), lines);
            // An empty line keeps the star, but no space after it.
            let lines = lines.replace("\n\n", &format!("\n{indent} *\n"));
            format!("{indent}/**\n{lines}{indent} */\n")
        }
    }
}

fn about(text: &str, indent: &str) -> String {
    match text {
        "" => String::new(),
        text => doc(wrap(text, 84 - indent.len()), indent),
    }
}

/// The type of a value. An amount that is sent may be a number.
fn annotation(kind: &Kind, sent: bool) -> String {
    match kind {
        Kind::Flag => "boolean".to_owned(),
        Kind::Text | Kind::Sequence => "string".to_owned(),
        Kind::Decimal if sent => "Decimal | number".to_owned(),
        Kind::Decimal => "Decimal".to_owned(),
        Kind::Count | Kind::Integer => "number".to_owned(),
        Kind::Named(name) => name.clone(),
        Kind::List(item) => {
            let item = match annotation(item, sent) {
                item if item.contains(' ') => format!("({item})"),
                item => item,
            };
            match sent {
                true => format!("readonly {item}[]"),
                false => format!("{item}[]"),
            }
        }
    }
}

/// The type of a field, and whether it can be left out.
fn field(field: &Field, sent: bool, indent: &str) -> String {
    let left_out = sent && field.optional;
    let mut doc = field.doc.clone();
    if let (true, Some(default)) = (left_out, field.shown_default()) {
        doc += &format!(" Default: {default}.");
    }
    format!(
        "{}{indent}{}{}: {}{}{};\n",
        about(&doc, indent),
        field.name,
        if left_out { "?" } else { "" },
        annotation(&field.kind, sent),
        if field.nullable { " | null" } else { "" },
        if left_out { " | undefined" } else { "" },
    )
}

fn types(api: &Api) -> String {
    let names = api.exchanges.iter().map(|name| (name.as_str(), ""));
    let mut text = format!(
        "{HEADER}
/** An exact number as text, such as `47110.5`. Give it to a library for decimals to calculate. */
export type Decimal = string;

/** Names of the exchanges. */
export type ExchangeName ={};
",
        words(names)
    );
    for known in &api.types {
        text += &shape(known);
    }
    text
}

fn shape(known: &Type) -> String {
    let name = &known.name;
    let comment = about(&known.doc, "");
    match &known.shape {
        // Its fields are the arguments of the constructor.
        Shape::Record(_) if name == "ExchangeConfig" => String::new(),
        Shape::Record(fields) => interface(name, comment, None, fields, known.sent),
        Shape::Choice(choice) => {
            let choice = choice
                .iter()
                .map(|word| (word.word.as_str(), word.doc.as_str()));
            format!("\n{comment}export type {name} ={};\n", words(choice))
        }
        Shape::Union(variants) => {
            let mut text = String::new();
            for variant in variants {
                let comment = about(&variant.doc, "");
                let tag = Some(variant.tag.as_str());
                text += &interface(&variant.name, comment, tag, &variant.fields, known.sent);
            }
            let names = variants
                .iter()
                .map(|variant| format!("\n  | {}", variant.name));
            let names = names.collect::<String>();
            text + &format!("\n{comment}export type {name} ={names};\n")
        }
    }
}

fn words<'a>(words: impl Iterator<Item = (&'a str, &'a str)>) -> String {
    let word = |(word, comment): (&str, &str)| {
        let comment = about(comment, "  ");
        format!("\n{comment}  | \"{word}\"")
    };
    words.map(word).collect()
}

fn interface(
    name: &str,
    comment: String,
    tag: Option<&str>,
    fields: &[Field],
    sent: bool,
) -> String {
    let tag = tag.map(|tag| format!("  type: \"{tag}\";\n"));
    let fields = fields.iter().map(|one| field(one, sent, "  "));
    format!(
        "\n{comment}export interface {name} {{\n{}{}}}\n",
        tag.unwrap_or_default(),
        fields.collect::<String>()
    )
}

fn calls(api: &Api) -> String {
    let mut options = String::new();
    let mut methods = constructor(api, &mut options);
    for call in &api.calls {
        methods += &method(call, &mut options);
    }
    for stream in &api.streams {
        methods += &self::stream(stream, &mut options);
    }
    format!(
        "{HEADER}
import {{ Connection, type Stream }} from \"./runtime.js\";
import type {{
{}}} from \"./types.js\";
{options}
/** One market of one exchange. It connects when it is first used. */
export class Exchange extends Connection {{
{methods}}}
",
        imports(api, &(options.clone() + &methods))
    )
}

/// The types that the calls name.
fn imports(api: &Api, text: &str) -> String {
    let mut names = vec!["Decimal", "ExchangeName"];
    names.extend(api.types.iter().map(|known| known.name.as_str()));
    names.sort_unstable();
    let named = |name: &&str| {
        text.split(|letter: char| !letter.is_ascii_alphanumeric())
            .any(|word| word == *name)
    };
    let names = names.into_iter().filter(named);
    names.map(|name| format!("  {name},\n")).collect()
}

/// What a function takes: the types of its arguments, the value that is sent, and
/// the comment.
struct Arguments {
    list: Vec<String>,
    value: String,
    comment: String,
}

/// The parameters that must be given are arguments. The others are fields of the
/// last one, whose type is added to `options`.
fn arguments(name: &str, about: &str, params: &[Field], options: &mut String) -> Arguments {
    let (required, rest) = split(params);
    let mut list = Vec::new();
    let mut value = Vec::new();
    let mut comment = wrap(about, 82);
    if !required.is_empty() {
        comment.push(String::new());
    }
    if !rest.is_empty() {
        value.push("...options".to_owned());
    }
    for param in required {
        let argument = camel(&param.name);
        list.push(format!("{argument}: {}", annotation(&param.kind, true)));
        comment.extend(wrap(&format!("@param {argument} {}", param.doc), 82));
        value.push(match argument == param.name {
            true => argument,
            false => format!("{}: {argument}", param.name),
        });
    }
    if !rest.is_empty() {
        let kind = format!("{}Options", pascal(name));
        list.push(format!("options: {kind} = {{}}"));
        let fields = rest.into_iter().map(|one| field(one, true, "  "));
        *options += &format!(
            "\nexport interface {kind} {{\n{}}}\n",
            fields.collect::<String>()
        );
    }
    let value = match value.is_empty() {
        true => "{}".to_owned(),
        false => format!("{{ {} }}", value.join(", ")),
    };
    Arguments {
        list,
        value,
        comment: doc(comment, "  "),
    }
}

fn constructor(api: &Api, options: &mut String) -> String {
    let Shape::Record(settings) = api.shape("ExchangeConfig") else {
        unreachable!("the settings are a record");
    };
    let about = "Nothing is sent yet. A wrong setting is an `ExchangeError` at once.";
    let arguments = arguments("exchange", about, settings, options);
    let list = arguments.list.join(", ");
    let list = list.replace("name: string", "name: ExchangeName");
    format!(
        "{}  constructor({list}) {{\n    super({});\n  }}\n",
        arguments.comment, arguments.value
    )
}

fn method(call: &Call, options: &mut String) -> String {
    let arguments = arguments(&call.name, &call.doc, &call.params, options);
    let send = format!("this._call(\"{}\", {})", call.name, arguments.value);
    let returns = match &call.returns {
        None => "void".to_owned(),
        Some(Answer { kind, nullable }) => {
            let null = if *nullable { " | null" } else { "" };
            annotation(kind, false) + null
        }
    };
    let head = head(
        &camel(&call.name),
        &arguments,
        &format!("Promise<{returns}>"),
    );
    format!("\n{}{head}    return {send};\n  }}\n", arguments.comment)
}

/// The first line of a method. A long one gets a line for each argument.
fn head(name: &str, arguments: &Arguments, returns: &str) -> String {
    let line = format!("  {name}({}): {returns} {{\n", arguments.list.join(", "));
    if line.len() <= 101 {
        return line;
    }
    let list = arguments.list.join(",\n    ");
    format!("  {name}(\n    {list},\n  ): {returns} {{\n")
}

fn stream(stream: &Stream, options: &mut String) -> String {
    let arguments = arguments(&stream.name, &stream.doc, &stream.params, options);
    let returns = format!("Promise<Stream<{}>>", stream.event);
    let head = head(&camel(&stream.name), &arguments, &returns);
    format!(
        "\n{}{head}    return this._stream(\"{}\", {});\n  }}\n",
        arguments.comment, stream.name, arguments.value
    )
}
