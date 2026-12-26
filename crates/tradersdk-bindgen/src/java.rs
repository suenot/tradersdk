//! The Java package: `bindings/java`. Every public type has a file of its own.

use crate::model::{split, Answer, Api, Call, Field, Kind, Shape, Stream, Type, Variant};
use crate::text::{camel, pascal, prefixed, snake, wrap};
use crate::File;
use std::collections::BTreeSet;

pub const FOLDER: &str = "bindings/java/src/main/java/com/tradersdk";
pub const FIRST_LINE: &str = "// Written by tradersdk-bindgen. Do not edit.";

/// Lines are not longer than this.
const WIDTH: usize = 100;

pub fn files(api: &Api) -> Vec<File> {
    let names = api.exchanges.iter();
    let names = names.map(|name| (constant(name), name.as_str(), ""));
    let mut files = vec![
        file("Exchange", &exchange(api)),
        file("Wire", &wire(api)),
        file(
            "ExchangeName",
            &choice("ExchangeName", "Name of an exchange.", names.collect()),
        ),
    ];
    for known in &api.types {
        shape(known, &mut files);
    }
    let calls = api.calls.iter().map(|call| (&call.name, &call.params));
    let streams = api.streams.iter();
    let streams = streams.map(|stream| (&stream.name, &stream.params));
    for (name, params) in calls.chain(streams) {
        files.extend(options(&pascal(name), params));
    }
    files
}

fn file(name: &str, body: &str) -> File {
    let mut imports = String::new();
    for (word, import) in [
        ("BigDecimal", "java.math.BigDecimal"),
        ("List<", "java.util.List"),
    ] {
        if body.contains(word) {
            imports += &format!("import {import};\n");
        }
    }
    if !imports.is_empty() {
        imports.push('\n');
    }
    (
        format!("{FOLDER}/{name}.java"),
        format!("{FIRST_LINE}\npackage com.tradersdk;\n\n{imports}{body}"),
    )
}

/// `code` becomes `{@code code}`, and what is special in HTML is written out.
fn html(text: &str) -> String {
    let mut html = String::new();
    for (index, part) in text.split('`').enumerate() {
        if index % 2 == 1 {
            // The mark keeps a line from ending after the word code.
            html += &format!("{{@code\u{1}{part}}}");
        } else {
            let part = part.replace('&', "&amp;");
            html += &part.replace('<', "&lt;").replace('>', "&gt;");
        }
    }
    html
}

/// A documentation comment. The tags are such as `@param symbol`, with their text.
fn comment(indent: &str, text: &str, tags: &[(String, String)]) -> String {
    let width = WIDTH - indent.len() - 3;
    let text = html(text).replace("\n\n", "\n\n<p>");
    let mut lines = wrap(&text, width);
    if let ([line], []) = (lines.as_slice(), tags) {
        if line.len() + 4 <= width {
            return match line.as_str() {
                "" => String::new(),
                line => format!("{indent}/** {line} */\n").replace('\u{1}', " "),
            };
        }
    }
    for (index, (tag, text)) in tags.iter().enumerate() {
        if index == 0 {
            lines.push(String::new());
        }
        let tag = wrap(&format!("{tag} {}", html(text)), width - 4);
        let tag = tag.into_iter().enumerate();
        lines.extend(tag.map(|(index, line)| {
            if index == 0 {
                line
            } else {
                format!("    {line}")
            }
        }));
    }
    let lines = prefixed(&format!("{indent} * "), &lines).replace('\u{1}', " ");
    format!("{indent}/**\n{lines}{indent} */\n")
}

fn param(field: &Field, doc: String) -> (String, String) {
    (format!("@param {}", word(&field.name)), doc)
}

/// The name of a constant. A period such as `15m` is `M15`: a name does not start with a
/// digit.
fn constant(word: &str) -> String {
    let unit = word.trim_start_matches(|letter: char| letter.is_ascii_digit());
    let number = &word[..word.len() - unit.len()];
    unit.to_uppercase() + number
}

/// The Java name of a field. `native` is a word of the language.
fn word(name: &str) -> String {
    match name {
        "native" => "nativeSymbol".to_owned(),
        _ => camel(name),
    }
}

/// The name of the function in `Wire` that reads a type.
fn reading(name: &str) -> String {
    camel(&snake(name))
}

/// The type of a value. One that can be null is an object.
fn annotation(kind: &Kind, null: bool) -> String {
    let (simple, object) = match kind {
        Kind::Flag => ("boolean", "Boolean"),
        Kind::Text => ("String", "String"),
        Kind::Decimal => ("BigDecimal", "BigDecimal"),
        Kind::Sequence | Kind::Integer => ("long", "Long"),
        Kind::Count => ("int", "Integer"),
        Kind::Named(name) => (name.as_str(), name.as_str()),
        Kind::List(item) => return format!("List<{}>", annotation(item, true)),
    };
    if null { object } else { simple }.to_owned()
}

/// The name of an exchange is a text in the contract, because it is also a list there.
fn kind(owner: &str, field: &Field) -> Kind {
    match (owner, field.name.as_str()) {
        ("ExchangeConfig" | "ExchangeInfo", "name") => Kind::Named("ExchangeName".to_owned()),
        _ => field.kind.clone(),
    }
}

/// The parts between the brackets: on one line, or on one line each.
fn between(list: &[String], before: usize, indent: &str) -> String {
    let line = list.join(", ");
    match before + line.len() + 4 <= WIDTH {
        true => line,
        false => {
            let indent = format!("\n{indent}        ");
            format!("{indent}{}", list.join(&format!(",{indent}")))
        }
    }
}

fn shape(known: &Type, files: &mut Vec<File>) {
    let Type { name, doc, .. } = known;
    match &known.shape {
        // Its fields are the arguments of the constructor.
        Shape::Record(fields) if name == "ExchangeConfig" => {
            files.extend(options("Exchange", fields));
        }
        Shape::Record(fields) => {
            let fields = fields.iter().collect::<Vec<_>>();
            files.push(file(name, &record(name, doc, "", &fields, known.sent)));
        }
        Shape::Choice(words) => {
            let words = words
                .iter()
                .map(|word| (constant(&word.word), word.word.as_str(), word.doc.as_str()));
            files.push(file(name, &choice(name, doc, words.collect())));
        }
        Shape::Union(variants) => {
            let names = variants.iter().map(|variant| variant.name.clone());
            let start = format!("public sealed interface {name} permits");
            let mut names = between(&names.collect::<Vec<_>>(), start.len() + 1, "");
            if !names.starts_with('\n') {
                names.insert(0, ' ');
            }
            let body = format!("{}{start}{names} {{}}\n", comment("", doc, &[]));
            files.push(file(name, &body));
            for variant in variants {
                let fields = variant.fields.iter().collect::<Vec<_>>();
                let base = format!(" implements {name}");
                let body = record(&variant.name, &variant.doc, &base, &fields, known.sent);
                files.push(file(&variant.name, &body));
            }
        }
    }
}

/// The parameters of a call that can be left out.
fn options(call: &str, params: &[Field]) -> Option<File> {
    let (_, rest) = split(params);
    if rest.is_empty() {
        return None;
    }
    let name = format!("{call}Options");
    let doc = "What can be left out. What you do not set is null.";
    Some(file(&name, &record(&name, doc, "", &rest, true)))
}

fn record(name: &str, doc: &str, base: &str, fields: &[&Field], sent: bool) -> String {
    let absent = |field: &Field| field.nullable || (sent && field.optional);
    let about = |field: &Field| {
        let default = field.shown_default().filter(|_| sent && field.optional);
        let mut doc = field.doc.clone();
        if let Some(default) = default {
            doc += &format!(" Default: {default}.");
        } else if field.nullable && !sent && !doc.to_lowercase().contains("null") {
            doc += " Can be null.";
        }
        param(field, doc)
    };
    let component = |field: &Field| {
        let kind = annotation(&kind(name, field), absent(field));
        format!("{kind} {}", word(&field.name))
    };
    let tags = fields.iter().map(|field| about(field)).collect::<Vec<_>>();
    let components = fields.iter().map(|field| component(field));
    let components = components.collect::<Vec<_>>();
    let start = format!("public record {name}(");
    let head = format!(
        "{}{start}{}){base} {{",
        comment("", doc, &tags),
        between(&components, start.len() + base.len(), "")
    );
    let mut members = Vec::new();
    if sent && fields.iter().any(|field| field.optional) {
        members.push(constructor(name, fields, &tags, &components));
        for (index, field) in fields.iter().enumerate() {
            if field.optional {
                members.push(with(name, fields, field, tags[index].clone()));
            }
        }
    }
    if fields.iter().any(|field| field.secret) {
        members.push(format!(
            "    /** Shows no secret. */\n    @Override\n    public String toString() {{\n        return \"{name}(hidden)\";\n    }}\n"
        ));
    }
    match members.is_empty() {
        true => format!("{head}}}\n"),
        false => format!("{head}\n{}}}\n", members.join("\n")),
    }
}

/// A constructor with only what must be given.
fn constructor(
    name: &str,
    fields: &[&Field],
    tags: &[(String, String)],
    components: &[String],
) -> String {
    let required = |index: &usize| !fields[*index].optional;
    let given = (0..fields.len()).filter(required);
    let tags = given.clone().map(|index| tags[index].clone());
    let list = given.map(|index| components[index].clone());
    let start = format!("    public {name}(");
    let values = fields.iter().map(|field| match field.optional {
        true => "null".to_owned(),
        false => word(&field.name),
    });
    format!(
        "{}{start}{}) {{\n        this({});\n    }}\n",
        comment(
            "    ",
            "Sets only what must be given.",
            &tags.collect::<Vec<_>>()
        ),
        between(&list.collect::<Vec<_>>(), start.len(), "    "),
        between(&values.collect::<Vec<_>>(), 13, "        ")
    )
}

/// A method that changes one field.
fn with(name: &str, fields: &[&Field], field: &Field, tag: (String, String)) -> String {
    let values = fields.iter().map(|field| word(&field.name));
    let start = format!("        return new {name}(");
    format!(
        "{}    public {name} with{}({} {}) {{\n{start}{});\n    }}\n",
        comment(
            "    ",
            "Copies this with another value.",
            &[tag, ("@return".to_owned(), "the copy".to_owned())]
        ),
        pascal(&field.name),
        annotation(&field.kind, false),
        word(&field.name),
        between(&values.collect::<Vec<_>>(), start.len(), "        ")
    )
}

/// An enumeration: name, text and comment of each constant.
fn choice(name: &str, doc: &str, words: Vec<(String, &str, &str)>) -> String {
    let commented = words.iter().any(|(_, _, doc)| !doc.is_empty());
    let words = words.iter().map(|(constant, word, doc)| {
        format!("{}    {constant}(\"{word}\")", comment("    ", doc, &[]))
    });
    let words = words.collect::<Vec<_>>();
    let words = words.join(if commented { ",\n\n" } else { ",\n" });
    format!(
        "{}public enum {name} implements Word {{
{words};

    private final String text;

    {name}(String text) {{
        this.text = text;
    }}

    /** The word of the API. */
    @Override
    public String text() {{
        return text;
    }}
}}
",
        comment("", doc, &[])
    )
}

/// How a value is read.
fn reader(kind: &Kind) -> String {
    match kind {
        Kind::Flag => "Json::flag".to_owned(),
        Kind::Text => "Json::text".to_owned(),
        Kind::Decimal => "Json::decimal".to_owned(),
        Kind::Sequence => "Json::sequence".to_owned(),
        Kind::Count => "Json::count".to_owned(),
        Kind::Integer => "Json::integer".to_owned(),
        Kind::Named(name) => format!("Wire::{}", reading(name)),
        Kind::List(item) => format!("Json.list({})", reader(item)),
    }
}

/// Names of the types that the library answers with.
fn answers(api: &Api) -> BTreeSet<String> {
    fn follow(api: &Api, kind: &Kind, found: &mut BTreeSet<String>) {
        let name = match kind {
            Kind::Named(name) => name,
            Kind::List(item) => return follow(api, item, found),
            _ => return,
        };
        if !found.insert(name.clone()) {
            return;
        }
        let fields = match api.shape(name) {
            Shape::Record(fields) => fields.iter().collect::<Vec<_>>(),
            Shape::Choice(_) => Vec::new(),
            Shape::Union(all) => all.iter().flat_map(|variant| &variant.fields).collect(),
        };
        for field in fields {
            follow(api, &field.kind, found);
        }
    }
    let mut found = BTreeSet::new();
    let calls = api.calls.iter().filter_map(|call| call.returns.as_ref());
    let calls = calls.map(|answer| answer.kind.clone());
    let events = api.streams.iter().map(|stream| &stream.event);
    let known = ["ExchangeInfo".to_owned(), "ErrorInfo".to_owned()];
    let named = events.chain(&known).cloned().map(Kind::Named);
    for kind in calls.chain(named) {
        follow(api, &kind, &mut found);
    }
    found
}

/// The class that turns answers into types and types into parameters.
fn wire(api: &Api) -> String {
    let answers = answers(api);
    let words = |name: &str| {
        format!(
            "    static {name} {}(Object value) {{\n        return Json.word({name}.values(), value);\n    }}\n",
            reading(name)
        )
    };
    let mut members = vec!["    private Wire() {}\n".to_owned(), words("ExchangeName")];
    for known in &api.types {
        let name = &known.name;
        if answers.contains(name) {
            let start = format!("    static {name} {}(Object value) {{\n", reading(name));
            members.push(match &known.shape {
                Shape::Choice(_) => words(name),
                Shape::Record(fields) => format!(
                    "{start}        var from = (Fields) value;\n        return {};\n    }}\n",
                    built(name, fields, "        ", "return ".len())
                ),
                Shape::Union(variants) => start + &variant(name, variants),
            });
        }
        if let (true, Shape::Record(fields)) = (known.sent, &known.shape) {
            if name != "ExchangeConfig" {
                let list = fields.iter().map(|field| (field, "value"));
                members.push(format!(
                    "    static Fields fields({name} value) {{\n        return {};\n    }}\n",
                    sent(api, name, list.collect(), "        ")
                ));
            }
        }
    }
    format!(
        "/** Reads what the library answers and writes what it takes. */\nfinal class Wire {{\n{}}}\n",
        members.join("\n")
    )
}

fn built(name: &str, fields: &[Field], indent: &str, before: usize) -> String {
    let values = fields.iter().map(|field| {
        let reader = reader(&kind(name, field));
        format!("from.get(\"{}\", {reader})", field.name)
    });
    let values = values.collect::<Vec<_>>();
    let start = indent.len() + before + "new (".len() + name.len();
    format!("new {name}({})", between(&values, start, indent))
}

fn variant(name: &str, variants: &[Variant]) -> String {
    let cases = variants.iter().map(|variant| {
        format!(
            "            case \"{}\" -> {};\n",
            variant.tag,
            built(
                &variant.name,
                &variant.fields,
                "            ",
                "case \"\" -> ".len() + variant.tag.len()
            )
        )
    });
    format!(
        "        var from = (Fields) value;
        var type = from.get(\"type\", Json::text);
        return switch (type) {{
{}            default -> throw new IllegalStateException(\"unknown {name}: \" + type);
        }};
    }}
",
        cases.collect::<String>()
    )
}

/// The JSON of the fields. Each is an argument, or a component of a record with a name.
fn sent(api: &Api, owner: &str, fields: Vec<(&Field, &str)>, indent: &str) -> String {
    let mut text = "new Fields()".to_owned();
    for (field, record) in &fields {
        let mut value = word(&field.name);
        if !record.is_empty() {
            value = format!("{record}.{value}()");
        }
        let writer = match kind(owner, field) {
            Kind::Named(name) if name != "ExchangeName" => match api.shape(&name) {
                Shape::Record(_) => ", Wire::fields",
                _ => "",
            },
            _ => "",
        };
        let set = format!(".set(\"{}\", {value}{writer})", field.name);
        if fields.len() > 1 {
            text += &format!("\n{indent}        ");
        }
        text += &set;
    }
    text
}

fn exchange(api: &Api) -> String {
    let Shape::Record(settings) = api.shape("ExchangeConfig") else {
        unreachable!("the settings are a record");
    };
    let doc = "Sets up one market of one exchange. Nothing is sent yet.";
    let refused = vec![(
        "@throws ExchangeException".to_owned(),
        "when a setting is wrong".to_owned(),
    )];
    let arguments = Arguments::new("ExchangeConfig", "Exchange", settings);
    let mut members = Vec::new();
    for full in [false, true] {
        if full || arguments.options.is_some() {
            let body = match full {
                true => {
                    let sent = arguments.sent(api, "ExchangeConfig");
                    format!("client = new Client(\n                {sent})")
                }
                false => format!("this({})", arguments.short()),
            };
            members.push(arguments.function(doc, "", "Exchange", &refused, "", &body, full));
        }
    }
    members.push(
        "    /** What this exchange can do. */
    public ExchangeInfo info() {
        return client.info();
    }

    /** Closes the connections. A call under way still gets its answer. */
    @Override
    public void close() {
        client.close();
    }
"
        .to_owned(),
    );
    for call in &api.calls {
        method(api, call, &mut members);
    }
    for one in &api.streams {
        stream(api, one, &mut members);
    }
    format!(
        "/**
 * One market of one exchange. Any number of threads can use it at once.
 *
 * <p>Every call waits for its answer, and a virtual thread waits without holding a thread of the
 * system. Close the exchange to close its connections: a call under way still gets its answer, and
 * a subscription goes on until you close it too.
 */
public final class Exchange implements AutoCloseable {{
    /** Version of this package and of the library that it loads. */
    public static final String VERSION = \"{}\";

    private final Client client;

{}}}
",
        api.version,
        members.join("\n")
    )
}

/// What a method takes.
struct Arguments {
    required: Vec<Field>,
    rest: Vec<Field>,
    /// The type of the parameters that can be left out.
    options: Option<String>,
    owner: String,
}

impl Arguments {
    fn new(owner: &str, call: &str, params: &[Field]) -> Self {
        let (required, rest) = split(params);
        let copy = |fields: Vec<&Field>| fields.into_iter().cloned().collect::<Vec<_>>();
        Self {
            options: (!rest.is_empty()).then(|| format!("{call}Options")),
            required: copy(required),
            rest: copy(rest),
            owner: owner.to_owned(),
        }
    }

    /// The values of the short form, for the full one.
    fn short(&self) -> String {
        let names = self.required.iter().map(|field| word(&field.name));
        let options = self.options.iter().map(|kind| format!("new {kind}()"));
        names.chain(options).collect::<Vec<_>>().join(", ")
    }

    fn sent(&self, api: &Api, owner: &str) -> String {
        let required = self.required.iter().map(|field| (field, ""));
        let rest = self.rest.iter().map(|field| (field, "options"));
        sent(
            api,
            owner,
            required.chain(rest).collect(),
            "                ",
        )
    }

    /// A method: the full one, or the short one without the options.
    #[allow(clippy::too_many_arguments)]
    fn function(
        &self,
        doc: &str,
        returns: &str,
        name: &str,
        errors: &[(String, String)],
        throws: &str,
        body: &str,
        full: bool,
    ) -> String {
        let mut tags = Vec::new();
        let mut list = Vec::new();
        for field in &self.required {
            tags.push(param(field, field.doc.clone()));
            let kind = annotation(&kind(&self.owner, field), false);
            list.push(format!("{kind} {}", word(&field.name)));
        }
        if let (true, Some(options)) = (full, &self.options) {
            let doc = "What can be left out.".to_owned();
            tags.push(("@param options".to_owned(), doc));
            list.push(format!("{options} options"));
        }
        tags.extend_from_slice(errors);
        let start = format!("    public {returns}{name}(");
        let mut head = format!("{start}{})", between(&list, start.len(), "    "));
        if !throws.is_empty() {
            let last = head.rsplit('\n').next().unwrap_or_default().len();
            head += match last + throws.len() + 3 <= WIDTH {
                true => " ",
                false => "\n            ",
            };
            head += throws;
        }
        format!(
            "{}{head} {{\n        {body};\n    }}\n",
            comment("    ", doc, &tags)
        )
    }
}

/// Both forms of a method.
fn forms(
    api: &Api,
    (name, doc, params): (&str, &str, &[Field]),
    returns: &str,
    interrupted: &str,
    (how, reader): (&str, &str),
    members: &mut Vec<String>,
) {
    let arguments = Arguments::new("", &pascal(name), params);
    let errors = [
        (
            "@throws ExchangeException".to_owned(),
            "when the exchange or the library refuses, or the exchange does not answer".to_owned(),
        ),
        (
            "@throws InterruptedException".to_owned(),
            interrupted.to_owned(),
        ),
    ];
    let back = if returns == "void" { "" } else { "return " };
    let method = camel(name);
    for full in [false, true] {
        if !full && arguments.options.is_none() {
            continue;
        }
        let body = match full {
            true => format!(
                "{back}client.{how}(\n                \"{name}\",\n                {},\n                {reader})",
                arguments.sent(api, "")
            ),
            false => format!("{back}{method}({})", arguments.short()),
        };
        members.push(arguments.function(
            doc,
            &format!("{returns} "),
            &method,
            &errors,
            "throws InterruptedException",
            &body,
            full,
        ));
    }
}

fn method(api: &Api, call: &Call, members: &mut Vec<String>) {
    let (how, interrupted) = match call.writes {
        true => (
            "write",
            "when the thread is interrupted before the call is sent. After that the answer is \
             waited for",
        ),
        false => ("read", "when the thread is interrupted"),
    };
    let (returns, reader) = match &call.returns {
        None => ("void".to_owned(), "Json::nothing".to_owned()),
        Some(Answer { kind, nullable }) => (annotation(kind, *nullable), reader(kind)),
    };
    let what = (call.name.as_str(), call.doc.as_str(), &call.params[..]);
    forms(api, what, &returns, interrupted, (how, &reader), members);
}

fn stream(api: &Api, stream: &Stream, members: &mut Vec<String>) {
    let doc = format!("{} Close the subscription to end it.", stream.doc);
    let what = (stream.name.as_str(), doc.as_str(), &stream.params[..]);
    let returns = format!("Subscription<{}>", stream.event);
    let reader = reader(&Kind::Named(stream.event.clone()));
    let interrupted = "when the thread is interrupted";
    let how = ("subscribe", reader.as_str());
    forms(api, what, &returns, interrupted, how, members);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn periods_start_with_their_unit() {
        assert_eq!(constant("15m"), "M15");
        assert_eq!(constant("post_only"), "POST_ONLY");
    }

    #[test]
    fn comments_are_html() {
        let text = comment("", "One `a<b` & two.\n\nThree.", &[]);
        assert_eq!(
            text,
            "/**\n * One {@code a<b} &amp; two.\n *\n * <p>Three.\n */\n"
        );
        let tag = ("@param symbol".to_owned(), "Name.".to_owned());
        assert_eq!(
            comment("", "One.", &[tag]),
            "/**\n * One.\n *\n * @param symbol Name.\n */\n"
        );
    }
}
