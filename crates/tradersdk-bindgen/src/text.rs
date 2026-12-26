//! Names and comments.

/// `order_id` as `OrderId`.
pub fn pascal(name: &str) -> String {
    name.split('_').map(capital).collect()
}

/// `order_id` as `orderId`.
pub fn camel(name: &str) -> String {
    let mut words = name.split('_');
    let first = words.next().unwrap_or_default().to_owned();
    first + &words.map(capital).collect::<String>()
}

/// `OrderId` as `order_id`.
pub fn snake(name: &str) -> String {
    let mut snake = String::new();
    for letter in name.chars() {
        if letter.is_uppercase() && !snake.is_empty() {
            snake.push('_');
        }
        snake.extend(letter.to_lowercase());
    }
    snake
}

fn capital(word: &str) -> String {
    let mut letters = word.chars();
    match letters.next() {
        Some(first) => first.to_uppercase().chain(letters).collect(),
        None => String::new(),
    }
}

/// Break a documentation text into lines of at most `width` characters. An empty
/// line keeps paragraphs apart.
pub fn wrap(doc: &str, width: usize) -> Vec<String> {
    let mut lines = Vec::new();
    for paragraph in doc.split("\n\n") {
        if !lines.is_empty() {
            lines.push(String::new());
        }
        let mut line = String::new();
        for word in paragraph.split_whitespace() {
            if !line.is_empty() && line.chars().count() + 1 + word.chars().count() > width {
                lines.push(std::mem::take(&mut line));
            }
            if !line.is_empty() {
                line.push(' ');
            }
            line.push_str(word);
        }
        lines.push(line);
    }
    lines
}

/// Every line of `text` after `prefix`. An empty line gets no space at its end.
pub fn prefixed(prefix: &str, lines: &[String]) -> String {
    let line = |line: &String| format!("{prefix}{line}").trim_end().to_owned() + "\n";
    lines.iter().map(line).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_change_their_shape() {
        assert_eq!(pascal("client_order_id"), "ClientOrderId");
        assert_eq!(camel("client_order_id"), "clientOrderId");
        assert_eq!(camel("symbol"), "symbol");
        assert_eq!(snake("MarketTradeEvent"), "market_trade_event");
    }

    #[test]
    fn comments_are_wrapped() {
        let lines = wrap("One two\nthree four.\n\nFive.", 9);
        assert_eq!(lines, ["One two", "three", "four.", "", "Five."]);
        assert_eq!(prefixed("# ", &lines[3..]), "#\n# Five.\n");
    }
}
