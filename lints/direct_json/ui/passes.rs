// What reads and writes no JSON text passes, and so does a namesake.

use serde_json::{Map, Number, Value, json};

struct Serializer;

impl Serializer {
    fn new() -> Self {
        Self
    }
}

fn from_str(text: &str) -> usize {
    text.len()
}

fn main() {
    let value = json!({ "list": [1, 2], "name": "one" });
    let _ = serde_json::to_value([1, 2]);
    let _ = serde_json::from_value::<Map<String, Value>>(value.clone());
    let _ = Some(value.clone()).map(serde_json::from_value::<Value>);
    let _ = value.get("list").and_then(Value::as_array);
    let _ = value.to_string();
    let _ = Number::from(1);

    let _ = Serializer::new();
    let _ = from_str("[1]");
}
