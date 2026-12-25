// Every way to read or write JSON with `serde_json` directly is refused.

use serde_json::ser::CompactFormatter;
use serde_json::{Deserializer, Serializer, Value, from_str as read};

macro_rules! written {
    ($value:expr) => {
        serde_json::to_string($value)
    };
}

fn main() {
    let text = "[1]";
    let mut out = Vec::new();

    let _ = serde_json::from_str::<Value>(text);
    let _ = serde_json::from_slice::<Value>(text.as_bytes());
    let _ = serde_json::from_reader::<_, Value>(text.as_bytes());
    let value: Value = read(text).unwrap();

    let _ = serde_json::to_string(&value);
    let _ = serde_json::to_string_pretty(&value);
    let _ = serde_json::to_vec(&value);
    let _ = serde_json::to_vec_pretty(&value);
    let _ = serde_json::to_writer(&mut out, &value);
    let _ = serde_json::to_writer_pretty(&mut out, &value);

    let _ = Serializer::new(&mut out);
    let _ = Serializer::pretty(&mut out);
    let _ = Serializer::with_formatter(&mut out, CompactFormatter);
    let _ = Deserializer::from_str(text);
    let _ = Deserializer::from_slice(text.as_bytes());
    let _ = Deserializer::from_reader(text.as_bytes());

    // As a value, through a module's path, inside another crate's macro, and
    // from a macro of this crate.
    let _ = Some(text).map(serde_json::from_str::<Value>);
    let _ = serde_json::de::from_str::<Value>(text);
    assert!(serde_json::from_str::<Value>(text).is_ok());
    let _ = written!(&value);
}
