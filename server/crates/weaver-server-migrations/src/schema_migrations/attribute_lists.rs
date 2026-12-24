// SPDX-License-Identifier: GPL-3.0-or-later

// An attribute list as the JSON columns held it, read as the old filter
// table's migration read it: every element that is a pair of two strings is
// kept, in order, and any other element is passed over. Text that is not a
// JSON list at all gives None.
pub fn readable_pairs(text: &str) -> Option<Vec<(String, String)>> {
    let weaver_json::Value::Array(elements) = weaver_json::from_str(text).ok()? else {
        return None;
    };
    Some(
        elements
            .into_iter()
            .filter_map(|element| match element {
                weaver_json::Value::Array(pair) => {
                    match <[weaver_json::Value; 2]>::try_from(pair) {
                        Ok(
                            [
                                weaver_json::Value::String(key),
                                weaver_json::Value::String(value),
                            ],
                        ) => Some((key, value)),
                        _ => None,
                    }
                }
                _ => None,
            })
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use super::readable_pairs;

    #[test]
    fn a_list_keeps_its_readable_pairs() {
        let pairs = |list: &[(&str, &str)]| -> Vec<(String, String)> {
            list.iter()
                .map(|(key, value)| (key.to_string(), value.to_string()))
                .collect()
        };
        assert_eq!(
            readable_pairs(
                r#"[["a","1"],["broken"],["a","1"],[1,"x"],"y",["b","2","3"],["c","3"]]"#
            ),
            Some(pairs(&[("a", "1"), ("a", "1"), ("c", "3")]))
        );
        assert_eq!(readable_pairs("[]"), Some(Vec::new()));
        assert_eq!(readable_pairs("not json"), None);
        assert_eq!(readable_pairs(r#"{"a":"1"}"#), None);
        assert_eq!(readable_pairs(r#"[["a","1"]"#), None);
    }
}
