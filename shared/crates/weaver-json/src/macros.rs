// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::Arc;

use crate::{Map, Value};

/// Build a [`Value`] from JSON written in place. Members keep the order they
/// are written in.
///
/// ```
/// let name = String::from("queue");
/// let value = weaver_json::json!({ "name": name, "rows": [1, null, { "done": true }] });
/// assert_eq!(value.to_string(), r#"{"name":"queue","rows":[1,null,{"done":true}]}"#);
/// ```
///
/// A key is one token: a literal, a constant, or an expression in
/// parentheses. A value is JSON or an expression whose type is [`ToJson`],
/// which is only borrowed. A type of the caller's own goes through
/// [`to_value`](crate::to_value), which can fail.
#[macro_export]
macro_rules! json {
    (null) => { $crate::Value::Null };
    ([]) => { $crate::Value::Array(::std::vec::Vec::new()) };
    ([ $($items:tt)+ ]) => {{
        let mut array = ::std::vec::Vec::new();
        $crate::json_items!(array $($items)+);
        $crate::Value::Array(array)
    }};
    ({}) => { $crate::Value::Object($crate::Map::new()) };
    ({ $($members:tt)+ }) => {{
        let mut object = $crate::Map::new();
        $crate::json_members!(object $($members)+);
        $crate::Value::Object(object)
    }};
    ($value:expr) => { $crate::ToJson::to_json(&$value) };
}

#[doc(hidden)]
#[macro_export]
macro_rules! json_items {
    ($array:ident $(,)?) => {};
    ($array:ident null $(, $($rest:tt)*)?) => {
        $array.push($crate::Value::Null);
        $crate::json_items!($array $($($rest)*)?);
    };
    ($array:ident [ $($inner:tt)* ] $(, $($rest:tt)*)?) => {
        $array.push($crate::json!([ $($inner)* ]));
        $crate::json_items!($array $($($rest)*)?);
    };
    ($array:ident { $($inner:tt)* } $(, $($rest:tt)*)?) => {
        $array.push($crate::json!({ $($inner)* }));
        $crate::json_items!($array $($($rest)*)?);
    };
    ($array:ident $value:expr $(, $($rest:tt)*)?) => {
        $array.push($crate::ToJson::to_json(&$value));
        $crate::json_items!($array $($($rest)*)?);
    };
}

#[doc(hidden)]
#[macro_export]
macro_rules! json_members {
    ($object:ident $(,)?) => {};
    ($object:ident $key:tt : null $(, $($rest:tt)*)?) => {
        $object.insert($key, $crate::Value::Null);
        $crate::json_members!($object $($($rest)*)?);
    };
    ($object:ident $key:tt : [ $($inner:tt)* ] $(, $($rest:tt)*)?) => {
        $object.insert($key, $crate::json!([ $($inner)* ]));
        $crate::json_members!($object $($($rest)*)?);
    };
    ($object:ident $key:tt : { $($inner:tt)* } $(, $($rest:tt)*)?) => {
        $object.insert($key, $crate::json!({ $($inner)* }));
        $crate::json_members!($object $($($rest)*)?);
    };
    ($object:ident $key:tt : $value:expr $(, $($rest:tt)*)?) => {
        $object.insert($key, $crate::ToJson::to_json(&$value));
        $crate::json_members!($object $($($rest)*)?);
    };
}

/// A type every value of which has a JSON form, so that [`json!`] cannot
/// fail.
pub trait ToJson {
    fn to_json(&self) -> Value;
}

macro_rules! copied {
    ($($ty:ty),*) => {
        $(
            impl ToJson for $ty {
                fn to_json(&self) -> Value {
                    (*self).into()
                }
            }
        )*
    };
}

copied!(
    bool, u8, u16, u32, u64, usize, i8, i16, i32, i64, isize, f32, f64
);

macro_rules! cloned {
    ($($ty:ty),*) => {
        $(
            impl ToJson for $ty {
                fn to_json(&self) -> Value {
                    self.clone().into()
                }
            }
        )*
    };
}

cloned!(String, Value, Map);

impl ToJson for str {
    fn to_json(&self) -> Value {
        self.into()
    }
}

macro_rules! pointed {
    ($($ty:ty),*) => {
        $(
            impl<T: ToJson + ?Sized> ToJson for $ty {
                fn to_json(&self) -> Value {
                    (**self).to_json()
                }
            }
        )*
    };
}

pointed!(&T, &mut T, Box<T>, Arc<T>);

impl<T: ToJson + ToOwned + ?Sized> ToJson for Cow<'_, T> {
    fn to_json(&self) -> Value {
        (**self).to_json()
    }
}

impl<T: ToJson> ToJson for Option<T> {
    fn to_json(&self) -> Value {
        self.as_ref().map_or(Value::Null, ToJson::to_json)
    }
}

impl<T: ToJson> ToJson for [T] {
    fn to_json(&self) -> Value {
        Value::Array(self.iter().map(ToJson::to_json).collect())
    }
}

impl<T: ToJson> ToJson for Vec<T> {
    fn to_json(&self) -> Value {
        self.as_slice().to_json()
    }
}

impl<T: ToJson, const N: usize> ToJson for [T; N] {
    fn to_json(&self) -> Value {
        self.as_slice().to_json()
    }
}

impl<K: AsRef<str>, V: ToJson> ToJson for BTreeMap<K, V> {
    fn to_json(&self) -> Value {
        self.iter()
            .map(|(key, value)| (key.as_ref(), value.to_json()))
            .collect::<Map>()
            .into()
    }
}
