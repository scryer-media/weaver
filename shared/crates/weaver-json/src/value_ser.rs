// SPDX-License-Identifier: GPL-3.0-or-later
// Copyright (C) The Weaver authors. Part of Weaver: https://github.com/scryer-media/weaver

use std::fmt::Display;

use serde::Serialize;
use serde::ser::{
    Impossible, SerializeMap, SerializeSeq, SerializeStruct, SerializeStructVariant,
    SerializeTuple, SerializeTupleStruct, SerializeTupleVariant, Serializer,
};

use crate::{ErrorKind, JsonError, Map, Number, Value};

/// The [`Value`] `value` is written as.
pub fn to_value<T: Serialize + ?Sized>(value: &T) -> Result<Value, JsonError> {
    value.serialize(Build)
}

fn unwritable() -> JsonError {
    JsonError::new(ErrorKind::Unwritable)
}

// `{"Variant": content}`.
fn variant(name: &'static str, content: Value) -> Value {
    Value::Object(Map::from_iter([(name, content)]))
}

struct Build;

macro_rules! numbers {
    ($($method:ident: $ty:ty),* $(,)?) => {
        $(
            fn $method(self, value: $ty) -> Result<Value, JsonError> {
                Ok(value.into())
            }
        )*
    };
}

impl Serializer for Build {
    type Ok = Value;
    type Error = JsonError;
    type SerializeSeq = Items;
    type SerializeTuple = Items;
    type SerializeTupleStruct = Items;
    type SerializeTupleVariant = Items;
    type SerializeMap = Members;
    type SerializeStruct = Members;
    type SerializeStructVariant = Members;

    numbers!(
        serialize_bool: bool,
        serialize_i8: i8,
        serialize_i16: i16,
        serialize_i32: i32,
        serialize_i64: i64,
        serialize_u8: u8,
        serialize_u16: u16,
        serialize_u32: u32,
        serialize_u64: u64,
        serialize_f32: f32,
        serialize_f64: f64,
        serialize_str: &str,
    );

    fn serialize_i128(self, value: i128) -> Result<Value, JsonError> {
        u64::try_from(value)
            .map(Number::from)
            .or_else(|_| i64::try_from(value).map(Number::from))
            .map(Value::Number)
            .map_err(|_| unwritable())
    }

    fn serialize_u128(self, value: u128) -> Result<Value, JsonError> {
        u64::try_from(value)
            .map(Value::from)
            .map_err(|_| unwritable())
    }

    fn serialize_char(self, value: char) -> Result<Value, JsonError> {
        Ok(Value::String(value.into()))
    }

    fn serialize_bytes(self, value: &[u8]) -> Result<Value, JsonError> {
        Ok(value.iter().copied().collect())
    }

    fn serialize_unit(self) -> Result<Value, JsonError> {
        Ok(Value::Null)
    }

    fn serialize_none(self) -> Result<Value, JsonError> {
        Ok(Value::Null)
    }

    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Result<Value, JsonError> {
        value.serialize(self)
    }

    fn serialize_unit_struct(self, _: &'static str) -> Result<Value, JsonError> {
        Ok(Value::Null)
    }

    fn serialize_unit_variant(
        self,
        _: &'static str,
        _: u32,
        name: &'static str,
    ) -> Result<Value, JsonError> {
        Ok(name.into())
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        value: &T,
    ) -> Result<Value, JsonError> {
        value.serialize(self)
    }

    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        _: u32,
        name: &'static str,
        value: &T,
    ) -> Result<Value, JsonError> {
        Ok(variant(name, to_value(value)?))
    }

    fn serialize_seq(self, _: Option<usize>) -> Result<Items, JsonError> {
        Ok(Items::default())
    }

    fn serialize_tuple(self, _: usize) -> Result<Items, JsonError> {
        Ok(Items::default())
    }

    fn serialize_tuple_struct(self, _: &'static str, _: usize) -> Result<Items, JsonError> {
        Ok(Items::default())
    }

    fn serialize_tuple_variant(
        self,
        _: &'static str,
        _: u32,
        name: &'static str,
        _: usize,
    ) -> Result<Items, JsonError> {
        Ok(Items {
            variant: Some(name),
            ..Items::default()
        })
    }

    fn serialize_map(self, _: Option<usize>) -> Result<Members, JsonError> {
        Ok(Members::default())
    }

    fn serialize_struct(self, _: &'static str, _: usize) -> Result<Members, JsonError> {
        Ok(Members::default())
    }

    fn serialize_struct_variant(
        self,
        _: &'static str,
        _: u32,
        name: &'static str,
        _: usize,
    ) -> Result<Members, JsonError> {
        Ok(Members {
            variant: Some(name),
            ..Members::default()
        })
    }

    fn collect_str<T: Display + ?Sized>(self, value: &T) -> Result<Value, JsonError> {
        Ok(Value::String(value.to_string()))
    }
}

#[derive(Default)]
struct Items {
    variant: Option<&'static str>,
    items: Vec<Value>,
}

impl Items {
    fn add<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), JsonError> {
        self.items.push(to_value(value)?);
        Ok(())
    }

    fn finish(self) -> Result<Value, JsonError> {
        let array = Value::Array(self.items);
        Ok(match self.variant {
            Some(name) => variant(name, array),
            None => array,
        })
    }
}

macro_rules! items {
    ($($access:ident::$method:ident),* $(,)?) => {
        $(
            impl $access for Items {
                type Ok = Value;
                type Error = JsonError;

                fn $method<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), JsonError> {
                    self.add(value)
                }

                fn end(self) -> Result<Value, JsonError> {
                    self.finish()
                }
            }
        )*
    };
}

items!(
    SerializeSeq::serialize_element,
    SerializeTuple::serialize_element,
    SerializeTupleStruct::serialize_field,
    SerializeTupleVariant::serialize_field,
);

#[derive(Default)]
struct Members {
    variant: Option<&'static str>,
    members: Map,
    key: Option<String>,
}

impl Members {
    fn finish(self) -> Result<Value, JsonError> {
        let object = Value::Object(self.members);
        Ok(match self.variant {
            Some(name) => variant(name, object),
            None => object,
        })
    }
}

impl SerializeMap for Members {
    type Ok = Value;
    type Error = JsonError;

    fn serialize_key<T: Serialize + ?Sized>(&mut self, key: &T) -> Result<(), JsonError> {
        self.key = Some(key.serialize(Key)?);
        Ok(())
    }

    fn serialize_value<T: Serialize + ?Sized>(&mut self, value: &T) -> Result<(), JsonError> {
        let key = self.key.take().ok_or_else(unwritable)?;
        self.members.insert(key, to_value(value)?);
        Ok(())
    }

    fn end(self) -> Result<Value, JsonError> {
        self.finish()
    }
}

macro_rules! members {
    ($($access:ident),*) => {
        $(
            impl $access for Members {
                type Ok = Value;
                type Error = JsonError;

                fn serialize_field<T: Serialize + ?Sized>(
                    &mut self,
                    key: &'static str,
                    value: &T,
                ) -> Result<(), JsonError> {
                    self.members.insert(key, to_value(value)?);
                    Ok(())
                }

                fn end(self) -> Result<Value, JsonError> {
                    self.finish()
                }
            }
        )*
    };
}

members!(SerializeStruct, SerializeStructVariant);

// A map's key as the text JSON names it by: a string, a whole number, a
// bool, a finite float or a variant with no content.
struct Key;

type NoKey = Impossible<String, JsonError>;

macro_rules! text_keys {
    ($($method:ident: $ty:ty),* $(,)?) => {
        $(
            fn $method(self, value: $ty) -> Result<String, JsonError> {
                Ok(value.to_string())
            }
        )*
    };
}

impl Serializer for Key {
    type Ok = String;
    type Error = JsonError;
    type SerializeSeq = NoKey;
    type SerializeTuple = NoKey;
    type SerializeTupleStruct = NoKey;
    type SerializeTupleVariant = NoKey;
    type SerializeMap = NoKey;
    type SerializeStruct = NoKey;
    type SerializeStructVariant = NoKey;

    text_keys!(
        serialize_bool: bool,
        serialize_i8: i8,
        serialize_i16: i16,
        serialize_i32: i32,
        serialize_i64: i64,
        serialize_i128: i128,
        serialize_u8: u8,
        serialize_u16: u16,
        serialize_u32: u32,
        serialize_u64: u64,
        serialize_u128: u128,
        serialize_char: char,
        serialize_str: &str,
    );

    fn serialize_f32(self, value: f32) -> Result<String, JsonError> {
        if value.is_finite() {
            crate::to_string(&value)
        } else {
            Err(unwritable())
        }
    }

    fn serialize_f64(self, value: f64) -> Result<String, JsonError> {
        if value.is_finite() {
            crate::to_string(&value)
        } else {
            Err(unwritable())
        }
    }

    fn serialize_unit_variant(
        self,
        _: &'static str,
        _: u32,
        name: &'static str,
    ) -> Result<String, JsonError> {
        Ok(name.to_owned())
    }

    fn serialize_newtype_struct<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        value: &T,
    ) -> Result<String, JsonError> {
        value.serialize(self)
    }

    fn collect_str<T: Display + ?Sized>(self, value: &T) -> Result<String, JsonError> {
        Ok(value.to_string())
    }

    fn serialize_some<T: Serialize + ?Sized>(self, value: &T) -> Result<String, JsonError> {
        value.serialize(self)
    }

    fn serialize_bytes(self, _: &[u8]) -> Result<String, JsonError> {
        Err(unwritable())
    }

    fn serialize_unit(self) -> Result<String, JsonError> {
        Err(unwritable())
    }

    fn serialize_none(self) -> Result<String, JsonError> {
        Err(unwritable())
    }

    fn serialize_unit_struct(self, _: &'static str) -> Result<String, JsonError> {
        Err(unwritable())
    }

    fn serialize_newtype_variant<T: Serialize + ?Sized>(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: &T,
    ) -> Result<String, JsonError> {
        Err(unwritable())
    }

    fn serialize_seq(self, _: Option<usize>) -> Result<NoKey, JsonError> {
        Err(unwritable())
    }

    fn serialize_tuple(self, _: usize) -> Result<NoKey, JsonError> {
        Err(unwritable())
    }

    fn serialize_tuple_struct(self, _: &'static str, _: usize) -> Result<NoKey, JsonError> {
        Err(unwritable())
    }

    fn serialize_tuple_variant(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: usize,
    ) -> Result<NoKey, JsonError> {
        Err(unwritable())
    }

    fn serialize_map(self, _: Option<usize>) -> Result<NoKey, JsonError> {
        Err(unwritable())
    }

    fn serialize_struct(self, _: &'static str, _: usize) -> Result<NoKey, JsonError> {
        Err(unwritable())
    }

    fn serialize_struct_variant(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: usize,
    ) -> Result<NoKey, JsonError> {
        Err(unwritable())
    }
}
