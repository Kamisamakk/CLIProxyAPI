//! Strict order-preserving JSON for Chat requests, tool arguments and WS frames.
use std::fmt;

use super::{Checked, INVALID};
use serde::de::{self, Deserialize, Deserializer, MapAccess, SeqAccess, Visitor};
use serde_json::{Map, Value};

// serde_json::Value normally keeps the last duplicate key. Reject ambiguity
// before looking at IDs, selecting a tool, or extracting any argument.
pub(crate) fn parse(raw: &str) -> Checked<Value> {
    serde_json::from_str::<Unique>(raw)
        .map(|v| v.0)
        .map_err(|_| INVALID)
}
// Deserialize the HTTP bytes directly. The same visitor rejects duplicate
// keys and serde_json validates UTF-8 while decoding each string.
pub(crate) fn parse_bytes(raw: &[u8]) -> Checked<Value> {
    serde_json::from_slice::<Unique>(raw)
        .map(|v| v.0)
        .map_err(|_| INVALID)
}
struct Unique(Value);
struct UniqueVisitor;
impl<'de> Deserialize<'de> for Unique {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        d.deserialize_any(UniqueVisitor)
    }
}
impl<'de> Visitor<'de> for UniqueVisitor {
    type Value = Unique;
    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("unambiguous JSON")
    }
    fn visit_unit<E: de::Error>(self) -> Result<Unique, E> {
        Ok(Unique(Value::Null))
    }
    fn visit_bool<E: de::Error>(self, v: bool) -> Result<Unique, E> {
        Ok(Unique(v.into()))
    }
    fn visit_str<E: de::Error>(self, v: &str) -> Result<Unique, E> {
        Ok(Unique(v.into()))
    }
    fn visit_string<E: de::Error>(self, v: String) -> Result<Unique, E> {
        Ok(Unique(v.into()))
    }
    fn visit_i64<E: de::Error>(self, v: i64) -> Result<Unique, E> {
        Ok(Unique(v.into()))
    }
    fn visit_u64<E: de::Error>(self, v: u64) -> Result<Unique, E> {
        Ok(Unique(v.into()))
    }
    fn visit_f64<E: de::Error>(self, v: f64) -> Result<Unique, E> {
        Ok(Unique(v.into()))
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Unique, A::Error> {
        let mut out = Vec::new();
        while let Some(Unique(v)) = seq.next_element()? {
            out.push(v)
        }
        Ok(Unique(Value::Array(out)))
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Unique, A::Error> {
        let mut out = Map::new();
        while let Some(key) = map.next_key::<String>()? {
            let serde_json::map::Entry::Vacant(entry) = out.entry(key) else {
                return Err(de::Error::custom("duplicate key"));
            };
            let Unique(v) = map.next_value()?;
            entry.insert(v);
        }
        Ok(Unique(Value::Object(out)))
    }
}
