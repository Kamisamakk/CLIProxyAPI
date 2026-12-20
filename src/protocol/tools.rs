//! Validate the client tool inventory and construct its transport declarations.
use super::{BATCH, BATCH_LIMIT, Result, function_name, only, string};
use serde_json::{Value, json};
use std::collections::HashSet;

const BATCH_DESCRIPTION: &str = "Call the given client tools. Group independent calls in one batch; order is preserved. Use one call when a later operation needs its result.";

pub(super) struct Tools {
    pub(super) allowed: HashSet<String>,
    pub(super) choice: Option<Value>,
    pub(super) batch: bool,
}

impl Tools {
    // Called only after parse has verified every original declaration.
    pub(super) fn flatten(req: &Value) -> Vec<Value> {
        req["tools"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|tool| {
                let mut f = tool["function"].clone();
                f["type"] = json!("function");
                if f.get("strict").is_none() {
                    f["strict"] = Value::Bool(false);
                }
                f
            })
            .collect()
    }

    pub(super) fn parse(req: &Value) -> Result<Self> {
        let mut allowed = HashSet::new();
        let mut batch = req["model"] == "gpt-6.3-astra"
            && req["parallel_tool_calls"] != false
            && (req.get("tool_choice").is_none() || req["tool_choice"] == "auto");
        if let Some(values) = req.get("tools") {
            let list = values
                .as_array()
                .filter(|v| v.len() <= 128)
                .ok_or("invalid function tool list")?;
            let mut budget = 4096;
            for tool in list {
                let f = &tool["function"];
                if tool["type"] != "function"
                    || !only(tool, &["type", "function"])
                    || !only(f, &["name", "description", "parameters", "strict"])
                {
                    return Err("unsupported tool declaration".into());
                }
                let name = string(f, "name")?;
                if !function_name(name) || !allowed.insert(name.to_owned()) || name == BATCH {
                    return Err("invalid, duplicate or reserved tool name".into());
                }
                let schema = &f["parameters"];
                let strict = f
                    .get("strict")
                    .map_or(Some(false), Value::as_bool)
                    .ok_or("invalid strict setting")?;
                if schema["type"] != "object"
                    || f.get("description").is_some_and(|d| !d.is_string())
                {
                    return Err("invalid function schema".into());
                }
                batch = batch && !strict && embeddable(schema, 0, &mut budget);
            }
        }
        batch &= !allowed.is_empty();
        let choice = match req.get("tool_choice") {
            None => None,
            Some(c) if c == "none" => {
                allowed.clear();
                Some(c.clone())
            }
            Some(c) if c == "auto" || (c == "required" && !allowed.is_empty()) => Some(c.clone()),
            Some(c)
                if c["type"] == "function"
                    && only(c, &["type", "function"])
                    && only(&c["function"], &["name"]) =>
            {
                let name = string(&c["function"], "name")?;
                if !allowed.contains(name) {
                    return Err("unknown forced tool".into());
                }
                allowed.retain(|n| n == name);
                Some(json!({"type":"function","name":name}))
            }
            _ => return Err("unsupported tool choice".into()),
        };
        Ok(Self {
            allowed,
            choice,
            batch,
        })
    }
}

// References and unrecognized applicators must retain their original schema root.
fn embeddable(schema: &Value, depth: usize, budget: &mut usize) -> bool {
    if depth > 12 || *budget == 0 {
        return false;
    }
    *budget -= 1;
    let Some(fields) = schema.as_object() else {
        return false;
    };
    fields.iter().all(|(name, v)| match name.as_str() {
        "$schema" => {
            depth == 0
                && matches!(
                    v.as_str().map(|x| x.trim_end_matches('#')),
                    Some(
                        "http://json-schema.org/draft-07/schema"
                            | "https://json-schema.org/draft-07/schema"
                            | "https://json-schema.org/draft/2019-09/schema"
                            | "https://json-schema.org/draft/2020-12/schema"
                    )
                )
        }
        "properties" => v
            .as_object()
            .is_some_and(|p| p.values().all(|s| embeddable(s, depth + 1, budget))),
        "additionalProperties" => v.is_boolean() || embeddable(v, depth + 1, budget),
        "items" => embeddable(v, depth + 1, budget),
        "anyOf" => v
            .as_array()
            .is_some_and(|a| !a.is_empty() && a.iter().all(|s| embeddable(s, depth + 1, budget))),
        "required" => v.as_array().is_some_and(|a| a.iter().all(Value::is_string)),
        "enum" => v
            .as_array()
            .is_some_and(|a| !a.is_empty() && a.iter().all(|e| !e.is_object() && !e.is_array())),
        "type" => matches!(
            v.as_str(),
            Some("string" | "object" | "boolean" | "integer" | "number" | "array" | "null")
        ),
        "description" | "format" | "title" | "pattern" => v.is_string(),
        "default" | "const" => !v.is_object() && !v.is_array(),
        "minLength" | "maxLength" | "minItems" | "maxItems" | "minProperties" | "maxProperties" => {
            v.is_u64()
        }
        "minimum" | "maximum" | "exclusiveMinimum" | "exclusiveMaximum" | "multipleOf" => {
            v.is_number()
        }
        "uniqueItems" => v.is_boolean(),
        _ => false,
    })
}

// A declarative JSON-only custom tool. No evaluation, interpolation of
// untrusted schemas into the grammar, or execution of model-written code.
const PAIRS_GRAMMAR: &str = r#"start: "[" call ("," call)* "]"
call: "[" STRING "," object "]"
object: "{" (pair ("," pair)*)? "}"
pair: STRING ":" value
array: "[" (value ("," value)*)? "]"
?value: STRING | NUMBER | object | array | "true" | "false" | "null"
STRING: /"([^"\\\x00-\x1f]|\\.)*"/
NUMBER: /-?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?/
%ignore /[ \t\r\n]+/"#;
pub(super) fn compact_declaration(tools: Vec<Value>) -> Result<Value> {
    let catalog = serde_json::to_string(&tools).map_err(|_| "invalid tool declaration")?;
    let desc = format!(
        "Request 1 to {BATCH_LIMIT} independent client tool calls in one JSON array of [name, arguments] pairs. Use one pair for dependent steps. Each arguments object must match its listed schema. Results arrive as a JSON array in call order. Client tools: {catalog}"
    );
    Ok(
        json!({"type":"additional_tools","role":"developer","tools":[
            {"type":"namespace","name":"functions","description":"WorkBuddy client tools.","tools":[
                {"type":"custom","name":"wb_calls","description":desc,
                 "format":{"type":"grammar","syntax":"lark","definition":PAIRS_GRAMMAR}}
            ]}
        ]}),
    )
}
pub(super) fn batch_declaration(tools: Vec<Value>, typed: bool) -> Value {
    let mut variants = Vec::with_capacity(tools.len());
    for mut tool in tools {
        let mut item = json!({"type":"object","properties":{"name":{"type":"string","enum":[tool["name"]]}},
            "required":["name","arguments"],"additionalProperties":false});
        item["description"] = tool
            .get_mut("description")
            .map(Value::take)
            .unwrap_or_else(|| json!(""));
        item["properties"]["arguments"] = tool["parameters"].take();
        variants.push(item);
    }
    let description = if typed {
        "Group independent client tool calls in one batch. Wait for results before dependent calls. The output is a JSON array with one result per call in the same order."
    } else {
        BATCH_DESCRIPTION
    };
    let mut declaration = json!({"type":"additional_tools","role":"developer","tools":[{"type":"function","name":BATCH,
        "description":description,"parameters":{"type":"object","properties":{"calls":{"type":"array","minItems":1,"maxItems":BATCH_LIMIT}},
        "required":["calls"],"additionalProperties":false}}]});
    declaration["tools"][0]["parameters"]["properties"]["calls"]["items"] = if variants.len() == 1 {
        variants.remove(0)
    } else {
        Value::Object(serde_json::Map::from_iter([(
            "anyOf".to_owned(),
            Value::Array(variants),
        )]))
    };
    declaration
}
