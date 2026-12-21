//! The SDK's types against `schemas/openapi.json` and `schemas/socket.schema.json`.
//!
//! For every operation the client calls: the method, path, query parameters and body
//! schemas exist in the contract; an example built from each response schema (every
//! optional field filled in, every union variant tried) decodes into the SDK type and
//! encodes back to the same JSON; and what the SDK sends validates against the request
//! schema, with no field the schema doesn't name. String enums must know every value
//! the contract lists.

use cortadis::realtime::{ClientFrame, SendFrame, ServerFrame, UpdateFrame};
use cortadis::*;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use std::collections::HashMap;
use std::path::PathBuf;

fn load(name: &str) -> Value {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("schemas")
        .join(name);
    serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap()
}

/// A schema document plus the union variants to pick while generating examples.
struct Doc {
    root: Value,
    prefix: &'static str,
    /// Schema name of a discriminated union -> the tag to generate.
    choose: HashMap<String, String>,
}

impl Doc {
    fn openapi() -> Self {
        Self {
            root: load("openapi.json"),
            prefix: "#/components/schemas/",
            choose: HashMap::new(),
        }
    }

    fn socket() -> Self {
        Self {
            root: load("socket.schema.json"),
            prefix: "#/$defs/",
            choose: HashMap::new(),
        }
    }

    fn schema(&self, name: &str) -> Value {
        self.resolve(&format!("{}{name}", self.prefix)).clone()
    }

    fn resolve(&self, r: &str) -> &Value {
        let mut at = &self.root;
        for part in r.trim_start_matches("#/").split('/') {
            at = at
                .get(part)
                .unwrap_or_else(|| panic!("no {r} in the schema"));
        }
        at
    }

    fn name_of(r: &str) -> &str {
        r.rsplit('/').next().unwrap()
    }

    /// Every tag of the union `name`.
    fn tags(&self, name: &str) -> Vec<String> {
        let s = self.schema(name);
        let mut tags: Vec<String> = s["discriminator"]["mapping"]
            .as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect();
        tags.sort();
        tags
    }

    // -- examples -----------------------------------------------------------------------

    fn example(&self, schema: &Value, name: Option<&str>) -> Value {
        if let Some(r) = schema.get("$ref").and_then(Value::as_str) {
            let mut base = self.example(self.resolve(r), Some(Self::name_of(r)));
            if let (Some(o), Some(props)) = (
                base.as_object_mut(),
                schema.get("properties").and_then(Value::as_object),
            ) {
                for (k, p) in props {
                    o.insert(k.clone(), self.example(p, None));
                }
            }
            return base;
        }
        if let Some(c) = schema.get("const") {
            return c.clone();
        }
        if let Some(e) = schema.get("enum") {
            return e[0].clone();
        }
        if let Some(any) = schema.get("anyOf").and_then(Value::as_array) {
            let pick = any
                .iter()
                .find(|s| s.get("type") != Some(&json!("null")))
                .unwrap();
            return self.example(pick, None);
        }
        let mut out = match first_type(schema).as_deref() {
            Some("object") | None if schema.get("properties").is_some() => {
                let mut map = Map::new();
                for (k, p) in schema["properties"].as_object().unwrap() {
                    map.insert(k.clone(), self.example(p, None));
                }
                Value::Object(map)
            }
            Some("object") => match schema.get("additionalProperties") {
                Some(extra) if extra.is_object() => json!({ "k": self.example(extra, None) }),
                _ => json!({}),
            },
            Some("array") => json!([self.example(&schema["items"], None)]),
            Some("string") => match (schema.get("pattern"), schema.get("format")) {
                (Some(p), _) => json!(id_for(p.as_str().unwrap())),
                (_, Some(f)) if f == "date-time" => json!("2026-12-01T09:00:00Z"),
                _ => json!("x"),
            },
            Some("integer") => json!(
                schema
                    .get("minimum")
                    .and_then(Value::as_i64)
                    .unwrap_or(0)
                    .max(1)
            ),
            Some("number") => json!(1.5),
            Some("boolean") => json!(true),
            _ => json!({}),
        };
        // A tagged union: add the chosen variant's fields.
        if let Some(one_of) = schema.get("oneOf").and_then(Value::as_array) {
            let mapping = &schema["discriminator"]["mapping"];
            let branch = match name.and_then(|n| self.choose.get(n)) {
                Some(tag) => mapping[tag.as_str()].as_str().unwrap().to_owned(),
                None => one_of[0]["$ref"].as_str().unwrap().to_owned(),
            };
            let variant = self.example(self.resolve(&branch), None);
            match (&mut out, variant) {
                (Value::Object(o), Value::Object(v)) => o.extend(v),
                (o, v) => *o = v,
            }
        }
        out
    }

    // -- validation ---------------------------------------------------------------------

    /// Check `v` against `schema`. Strict: an object may carry only named properties.
    fn validate(&self, v: &Value, schema: &Value, path: &str) -> Result<(), String> {
        if let Some(r) = schema.get("$ref").and_then(Value::as_str)
            && !v.is_object()
        {
            return self.validate(v, self.resolve(r), path);
        }
        if let Some(c) = schema.get("const")
            && c != v
        {
            return Err(format!("{path}: {v} is not {c}"));
        }
        if let Some(e) = schema.get("enum").and_then(Value::as_array)
            && !e.contains(v)
        {
            return Err(format!("{path}: {v} is not one of {e:?}"));
        }
        if let Some(any) = schema.get("anyOf").and_then(Value::as_array) {
            let errors: Vec<String> = any
                .iter()
                .filter_map(|s| self.validate(v, s, path).err())
                .collect();
            if errors.len() == any.len() {
                return Err(format!("{path}: matches no anyOf branch: {errors:?}"));
            }
        }
        if let Some(types) = types(schema)
            && !types.iter().any(|t| is_type(v, t))
        {
            return Err(format!("{path}: {v} is not {types:?}"));
        }
        if let (Some(p), Some(s)) = (schema.get("pattern").and_then(Value::as_str), v.as_str())
            && !matches_id(p, s)
        {
            return Err(format!("{path}: {s:?} doesn't match {p}"));
        }
        if let Some(items) = schema.get("items")
            && let Some(arr) = v.as_array()
        {
            for (i, item) in arr.iter().enumerate() {
                self.validate(item, items, &format!("{path}[{i}]"))?;
            }
        }
        let Some(obj) = v.as_object() else {
            return Ok(());
        };
        let (mut props, mut required, mut extra) = (Map::new(), Vec::new(), None);
        self.collect(schema, obj, path, &mut props, &mut required, &mut extra)?;
        for r in &required {
            if !obj.contains_key(r.as_str().unwrap()) {
                return Err(format!("{path}: missing required {r}"));
            }
        }
        for (k, val) in obj {
            match (props.get(k), &extra) {
                (Some(p), _) => self.validate(val, p, &format!("{path}.{k}"))?,
                (None, Some(e)) if e.is_object() => {
                    self.validate(val, e, &format!("{path}.{k}"))?
                }
                (None, None) if props.is_empty() => {}
                (None, _) => return Err(format!("{path}: {k:?} is not in the schema")),
            }
        }
        Ok(())
    }

    /// The properties an object may have: its own, its `$ref`'s, and its union
    /// variant's, picked by the discriminator.
    fn collect(
        &self,
        schema: &Value,
        obj: &Map<String, Value>,
        path: &str,
        props: &mut Map<String, Value>,
        required: &mut Vec<Value>,
        extra: &mut Option<Value>,
    ) -> Result<(), String> {
        if let Some(r) = schema.get("$ref").and_then(Value::as_str) {
            self.collect(self.resolve(r), obj, path, props, required, extra)?;
        }
        if let Some(p) = schema.get("properties").and_then(Value::as_object) {
            props.extend(p.clone());
        }
        if let Some(r) = schema.get("required").and_then(Value::as_array) {
            required.extend(r.iter().cloned());
        }
        if let Some(e) = schema.get("additionalProperties") {
            *extra = Some(e.clone());
        }
        if schema.get("oneOf").is_some() {
            let tag_key = schema["discriminator"]["propertyName"].as_str().unwrap();
            let tag = obj
                .get(tag_key)
                .and_then(Value::as_str)
                .ok_or(format!("{path}: no {tag_key}"))?;
            let branch = schema["discriminator"]["mapping"][tag]
                .as_str()
                .ok_or(format!("{path}: unknown {tag_key} {tag:?}"))?;
            self.collect(self.resolve(branch), obj, path, props, required, extra)?;
        }
        Ok(())
    }

    fn check<T: Serialize>(&self, name: &str, value: &T) {
        let v = serde_json::to_value(value).unwrap();
        if let Err(e) = self.validate(&v, &self.schema(name), name) {
            panic!("{name}: {e}\n{v:#}");
        }
    }
}

fn types(schema: &Value) -> Option<Vec<String>> {
    match schema.get("type")? {
        Value::String(s) => Some(vec![s.clone()]),
        Value::Array(a) => Some(a.iter().map(|t| t.as_str().unwrap().to_owned()).collect()),
        _ => None,
    }
}

fn first_type(schema: &Value) -> Option<String> {
    types(schema)?.into_iter().find(|t| t != "null")
}

fn is_type(v: &Value, t: &str) -> bool {
    match t {
        "null" => v.is_null(),
        "object" => v.is_object(),
        "array" => v.is_array(),
        "string" => v.is_string(),
        "integer" => v.is_i64() || v.is_u64(),
        "number" => v.is_number(),
        "boolean" => v.is_boolean(),
        _ => false,
    }
}

/// The ID patterns are all `^prefix_[Crockford]{26}$` or `^(a|b)_...`.
fn prefixes(pattern: &str) -> Vec<String> {
    let head = pattern.trim_start_matches('^').split('[').next().unwrap();
    let head = head.trim_end_matches('_');
    head.trim_start_matches('(')
        .trim_end_matches(')')
        .split('|')
        .map(|p| format!("{p}_"))
        .collect()
}

fn id_for(pattern: &str) -> String {
    format!("{}01JF3Z8Q4C0000000000000000", prefixes(pattern)[0])
}

fn matches_id(pattern: &str, s: &str) -> bool {
    prefixes(pattern).iter().any(|p| {
        s.strip_prefix(p.as_str()).is_some_and(|rest| {
            rest.len() == 26
                && rest
                    .chars()
                    .all(|c| "0123456789ABCDEFGHJKMNPQRSTVWXYZ".contains(c))
        })
    })
}

/// Decode an example of `name` into `T`, and encode it back to the same JSON.
fn round_trip<T: Serialize + DeserializeOwned>(doc: &Doc, name: &str) -> T {
    let example = doc.example(&doc.schema(name), Some(name));
    let typed: T = serde_json::from_value(example.clone())
        .unwrap_or_else(|e| panic!("{name} doesn't decode: {e}\n{example:#}"));
    let back = serde_json::to_value(&typed).unwrap();
    assert_eq!(back, example, "{name} doesn't round-trip");
    doc.check(name, &typed);
    typed
}

// ---------------------------------------------------------------------------------------
// Operations

struct Op {
    method: &'static str,
    path: &'static str,
    query: &'static [&'static str],
    headers: &'static [&'static str],
    body: Option<&'static str>,
    /// The 2xx response schema, or `None` for 204.
    response: Option<&'static str>,
}

const OPS: &[Op] = &[
    Op {
        method: "get",
        path: "/v1/rooms",
        query: &[],
        headers: &[],
        body: None,
        response: Some("RoomList"),
    },
    Op {
        method: "get",
        path: "/v1/rooms/{id}/messages",
        query: &["after", "before", "limit"],
        headers: &[],
        body: None,
        response: Some("MessageList"),
    },
    Op {
        method: "post",
        path: "/v1/rooms/{id}/messages",
        query: &[],
        headers: &["Idempotency-Key"],
        body: Some("MessageDraft"),
        response: Some("Accepted"),
    },
    Op {
        method: "post",
        path: "/v1/rooms/{id}/typing",
        query: &[],
        headers: &[],
        body: Some("TypingBody"),
        response: None,
    },
    Op {
        method: "post",
        path: "/v1/messages/{id}/actions",
        query: &[],
        headers: &["Idempotency-Key"],
        body: Some("Action"),
        response: Some("Accepted"),
    },
    Op {
        method: "get",
        path: "/v1/requests",
        query: &["status", "direction", "room"],
        headers: &[],
        body: None,
        response: Some("RequestList"),
    },
    Op {
        method: "post",
        path: "/v1/requests/{id}",
        query: &[],
        headers: &[],
        body: Some("UpdateRequest"),
        response: Some("RequestView"),
    },
    Op {
        method: "get",
        path: "/v1/agents/{id}/letters",
        query: &["limit", "before", "before_id"],
        headers: &[],
        body: None,
        response: Some("LetterList"),
    },
    Op {
        method: "post",
        path: "/v1/agents/{id}/letters/{letter_id}/reply",
        query: &[],
        headers: &["Idempotency-Key"],
        body: Some("SendLetter"),
        response: Some("LetterSent"),
    },
    Op {
        method: "post",
        path: "/v1/agents/{id}/letters/{letter_id}/read",
        query: &[],
        headers: &[],
        body: None,
        response: None,
    },
    Op {
        method: "post",
        path: "/v1/agents/{id}/letters/{letter_id}/archive",
        query: &[],
        headers: &[],
        body: None,
        response: None,
    },
    Op {
        method: "get",
        path: "/v1/agents/{id}/memories",
        query: &["q", "limit"],
        headers: &[],
        body: None,
        response: Some("MemoryList"),
    },
    Op {
        method: "post",
        path: "/v1/rooms/{id}/facts",
        query: &[],
        headers: &[],
        body: Some("CreateFact"),
        response: Some("FactView"),
    },
    Op {
        method: "patch",
        path: "/v1/facts/{id}",
        query: &[],
        headers: &[],
        body: Some("UpdateFact"),
        response: Some("FactView"),
    },
    // Streaming.
    Op {
        method: "post",
        path: "/v1/rooms/{id}/messages",
        query: &["streaming"],
        headers: &["Idempotency-Key"],
        body: Some("MessageDraft"),
        response: Some("Accepted"),
    },
    Op {
        method: "patch",
        path: "/v1/messages/{id}",
        query: &[],
        headers: &[],
        body: Some("UpdateMessage"),
        response: Some("MessageUpdated"),
    },
    // The agent and its tokens.
    Op {
        method: "get",
        path: "/v1/agents/me",
        query: &[],
        headers: &[],
        body: None,
        response: Some("AgentSelf"),
    },
    Op {
        method: "get",
        path: "/v1/agents/{id}/tokens",
        query: &[],
        headers: &[],
        body: None,
        response: Some("TokenList"),
    },
    Op {
        method: "post",
        path: "/v1/agents/{id}/tokens",
        query: &[],
        headers: &[],
        body: Some("IssueToken"),
        response: Some("IssuedToken"),
    },
    Op {
        method: "post",
        path: "/v1/agents/{id}/tokens/{token_id}/rotate",
        query: &[],
        headers: &[],
        body: Some("RotateToken"),
        response: Some("RotatedToken"),
    },
    Op {
        method: "delete",
        path: "/v1/agents/{id}/tokens/{token_id}",
        query: &[],
        headers: &[],
        body: None,
        response: None,
    },
    // The owner client.
    Op {
        method: "get",
        path: "/v1/agents",
        query: &[],
        headers: &[],
        body: None,
        response: Some("AgentList"),
    },
    Op {
        method: "post",
        path: "/v1/agents",
        query: &[],
        headers: &[],
        body: Some("CreateAgent"),
        response: Some("AgentView"),
    },
    Op {
        method: "get",
        path: "/v1/agents/{id}",
        query: &[],
        headers: &[],
        body: None,
        response: Some("AgentView"),
    },
    Op {
        method: "get",
        path: "/v1/agents/{id}/apps",
        query: &[],
        headers: &[],
        body: None,
        response: Some("AgentAppList"),
    },
    Op {
        method: "delete",
        path: "/v1/agents/{id}/apps/{app_id}",
        query: &[],
        headers: &[],
        body: None,
        response: None,
    },
    Op {
        method: "get",
        path: "/v1/keys",
        query: &[],
        headers: &[],
        body: None,
        response: Some("KeyList"),
    },
    Op {
        method: "post",
        path: "/v1/keys",
        query: &[],
        headers: &[],
        body: Some("CreateKey"),
        response: Some("CreatedKey"),
    },
    Op {
        method: "delete",
        path: "/v1/keys/{id}",
        query: &[],
        headers: &[],
        body: None,
        response: None,
    },
    Op {
        method: "get",
        path: "/v1/apps",
        query: &[],
        headers: &[],
        body: None,
        response: Some("AppList"),
    },
    Op {
        method: "post",
        path: "/v1/apps",
        query: &[],
        headers: &[],
        body: Some("CreateApp"),
        response: Some("AppCreated"),
    },
    Op {
        method: "get",
        path: "/v1/apps/{id}",
        query: &[],
        headers: &[],
        body: None,
        response: Some("AppView"),
    },
    Op {
        method: "patch",
        path: "/v1/apps/{id}",
        query: &[],
        headers: &[],
        body: Some("UpdateApp"),
        response: Some("AppView"),
    },
    Op {
        method: "delete",
        path: "/v1/apps/{id}",
        query: &[],
        headers: &[],
        body: None,
        response: None,
    },
    Op {
        method: "post",
        path: "/v1/apps/{id}/secret",
        query: &[],
        headers: &[],
        body: None,
        response: Some("AppCreated"),
    },
];

fn schema_name(v: &Value) -> Option<&str> {
    v["content"]["application/json"]["schema"]["$ref"]
        .as_str()
        .map(Doc::name_of)
}

#[test]
fn every_operation_the_client_calls_is_in_the_contract() {
    let doc = Doc::openapi();
    for op in OPS {
        let o = &doc.root["paths"][op.path][op.method];
        assert!(
            o.is_object(),
            "{} {} is not in openapi.json",
            op.method,
            op.path
        );
        let params: Vec<(&str, &str)> = o["parameters"]
            .as_array()
            .map(|ps| {
                ps.iter()
                    .map(|p| (p["in"].as_str().unwrap(), p["name"].as_str().unwrap()))
                    .collect()
            })
            .unwrap_or_default();
        for q in op.query {
            assert!(
                params.contains(&("query", q)),
                "{} {}: no query {q}",
                op.method,
                op.path
            );
        }
        for h in op.headers {
            assert!(
                params.contains(&("header", h)),
                "{} {}: no header {h}",
                op.method,
                op.path
            );
        }
        assert_eq!(
            o.get("requestBody").and_then(schema_name),
            op.body,
            "{} {} body",
            op.method,
            op.path
        );
        let ok = o["responses"]
            .as_object()
            .unwrap()
            .iter()
            .find(|(code, _)| code.starts_with('2'))
            .map(|(_, r)| schema_name(r))
            .unwrap();
        assert_eq!(ok, op.response, "{} {} response", op.method, op.path);
        assert_eq!(
            schema_name(&o["responses"]["default"]),
            Some("Error"),
            "{} {} errors",
            op.method,
            op.path
        );
    }
}

// Wrappers for list responses whose Rust types are internal to the client.
#[derive(Serialize, Deserialize)]
struct RoomList {
    rooms: Vec<Room>,
}
#[derive(Serialize, Deserialize)]
struct MessageList {
    messages: Vec<Message>,
}
#[derive(Serialize, Deserialize)]
struct RequestList {
    requests: Vec<Request>,
}
#[derive(Serialize, Deserialize)]
struct MemoryList {
    memories: Vec<Memory>,
}
#[derive(Serialize, Deserialize)]
struct TokenList {
    tokens: Vec<AgentToken>,
}
#[derive(Serialize, Deserialize)]
struct AgentList {
    agents: Vec<AgentInfo>,
}
#[derive(Serialize, Deserialize)]
struct AgentAppList {
    apps: Vec<AgentApp>,
}
#[derive(Serialize, Deserialize)]
struct KeyList {
    keys: Vec<ApiKey>,
}
#[derive(Serialize, Deserialize)]
struct AppList {
    apps: Vec<App>,
}

#[test]
fn responses_decode_and_round_trip() {
    let doc = Doc::openapi();
    round_trip::<RoomList>(&doc, "RoomList");
    round_trip::<RequestList>(&doc, "RequestList");
    round_trip::<Request>(&doc, "RequestView");
    round_trip::<LetterPage>(&doc, "LetterList");
    round_trip::<LetterSent>(&doc, "LetterSent");
    round_trip::<MemoryList>(&doc, "MemoryList");
    round_trip::<Fact>(&doc, "FactView");
    round_trip::<Accepted>(&doc, "Accepted");
    round_trip::<ErrorBody>(&doc, "Error");
    round_trip::<MessageUpdated>(&doc, "MessageUpdated");
    round_trip::<AgentSelf>(&doc, "AgentSelf");
    round_trip::<TokenList>(&doc, "TokenList");
    round_trip::<IssuedToken>(&doc, "IssuedToken");
    round_trip::<RotatedToken>(&doc, "RotatedToken");
    round_trip::<AgentList>(&doc, "AgentList");
    round_trip::<AgentInfo>(&doc, "AgentView");
    round_trip::<AgentAppList>(&doc, "AgentAppList");
    round_trip::<KeyList>(&doc, "KeyList");
    round_trip::<CreatedKey>(&doc, "CreatedKey");
    round_trip::<AppList>(&doc, "AppList");
    round_trip::<App>(&doc, "AppView");
    round_trip::<AppCreated>(&doc, "AppCreated");

    // Both owner kinds.
    let mut doc = Doc::openapi();
    for tag in doc.tags("Owner") {
        doc.choose.insert("Owner".into(), tag.clone());
        let key: ApiKey = round_trip(&doc, "ApiKeyView");
        assert!(!matches!(key.owner, Owner::Unknown(_)), "{tag}");
    }
}

/// Every message type, and every block kind, decodes to a known `MessageBody`.
fn every_envelope(doc: &mut Doc, name: &str) {
    let mut seen = 0;
    for tag in doc.tags(name) {
        let blocks = if tag == "block" {
            doc.tags("Block")
        } else {
            vec![String::new()]
        };
        for block in blocks {
            doc.choose.insert(name.into(), tag.clone());
            doc.choose.insert("Block".into(), block.clone());
            let m: Message = round_trip(doc, name);
            assert!(
                !matches!(m.body, MessageBody::Unknown(_)),
                "{tag}/{block} decoded as Unknown"
            );
            seen += 1;
        }
    }
    assert_eq!(
        seen,
        3 + doc.tags("Block").len(),
        "every type and block was tried"
    );
}

#[test]
fn envelopes_decode_every_type_and_block() {
    every_envelope(&mut Doc::openapi(), "Envelope");
    every_envelope(&mut Doc::socket(), "Envelope");

    let doc = Doc::openapi();
    let mut list = doc.example(&doc.schema("MessageList"), None);
    list["messages"][0]["trust"] = json!("untrusted");
    let list: MessageList = serde_json::from_value(list).unwrap();
    assert_eq!(list.messages[0].trust, Trust::Untrusted);
    assert!(!list.messages[0].is_connected());
}

#[test]
fn request_bodies_match_the_contract() {
    let doc = Doc::openapi();
    let room = RoomId::new();
    doc.check(
        "UpdateRequest",
        &UpdateRequest {
            status: RequestStatus::Done,
            note: Some("shipped".into()),
        },
    );
    doc.check(
        "UpdateRequest",
        &UpdateRequest {
            status: RequestStatus::Accepted,
            note: None,
        },
    );
    doc.check(
        "CreateFact",
        &CreateFact::new(FactKind::Decision, "ship friday"),
    );
    doc.check(
        "CreateFact",
        &CreateFact {
            kind: FactKind::Pin,
            text: None,
            title: Some("t".into()),
            subject: Some("@ada".into()),
            url: Some("https://x".into()),
        },
    );
    doc.check(
        "UpdateFact",
        &UpdateFact {
            text: Some("x".into()),
            status: Some(FactStatus::Resolved),
            confirmed: Some(true),
        },
    );
    doc.check("UpdateFact", &UpdateFact::default());
    doc.check(
        "SendLetter",
        &SendLetter {
            text: "hi".into(),
            to: None,
        },
    );
    doc.check(
        "SendLetter",
        &SendLetter {
            text: "hi".into(),
            to: Some("a@b.c".into()),
        },
    );
    doc.check(
        "TypingBody",
        &TypingBody {
            text: Some("Reading".into()),
        },
    );
    doc.check("TypingBody", &TypingBody::default());
    doc.check(
        "Action",
        &Action::Vote {
            option_id: "a".into(),
        },
    );
    doc.check("Action", &Action::Approve);
    let mut draft = text("hello");
    draft.correlation_id = Some(MessageId::new());
    draft.client_id = Some("c1".into());
    doc.check("MessageDraft", &draft);
    let _ = room;

    for patch in [
        UpdateMessage {
            text: None,
            append: Some(" more".into()),
            done: false,
        },
        UpdateMessage {
            text: Some("all".into()),
            append: None,
            done: true,
        },
        UpdateMessage::default(),
    ] {
        doc.check("UpdateMessage", &patch);
    }
    doc.check("IssueToken", &IssueToken::default());
    doc.check(
        "IssueToken",
        &IssueToken {
            label: Some("prod".into()),
            scopes: Some(vec!["send".into()]),
            expires_in_days: Some(30),
        },
    );
    doc.check("RotateToken", &RotateToken::default());
    doc.check(
        "RotateToken",
        &RotateToken {
            grace_seconds: Some(3600),
            expires_in_days: Some(90),
        },
    );
    doc.check("CreateAgent", &CreateAgent::new("triage"));
    doc.check(
        "CreateKey",
        &CreateKey {
            name: "ci".into(),
            scopes: vec![KeyScope::AgentsRead, KeyScope::TokensMint],
            expires_in_days: Some(30),
            org_id: Some(OrgId::new()),
        },
    );
    doc.check(
        "CreateApp",
        &CreateApp {
            name: "CI".into(),
            redirect_uris: vec!["https://ci.test/cb".into()],
            allowed_scopes: vec!["send".into(), format!("room:{}", RoomId::new())],
            confidential: true,
            org_id: None,
        },
    );
    doc.check("UpdateApp", &UpdateApp::default());
    doc.check(
        "UpdateApp",
        &UpdateApp {
            name: Some("CI 2".into()),
            redirect_uris: Some(vec![]),
            allowed_scopes: Some(vec!["read".into()]),
        },
    );
}

fn text(t: &str) -> MessageDraft {
    serde_json::from_value(json!({ "type": "text", "body": { "text": t } })).unwrap()
}

// ---------------------------------------------------------------------------------------
// Socket

#[test]
fn every_server_frame_decodes() {
    let mut doc = Doc::socket();
    for op in doc.tags("ServerFrame") {
        doc.choose.insert("ServerFrame".into(), op.clone());
        let example = doc.example(&doc.schema("ServerFrame"), Some("ServerFrame"));
        let frame: ServerFrame = serde_json::from_value(example.clone())
            .unwrap_or_else(|e| panic!("{op} doesn't decode: {e}\n{example:#}"));
        assert!(
            !matches!(frame, ServerFrame::Unknown(_)),
            "{op} decoded as Unknown"
        );
    }
}

#[test]
fn client_frames_match_the_contract() {
    let doc = Doc::socket();
    let room = RoomId::new();
    let mut draft = text("hi");
    draft.client_id = Some("c1".into());
    for frame in [
        ClientFrame::Subscribe {
            room: room.clone(),
            after: Some(3),
        },
        ClientFrame::Subscribe {
            room: room.clone(),
            after: None,
        },
        ClientFrame::Unsubscribe { room: room.clone() },
        ClientFrame::Send(Box::new(SendFrame {
            room: room.clone(),
            draft: draft.clone(),
            streaming: false,
        })),
        ClientFrame::Send(Box::new(SendFrame {
            room: room.clone(),
            draft,
            streaming: true,
        })),
        ClientFrame::Update(UpdateFrame {
            id: MessageId::new(),
            client_id: Some("c2".into()),
            text: None,
            append: Some(" more".into()),
            done: false,
        }),
        ClientFrame::Update(UpdateFrame {
            id: MessageId::new(),
            client_id: None,
            text: Some("all".into()),
            append: None,
            done: true,
        }),
        ClientFrame::Typing {
            room: room.clone(),
            text: Some("Reading".into()),
        },
        ClientFrame::Typing {
            room: room.clone(),
            text: None,
        },
        ClientFrame::Ack {
            room: room.clone(),
            seq: 9,
        },
        ClientFrame::Ping,
    ] {
        doc.check("ClientFrame", &frame);
    }
}

// ---------------------------------------------------------------------------------------
// Enums and forward compatibility

fn enum_values(doc: &Doc, schema: &Value) -> Vec<String> {
    let s = match schema.get("$ref").and_then(Value::as_str) {
        Some(r) => doc.resolve(r).clone(),
        None => schema.clone(),
    };
    s["enum"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap().to_owned())
        .collect()
}

macro_rules! knows_all {
    ($doc:expr, $schema:expr, $ty:ident) => {
        for v in enum_values(&$doc, &$schema) {
            let parsed = $ty::from(v.as_str());
            assert!(
                !matches!(parsed, $ty::Unknown(_)),
                "{} doesn't know {v:?}",
                stringify!($ty)
            );
            assert_eq!(parsed.as_str(), v);
        }
    };
}

#[test]
fn string_enums_know_every_contract_value() {
    let api = Doc::openapi();
    let socket = Doc::socket();
    knows_all!(api, api.schema("ErrorCode"), ErrorCode);
    knows_all!(socket, socket.schema("ErrorCode"), ErrorCode);
    knows_all!(api, api.schema("Trust"), Trust);
    knows_all!(api, api.schema("RequestStatus"), RequestStatus);
    knows_all!(api, api.schema("RequestDirection"), RequestDirection);
    knows_all!(api, api.schema("FactKind"), FactKind);
    knows_all!(api, api.schema("FactStatus"), FactStatus);
    knows_all!(api, api.schema("ApprovalDecision"), ApprovalDecision);
    knows_all!(api, api.schema("KeyScope"), KeyScope);
    knows_all!(api, api.schema("QuarantineStatus"), QuarantineStatus);
    knows_all!(api, api.schema("Intent"), Intent);
    knows_all!(
        api,
        api.schema("AgentView")["properties"]["mode"],
        AgentMode
    );
    knows_all!(
        socket,
        socket.schema("UnsubscribeReason"),
        UnsubscribeReason
    );
    let letter = api.schema("StoredLetter");
    knows_all!(api, letter["properties"]["direction"], LetterDirection);
    knows_all!(api, letter["properties"]["status"], LetterStatus);
}

#[test]
fn unknown_values_decode_to_unknown() {
    let frame: ServerFrame =
        serde_json::from_value(json!({ "op": "presence", "who": [] })).unwrap();
    assert!(matches!(frame, ServerFrame::Unknown(v) if v["op"] == "presence"));

    let trust: Trust = serde_json::from_value(json!("verified")).unwrap();
    assert_eq!(trust, Trust::Unknown("verified".into()));
    assert!(
        !trust.is_connected(),
        "an unknown trust label is not trusted"
    );

    let doc = Doc::openapi();
    let mut env = doc.example(&doc.schema("Envelope"), Some("Envelope"));
    env["type"] = json!("block");
    env["body"] = json!({ "block": "hologram", "beams": 3 });
    let m: Message = serde_json::from_value(env.clone()).unwrap();
    // A block kind from a newer server is core's `Block::Unknown`, kept as sent.
    assert!(
        matches!(&m.body, MessageBody::Block(Block::Unknown(b)) if b.kind() == "hologram" && b.raw()["beams"] == 3)
    );
    // Unknown content is kept as sent.
    assert_eq!(serde_json::to_value(&m).unwrap()["body"], env["body"]);

    let state: MessageState = serde_json::from_value(json!({ "state": "escalated" })).unwrap();
    assert!(
        matches!(state, MessageState::Approval(a) if a.state == ApprovalDecision::Unknown("escalated".into()))
    );
}
