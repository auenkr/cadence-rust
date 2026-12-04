//! Go `.gen/go/indexer` `Message`/`Field` decode plus `Indexer.dumpFieldsToMap`
//! and `generateESDoc`.

use std::collections::{BTreeMap, BTreeSet};

use base64::Engine as _;
use cadence_thrift::protocol::Reader;
use cadence_thrift::value::{read_struct, Struct, Value};
use serde_json::Value as Json;

use super::fields::{fulfill_doc, is_valid_field_to_es, MEMO, VISIBILITY_OPERATION};

/// Go `definition.Attr`.
pub const ATTR: &str = "Attr";
/// Go ThriftRW envelope version byte for `codec.NewThriftRWEncoder`.
const PREAMBLE_VERSION_0: u8 = 0x59;

pub const MESSAGE_TYPE_INDEX: i32 = 0;
pub const MESSAGE_TYPE_DELETE: i32 = 1;
pub const MESSAGE_TYPE_CREATE: i32 = 2;

pub const FIELD_TYPE_STRING: i32 = 0;
pub const FIELD_TYPE_INT: i32 = 1;
pub const FIELD_TYPE_BOOL: i32 = 2;
pub const FIELD_TYPE_BINARY: i32 = 3;

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Field {
    pub type_: Option<i32>,
    pub string_data: Option<String>,
    pub int_data: Option<i64>,
    pub bool_data: Option<bool>,
    pub binary_data: Option<Vec<u8>>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct IndexMessage {
    pub message_type: Option<i32>,
    pub domain_id: Option<String>,
    pub workflow_id: Option<String>,
    pub run_id: Option<String>,
    pub version: Option<i64>,
    pub fields: BTreeMap<String, Field>,
    pub visibility_operation: Option<i32>,
}

impl IndexMessage {
    pub fn domain_id(&self) -> &str {
        self.domain_id.as_deref().unwrap_or("")
    }
    pub fn workflow_id(&self) -> &str {
        self.workflow_id.as_deref().unwrap_or("")
    }
    pub fn run_id(&self) -> &str {
        self.run_id.as_deref().unwrap_or("")
    }
    pub fn version(&self) -> i64 {
        self.version.unwrap_or(0)
    }
    pub fn message_type(&self) -> i32 {
        self.message_type.unwrap_or(MESSAGE_TYPE_INDEX)
    }
}

fn field_from_struct(s: &Struct) -> Result<Field, String> {
    let e = |e: cadence_thrift::protocol::Error| e.to_string();
    Ok(Field {
        type_: s.opt_i32(10).map_err(e)?,
        string_data: s.opt_string(20).map_err(e)?,
        int_data: s.opt_i64(30).map_err(e)?,
        bool_data: s.opt_bool(40).map_err(e)?,
        binary_data: s.opt_bytes(50).map_err(e)?,
    })
}

/// Go `msgEncoder.Decode` (ThriftRW envelope `0x59` + binary struct).
pub fn decode(payload: &[u8]) -> Result<IndexMessage, String> {
    let (first, body) = payload.split_first().ok_or("empty payload")?;
    if *first != PREAMBLE_VERSION_0 {
        return Err(format!("unknown thriftrw encoding version: {first}"));
    }
    let mut r = Reader::new(body);
    let s = read_struct(&mut r).map_err(|e| e.to_string())?;
    let e = |e: cadence_thrift::protocol::Error| e.to_string();
    let mut fields = BTreeMap::new();
    if let Some(Value::Map(entries)) = s.get(60) {
        for (k, v) in entries {
            let (Value::Bytes(k), Value::Struct(v)) = (k, v) else {
                return Err("invalid fields map entry".into());
            };
            fields.insert(
                String::from_utf8_lossy(k).into_owned(),
                field_from_struct(v)?,
            );
        }
    }
    Ok(IndexMessage {
        message_type: s.opt_i32(10).map_err(e)?,
        domain_id: s.opt_string(20).map_err(e)?,
        workflow_id: s.opt_string(30).map_err(e)?,
        run_id: s.opt_string(40).map_err(e)?,
        version: s.opt_i64(50).map_err(e)?,
        fields,
        visibility_operation: s.opt_i32(70).map_err(e)?,
    })
}

/// Go `decodeSearchAttrBinary`: undecodable JSON becomes `null`.
fn decode_search_attr_binary(bytes: &[u8], key: &str, corrupted: &dyn Fn()) -> Json {
    serde_json::from_slice(bytes).unwrap_or_else(|err| {
        eprintln!("Error when decode search attributes values. field={key} error={err}");
        corrupted();
        Json::Null
    })
}

/// Go `dumpFieldsToMap`. An unknown field type is fatal in Go; it is returned as an error here.
pub fn dump_fields_to_map(
    fields: &BTreeMap<String, Field>,
    domain_id: &str,
    validation_enabled: bool,
    valid_search_attributes: &BTreeSet<String>,
    corrupted: &dyn Fn(),
) -> Result<BTreeMap<String, Json>, String> {
    let mut doc = BTreeMap::new();
    let mut attr = serde_json::Map::new();
    for (k, v) in fields {
        if !is_valid_field_to_es(validation_enabled, valid_search_attributes, k) {
            eprintln!("Unregistered field. field={k} domain={domain_id}");
            corrupted();
            continue;
        }
        if k == VISIBILITY_OPERATION {
            continue;
        }
        match v.type_.unwrap_or(FIELD_TYPE_STRING) {
            FIELD_TYPE_STRING => {
                doc.insert(
                    k.clone(),
                    Json::from(v.string_data.clone().unwrap_or_default()),
                );
            }
            FIELD_TYPE_INT => {
                doc.insert(k.clone(), Json::from(v.int_data.unwrap_or(0)));
            }
            FIELD_TYPE_BOOL => {
                doc.insert(k.clone(), Json::from(v.bool_data.unwrap_or(false)));
            }
            FIELD_TYPE_BINARY => {
                let data = v.binary_data.as_deref().unwrap_or(&[]);
                if k == MEMO {
                    // Go []byte marshals as standard base64 (nil as null).
                    let j = match &v.binary_data {
                        None => Json::Null,
                        Some(b) => Json::from(base64::engine::general_purpose::STANDARD.encode(b)),
                    };
                    doc.insert(k.clone(), j);
                } else {
                    attr.insert(k.clone(), decode_search_attr_binary(data, k, corrupted));
                }
            }
            other => return Err(format!("Unknown field type {other}")),
        }
    }
    doc.insert(ATTR.into(), Json::Object(attr));
    Ok(doc)
}

/// Go `generateESDoc`.
pub fn generate_es_doc(
    msg: &IndexMessage,
    key_to_kafka_msg: &str,
    validation_enabled: bool,
    valid_search_attributes: &BTreeSet<String>,
    corrupted: &dyn Fn(),
) -> Result<BTreeMap<String, Json>, String> {
    let mut doc = dump_fields_to_map(
        &msg.fields,
        msg.domain_id(),
        validation_enabled,
        valid_search_attributes,
        corrupted,
    )?;
    fulfill_doc(
        &mut doc,
        msg.domain_id(),
        msg.workflow_id(),
        msg.run_id(),
        key_to_kafka_msg,
    );
    Ok(doc)
}

/// Go `es.GenerateDocID`.
pub fn generate_doc_id(workflow_id: &str, run_id: &str) -> String {
    format!("{workflow_id}~{run_id}")
}

/// Go `es.GetESDocIDSizeLimit`.
pub const ES_DOC_ID_SIZE_LIMIT: usize = 512;

#[cfg(test)]
mod tests {
    use super::*;
    use cadence_thrift::protocol::{TType, Writer};

    fn encode(msg_type: i32, fields: &[(&str, i32, &[u8])]) -> Vec<u8> {
        let mut w = Writer::new();
        w.write_field_begin(TType::I32, 10);
        w.write_i32(msg_type);
        w.write_field_begin(TType::String, 20);
        w.write_bytes(b"d1");
        w.write_field_begin(TType::String, 30);
        w.write_bytes(b"wid");
        w.write_field_begin(TType::String, 40);
        w.write_bytes(b"rid");
        w.write_field_begin(TType::I64, 50);
        w.write_i64(7);
        w.write_field_begin(TType::Map, 60);
        w.write_map_begin(TType::String, TType::Struct, fields.len());
        for (k, t, data) in fields {
            w.write_bytes(k.as_bytes());
            w.write_field_begin(TType::I32, 10);
            w.write_i32(*t);
            match *t {
                FIELD_TYPE_STRING => {
                    w.write_field_begin(TType::String, 20);
                    w.write_bytes(data);
                }
                FIELD_TYPE_INT => {
                    w.write_field_begin(TType::I64, 30);
                    w.write_i64(42);
                }
                _ => {
                    w.write_field_begin(TType::String, 50);
                    w.write_bytes(data);
                }
            }
            w.write_field_stop();
        }
        w.write_field_stop();
        let mut out = vec![PREAMBLE_VERSION_0];
        out.extend(w.into_bytes());
        out
    }

    #[test]
    fn decodes_and_builds_document() {
        let payload = encode(
            MESSAGE_TYPE_INDEX,
            &[
                ("WorkflowType", FIELD_TYPE_STRING, b"wt"),
                ("StartTime", FIELD_TYPE_INT, b""),
                ("Memo", FIELD_TYPE_BINARY, b"hi"),
                ("CustomKeywordField", FIELD_TYPE_BINARY, b"\"kw\""),
                ("Bogus", FIELD_TYPE_STRING, b"x"),
                ("VisibilityOperation", FIELD_TYPE_STRING, b"x"),
            ],
        );
        let msg = decode(&payload).unwrap();
        assert_eq!(msg.workflow_id(), "wid");
        assert_eq!(msg.version(), 7);
        let valid: BTreeSet<String> = ["WorkflowType", "StartTime", "CustomKeywordField"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        let doc = generate_es_doc(&msg, "0-5", true, &valid, &|| {}).unwrap();
        assert_eq!(doc["WorkflowType"], "wt");
        assert_eq!(doc["StartTime"], 42);
        assert_eq!(doc["Memo"], "aGk=");
        assert_eq!(doc[ATTR]["CustomKeywordField"], "kw");
        assert_eq!(doc["KafkaKey"], "0-5");
        assert!(!doc.contains_key("Bogus"));
        assert!(!doc.contains_key("VisibilityOperation"));
        assert!(decode(&payload[1..]).is_err());
    }
}
