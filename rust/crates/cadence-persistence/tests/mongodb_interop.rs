use std::{fs, path::PathBuf};

use cadence_api::{
    admin::{DynamicConfigEntry, DynamicConfigValue},
    enums::EncodingType,
    types::DataBlob,
};
use cadence_persistence::{
    config_store::{decode_snapshot, encode_snapshot, ConfigStoreRow, ConfigWriteError},
    mongodb::{MongoConfigEntry, MongoDb},
};
use serde_json::{json, Value};

fn entry(row_type: i32, version: i64) -> MongoConfigEntry {
    MongoConfigEntry {
        row_type,
        unix_timestamp_seconds: -100 + version,
        row: ConfigStoreRow {
            version,
            data: vec![0x59, version as u8, 0xff],
            encoding: "thriftrw".into(),
        },
    }
}

fn connect(database: &str) -> MongoDb {
    MongoDb::connect("127.0.0.1", 27017, "root", "cadence", database).unwrap()
}

#[test]
#[ignore = "requires MongoDB and the pinned Go config-store oracle"]
fn mongodb_go_interop() {
    let out = PathBuf::from(std::env::var_os("MONGODB_EVIDENCE_DIR").unwrap());
    let entries = vec![DynamicConfigEntry {
        name: "test_parameter".into(),
        values: vec![DynamicConfigValue {
            value: Some(DataBlob {
                checksum: Vec::new(),
                encoding_type: Some(EncodingType::JSON),
                data: br#""test_value""#.to_vec(),
            }),
            filters: Vec::new(),
        }],
    }];
    let go = connect("cadence_go_oracle");
    assert_eq!(go.select_latest_config(4).unwrap(), entry(4, 3));
    assert!(go.fetch_latest_config(0).unwrap().is_none());
    let go_config = go.fetch_latest_config(6).unwrap().unwrap();
    let decoded = decode_snapshot(&go_config).unwrap();
    assert_eq!((decoded.version, decoded.schema_version), (7, 1));
    assert_eq!(decoded.entries.as_ref(), Some(&entries));
    go.teardown_test_database().unwrap();
    go.close();

    let rust = connect("cadence_rust_oracle");
    rust.setup_test_database(None).unwrap();
    assert!(rust.select_latest_config(0).unwrap_err().is_not_found());
    assert!(rust.fetch_latest_config(0).unwrap().is_none());

    rust.update_config(1, &entry(1, 1).row).unwrap();
    let simple = rust.fetch_latest_config(1).unwrap().unwrap();
    assert_eq!(simple, entry(1, 1).row);

    rust.update_config(2, &entry(2, 1).row).unwrap();
    let Err(ConfigWriteError::ConditionFailed(collision)) = rust.update_config(2, &entry(2, 1).row)
    else {
        panic!("expected duplicate version condition failure");
    };
    let raw_collision = rust.insert_config(&entry(2, 1)).unwrap_err();
    assert!(matches!(
        raw_collision,
        cadence_persistence::mongodb::MongoConfigError::ConditionFailure
    ));

    rust.insert_config(&entry(3, 2)).unwrap();
    rust.insert_config(&entry(3, 3)).unwrap();
    rust.insert_config(&entry(4, 3)).unwrap();
    rust.insert_config(&entry(4, 2)).unwrap();
    // A later write to another row type must not affect the latest result.
    rust.insert_config(&entry(5, 9)).unwrap();
    let rust_config = ConfigStoreRow {
        version: 7,
        data: encode_snapshot(1, &entries),
        encoding: "thriftrw".into(),
    };
    assert_eq!(rust_config, go_config);
    rust.update_config(6, &rust_config).unwrap();
    rust.close();
    let latest = connect("cadence_rust_oracle")
        .select_latest_config(4)
        .unwrap();
    assert_eq!(latest, entry(4, 3));
    let data: String = latest
        .row
        .data
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    let actual = json!({
        "empty": null,
        "simple": simple.version,
        "collision": collision,
        "rawCollision": raw_collision.to_string(),
        "latest": latest.row.version,
        "rowType": latest.row_type,
        "timestamp": latest.unix_timestamp_seconds,
        "data": data,
        "encoding": latest.row.encoding,
    });
    let expected: Value =
        serde_json::from_str(&fs::read_to_string(out.join("go-result.json")).unwrap()).unwrap();
    fs::write(out.join("rust-result.json"), actual.to_string()).unwrap();
    assert_eq!(actual, expected);
}
