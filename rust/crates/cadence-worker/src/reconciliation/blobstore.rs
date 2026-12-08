//! Go `common/blobstore` client contract and the `filestore` implementation.
use std::collections::HashMap;
use std::path::PathBuf;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Blob {
    pub tags: HashMap<String, String>,
    pub body: Vec<u8>,
}

/// Go `blobstore.Client`.
pub trait Client: Send + Sync {
    fn put(&self, key: &str, blob: &Blob) -> Result<(), String>;
    fn get(&self, key: &str) -> Result<Blob, String>;
    fn exists(&self, key: &str) -> Result<bool, String>;
    fn delete(&self, key: &str) -> Result<(), String>;
    fn is_retryable_error(&self, _err: &str) -> bool {
        false
    }
}

/// Go `filestore.client`: body at `<dir>/<key>`, tags at `<dir>/.<key>.tags`.
pub struct FileClient {
    output_directory: String,
}

impl FileClient {
    /// Go `NewFilestoreClient`.
    pub fn new(output_directory: Option<&str>) -> Result<Self, String> {
        let dir = output_directory.ok_or_else(|| "file blobstore config is nil".to_string())?;
        if dir.is_empty() {
            return Err("output directory not given for file blobstore".into());
        }
        let p = std::path::Path::new(dir);
        if !p.is_dir() {
            if p.exists() {
                return Err(format!("path {dir} exists but is not a directory"));
            }
            std::fs::create_dir_all(p).map_err(|e| e.to_string())?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let _ = std::fs::set_permissions(p, std::fs::Permissions::from_mode(0o766));
            }
        }
        Ok(Self {
            output_directory: dir.to_string(),
        })
    }

    /// Reads the Go `blobstore.filestore.outputDirectory` config value.
    pub fn from_config(raw: Option<&serde_yaml::Value>) -> Result<Self, String> {
        let dir = raw
            .and_then(|v| v.get("filestore"))
            .and_then(|f| f.get("outputDirectory"))
            .and_then(|d| d.as_str());
        Self::new(dir)
    }

    fn body_path(&self, key: &str) -> PathBuf {
        PathBuf::from(format!("{}/{}", self.output_directory, key))
    }

    fn tags_path(&self, key: &str) -> PathBuf {
        PathBuf::from(format!("{}/.{}.tags", self.output_directory, key))
    }
}

fn write_file(path: &PathBuf, data: &[u8]) -> Result<(), String> {
    if path.is_dir() {
        return Err(format!("file at path {} is a directory", path.display()));
    }
    std::fs::write(path, data).map_err(|e| e.to_string())
}

impl Client for FileClient {
    fn put(&self, key: &str, blob: &Blob) -> Result<(), String> {
        let r = (|| {
            write_file(&self.body_path(key), &blob.body)?;
            let tags = serde_json::to_vec(&blob.tags).map_err(|e| e.to_string())?;
            write_file(&self.tags_path(key), &tags)
        })();
        if r.is_err() {
            let _ = std::fs::remove_file(self.body_path(key));
            let _ = std::fs::remove_file(self.tags_path(key));
        }
        r
    }

    fn get(&self, key: &str) -> Result<Blob, String> {
        let body = std::fs::read(self.body_path(key)).map_err(|e| e.to_string())?;
        let tags_data = std::fs::read(self.tags_path(key)).map_err(|e| e.to_string())?;
        let tags: Option<HashMap<String, String>> =
            serde_json::from_slice(&tags_data).map_err(|e| e.to_string())?;
        Ok(Blob {
            tags: tags.unwrap_or_default(),
            body,
        })
    }

    fn exists(&self, key: &str) -> Result<bool, String> {
        let p = self.body_path(key);
        if p.is_dir() {
            return Err(format!("specified directory not file: {}", p.display()));
        }
        Ok(p.exists())
    }

    fn delete(&self, key: &str) -> Result<(), String> {
        std::fs::remove_file(self.body_path(key)).map_err(|e| e.to_string())?;
        std::fs::remove_file(self.tags_path(key)).map_err(|e| e.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filestore_roundtrip() {
        let dir = std::env::temp_dir().join(format!("blobstore-{}", uuid::Uuid::new_v4()));
        let c = FileClient::new(Some(dir.to_str().unwrap())).unwrap();
        let blob = Blob {
            tags: HashMap::from([("k".into(), "v".into())]),
            body: b"x".to_vec(),
        };
        c.put("a", &blob).unwrap();
        assert!(c.exists("a").unwrap());
        assert_eq!(c.get("a").unwrap(), blob);
        assert!(dir.join(".a.tags").exists());
        c.delete("a").unwrap();
        assert!(!c.exists("a").unwrap());
        assert!(FileClient::new(Some("")).is_err());
        let _ = std::fs::remove_dir_all(dir);
    }
}
