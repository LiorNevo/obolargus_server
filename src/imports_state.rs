//! Runtime state for the document-import platform.

use std::sync::{Arc, LazyLock, Mutex};

use obolargus_core::imports::adapter::AdapterRegistry;
use obolargus_core::imports::detect::UploadLimits;
use obolargus_core::imports::storage::StorageConfig;

use crate::config::AppConfig;

/// Process-wide import runtime.
pub struct ImportRuntime {
    /// Adapter registry.
    pub registry: Arc<AdapterRegistry>,
    /// Encryption and upload configuration.
    pub storage: StorageConfig,
}

impl ImportRuntime {
    /// Build from configuration.
    pub fn from_config(config: &AppConfig) -> Self {
        let identity = if config.import_age_identity_file.trim().is_empty() {
            String::new()
        } else {
            std::fs::read_to_string(config.import_age_identity_file.trim())
                .map(|value| value.trim().to_string())
                .unwrap_or_default()
        };
        let allowed_mime_types = config
            .import_allowed_mime_types
            .split(',')
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
            .collect();
        let mut registry = AdapterRegistry::new();
        let enabled: Vec<&str> = config
            .import_enabled_adapters
            .split(',')
            .map(|value| value.trim())
            .filter(|value| !value.is_empty())
            .collect();
        let built_in = AdapterRegistry::built_in();
        for adapter in built_in.descriptors() {
            if (enabled.is_empty() || enabled.contains(&adapter.id.as_str()))
                && let Some(adapter) = built_in.get(&adapter.id)
            {
                registry.register(adapter);
            }
        }
        if let Ok(mut watched) = watched_folder().lock()
            && watched.is_none()
            && !config.import_watched_folder.trim().is_empty()
        {
            *watched = Some(config.import_watched_folder.trim().to_string());
        }
        Self {
            registry: Arc::new(registry),
            storage: StorageConfig {
                recipient: config.import_age_recipient.trim().to_string(),
                identity,
                allowed_mime_types,
                limits: UploadLimits {
                    max_bytes: config.import_max_file_bytes as usize,
                },
            },
        }
    }
}

static WATCHED_FOLDER: LazyLock<Mutex<Option<String>>> = LazyLock::new(|| Mutex::new(None));

// shortcut: the watched folder is process-wide, matching the single-owner
// product. Key it by owner when multi-owner imports are enabled.
/// Process-wide watched-folder setting.
pub fn watched_folder() -> &'static Mutex<Option<String>> {
    &WATCHED_FOLDER
}

/// Read the watched-folder setting.
pub fn current_watched_folder() -> Option<String> {
    WATCHED_FOLDER.lock().ok().and_then(|value| value.clone())
}
