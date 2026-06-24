use std::collections::HashMap;
use std::path::PathBuf;

#[derive(Debug, Clone)]
pub struct ServiceFile {
    pub name: String,
    pub exec: String,
    pub path: PathBuf,
}

impl ServiceFile {
    pub fn parse(content: &str) -> Result<Self, String> {
        let mut name = None;
        let mut exec = None;
        let mut in_dbus_section = false;

        for line in content.lines() {
            let line = line.trim();

            // Skip comments and empty lines
            if line.is_empty() || line.starts_with('#') {
                continue;
            }

            // Check for section header
            if line.starts_with('[') {
                in_dbus_section = line == "[D-BUS Service]";
                continue;
            }

            if !in_dbus_section {
                continue;
            }

            // Parse key=value
            if let Some((key, value)) = line.split_once('=') {
                match key.trim() {
                    "Name" => name = Some(value.trim().to_string()),
                    "Exec" => exec = Some(value.trim().to_string()),
                    _ => {} // Ignore other keys like SystemdService, User, etc.
                }
            }
        }

        let name = name.ok_or("Missing Name field")?;
        let exec = exec.ok_or("Missing Exec field")?;

        Ok(Self {
            name,
            exec,
            path: PathBuf::new(),
        })
    }

    pub fn parse_file(path: &PathBuf) -> Result<Self, String> {
        let content = std::fs::read_to_string(path)
            .map_err(|e| format!("Failed to read {}: {}", path.display(), e))?;

        let mut service = Self::parse(&content)?;
        service.path = path.clone();
        Ok(service)
    }
}

#[derive(Debug, Default)]
pub struct ServiceRegistry {
    services: HashMap<String, ServiceFile>,
}

impl ServiceRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn add_service(&mut self, service: ServiceFile) {
        self.services.insert(service.name.clone(), service);
    }

    pub fn get_service(&self, name: &str) -> Option<&ServiceFile> {
        self.services.get(name)
    }

    /// Load all .service files from a directory
    pub fn load_directory(&mut self, dir: &PathBuf) -> Result<usize, String> {
        let entries = std::fs::read_dir(dir)
            .map_err(|e| format!("Failed to read directory {}: {}", dir.display(), e))?;

        let mut count = 0;
        for entry in entries.flatten() {
            let path = entry.path();
            if !is_service_file(&path) {
                continue;
            }

            if let Some(service) = load_service(&path) {
                self.add_service(service);
                count += 1;
            }
        }

        Ok(count)
    }

    /// Load services from standard D-Bus directories
    pub fn load_standard_directories(&mut self) {
        let dirs = [
            // Session bus services
            PathBuf::from("/usr/share/dbus-1/services"),
            // User session services
            dirs::data_local_dir()
                .map(|d| d.join("dbus-1/services"))
                .unwrap_or_default(),
        ];

        for dir in dirs.iter().filter(|d| d.exists()) {
            match self.load_directory(dir) {
                Ok(count) => {
                    tracing::info!("Loaded {} services from {}", count, dir.display());
                }
                Err(e) => {
                    tracing::warn!("Failed to load services from {}: {}", dir.display(), e);
                }
            }
        }
    }
}

fn is_service_file(path: &std::path::Path) -> bool {
    path.extension()
        .is_some_and(|extension| extension == "service")
}

fn load_service(path: &std::path::Path) -> Option<ServiceFile> {
    let path = path.to_path_buf();

    match ServiceFile::parse_file(&path) {
        Ok(service) => Some(service),
        Err(error) => {
            tracing::warn!("Failed to parse {}: {}", path.display(), error);
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn write_service(dir: &std::path::Path, name: &str, contents: &str) -> PathBuf {
        let path = dir.join(name);
        std::fs::write(&path, contents).unwrap();
        path
    }

    #[test]
    fn parse_file_sets_source_path() {
        let dir = tempfile::tempdir().unwrap();
        let path = write_service(
            dir.path(),
            "org.example.App.service",
            "[D-BUS Service]\nName=org.example.App\nExec=/usr/bin/app\n",
        );

        let service = ServiceFile::parse_file(&path).unwrap();

        assert_eq!(service.name, "org.example.App");
        assert_eq!(service.exec, "/usr/bin/app");
        assert_eq!(service.path, path);
    }

    #[test]
    fn parse_ignores_other_sections_and_unknown_keys() {
        let service = ServiceFile::parse(
            "[Other]\nName=ignored\nExec=/bin/ignored\n[D-BUS Service]\nName=org.example.App\nExec=/usr/bin/app\nSystemdService=ignored.service\n",
        )
        .unwrap();

        assert_eq!(service.name, "org.example.App");
        assert_eq!(service.exec, "/usr/bin/app");
    }

    #[test]
    fn parse_file_reports_read_errors() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("missing.service");

        let error = ServiceFile::parse_file(&path).unwrap_err();

        assert!(error.contains("Failed to read"));
        assert!(error.contains("missing.service"));
    }

    #[test]
    fn load_directory_loads_only_valid_service_files() {
        let dir = tempfile::tempdir().unwrap();
        write_service(
            dir.path(),
            "org.example.One.service",
            "[D-BUS Service]\nName=org.example.One\nExec=/usr/bin/one\n",
        );
        write_service(
            dir.path(),
            "org.example.Two.service",
            "[D-BUS Service]\nName=org.example.Two\nExec=/usr/bin/two\n",
        );
        write_service(dir.path(), "ignored.txt", "not a service");
        write_service(
            dir.path(),
            "broken.service",
            "[D-BUS Service]\nName=org.example.Broken\n",
        );

        let mut registry = ServiceRegistry::new();
        let count = registry.load_directory(&dir.path().to_path_buf()).unwrap();

        assert_eq!(count, 2);
        assert_eq!(
            registry
                .get_service("org.example.One")
                .map(|service| service.exec.as_str()),
            Some("/usr/bin/one")
        );
        assert_eq!(
            registry
                .get_service("org.example.Two")
                .map(|service| service.exec.as_str()),
            Some("/usr/bin/two")
        );
        assert!(registry.get_service("org.example.Broken").is_none());
    }

    #[test]
    fn load_directory_reports_missing_directory() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("missing");
        let mut registry = ServiceRegistry::new();

        let error = registry.load_directory(&missing).unwrap_err();

        assert!(error.contains("Failed to read directory"));
    }

    #[test]
    fn service_file_extension_filter_is_exact() {
        assert!(is_service_file(std::path::Path::new("app.service")));
        assert!(!is_service_file(std::path::Path::new("app.service.bak")));
        assert!(!is_service_file(std::path::Path::new("service")));
    }

    #[test]
    fn load_service_returns_none_for_invalid_files() {
        let dir = tempfile::tempdir().unwrap();
        let path = write_service(
            dir.path(),
            "broken.service",
            "[D-BUS Service]\nName=broken\n",
        );

        assert!(load_service(&path).is_none());
    }

    #[test]
    fn load_standard_directories_is_best_effort() {
        let mut registry = ServiceRegistry::new();
        registry.load_standard_directories();
    }
}
