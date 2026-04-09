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
