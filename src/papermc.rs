use std::collections::HashMap;
use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{bail, Context, Result};
use reqwest::blocking::Client;
use serde::Deserialize;
use serde_json::Map;
use sha2::{Digest, Sha256};

const DEFAULT_BASE_URL: &str = "https://fill.papermc.io/v3";
const USER_AGENT: &str = concat!(
    env!("CARGO_PKG_NAME"),
    "/",
    env!("CARGO_PKG_VERSION"),
    " (https://github.com/kestrava/portunus)"
);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PaperBuild {
    pub mc_version: String,
    pub build_id: u64,
    pub jar_name: String,
    pub download_url: String,
    pub sha256: String,
    pub size: u64,
    pub min_java_version: Option<u32>,
}

#[derive(Debug, Deserialize)]
struct ProjectResponse {
    versions: Map<String, serde_json::Value>,
}

#[derive(Debug, Deserialize)]
struct VersionResponse {
    version: Option<VersionInfo>,
}

#[derive(Debug, Deserialize)]
struct VersionInfo {
    java: Option<JavaInfo>,
}

#[derive(Debug, Deserialize)]
struct JavaInfo {
    version: Option<JavaVersionInfo>,
}

#[derive(Debug, Deserialize)]
struct JavaVersionInfo {
    minimum: Option<u32>,
}

#[derive(Debug, Deserialize)]
struct BuildResponse {
    id: u64,
    channel: String,
    downloads: HashMap<String, DownloadEntry>,
}

#[derive(Debug, Deserialize)]
struct DownloadEntry {
    name: String,
    url: String,
    size: u64,
    checksums: Checksums,
}

#[derive(Debug, Deserialize)]
struct Checksums {
    sha256: String,
}

pub struct PaperClient {
    client: Client,
    base_url: String,
}

impl PaperClient {
    pub fn new() -> Result<Self> {
        Self::with_base_url(DEFAULT_BASE_URL)
    }

    pub fn with_base_url(base_url: &str) -> Result<Self> {
        let client = Client::builder()
            .user_agent(USER_AGENT)
            .connect_timeout(Duration::from_secs(15))
            .timeout(Duration::from_secs(300))
            .build()
            .context("Failed to initialize HTTP client")?;

        Ok(Self {
            client,
            base_url: base_url.trim_end_matches('/').to_string(),
        })
    }

    pub fn resolve_latest_stable(&self, mc_version: Option<&str>) -> Result<PaperBuild> {
        if let Some(version) = mc_version {
            return self.latest_stable_for_version(version)?.ok_or_else(|| {
                anyhow::anyhow!("No stable Paper build found for Minecraft version '{version}'.")
            });
        }

        let versions = self.list_versions()?;
        for version in &versions {
            if let Some(build) = self.latest_stable_for_version(version)? {
                return Ok(build);
            }
        }

        bail!("No stable Paper builds were found from the PaperMC downloads API.")
    }

    fn list_versions(&self) -> Result<Vec<String>> {
        let url = format!("{}/projects/paper", self.base_url);
        let resp = self
            .client
            .get(&url)
            .send()
            .with_context(|| format!("Failed to reach PaperMC downloads API at {url}"))?;

        if !resp.status().is_success() {
            bail!(
                "PaperMC downloads API returned HTTP {} while fetching versions from {url}",
                resp.status()
            );
        }

        let project: ProjectResponse = resp
            .json()
            .context("Failed to parse PaperMC project versions response")?;

        let mut versions = Vec::new();
        for (_group, list) in project.versions {
            if let Some(arr) = list.as_array() {
                for item in arr {
                    if let Some(v) = item.as_str() {
                        versions.push(v.to_string());
                    }
                }
            }
        }

        if versions.is_empty() {
            bail!("PaperMC downloads API returned no Minecraft versions for Paper.");
        }

        Ok(versions)
    }

    fn latest_stable_for_version(&self, version: &str) -> Result<Option<PaperBuild>> {
        let url = format!("{}/projects/paper/versions/{version}/builds", self.base_url);
        let resp =
            self.client.get(&url).send().with_context(|| {
                format!("Failed to fetch builds for Paper {version} from {url}")
            })?;

        if resp.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }

        if !resp.status().is_success() {
            bail!(
                "PaperMC downloads API returned HTTP {} while fetching builds for version '{version}'",
                resp.status()
            );
        }

        let builds: Vec<BuildResponse> = resp
            .json()
            .with_context(|| format!("Failed to parse builds response for Paper {version}"))?;

        let stable = builds
            .into_iter()
            .filter(|b| b.channel.eq_ignore_ascii_case("STABLE"))
            .max_by_key(|b| b.id);

        let Some(build) = stable else {
            return Ok(None);
        };

        let download = build.downloads.get("server:default").ok_or_else(|| {
            anyhow::anyhow!(
                "Paper {version} build {} is missing 'server:default' download metadata",
                build.id
            )
        })?;

        let min_java_version = self.fetch_min_java_version(version);

        Ok(Some(PaperBuild {
            mc_version: version.to_string(),
            build_id: build.id,
            jar_name: download.name.clone(),
            download_url: download.url.clone(),
            sha256: download.checksums.sha256.clone(),
            size: download.size,
            min_java_version,
        }))
    }

    fn fetch_min_java_version(&self, version: &str) -> Option<u32> {
        let url = format!("{}/projects/paper/versions/{version}", self.base_url);
        let resp = self.client.get(&url).send().ok()?;
        if !resp.status().is_success() {
            return None;
        }
        let info: VersionResponse = resp.json().ok()?;
        info.version?.java?.version?.minimum
    }

    pub fn download_jar(&self, build: &PaperBuild, dest_dir: &Path) -> Result<PathBuf> {
        let final_path = dest_dir.join(&build.jar_name);

        if final_path.exists() {
            if verify_sha256(&final_path, &build.sha256)? {
                println!(
                    "Using existing Paper {} (build {}) at {}",
                    build.mc_version,
                    build.build_id,
                    final_path.display()
                );
                return Ok(final_path);
            }
            println!(
                "Existing {} failed checksum verification; re-downloading...",
                final_path.display()
            );
        }

        println!(
            "Downloading Paper {} (build {}, {:.1} MB)...",
            build.mc_version,
            build.build_id,
            build.size as f64 / (1024.0 * 1024.0)
        );

        let mut resp = self
            .client
            .get(&build.download_url)
            .send()
            .with_context(|| format!("Failed to download Paper JAR from {}", build.download_url))?;

        if !resp.status().is_success() {
            bail!(
                "PaperMC download failed with HTTP {} for {}",
                resp.status(),
                build.download_url
            );
        }

        let part_path = dest_dir.join(format!("{}.part", build.jar_name));
        let download_result = (|| -> Result<()> {
            let mut file = File::create(&part_path)
                .with_context(|| format!("Failed to create {}", part_path.display()))?;
            let mut hasher = Sha256::new();
            let mut buf = [0u8; 64 * 1024];

            loop {
                let n = resp
                    .read(&mut buf)
                    .context("Failed while reading Paper JAR download stream")?;
                if n == 0 {
                    break;
                }
                file.write_all(&buf[..n])
                    .with_context(|| format!("Failed to write to {}", part_path.display()))?;
                hasher.update(&buf[..n]);
            }
            file.flush()?;

            let actual_hash = hex::encode(hasher.finalize());
            if !actual_hash.eq_ignore_ascii_case(&build.sha256) {
                bail!(
                    "Downloaded Paper JAR checksum mismatch (expected {}, got {})",
                    build.sha256,
                    actual_hash
                );
            }
            Ok(())
        })();

        if let Err(err) = download_result {
            let _ = fs::remove_file(&part_path);
            return Err(err);
        }

        fs::rename(&part_path, &final_path).with_context(|| {
            format!(
                "Failed to move {} to {}",
                part_path.display(),
                final_path.display()
            )
        })?;

        println!("Saved Paper JAR to {}", final_path.display());
        Ok(final_path)
    }
}

fn verify_sha256(path: &Path, expected: &str) -> Result<bool> {
    let mut file =
        File::open(path).with_context(|| format!("Failed to open {}", path.display()))?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    let actual = hex::encode(hasher.finalize());
    Ok(actual.eq_ignore_ascii_case(expected))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead, BufReader};
    use std::net::TcpListener;
    use std::thread;

    fn spawn_mock_server(responses: Vec<(&'static str, &'static str, Vec<u8>)>) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();

        thread::spawn(move || {
            for _ in 0..responses.len() {
                if let Ok((mut stream, _)) = listener.accept() {
                    let mut reader = BufReader::new(stream.try_clone().unwrap());
                    let mut req_line = String::new();
                    let _ = reader.read_line(&mut req_line);
                    loop {
                        let mut line = String::new();
                        if reader.read_line(&mut line).unwrap_or(0) == 0 || line == "\r\n" {
                            break;
                        }
                    }

                    let matched = responses
                        .iter()
                        .find(|(path, _, _)| req_line.starts_with(&format!("GET {path} ")));

                    if let Some((_, content_type, body)) = matched {
                        let header = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            body.len()
                        );
                        let _ = stream.write_all(header.as_bytes());
                        let _ = stream.write_all(body);
                    } else {
                        let body = b"Not Found";
                        let header = format!(
                            "HTTP/1.1 404 Not Found\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                            body.len()
                        );
                        let _ = stream.write_all(header.as_bytes());
                        let _ = stream.write_all(body);
                    }
                }
            }
        });

        format!("http://{addr}")
    }

    #[test]
    fn resolves_latest_stable_skipping_rc_without_stable_builds() {
        let project_json = r#"{
            "project": {"id": "paper", "name": "Paper"},
            "versions": {
                "26.4": ["26.4-rc-1"],
                "26.3": ["26.3", "26.3-rc-1"]
            }
        }"#;
        let rc_builds = r#"[{"id": 1, "channel": "ALPHA", "downloads": {}}]"#;
        let stable_builds = r#"[
            {
                "id": 270,
                "channel": "STABLE",
                "downloads": {
                    "server:default": {
                        "name": "paper-26.3-270.jar",
                        "url": "http://example.invalid/paper-26.3-270.jar",
                        "size": 1234,
                        "checksums": {"sha256": "abcd"}
                    }
                }
            },
            {
                "id": 271,
                "channel": "ALPHA",
                "downloads": {}
            }
        ]"#;

        let version_json = r#"{"version": {"id": "26.3", "java": {"version": {"minimum": 25}}}}"#;

        let base_url = spawn_mock_server(vec![
            (
                "/projects/paper",
                "application/json",
                project_json.as_bytes().to_vec(),
            ),
            (
                "/projects/paper/versions/26.4-rc-1/builds",
                "application/json",
                rc_builds.as_bytes().to_vec(),
            ),
            (
                "/projects/paper/versions/26.3/builds",
                "application/json",
                stable_builds.as_bytes().to_vec(),
            ),
            (
                "/projects/paper/versions/26.3",
                "application/json",
                version_json.as_bytes().to_vec(),
            ),
        ]);

        let client = PaperClient::with_base_url(&base_url).unwrap();
        let build = client.resolve_latest_stable(None).unwrap();

        assert_eq!(build.mc_version, "26.3");
        assert_eq!(build.build_id, 270);
        assert_eq!(build.jar_name, "paper-26.3-270.jar");
        assert_eq!(build.min_java_version, Some(25));
    }

    #[test]
    fn downloads_and_verifies_sha256() {
        let jar_bytes = b"fake-paper-jar-content".to_vec();
        let expected_hash = hex::encode(Sha256::digest(&jar_bytes));

        let base_url = spawn_mock_server(vec![(
            "/paper.jar",
            "application/java-archive",
            jar_bytes.clone(),
        )]);

        let client = PaperClient::with_base_url(&base_url).unwrap();
        let build = PaperBuild {
            mc_version: "26.3".to_string(),
            build_id: 270,
            jar_name: "paper-26.3-270.jar".to_string(),
            download_url: format!("{base_url}/paper.jar"),
            sha256: expected_hash,
            size: jar_bytes.len() as u64,
            min_java_version: Some(25),
        };

        let tmp = std::env::temp_dir().join(format!("portunus-test-{}", std::process::id()));
        fs::create_dir_all(&tmp).unwrap();

        let path = client.download_jar(&build, &tmp).unwrap();
        assert_eq!(fs::read(&path).unwrap(), jar_bytes);

        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn download_fails_cleanly_on_checksum_mismatch() {
        let jar_bytes = b"corrupted-content".to_vec();
        let base_url = spawn_mock_server(vec![(
            "/paper.jar",
            "application/java-archive",
            jar_bytes.clone(),
        )]);

        let client = PaperClient::with_base_url(&base_url).unwrap();
        let build = PaperBuild {
            mc_version: "26.3".to_string(),
            build_id: 270,
            jar_name: "paper-26.3-270.jar".to_string(),
            download_url: format!("{base_url}/paper.jar"),
            sha256: "0000000000000000000000000000000000000000000000000000000000000000".to_string(),
            size: jar_bytes.len() as u64,
            min_java_version: Some(25),
        };

        let tmp = std::env::temp_dir().join(format!("portunus-test-bad-{}", std::process::id()));
        fs::create_dir_all(&tmp).unwrap();

        let err = client.download_jar(&build, &tmp).unwrap_err();
        assert!(err.to_string().contains("checksum mismatch"));
        assert!(!tmp.join("paper-26.3-270.jar").exists());
        assert!(!tmp.join("paper-26.3-270.jar.part").exists());

        let _ = fs::remove_dir_all(&tmp);
    }
}
