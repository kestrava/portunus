use std::collections::HashMap;
use std::ffi::OsStr;
use std::fs::File;
use std::io::{Read, Write};
use std::path::{Component, Path, PathBuf};
use std::time::Duration;

use anyhow::{bail, Context, Result};
use reqwest::blocking::Client;
use reqwest::Url;
use rustix::fs::{FileType, Mode};
use serde::Deserialize;
use serde_json::Map;
use sha2::{Digest, Sha256};

use crate::safe_fs::{stat_file_type, DirFd, DirTempFileGuard};

const DEFAULT_BASE_URL: &str = "https://fill.papermc.io/v3";
const ALLOWED_DOWNLOAD_HOSTS: &[&str] =
    &["fill.papermc.io", "fill-data.papermc.io", "api.papermc.io"];
const MAX_PAPER_JAR_BYTES: u64 = 512 * 1024 * 1024;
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
    test_http_origin: Option<(String, u16)>,
}

impl PaperClient {
    pub fn new() -> Result<Self> {
        Self::with_base_url(DEFAULT_BASE_URL)
    }

    pub fn with_base_url(base_url: &str) -> Result<Self> {
        let parsed_base = Url::parse(base_url)
            .with_context(|| format!("Invalid PaperMC base URL: {base_url}"))?;
        let test_http_origin = if parsed_base.scheme() == "http" {
            match parsed_base.host_str() {
                Some(host) if is_loopback_host(host) => Some((
                    host.to_ascii_lowercase(),
                    parsed_base.port_or_known_default().unwrap_or(80),
                )),
                _ => None,
            }
        } else {
            None
        };

        let redirect_origin = test_http_origin.clone();
        let redirect_policy = reqwest::redirect::Policy::custom(move |attempt| {
            if attempt.previous().len() >= 10 {
                return attempt.error("Too many redirects while downloading from PaperMC");
            }
            if is_allowed_download_url(attempt.url(), redirect_origin.as_ref()) {
                attempt.follow()
            } else {
                let msg = format!("Refusing redirect to disallowed URL: {}", attempt.url());
                attempt.error(msg)
            }
        });

        let client = Client::builder()
            .user_agent(USER_AGENT)
            .connect_timeout(Duration::from_secs(15))
            .timeout(Duration::from_secs(300))
            .redirect(redirect_policy)
            .build()
            .context("Failed to initialize HTTP client")?;

        Ok(Self {
            client,
            base_url: base_url.trim_end_matches('/').to_string(),
            test_http_origin,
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
        validate_jar_name(&build.jar_name)?;
        validate_sha256_hex(&build.sha256)?;
        if build.size > MAX_PAPER_JAR_BYTES {
            bail!(
                "Paper JAR declared size ({} bytes) exceeds maximum allowed ({} bytes)",
                build.size,
                MAX_PAPER_JAR_BYTES
            );
        }

        let parsed_url = Url::parse(&build.download_url)
            .with_context(|| format!("Invalid Paper JAR download URL: {}", build.download_url))?;
        if !is_allowed_download_url(&parsed_url, self.test_http_origin.as_ref()) {
            bail!(
                "Refusing to download Paper JAR from disallowed URL: {}",
                build.download_url
            );
        }

        let dir_fd = DirFd::open(dest_dir)?;
        let jar_os = OsStr::new(&build.jar_name);
        let final_path = dest_dir.join(&build.jar_name);

        if let Some(mut existing_file) = dir_fd
            .open_regular_read(jar_os)
            .with_context(|| format!("Failed to inspect existing '{}'", final_path.display()))?
        {
            if verify_sha256_file(&mut existing_file, &build.sha256)
                .with_context(|| format!("Failed to verify '{}'", final_path.display()))?
            {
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

        let mut resp =
            self.client.get(parsed_url).send().with_context(|| {
                format!("Failed to download Paper JAR from {}", build.download_url)
            })?;

        if !resp.status().is_success() {
            bail!(
                "PaperMC download failed with HTTP {} for {}",
                resp.status(),
                build.download_url
            );
        }

        if let Some(content_len) = resp.content_length() {
            if content_len > MAX_PAPER_JAR_BYTES || content_len > build.size {
                bail!(
                    "Paper JAR response Content-Length ({} bytes) exceeds declared size ({} bytes, max {} bytes)",
                    content_len,
                    build.size,
                    MAX_PAPER_JAR_BYTES
                );
            }
        }

        let part_prefix = format!(".{}.part-", build.jar_name);
        sweep_stale_part_files(&dir_fd, &part_prefix);
        let part_mode = Mode::RUSR | Mode::WUSR | Mode::RGRP | Mode::ROTH;
        let (part_name, mut file) = dir_fd
            .create_unique_temp(&part_prefix, "", part_mode)
            .with_context(|| {
                format!(
                    "Failed to create temporary JAR file in '{}'",
                    dest_dir.display()
                )
            })?;
        let part_display = dest_dir.join(&part_name);
        let temp_guard = DirTempFileGuard::new(&dir_fd, part_name.clone());
        let limit = build.size.min(MAX_PAPER_JAR_BYTES);

        let mut hasher = Sha256::new();
        let mut buf = [0u8; 64 * 1024];
        let mut total_read: u64 = 0;

        loop {
            let remaining_with_probe = (limit - total_read).saturating_add(1);
            let to_read = (buf.len() as u64).min(remaining_with_probe) as usize;
            let n = resp
                .read(&mut buf[..to_read])
                .context("Failed while reading Paper JAR download stream")?;
            if n == 0 {
                break;
            }
            if total_read + (n as u64) > limit {
                bail!(
                    "Downloaded Paper JAR exceeds declared size of {} bytes (max {} bytes)",
                    build.size,
                    MAX_PAPER_JAR_BYTES
                );
            }
            total_read += n as u64;
            file.write_all(&buf[..n])
                .with_context(|| format!("Failed to write to {}", part_display.display()))?;
            hasher.update(&buf[..n]);
        }
        file.flush()?;
        drop(file);

        if total_read != build.size {
            bail!(
                "Downloaded Paper JAR size mismatch (expected {} bytes, got {} bytes)",
                build.size,
                total_read
            );
        }

        let actual_hash = hex::encode(hasher.finalize());
        if !actual_hash.eq_ignore_ascii_case(&build.sha256) {
            bail!(
                "Downloaded Paper JAR checksum mismatch (expected {}, got {})",
                build.sha256,
                actual_hash
            );
        }

        dir_fd.ensure_regular_or_absent(jar_os)?;
        dir_fd.rename_child(&part_name, jar_os).with_context(|| {
            format!(
                "Failed to move {} to {}",
                part_display.display(),
                final_path.display()
            )
        })?;
        temp_guard.persist();

        println!("Saved Paper JAR to {}", final_path.display());
        Ok(final_path)
    }
}

fn validate_jar_name(jar_name: &str) -> Result<()> {
    if jar_name.is_empty()
        || jar_name == "."
        || jar_name == ".jar"
        || jar_name.contains('/')
        || jar_name.contains('\\')
        || jar_name.contains("..")
        || !jar_name.ends_with(".jar")
    {
        bail!("Invalid Paper JAR file name: '{jar_name}'");
    }

    let mut components = Path::new(jar_name).components();
    match (components.next(), components.next()) {
        (Some(Component::Normal(_)), None) => Ok(()),
        _ => bail!("Invalid Paper JAR file name: '{jar_name}'"),
    }
}

fn validate_sha256_hex(sha256: &str) -> Result<()> {
    if sha256.len() != 64 || !sha256.bytes().all(|b| b.is_ascii_hexdigit()) {
        bail!("Invalid Paper JAR SHA-256 checksum: expected 64 hex characters");
    }
    Ok(())
}

fn is_loopback_host(host: &str) -> bool {
    host.eq_ignore_ascii_case("localhost")
        || host == "127.0.0.1"
        || host == "[::1]"
        || host == "::1"
}

fn is_allowed_download_url(url: &Url, test_http_origin: Option<&(String, u16)>) -> bool {
    if !url.username().is_empty() || url.password().is_some() {
        return false;
    }

    let Some(host) = url.host_str() else {
        return false;
    };

    match url.scheme() {
        "https" => {
            matches!(url.port(), None | Some(443))
                && ALLOWED_DOWNLOAD_HOSTS
                    .iter()
                    .any(|allowed| host.eq_ignore_ascii_case(allowed))
        }
        "http" => {
            if let Some((test_host, test_port)) = test_http_origin {
                let port = url.port_or_known_default().unwrap_or(80);
                host.eq_ignore_ascii_case(test_host) && port == *test_port
            } else {
                false
            }
        }
        _ => false,
    }
}

fn sweep_stale_part_files(dir_fd: &DirFd, part_prefix: &str) {
    let Ok(names) = dir_fd.list_names() else {
        return;
    };
    for name in names {
        let Some(name_str) = name.to_str() else {
            continue;
        };
        if !name_str.starts_with(part_prefix) {
            continue;
        }
        if let Ok(Some(st)) = dir_fd.stat_child(&name) {
            if stat_file_type(&st) == FileType::RegularFile {
                let _ = dir_fd.unlink_child(&name);
            }
        }
    }
}

fn verify_sha256_file(file: &mut File, expected: &str) -> Result<bool> {
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 64 * 1024];
    let mut total: u64 = 0;
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        total = total.saturating_add(n as u64);
        if total > MAX_PAPER_JAR_BYTES {
            return Ok(false);
        }
        hasher.update(&buf[..n]);
    }
    let actual = hex::encode(hasher.finalize());
    Ok(actual.eq_ignore_ascii_case(expected))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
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
        assert_eq!(fs::read_dir(&tmp).unwrap().count(), 0);

        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn rejects_invalid_jar_names() {
        assert!(validate_jar_name("paper-1.21.4-123.jar").is_ok());

        for bad in [
            "",
            ".",
            "..",
            ".jar",
            "../paper.jar",
            "/tmp/paper.jar",
            "sub/paper.jar",
            "sub\\paper.jar",
            "paper..jar",
            "paper.txt",
        ] {
            assert!(
                validate_jar_name(bad).is_err(),
                "expected jar_name '{bad}' to be rejected"
            );
        }
    }

    #[test]
    fn rejects_disallowed_download_urls_and_invalid_sha256() {
        let valid_sha = "a".repeat(64);
        assert!(validate_sha256_hex(&valid_sha).is_ok());
        assert!(validate_sha256_hex("abcd").is_err());
        assert!(validate_sha256_hex(&"g".repeat(64)).is_err());

        for allowed in [
            "https://fill.papermc.io/v3/projects/paper/paper.jar",
            "https://fill-data.papermc.io/paper.jar",
            "https://api.papermc.io/v2/paper.jar",
        ] {
            let url = Url::parse(allowed).unwrap();
            assert!(
                is_allowed_download_url(&url, None),
                "expected '{allowed}' to be allowed"
            );
        }

        for disallowed in [
            "http://fill.papermc.io/paper.jar",
            "https://evil.example/paper.jar",
            "https://fill.papermc.io:8443/paper.jar",
            "https://user:pass@fill.papermc.io/paper.jar",
            "file:///etc/passwd",
        ] {
            let url = Url::parse(disallowed).unwrap();
            assert!(
                !is_allowed_download_url(&url, None),
                "expected '{disallowed}' to be rejected"
            );
        }

        let client = PaperClient::new().unwrap();
        let tmp = std::env::temp_dir().join(format!("portunus-test-meta-{}", std::process::id()));
        fs::create_dir_all(&tmp).unwrap();

        let bad_url_build = PaperBuild {
            mc_version: "1.21.4".to_string(),
            build_id: 123,
            jar_name: "paper-1.21.4-123.jar".to_string(),
            download_url: "http://fill.papermc.io/paper.jar".to_string(),
            sha256: valid_sha.clone(),
            size: 100,
            min_java_version: Some(21),
        };
        assert!(client.download_jar(&bad_url_build, &tmp).is_err());

        let bad_sha_build = PaperBuild {
            mc_version: "1.21.4".to_string(),
            build_id: 123,
            jar_name: "paper-1.21.4-123.jar".to_string(),
            download_url: "https://fill.papermc.io/paper.jar".to_string(),
            sha256: "not-a-sha256".to_string(),
            size: 100,
            min_java_version: Some(21),
        };
        assert!(client.download_jar(&bad_sha_build, &tmp).is_err());

        let oversized_build = PaperBuild {
            mc_version: "1.21.4".to_string(),
            build_id: 123,
            jar_name: "paper-1.21.4-123.jar".to_string(),
            download_url: "https://fill.papermc.io/paper.jar".to_string(),
            sha256: valid_sha,
            size: MAX_PAPER_JAR_BYTES + 1,
            min_java_version: Some(21),
        };
        assert!(client.download_jar(&oversized_build, &tmp).is_err());

        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn rejects_redirect_off_allowlist_and_leaves_no_part_file() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        thread::spawn(move || {
            if let Ok((mut stream, _)) = listener.accept() {
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut line = String::new();
                while reader.read_line(&mut line).unwrap_or(0) > 0 && line != "\r\n" {
                    line.clear();
                }
                let resp = "HTTP/1.1 302 Found\r\nLocation: https://evil.example/paper.jar\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                let _ = stream.write_all(resp.as_bytes());
            }
        });

        let base_url = format!("http://{addr}");
        let client = PaperClient::with_base_url(&base_url).unwrap();
        let build = PaperBuild {
            mc_version: "1.21.4".to_string(),
            build_id: 123,
            jar_name: "paper-1.21.4-123.jar".to_string(),
            download_url: format!("{base_url}/redirect"),
            sha256: "a".repeat(64),
            size: 100,
            min_java_version: Some(21),
        };

        let tmp = std::env::temp_dir().join(format!("portunus-test-redir-{}", std::process::id()));
        fs::create_dir_all(&tmp).unwrap();

        let err = client.download_jar(&build, &tmp).unwrap_err();
        assert!(
            format!("{err:#}").contains("disallowed URL"),
            "unexpected error: {err:#}"
        );
        assert!(!tmp.join("paper-1.21.4-123.jar").exists());
        assert!(!tmp.join("paper-1.21.4-123.jar.part").exists());
        assert_eq!(fs::read_dir(&tmp).unwrap().count(), 0);

        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn rejects_download_exceeding_declared_size_with_no_part_file() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        thread::spawn(move || {
            if let Ok((mut stream, _)) = listener.accept() {
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut line = String::new();
                while reader.read_line(&mut line).unwrap_or(0) > 0 && line != "\r\n" {
                    line.clear();
                }
                // Send chunked response without Content-Length that exceeds declared size of 5 bytes.
                let resp = "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n14\r\n01234567890123456789\r\n0\r\n\r\n";
                let _ = stream.write_all(resp.as_bytes());
            }
        });

        let base_url = format!("http://{addr}");
        let client = PaperClient::with_base_url(&base_url).unwrap();
        let build = PaperBuild {
            mc_version: "1.21.4".to_string(),
            build_id: 123,
            jar_name: "paper-1.21.4-123.jar".to_string(),
            download_url: format!("{base_url}/oversize.jar"),
            sha256: hex::encode(Sha256::digest(b"01234")),
            size: 5,
            min_java_version: Some(21),
        };

        let tmp =
            std::env::temp_dir().join(format!("portunus-test-oversize-{}", std::process::id()));
        fs::create_dir_all(&tmp).unwrap();

        let err = client.download_jar(&build, &tmp).unwrap_err();
        assert!(
            err.to_string().contains("exceeds declared size"),
            "unexpected error: {err}"
        );
        assert!(!tmp.join("paper-1.21.4-123.jar").exists());
        assert!(!tmp.join("paper-1.21.4-123.jar.part").exists());
        assert_eq!(fs::read_dir(&tmp).unwrap().count(), 0);

        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn download_jar_does_not_follow_symlink_at_jar_name() {
        let jar_bytes = b"fake-paper-jar-content".to_vec();
        let expected_hash = hex::encode(Sha256::digest(&jar_bytes));
        let base_url = spawn_mock_server(vec![(
            "/paper.jar",
            "application/java-archive",
            jar_bytes.clone(),
        )]);

        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root = std::env::temp_dir().join(format!(
            "portunus-jar-symlink-{}-{nanos}",
            std::process::id()
        ));
        let dest_dir = root.join("server");
        let outside = root.join("outside.txt");
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&dest_dir).unwrap();
        fs::write(&outside, &jar_bytes).unwrap();
        std::os::unix::fs::symlink(&outside, dest_dir.join("paper-26.3-270.jar")).unwrap();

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

        let err = client.download_jar(&build, &dest_dir).unwrap_err();
        assert!(
            format!("{err:#}").contains("non-regular"),
            "unexpected error: {err:#}"
        );
        assert_eq!(fs::read(&outside).unwrap(), jar_bytes);

        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn download_jar_does_not_follow_symlink_at_part_name() {
        let jar_bytes = b"fake-paper-jar-content".to_vec();
        let expected_hash = hex::encode(Sha256::digest(&jar_bytes));
        let base_url = spawn_mock_server(vec![(
            "/paper.jar",
            "application/java-archive",
            jar_bytes.clone(),
        )]);

        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root = std::env::temp_dir().join(format!(
            "portunus-part-symlink-{}-{nanos}",
            std::process::id()
        ));
        let dest_dir = root.join("server");
        let outside = root.join("outside.txt");
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&dest_dir).unwrap();
        fs::write(&outside, b"do-not-truncate").unwrap();
        std::os::unix::fs::symlink(&outside, dest_dir.join("paper-26.3-270.jar.part")).unwrap();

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

        let saved = client.download_jar(&build, &dest_dir).unwrap();
        assert_eq!(fs::read(&saved).unwrap(), jar_bytes);
        assert_eq!(fs::read(&outside).unwrap(), b"do-not-truncate");

        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn download_jar_does_not_hang_on_fifo_at_jar_or_part() {
        let jar_bytes = b"fake-paper-jar-content".to_vec();
        let expected_hash = hex::encode(Sha256::digest(&jar_bytes));
        let base_url = spawn_mock_server(vec![(
            "/paper.jar",
            "application/java-archive",
            jar_bytes.clone(),
        )]);

        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root =
            std::env::temp_dir().join(format!("portunus-jar-fifo-{}-{nanos}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();

        let dir_fd = DirFd::open(&root).unwrap();
        rustix::fs::mkfifoat(
            dir_fd.as_borrowed_fd(),
            "paper-26.3-270.jar",
            Mode::RUSR | Mode::WUSR,
        )
        .unwrap();
        rustix::fs::mkfifoat(
            dir_fd.as_borrowed_fd(),
            "paper-26.3-270.jar.part",
            Mode::RUSR | Mode::WUSR,
        )
        .unwrap();
        drop(dir_fd);

        let build = PaperBuild {
            mc_version: "26.3".to_string(),
            build_id: 270,
            jar_name: "paper-26.3-270.jar".to_string(),
            download_url: format!("{base_url}/paper.jar"),
            sha256: expected_hash,
            size: jar_bytes.len() as u64,
            min_java_version: Some(25),
        };

        let (tx, rx) = std::sync::mpsc::channel();
        let root_clone = root.clone();
        let base_clone = base_url.clone();
        thread::spawn(move || {
            let client = PaperClient::with_base_url(&base_clone).unwrap();
            let _ = tx.send(client.download_jar(&build, &root_clone));
        });

        let res = rx
            .recv_timeout(Duration::from_secs(2))
            .expect("download_jar hung on FIFO");
        assert!(res.is_err());

        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn download_jar_sweeps_stale_part_files_without_touching_symlinks() {
        let jar_bytes = b"fake-paper-jar-content".to_vec();
        let expected_hash = hex::encode(Sha256::digest(&jar_bytes));
        let base_url = spawn_mock_server(vec![(
            "/paper.jar",
            "application/java-archive",
            jar_bytes.clone(),
        )]);

        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root =
            std::env::temp_dir().join(format!("portunus-jar-sweep-{}-{nanos}", std::process::id()));
        let dest_dir = root.join("server");
        let outside = root.join("outside.txt");
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&dest_dir).unwrap();
        fs::write(&outside, b"keep-outside").unwrap();

        let stale_regular = dest_dir.join(".paper-26.3-270.jar.part-999-0-0");
        fs::write(&stale_regular, b"stale-partial").unwrap();
        let stale_symlink = dest_dir.join(".paper-26.3-270.jar.part-symlink");
        std::os::unix::fs::symlink(&outside, &stale_symlink).unwrap();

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

        let saved = client.download_jar(&build, &dest_dir).unwrap();
        assert_eq!(fs::read(&saved).unwrap(), jar_bytes);
        assert!(!stale_regular.exists());
        assert!(fs::symlink_metadata(&stale_symlink).is_ok());
        assert_eq!(fs::read(&outside).unwrap(), b"keep-outside");

        let _ = fs::remove_dir_all(&root);
    }
}
