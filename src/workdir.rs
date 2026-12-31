use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use serde_json::Value;
use uuid::Uuid;

use crate::types::workdir::WorkDirCircuit;
pub use crate::types::workdir::{
    WorkDir, WorkDirError, REPLAY_ZSTD_CONTENT_TYPE, SETUP_FORMAT_ZSTD, WORK_DIR_ENV,
    WORK_DIR_SENTINEL, WORK_DIR_SKIP_COOLDOWN, WORK_DIR_TMP_MAX_AGE, WORK_DIR_TMP_SWEEP_INTERVAL,
    WORK_DIR_WRITE_TIMEOUT, WORK_DIR_ZSTD_LEVEL,
};

impl WorkDir {
    pub fn fromEnv() -> Self {
        let root = std::env::var(WORK_DIR_ENV)
            .ok()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
            .map(PathBuf::from);
        Self::new(root, WORK_DIR_WRITE_TIMEOUT, WORK_DIR_SKIP_COOLDOWN)
    }

    pub fn disabled() -> Self {
        Self::new(None, WORK_DIR_WRITE_TIMEOUT, WORK_DIR_SKIP_COOLDOWN)
    }

    pub fn new(root: Option<PathBuf>, timeout: Duration, cooldown: Duration) -> Self {
        Self {
            root,
            circuit: Arc::new(Mutex::new(WorkDirCircuit::default())),
            timeout,
            cooldown,
        }
    }

    pub fn isConfigured(&self) -> bool {
        self.root.is_some()
    }

    pub fn root(&self) -> Option<&Path> {
        self.root.as_deref()
    }

    pub async fn writeReplay(&self, account_id: &str, key: &str, bytes: &[u8]) -> bool {
        if !isValidAccountSegment(account_id) {
            return false;
        }
        let expected_prefix = format!("u/{account_id}/");
        if !key.starts_with(&expected_prefix) {
            return false;
        }
        self.writeBytes("replays", key, bytes).await
    }

    pub async fn appendJsonlLines(
        &self,
        account_id: &str,
        key: &str,
        json_lines: &[Vec<u8>],
    ) -> bool {
        if json_lines.is_empty() {
            return true;
        }
        if !isValidAccountSegment(account_id) {
            return false;
        }
        let expected_prefix = format!("u/{account_id}/");
        if !key.starts_with(&expected_prefix) {
            return false;
        }
        let Some(root) = self.root.clone() else {
            return false;
        };
        let Some(target) = resolveWorkDirPath(&root, "runs", key) else {
            return false;
        };
        if self.isCircuitOpen() {
            return false;
        }

        let lines = json_lines.to_vec();
        let res = self
            .runBlockingWithTimeout(move || appendJsonlWithSentinel(&root, &target, &lines))
            .await;

        match res {
            Ok(()) => {
                self.recordSuccess();
                true
            }
            Err(err) => {
                self.recordFailure(&err);
                false
            }
        }
    }

    pub async fn renameToPacking(
        &self,
        jsonl_key: &str,
        packing_key: &str,
    ) -> std::result::Result<bool, WorkDirError> {
        let Some(root) = self.root.clone() else {
            return Err(WorkDirError::NotConfigured);
        };
        let Some(jsonl_path) = resolveWorkDirPath(&root, "runs", jsonl_key) else {
            return Err(WorkDirError::InvalidPath);
        };
        let Some(packing_path) = resolveWorkDirPath(&root, "runs", packing_key) else {
            return Err(WorkDirError::InvalidPath);
        };
        if self.isCircuitOpen() {
            return Err(WorkDirError::Skipped);
        }

        let res = self
            .runBlockingWithTimeout(move || {
                renameToPackingWithSentinel(&root, &jsonl_path, &packing_path)
            })
            .await;

        match res {
            Ok(found) => {
                self.recordSuccess();
                Ok(found)
            }
            Err(err) => {
                self.recordFailure(&err);
                Err(err)
            }
        }
    }

    pub async fn writeBytes(&self, bucket: &str, key: &str, bytes: &[u8]) -> bool {
        let Some(root) = self.root.clone() else {
            return false;
        };
        let Some(target) = resolveWorkDirPath(&root, bucket, key) else {
            return false;
        };
        if self.isCircuitOpen() {
            return false;
        }

        let data = bytes.to_vec();
        let res = self
            .runBlockingWithTimeout(move || writeAtomicWithSentinel(&root, &target, &data))
            .await;

        match res {
            Ok(()) => {
                self.recordSuccess();
                true
            }
            Err(err) => {
                self.recordFailure(&err);
                false
            }
        }
    }

    pub async fn readBytes(
        &self,
        bucket: &str,
        key: &str,
    ) -> std::result::Result<Option<Vec<u8>>, WorkDirError> {
        let Some(root) = self.root.clone() else {
            return Err(WorkDirError::NotConfigured);
        };
        let Some(target) = resolveWorkDirPath(&root, bucket, key) else {
            return Err(WorkDirError::InvalidPath);
        };
        if self.isCircuitOpen() {
            return Err(WorkDirError::Skipped);
        }

        let res = self
            .runBlockingWithTimeout(move || readWithSentinel(&root, &target))
            .await;

        match res {
            Ok(bytes) => {
                self.recordSuccess();
                Ok(bytes)
            }
            Err(err) => {
                self.recordFailure(&err);
                Err(err)
            }
        }
    }

    pub async fn deleteFile(&self, bucket: &str, key: &str) -> bool {
        let Some(root) = self.root.clone() else {
            return false;
        };
        let Some(target) = resolveWorkDirPath(&root, bucket, key) else {
            return false;
        };
        if self.isCircuitOpen() {
            return false;
        }

        let res = self
            .runBlockingWithTimeout(move || deleteWithSentinel(&root, &target))
            .await;

        match res {
            Ok(()) => {
                self.recordSuccess();
                true
            }
            Err(err) => {
                self.recordFailure(&err);
                false
            }
        }
    }

    pub async fn sweepStaleTmp(
        &self,
        max_age: Duration,
    ) -> std::result::Result<usize, WorkDirError> {
        let Some(root) = self.root.clone() else {
            return Err(WorkDirError::NotConfigured);
        };
        if self.isCircuitOpen() {
            return Err(WorkDirError::Skipped);
        }

        let res = self
            .runBlockingWithTimeout(move || sweepStaleTmpFiles(&root, max_age))
            .await;

        match res {
            Ok(removed) => {
                self.recordSuccess();
                Ok(removed)
            }
            Err(err) => {
                self.recordFailure(&err);
                Err(err)
            }
        }
    }

    async fn runBlockingWithTimeout<T, F>(&self, op: F) -> std::result::Result<T, WorkDirError>
    where
        T: Send + 'static,
        F: FnOnce() -> std::result::Result<T, WorkDirError> + Send + 'static,
    {
        let handle = tokio::task::spawn_blocking(op);
        match tokio::time::timeout(self.timeout, handle).await {
            Ok(Ok(inner)) => inner,
            Ok(Err(join_err)) => Err(WorkDirError::Join(join_err.to_string())),
            Err(_) => Err(WorkDirError::TimedOut),
        }
    }

    fn isCircuitOpen(&self) -> bool {
        let guard = self.circuit.lock().unwrap_or_else(|e| e.into_inner());
        guard
            .unavailable_until
            .is_some_and(|until| Instant::now() < until)
    }

    fn recordSuccess(&self) {
        let mut guard = self.circuit.lock().unwrap_or_else(|e| e.into_inner());
        guard.unavailable_until = None;
        if guard.was_unavailable {
            guard.was_unavailable = false;
            tracing::warn!("Companion working folder is available again");
        }
    }

    fn recordFailure(&self, err: &WorkDirError) {
        let mut guard = self.circuit.lock().unwrap_or_else(|e| e.into_inner());
        guard.unavailable_until = Some(Instant::now() + self.cooldown);
        if !guard.was_unavailable {
            guard.was_unavailable = true;
            tracing::warn!(
                error = %err,
                cooldown_secs = self.cooldown.as_secs(),
                "Companion working folder unavailable; falling back to R2"
            );
        }
    }
}

pub fn isValidAccountSegment(account: &str) -> bool {
    !account.is_empty() && account.bytes().all(|b| b.is_ascii_digit())
}

pub fn resolveWorkDirPath(root: &Path, bucket: &str, key: &str) -> Option<PathBuf> {
    if !matches!(bucket, "runs" | "replays") {
        return None;
    }
    if key.is_empty()
        || key.starts_with('/')
        || key.ends_with('/')
        || key.contains('\\')
        || key.contains('\0')
    {
        return None;
    }

    let mut path = root.join(bucket);
    let mut segments = Vec::new();
    for part in key.split('/') {
        if part.is_empty() || part == "." || part == ".." {
            return None;
        }
        let mut comps = Path::new(part).components();
        match (comps.next(), comps.next()) {
            (Some(Component::Normal(_)), None) => {}
            _ => return None,
        }
        segments.push(part);
        path.push(part);
    }

    if segments.first().copied() == Some("u") {
        let account = segments.get(1).copied()?;
        if !isValidAccountSegment(account) {
            return None;
        }
    }

    Some(path)
}

fn ensureSentinel(root: &Path) -> std::result::Result<(), WorkDirError> {
    let sentinel = root.join(WORK_DIR_SENTINEL);
    match fs::metadata(&sentinel) {
        Ok(meta) if meta.is_file() => Ok(()),
        Ok(_) => Err(WorkDirError::MissingSentinel),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            Err(WorkDirError::MissingSentinel)
        }
        Err(err) => Err(WorkDirError::Io(err)),
    }
}

fn writeAtomicWithSentinel(
    root: &Path,
    target: &Path,
    bytes: &[u8],
) -> std::result::Result<(), WorkDirError> {
    ensureSentinel(root)?;
    let parent = target.parent().ok_or(WorkDirError::InvalidPath)?;
    fs::create_dir_all(parent)?;

    let file_name = target
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or(WorkDirError::InvalidPath)?;
    let tmp_name = format!(".{file_name}.{}.tmp", Uuid::new_v4());
    let tmp_path = parent.join(tmp_name);

    let write_res: std::result::Result<(), WorkDirError> = (|| {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp_path)?;
        file.write_all(bytes)?;
        file.sync_data()?;
        drop(file);
        fs::rename(&tmp_path, target)?;
        Ok(())
    })();

    if write_res.is_err() {
        let _ = fs::remove_file(&tmp_path);
    }
    write_res
}

fn readWithSentinel(
    root: &Path,
    target: &Path,
) -> std::result::Result<Option<Vec<u8>>, WorkDirError> {
    ensureSentinel(root)?;
    match fs::read(target) {
        Ok(bytes) => Ok(Some(bytes)),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(WorkDirError::Io(err)),
    }
}

fn appendJsonlWithSentinel(
    root: &Path,
    target: &Path,
    json_lines: &[Vec<u8>],
) -> std::result::Result<(), WorkDirError> {
    ensureSentinel(root)?;
    let parent = target.parent().ok_or(WorkDirError::InvalidPath)?;
    fs::create_dir_all(parent)?;

    let mut file = OpenOptions::new().create(true).append(true).open(target)?;
    for line in json_lines {
        let mut record = Vec::with_capacity(1 + line.len());
        record.push(b'\n');
        record.extend_from_slice(line);
        file.write_all(&record)?;
    }
    file.sync_data()?;
    Ok(())
}

fn renameToPackingWithSentinel(
    root: &Path,
    jsonl_path: &Path,
    packing_path: &Path,
) -> std::result::Result<bool, WorkDirError> {
    ensureSentinel(root)?;
    let jsonl_exists = match fs::metadata(jsonl_path) {
        Ok(meta) => meta.is_file(),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => false,
        Err(err) => return Err(WorkDirError::Io(err)),
    };
    let packing_exists = match fs::metadata(packing_path) {
        Ok(meta) => meta.is_file(),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => false,
        Err(err) => return Err(WorkDirError::Io(err)),
    };

    match (jsonl_exists, packing_exists) {
        (false, false) => Ok(false),
        (false, true) => Ok(true),
        (true, false) => {
            fs::rename(jsonl_path, packing_path)?;
            Ok(true)
        }
        (true, true) => {
            let extra = fs::read(jsonl_path)?;
            if !extra.is_empty() {
                let mut file = OpenOptions::new().append(true).open(packing_path)?;
                if !extra.starts_with(b"\n") {
                    file.write_all(b"\n")?;
                }
                file.write_all(&extra)?;
                file.sync_data()?;
            }
            match fs::remove_file(jsonl_path) {
                Ok(()) => {}
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => return Err(WorkDirError::Io(err)),
            }
            Ok(true)
        }
    }
}

pub fn parseJsonlBytes(bytes: &[u8]) -> Vec<Value> {
    let mut out = Vec::new();
    for raw_line in bytes.split(|&b| b == b'\n') {
        let trimmed = raw_line
            .iter()
            .position(|b| !b.is_ascii_whitespace())
            .and_then(|start| {
                raw_line
                    .iter()
                    .rposition(|b| !b.is_ascii_whitespace())
                    .map(|end| &raw_line[start..=end])
            });
        let Some(line) = trimmed else {
            continue;
        };
        if let Ok(val) = serde_json::from_slice::<Value>(line) {
            out.push(val);
        }
    }
    out
}

fn deleteWithSentinel(root: &Path, target: &Path) -> std::result::Result<(), WorkDirError> {
    ensureSentinel(root)?;
    match fs::remove_file(target) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(WorkDirError::Io(err)),
    }
}

pub fn sweepStaleTmpFiles(
    root: &Path,
    max_age: Duration,
) -> std::result::Result<usize, WorkDirError> {
    ensureSentinel(root)?;
    let cutoff = SystemTime::now()
        .checked_sub(max_age)
        .unwrap_or(SystemTime::UNIX_EPOCH);
    let mut stack = vec![root.to_path_buf()];
    let mut removed = 0usize;

    while let Some(dir) = stack.pop() {
        let entries = match fs::read_dir(&dir) {
            Ok(entries) => entries,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
            Err(err) => return Err(WorkDirError::Io(err)),
        };

        for entry in entries {
            let entry = match entry {
                Ok(entry) => entry,
                Err(_) => continue,
            };
            let file_type = match entry.file_type() {
                Ok(ft) => ft,
                Err(_) => continue,
            };
            let path = entry.path();
            if file_type.is_dir() {
                stack.push(path);
                continue;
            }
            if !file_type.is_file() {
                continue;
            }
            let is_tmp = path
                .file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|name| name.ends_with(".tmp"));
            if !is_tmp {
                continue;
            }
            let Ok(meta) = entry.metadata() else {
                continue;
            };
            let Ok(modified) = meta.modified() else {
                continue;
            };
            if modified <= cutoff && fs::remove_file(&path).is_ok() {
                removed += 1;
            }
        }
    }

    Ok(removed)
}

pub fn spawnTmpSweepLoop(work_dir: WorkDir) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(WORK_DIR_TMP_SWEEP_INTERVAL);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        interval.tick().await;
        loop {
            interval.tick().await;
            if !work_dir.isConfigured() {
                continue;
            }
            if let Ok(removed) = work_dir.sweepStaleTmp(WORK_DIR_TMP_MAX_AGE).await {
                if removed > 0 {
                    tracing::info!(removed, "Swept stale temporary files from working folder");
                }
            }
        }
    })
}

pub fn zstdBytes(input: &[u8], level: i32) -> std::io::Result<Vec<u8>> {
    zstd::stream::encode_all(input, level)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs::File;

    fn tempWorkDirRoot(label: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("umamoe-ingest-workdir-{label}-{}", Uuid::new_v4()));
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn validatesNumericAccountAndRejectsTraversal() {
        assert!(isValidAccountSegment("123456789"));
        assert!(!isValidAccountSegment(""));
        assert!(!isValidAccountSegment("owner"));
        assert!(!isValidAccountSegment("123/456"));
        assert!(!isValidAccountSegment(".."));
        assert!(!isValidAccountSegment("123..456"));

        let root = Path::new("/work");
        assert_eq!(
            resolveWorkDirPath(root, "replays", "u/12345/2026-12/id.json.zst"),
            Some(
                root.join("replays")
                    .join("u")
                    .join("12345")
                    .join("2026-12")
                    .join("id.json.zst")
            )
        );
        assert!(resolveWorkDirPath(root, "replays", "u/owner/2026-12/id.json.zst").is_none());
        assert!(resolveWorkDirPath(root, "replays", "u/../2026-12/id.json.zst").is_none());
        assert!(resolveWorkDirPath(root, "replays", "u/123/../../etc/passwd").is_none());
        assert!(resolveWorkDirPath(root, "replays", "/u/123/file.zst").is_none());
        assert!(resolveWorkDirPath(root, "replays", "u\\123\\file.zst").is_none());
        assert!(resolveWorkDirPath(root, "other", "u/123/file.zst").is_none());
    }

    #[tokio::test]
    async fn writesReadsAndDeletesAtomicallyWhenSentinelExists() {
        let root = tempWorkDirRoot("atomic");
        File::create(root.join(WORK_DIR_SENTINEL)).unwrap();
        let work_dir = WorkDir::new(
            Some(root.clone()),
            Duration::from_secs(2),
            Duration::from_secs(30),
        );

        let key = "u/280420104509/2026-12/replay-1.json.zst";
        let compressed = zstdBytes(br#"{"race_id":1}"#, WORK_DIR_ZSTD_LEVEL).unwrap();
        assert!(compressed.starts_with(&[0x28, 0xb5, 0x2f, 0xfd]));

        assert!(work_dir.writeReplay("280420104509", key, &compressed).await);
        let stored = work_dir.readBytes("replays", key).await.unwrap();
        assert_eq!(stored.as_deref(), Some(compressed.as_slice()));

        assert!(work_dir.deleteFile("replays", key).await);
        assert_eq!(work_dir.readBytes("replays", key).await.unwrap(), None);

        let _ = fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn skipsWriteWhenSentinelMissingOrAccountInvalid() {
        let root = tempWorkDirRoot("missing-sentinel");
        let work_dir = WorkDir::new(
            Some(root.clone()),
            Duration::from_secs(2),
            Duration::from_secs(30),
        );

        assert!(
            !work_dir
                .writeReplay("12345", "u/12345/2026-12/id.json.zst", b"payload")
                .await
        );
        assert!(work_dir.isCircuitOpen());

        File::create(root.join(WORK_DIR_SENTINEL)).unwrap();
        assert!(
            !work_dir
                .writeReplay("12345", "u/12345/2026-12/id.json.zst", b"payload")
                .await
        );

        let fresh = WorkDir::new(
            Some(root.clone()),
            Duration::from_secs(2),
            Duration::from_secs(30),
        );
        assert!(
            !fresh
                .writeReplay("../12345", "u/../12345/2026-12/id.json.zst", b"payload")
                .await
        );
        assert!(!fresh.isCircuitOpen());

        let _ = fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn opensCircuitAfterTimeoutAndRecoversAfterCooldown() {
        let root = tempWorkDirRoot("timeout");
        File::create(root.join(WORK_DIR_SENTINEL)).unwrap();
        let work_dir = WorkDir::new(
            Some(root.clone()),
            Duration::from_millis(40),
            Duration::from_millis(120),
        );

        let err = work_dir
            .runBlockingWithTimeout(|| {
                std::thread::sleep(Duration::from_millis(150));
                Ok(())
            })
            .await
            .unwrap_err();
        assert!(matches!(err, WorkDirError::TimedOut));
        work_dir.recordFailure(&err);

        assert!(work_dir.isCircuitOpen());
        assert!(
            !work_dir
                .writeReplay("12345", "u/12345/2026-12/id.json.zst", b"fast")
                .await
        );

        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(!work_dir.isCircuitOpen());
        assert!(
            work_dir
                .writeReplay("12345", "u/12345/2026-12/id.json.zst", b"recovered")
                .await
        );
        assert!(
            !work_dir
                .circuit
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .was_unavailable
        );

        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn sweepsOnlyExpiredTmpFiles() {
        let root = tempWorkDirRoot("sweep");
        File::create(root.join(WORK_DIR_SENTINEL)).unwrap();
        let nested = root.join("replays").join("u").join("12345").join("2026-12");
        fs::create_dir_all(&nested).unwrap();

        let old_tmp = nested.join(".a.tmp");
        let fresh_tmp = nested.join(".b.tmp");
        let live_replay = nested.join("c.json.zst");

        let old_file = File::create(&old_tmp).unwrap();
        old_file
            .set_modified(SystemTime::now() - Duration::from_secs(7200))
            .unwrap();
        File::create(&fresh_tmp).unwrap();
        File::create(&live_replay).unwrap();

        let removed = sweepStaleTmpFiles(&root, Duration::from_secs(3600)).unwrap();
        assert_eq!(removed, 1);
        assert!(!old_tmp.exists());
        assert!(fresh_tmp.exists());
        assert!(live_replay.exists());

        let _ = fs::remove_dir_all(&root);
    }

    #[tokio::test]
    async fn appendsJsonlLinesToleratesTruncatedTrailingLineAndMergesPackingRecovery() {
        let root = tempWorkDirRoot("jsonl");
        File::create(root.join(WORK_DIR_SENTINEL)).unwrap();
        let work_dir = WorkDir::new(
            Some(root.clone()),
            Duration::from_secs(2),
            Duration::from_secs(30),
        );

        let prefix = "u/12345/runs/manual/2026-12/run-1";
        let jsonl_key = format!("{prefix}.jsonl");
        let packing_key = format!("{prefix}.packing.jsonl");

        let line1 = br#"{"turn_doc":{"v":2,"turn":1}}"#.to_vec();
        let line2 = br#"{"run_doc":{"v":2,"status":"in_progress"}}"#.to_vec();
        assert!(
            work_dir
                .appendJsonlLines("12345", &jsonl_key, &[line1, line2])
                .await
        );

        let target = resolveWorkDirPath(&root, "runs", &jsonl_key).unwrap();
        {
            let mut f = OpenOptions::new().append(true).open(&target).unwrap();
            f.write_all(b"\n{\"turn_doc\":{\"v\":2,\"turn\":2").unwrap();
            f.sync_data().unwrap();
        }

        let raw = work_dir
            .readBytes("runs", &jsonl_key)
            .await
            .unwrap()
            .unwrap();
        let parsed = parseJsonlBytes(&raw);
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed[0]["turn_doc"]["turn"], 1);
        assert_eq!(parsed[1]["run_doc"]["status"], "in_progress");

        assert!(work_dir
            .renameToPacking(&jsonl_key, &packing_key)
            .await
            .unwrap());
        assert_eq!(work_dir.readBytes("runs", &jsonl_key).await.unwrap(), None);

        let line3 = br#"{"turn_doc":{"v":2,"turn":3}}"#.to_vec();
        assert!(
            work_dir
                .appendJsonlLines("12345", &jsonl_key, &[line3])
                .await
        );
        assert!(work_dir
            .renameToPacking(&jsonl_key, &packing_key)
            .await
            .unwrap());

        let packed_raw = work_dir
            .readBytes("runs", &packing_key)
            .await
            .unwrap()
            .unwrap();
        let packed_parsed = parseJsonlBytes(&packed_raw);
        assert_eq!(packed_parsed.len(), 3);
        assert_eq!(packed_parsed[2]["turn_doc"]["turn"], 3);

        let _ = fs::remove_dir_all(&root);
    }
}
