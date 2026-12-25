//! Checkpoint manager for creating and loading snapshots.

use crate::cache::storage::CacheStorage;
use crate::checkpoint::format::FormatError;
use crate::checkpoint::reader::SnapshotReader;
use crate::checkpoint::writer::{SnapshotMetadata, SnapshotWriter};
use crate::metrics::facade::{counter_inc, gauge_set, histogram_record};
use bytes::Bytes;
use parking_lot::RwLock;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tracing::{debug, error, info, warn};

/// Configuration for checkpointing.
#[derive(Debug, Clone)]
pub struct CheckpointConfig {
    /// Directory to store snapshots
    pub dir: PathBuf,

    /// Create snapshot after this many log entries
    pub log_threshold: u64,

    /// Create snapshot after this interval
    pub time_interval: Duration,

    /// Maximum number of snapshots to keep
    pub max_snapshots: usize,

    /// Whether to compress snapshots
    pub compress: bool,

    /// Whether checkpointing is enabled
    pub enabled: bool,

    /// Backpressure threshold multiplier (applies backpressure when entries
    /// exceed log_threshold * backpressure_multiplier during snapshot)
    pub backpressure_multiplier: u64,

    /// Minimum free disk space required (in bytes) to create a snapshot
    /// Default: 100MB
    pub min_free_space: u64,

    /// Estimated average entry size for disk space calculations
    /// Default: 1KB
    pub avg_entry_size: u64,

    /// Minimum interval between snapshot attempts after a failure
    /// Prevents retry storms on persistent errors (e.g., disk full)
    /// Default: 60 seconds
    pub error_backoff: Duration,
}

impl Default for CheckpointConfig {
    fn default() -> Self {
        Self {
            dir: PathBuf::from("./checkpoints"),
            log_threshold: 10_000,
            time_interval: Duration::from_secs(300), // 5 minutes
            max_snapshots: 3,
            compress: true,
            enabled: true,
            backpressure_multiplier: 2,
            min_free_space: 100 * 1024 * 1024, // 100MB
            avg_entry_size: 1024,              // 1KB
            error_backoff: Duration::from_secs(60),
        }
    }
}

impl CheckpointConfig {
    /// Create a new configuration with the given directory.
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self {
            dir: dir.into(),
            ..Default::default()
        }
    }

    /// Set the log threshold.
    pub fn with_log_threshold(mut self, threshold: u64) -> Self {
        self.log_threshold = threshold;
        self
    }

    /// Set the time interval.
    pub fn with_time_interval(mut self, interval: Duration) -> Self {
        self.time_interval = interval;
        self
    }

    /// Set compression.
    pub fn with_compression(mut self, compress: bool) -> Self {
        self.compress = compress;
        self
    }

    /// Set max snapshots to keep.
    pub fn with_max_snapshots(mut self, max: usize) -> Self {
        self.max_snapshots = max;
        self
    }

    /// Set minimum free disk space required for snapshots (in bytes).
    ///
    /// Default is 100MB. For testing environments with limited disk space,
    /// this can be lowered.
    pub fn with_min_free_space(mut self, bytes: u64) -> Self {
        self.min_free_space = bytes;
        self
    }
}

/// Information about a snapshot file.
#[derive(Debug, Clone)]
pub struct SnapshotInfo {
    /// Path to the snapshot file
    pub path: PathBuf,

    /// Raft index
    pub raft_index: u64,

    /// Raft term
    pub raft_term: u64,

    /// When the snapshot was created
    pub timestamp: u64,

    /// Number of entries
    pub entry_count: u64,

    /// File size in bytes
    pub file_size: u64,
}

/// Checkpoint manager that handles snapshot creation and recovery.
pub struct CheckpointManager {
    /// Configuration
    config: CheckpointConfig,

    /// Cache storage reference
    storage: Arc<CacheStorage>,

    /// Current snapshot info
    current_snapshot: RwLock<Option<SnapshotInfo>>,

    /// Last snapshot index
    last_snapshot_index: AtomicU64,

    /// Entries since last snapshot
    entries_since_snapshot: AtomicU64,

    /// Last snapshot time
    last_snapshot_time: RwLock<Instant>,

    /// Last error time (for backoff on failures)
    last_error_time: RwLock<Option<Instant>>,

    /// Whether a snapshot is in progress
    snapshot_in_progress: AtomicBool,
}

impl CheckpointManager {
    /// Create a new checkpoint manager.
    ///
    /// On initialization, scans existing snapshots to restore the last snapshot index,
    /// ensuring proper ordering is maintained across restarts.
    pub fn new(config: CheckpointConfig, storage: Arc<CacheStorage>) -> Result<Self, FormatError> {
        // Create checkpoint directory if it doesn't exist
        if config.enabled {
            fs::create_dir_all(&config.dir)?;

            // Clean up any orphaned temp files from interrupted snapshots
            Self::cleanup_temp_files(&config.dir)?;
        }

        // Scan existing snapshots to find the max raft_index for proper sequence ordering
        let (last_snapshot_index, current_snapshot) = if config.enabled {
            Self::scan_existing_snapshots(&config.dir)?
        } else {
            (0, None)
        };

        if last_snapshot_index > 0 {
            info!(
                last_snapshot_index,
                "Restored checkpoint sequence from existing snapshots"
            );
        }

        Ok(Self {
            config,
            storage,
            current_snapshot: RwLock::new(current_snapshot),
            last_snapshot_index: AtomicU64::new(last_snapshot_index),
            entries_since_snapshot: AtomicU64::new(0),
            last_snapshot_time: RwLock::new(Instant::now()),
            last_error_time: RwLock::new(None),
            snapshot_in_progress: AtomicBool::new(false),
        })
    }

    /// Scan existing snapshots in the checkpoint directory to find the max raft_index.
    ///
    /// This ensures proper sequence ordering is maintained across restarts.
    fn scan_existing_snapshots(dir: &Path) -> Result<(u64, Option<SnapshotInfo>), FormatError> {
        if !dir.exists() {
            return Ok((0, None));
        }

        let mut max_index = 0u64;
        let mut latest_snapshot: Option<SnapshotInfo> = None;

        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let path = entry.path();

            if !path.is_file() {
                continue;
            }

            let filename = match path.file_name().and_then(|n| n.to_str()) {
                Some(name) => name,
                None => continue,
            };

            if !filename.starts_with("snapshot-") {
                continue;
            }

            // Try to read the snapshot header
            match SnapshotReader::open(&path) {
                Ok(reader) => {
                    let header = reader.header();
                    if header.raft_index > max_index {
                        max_index = header.raft_index;
                        latest_snapshot = Some(SnapshotInfo {
                            path: path.clone(),
                            raft_index: header.raft_index,
                            raft_term: header.raft_term,
                            timestamp: header.timestamp,
                            entry_count: header.entry_count,
                            file_size: entry.metadata().map(|m| m.len()).unwrap_or(0),
                        });
                    }
                }
                Err(e) => {
                    debug!(path = %path.display(), error = %e, "Failed to read snapshot during init scan");
                }
            }
        }

        Ok((max_index, latest_snapshot))
    }

    /// Remove orphaned .tmp files from a previous interrupted snapshot.
    fn cleanup_temp_files(dir: &Path) -> Result<(), FormatError> {
        if !dir.exists() {
            return Ok(());
        }

        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let path = entry.path();

            if path.is_file() {
                if let Some(ext) = path.extension() {
                    if ext == "tmp" {
                        debug!(path = %path.display(), "Removing orphaned temp file");
                        if let Err(e) = fs::remove_file(&path) {
                            warn!(path = %path.display(), error = %e, "Failed to remove temp file");
                        }
                    }
                }
            }
        }

        Ok(())
    }

    /// Get the configuration.
    pub fn config(&self) -> &CheckpointConfig {
        &self.config
    }

    /// Get the last snapshot index.
    pub fn last_snapshot_index(&self) -> u64 {
        self.last_snapshot_index.load(Ordering::SeqCst)
    }

    /// Get entries since last snapshot.
    pub fn entries_since_snapshot(&self) -> u64 {
        self.entries_since_snapshot.load(Ordering::Relaxed)
    }

    /// Increment entries since snapshot counter.
    ///
    /// Returns `Ok(())` normally, or `Err(Backpressure)` if too many entries
    /// have accumulated while a snapshot is in progress.
    pub fn record_entry(&self) -> Result<(), FormatError> {
        let queued = self.entries_since_snapshot.fetch_add(1, Ordering::Relaxed) + 1;

        // Apply backpressure if snapshot is in progress and queue is too large
        // Use Acquire ordering to properly synchronize with SeqCst/Release stores
        if self.snapshot_in_progress.load(Ordering::Acquire) {
            let threshold = self.config.log_threshold * self.config.backpressure_multiplier;
            if queued > threshold {
                return Err(FormatError::Backpressure { queued });
            }
        }

        Ok(())
    }

    /// Increment entries counter without backpressure check.
    /// Use this for internal operations that should not be rejected.
    pub fn record_entry_unchecked(&self) {
        self.entries_since_snapshot.fetch_add(1, Ordering::Relaxed);
    }

    /// Check if there's enough disk space for a snapshot.
    fn check_disk_space(&self) -> Result<(), FormatError> {
        let entry_count = self.storage.entry_count();
        let estimated_size = entry_count * self.config.avg_entry_size;

        // Use 2x safety margin
        let required = (estimated_size * 2).max(self.config.min_free_space);

        // Try to get available space
        match Self::get_available_space(&self.config.dir) {
            Ok(available) => {
                if available < required {
                    warn!(
                        available_mb = available / (1024 * 1024),
                        required_mb = required / (1024 * 1024),
                        "Insufficient disk space for snapshot"
                    );
                    return Err(FormatError::InsufficientDiskSpace {
                        available,
                        required,
                    });
                }
                debug!(
                    available_mb = available / (1024 * 1024),
                    estimated_mb = estimated_size / (1024 * 1024),
                    "Disk space check passed"
                );
                Ok(())
            }
            Err(e) => {
                // Log warning but don't fail - disk space check is best-effort
                warn!(error = %e, "Failed to check disk space, proceeding anyway");
                Ok(())
            }
        }
    }

    /// Get available disk space for a path.
    #[cfg(unix)]
    fn get_available_space(path: &Path) -> Result<u64, std::io::Error> {
        use std::ffi::CString;
        use std::os::unix::ffi::OsStrExt;

        // Convert path to CString for statvfs
        let path_bytes = path.as_os_str().as_bytes();
        let c_path = CString::new(path_bytes).map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::InvalidInput, "path contains null byte")
        })?;

        // Use libc::statvfs to get filesystem statistics
        let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
        let result = unsafe { libc::statvfs(c_path.as_ptr(), &mut stat) };

        if result == 0 {
            // Available space = f_bavail (blocks available to non-root) * f_frsize (fragment size)
            let available = (stat.f_bavail as u64).saturating_mul(stat.f_frsize as u64);
            Ok(available)
        } else {
            Err(std::io::Error::last_os_error())
        }
    }

    /// Get available disk space for a path.
    #[cfg(windows)]
    fn get_available_space(path: &Path) -> Result<u64, std::io::Error> {
        use std::os::windows::ffi::OsStrExt;

        // Use GetDiskFreeSpaceExW
        extern "system" {
            fn GetDiskFreeSpaceExW(
                lpDirectoryName: *const u16,
                lpFreeBytesAvailableToCaller: *mut u64,
                lpTotalNumberOfBytes: *mut u64,
                lpTotalNumberOfFreeBytes: *mut u64,
            ) -> i32;
        }

        let path_str = path.as_os_str();
        let wide: Vec<u16> = path_str.encode_wide().chain(std::iter::once(0)).collect();

        let mut free_bytes_available: u64 = 0;
        let mut total_bytes: u64 = 0;
        let mut total_free_bytes: u64 = 0;

        let result = unsafe {
            GetDiskFreeSpaceExW(
                wide.as_ptr(),
                &mut free_bytes_available,
                &mut total_bytes,
                &mut total_free_bytes,
            )
        };

        if result != 0 {
            Ok(free_bytes_available)
        } else {
            Err(std::io::Error::last_os_error())
        }
    }

    #[cfg(not(any(unix, windows)))]
    fn get_available_space(_path: &Path) -> Result<u64, std::io::Error> {
        // Unsupported platform - return large value to not block
        Ok(u64::MAX)
    }

    /// Record that a step needed for a snapshot has failed, see
    /// `CheckpointConfig::error_backoff`.
    pub(crate) fn record_failure(&self) {
        *self.last_error_time.write() = Some(Instant::now());
    }

    /// Check if a snapshot should be created.
    pub fn should_snapshot(&self) -> bool {
        if !self.config.enabled {
            return false;
        }

        // Use Acquire ordering to properly synchronize with SeqCst/Release stores
        if self.snapshot_in_progress.load(Ordering::Acquire) {
            return false;
        }

        // Check error backoff - don't retry too quickly after failures
        if let Some(error_time) = *self.last_error_time.read() {
            if error_time.elapsed() < self.config.error_backoff {
                return false;
            }
        }

        // Check log threshold
        if self.entries_since_snapshot() >= self.config.log_threshold {
            return true;
        }

        // Check time interval
        let elapsed = self.last_snapshot_time.read().elapsed();
        if elapsed >= self.config.time_interval {
            return true;
        }

        false
    }

    /// Create a snapshot of the current cache state.
    ///
    /// This method runs the heavy IO work on a blocking thread pool to avoid
    /// starving Tokio worker threads during large snapshot operations.
    #[allow(unused_variables)]
    pub async fn create_snapshot(
        &self,
        raft_index: u64,
        raft_term: u64,
    ) -> Result<SnapshotMetadata, FormatError> {
        let start_time = Instant::now();

        if !self.config.enabled {
            return Err(FormatError::Io(std::io::Error::other(
                "checkpointing disabled",
            )));
        }

        // Set in-progress flag
        if self
            .snapshot_in_progress
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            counter_inc!("crema_checkpoint_backpressure_total");
            return Err(FormatError::SnapshotInProgress);
        }

        // Check disk space before starting
        if let Err(e) = self.check_disk_space() {
            self.snapshot_in_progress.store(false, Ordering::SeqCst);
            *self.last_error_time.write() = Some(Instant::now());
            return Err(e);
        }

        // Collect entries from cache with expiration times (this is relatively fast)
        // We collect before spawn_blocking to avoid Send issues with Moka iterator
        let entries: Vec<(Bytes, Bytes, Option<u64>)> =
            self.storage.collect_entries_with_expiration();
        let config = self.config.clone();

        // Run heavy IO work on blocking thread pool
        let result = tokio::task::spawn_blocking(move || {
            Self::create_snapshot_sync(&config, entries, raft_index, raft_term)
        })
        .await;

        // CRITICAL: Always clear in-progress flag, even on panic/JoinError
        // This prevents the flag from being stuck forever
        self.snapshot_in_progress.store(false, Ordering::SeqCst);

        // Now handle the result
        let result = result.map_err(|e| {
            tracing::error!(error = %e, "Snapshot task panicked or was cancelled");
            FormatError::Io(std::io::Error::other(e))
        })?;

        match &result {
            Ok(metadata) => {
                // Clear error time on success
                *self.last_error_time.write() = None;

                // Update state
                self.last_snapshot_index
                    .store(metadata.raft_index, Ordering::SeqCst);
                self.entries_since_snapshot.store(0, Ordering::Relaxed);
                *self.last_snapshot_time.write() = Instant::now();

                // Record metrics
                counter_inc!("crema_checkpoint_created_total", "success" => "true");
                histogram_record!(
                    "crema_checkpoint_create_duration_seconds",
                    start_time.elapsed().as_secs_f64()
                );
                gauge_set!("crema_checkpoint_size_bytes", metadata.file_size as f64);
                gauge_set!("crema_checkpoint_entries", metadata.entry_count as f64);
                gauge_set!(
                    "crema_checkpoint_compression_ratio",
                    metadata.compression_ratio()
                );

                // Update current snapshot info
                let final_path = self.config.dir.join(format!(
                    "snapshot-{:016x}-{:016x}.{}",
                    raft_index,
                    raft_term,
                    if self.config.compress { "lz4" } else { "dat" }
                ));
                *self.current_snapshot.write() = Some(SnapshotInfo {
                    path: final_path,
                    raft_index,
                    raft_term,
                    timestamp: metadata.timestamp,
                    entry_count: metadata.entry_count,
                    file_size: metadata.file_size,
                });

                // Cleanup old snapshots
                if let Err(e) = self.cleanup_old_snapshots() {
                    warn!(error = %e, "Failed to cleanup old snapshots");
                    counter_inc!("crema_checkpoint_cleanup_total", "success" => "false");
                } else {
                    counter_inc!("crema_checkpoint_cleanup_total", "success" => "true");
                }

                info!(
                    raft_index,
                    entry_count = metadata.entry_count,
                    file_size = metadata.file_size,
                    compression_ratio = format!("{:.2}", metadata.compression_ratio()),
                    "Snapshot created"
                );
            }
            Err(_) => {
                // Record error time for backoff
                *self.last_error_time.write() = Some(Instant::now());
                counter_inc!("crema_checkpoint_created_total", "success" => "false");
                histogram_record!(
                    "crema_checkpoint_create_duration_seconds",
                    start_time.elapsed().as_secs_f64()
                );
            }
        }

        result
    }

    /// Synchronous snapshot creation (runs on blocking thread pool).
    fn create_snapshot_sync(
        config: &CheckpointConfig,
        entries: Vec<(Bytes, Bytes, Option<u64>)>,
        raft_index: u64,
        raft_term: u64,
    ) -> Result<SnapshotMetadata, FormatError> {
        let filename = format!(
            "snapshot-{:016x}-{:016x}.{}",
            raft_index,
            raft_term,
            if config.compress { "lz4" } else { "dat" }
        );
        let temp_filename = format!("{}.tmp", filename);
        let temp_path = config.dir.join(&temp_filename);
        let final_path = config.dir.join(&filename);

        // Create writer (writes to temp file)
        let mut writer = SnapshotWriter::new(&temp_path, raft_index, raft_term, config.compress)?;

        // Write all cache entries with expiration times
        // Note: CacheStorage stores expiration in milliseconds, checkpoint format uses nanoseconds
        for (key, value, expires_at_ms) in &entries {
            // Convert milliseconds to nanoseconds for checkpoint format
            // Use checked_mul to prevent overflow, cap at u64::MAX if overflow
            let expires_at_ns = expires_at_ms.map(|ms| ms.saturating_mul(1_000_000));
            writer.write_raw_entry(key, value, expires_at_ns)?;
        }

        // Finalize snapshot (includes sync_all on the file)
        let metadata = writer.finalize()?;

        // Atomic rename: temp file -> final file
        fs::rename(&temp_path, &final_path).map_err(|e| {
            // Clean up temp file on rename failure
            let _ = fs::remove_file(&temp_path);
            FormatError::Io(e)
        })?;

        // Sync parent directory for durability
        // This ensures the directory entry is persisted after rename
        if let Some(parent) = final_path.parent() {
            if let Ok(dir) = File::open(parent) {
                if let Err(e) = dir.sync_all() {
                    warn!(error = %e, "Failed to sync parent directory");
                }
            }
        }

        Ok(metadata)
    }

    /// Find the latest snapshot in the checkpoint directory.
    pub fn find_latest_snapshot(&self) -> Result<Option<SnapshotInfo>, FormatError> {
        if !self.config.enabled {
            return Ok(None);
        }

        let mut snapshots = self.list_snapshots()?;

        // Sort by raft_index descending
        snapshots.sort_by(|a, b| b.raft_index.cmp(&a.raft_index));

        Ok(snapshots.into_iter().next())
    }

    /// List all snapshots in the checkpoint directory.
    pub fn list_snapshots(&self) -> Result<Vec<SnapshotInfo>, FormatError> {
        let mut snapshots = Vec::new();

        if !self.config.dir.exists() {
            return Ok(snapshots);
        }

        for entry in fs::read_dir(&self.config.dir)? {
            let entry = entry?;
            let path = entry.path();

            if !path.is_file() {
                continue;
            }

            let filename = match path.file_name().and_then(|n| n.to_str()) {
                Some(name) => name,
                None => {
                    // Non-UTF8 filename - log and skip
                    tracing::warn!(
                        path = ?path,
                        "Skipping file with non-UTF8 filename in checkpoint directory"
                    );
                    continue;
                }
            };
            if !filename.starts_with("snapshot-") {
                continue;
            }

            // Try to read the snapshot
            match SnapshotReader::open(&path) {
                Ok(reader) => {
                    let header = reader.header();
                    snapshots.push(SnapshotInfo {
                        path: path.clone(),
                        raft_index: header.raft_index,
                        raft_term: header.raft_term,
                        timestamp: header.timestamp,
                        entry_count: header.entry_count,
                        file_size: entry.metadata()?.len(),
                    });
                }
                Err(e) => {
                    warn!(path = %path.display(), error = %e, "Failed to read snapshot");
                }
            }
        }

        Ok(snapshots)
    }

    /// Load a snapshot into the cache.
    #[allow(unused_variables)]
    pub async fn load_snapshot(&self, path: impl AsRef<Path>) -> Result<u64, FormatError> {
        let start_time = Instant::now();
        let path = path.as_ref();
        info!(path = %path.display(), "Loading snapshot");

        let mut reader = match SnapshotReader::open(path) {
            Ok(r) => r,
            Err(e) => {
                counter_inc!("crema_checkpoint_load_total", "success" => "false");
                return Err(e);
            }
        };

        let raft_index = reader.raft_index();
        let raft_term = reader.raft_term();
        let entry_count = reader.entry_count();

        // Clear current cache
        self.storage.invalidate_all();

        // Load entries
        let mut loaded = 0u64;
        let mut skipped_expired = 0u64;
        while let Some(entry) = reader.read_entry()? {
            let key_preview =
                String::from_utf8_lossy(&entry.key[..std::cmp::min(entry.key.len(), 32)])
                    .to_string();

            // Skip expired entries
            if entry.is_expired() {
                debug!(
                    key = %key_preview,
                    expires_at_ns = entry.expires_at_ns,
                    "CHECKPOINT: Skipping expired entry during snapshot load"
                );
                skipped_expired += 1;
                continue;
            }

            // Get remaining TTL before moving entry fields
            let remaining_ttl = entry.remaining_ttl();
            let key = Bytes::from(entry.key);
            let value = Bytes::from(entry.value);

            if let Some(ttl) = remaining_ttl {
                debug!(
                    key = %key_preview,
                    remaining_ttl_ms = ttl.as_millis() as u64,
                    "CHECKPOINT: Loading entry with TTL"
                );
                self.storage.insert_with_ttl(key, value, ttl).await;
            } else {
                debug!(
                    key = %key_preview,
                    "CHECKPOINT: Loading entry without TTL"
                );
                self.storage.insert(key, value).await;
            }

            loaded += 1;

            // Yield periodically
            if loaded % 1000 == 0 {
                tokio::task::yield_now().await;
            }
        }

        // Update state
        self.last_snapshot_index.store(raft_index, Ordering::SeqCst);
        self.entries_since_snapshot.store(0, Ordering::Relaxed);

        // Record metrics
        counter_inc!("crema_checkpoint_load_total", "success" => "true");
        histogram_record!(
            "crema_checkpoint_load_duration_seconds",
            start_time.elapsed().as_secs_f64()
        );
        gauge_set!("crema_checkpoint_entries", loaded as f64);

        info!(
            raft_index,
            raft_term, entry_count, loaded, skipped_expired, "CHECKPOINT: Snapshot loaded"
        );

        Ok(raft_index)
    }

    /// Cleanup old snapshots, keeping only the most recent ones.
    fn cleanup_old_snapshots(&self) -> Result<(), FormatError> {
        let mut snapshots = self.list_snapshots()?;

        if snapshots.len() <= self.config.max_snapshots {
            return Ok(());
        }

        // Sort by raft_index descending
        snapshots.sort_by(|a, b| b.raft_index.cmp(&a.raft_index));

        // Remove old snapshots
        for snapshot in snapshots.iter().skip(self.config.max_snapshots) {
            debug!(path = %snapshot.path.display(), "Removing old snapshot");
            if let Err(e) = fs::remove_file(&snapshot.path) {
                warn!(
                    path = %snapshot.path.display(),
                    error = %e,
                    "Failed to remove old snapshot"
                );
            }
        }

        Ok(())
    }

    /// Run the checkpoint monitoring loop.
    pub async fn run_monitoring_loop(
        self: Arc<Self>,
        mut shutdown_rx: mpsc::Receiver<()>,
        raft_state: Arc<dyn RaftStateProvider>,
    ) {
        let check_interval = Duration::from_secs(30);
        let mut interval = tokio::time::interval(check_interval);

        loop {
            tokio::select! {
                _ = interval.tick() => {
                    if self.should_snapshot() {
                        let (index, term) = raft_state.get_applied_state();
                        if let Err(e) = self.create_snapshot(index, term).await {
                            error!(error = %e, "Failed to create snapshot");
                        }
                    }
                }
                _ = shutdown_rx.recv() => {
                    info!("Checkpoint monitor shutting down");
                    break;
                }
            }
        }
    }
}

/// Trait for getting Raft state for snapshots.
pub trait RaftStateProvider: Send + Sync + 'static {
    /// Get the applied (index, term) state.
    fn get_applied_state(&self) -> (u64, u64);
}

impl std::fmt::Debug for CheckpointManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CheckpointManager")
            .field("last_snapshot_index", &self.last_snapshot_index())
            .field("entries_since_snapshot", &self.entries_since_snapshot())
            .field("enabled", &self.config.enabled)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::CacheConfig;
    use tempfile::tempdir;

    fn create_test_manager() -> (Arc<CheckpointManager>, Arc<CacheStorage>, tempfile::TempDir) {
        let dir = tempdir().unwrap();
        let cache_config = CacheConfig::default();
        let storage = Arc::new(CacheStorage::new(&cache_config));

        let config = CheckpointConfig::new(dir.path())
            .with_log_threshold(100)
            .with_time_interval(Duration::from_secs(60))
            .with_min_free_space(1024 * 1024); // 1MB for tests

        let manager = Arc::new(CheckpointManager::new(config, storage.clone()).unwrap());

        (manager, storage, dir)
    }

    #[test]
    fn test_should_snapshot_disabled() {
        let (manager, _, _dir) = create_test_manager();

        // Initially should not snapshot
        assert!(!manager.should_snapshot());
    }

    #[test]
    fn test_should_snapshot_threshold() {
        let (manager, _, _dir) = create_test_manager();

        // Record enough entries to trigger
        for _ in 0..100 {
            manager.record_entry().unwrap();
        }

        assert!(manager.should_snapshot());
    }

    #[test]
    fn test_list_snapshots_empty() {
        let (manager, _, _dir) = create_test_manager();

        let snapshots = manager.list_snapshots().unwrap();
        assert!(snapshots.is_empty());
    }

    #[tokio::test]
    async fn test_create_and_load_snapshot() {
        let (manager, storage, _dir) = create_test_manager();

        // Add some data
        storage
            .insert(Bytes::from("key1"), Bytes::from("value1"))
            .await;
        storage
            .insert(Bytes::from("key2"), Bytes::from("value2"))
            .await;

        // Create snapshot
        let metadata = manager.create_snapshot(100, 5).await.unwrap();
        assert_eq!(metadata.raft_index, 100);
        assert_eq!(metadata.raft_term, 5);

        // Find latest snapshot
        let latest = manager.find_latest_snapshot().unwrap();
        assert!(latest.is_some());
        let info = latest.unwrap();
        assert_eq!(info.raft_index, 100);
    }
}
