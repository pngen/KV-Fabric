//! Durable persistence with atomic commits and crash recovery.
//!
//! A KVObject is persisted as: (1) block payloads, written atomically to a
//! per-block file (temp + fsync + rename); (2) a metadata file, written
//! atomically; (3) a manifest entry that is the authoritative index. No durable
//! success is reported before the manifest is committed. On recovery the
//! manifest is walked and every referenced object is verified: metadata
//! validity, block presence and aggregate content-digest. Anything that fails
//! verification is not re-admitted.

use std::path::{Path, PathBuf};

use crate::error::{KvError, KvResult};
use crate::id::{BlockId, ObjectId};
use crate::integrity::content_digest;
use crate::metadata::KvMetadata;

const MANIFEST: &str = "manifest";
const META_DIR: &str = "meta";
const BLOCK_DIR: &str = "blocks";
const LOCK_FILE: &str = "commit.lock";

/// Marks the name of a temporary file.
const TEMP_MARK: &str = ".tmp-";

/// Repeat an operation on `path` that another process blocks at this moment. A
/// reader, a virus scanner or an indexer that has the file open makes Windows
/// refuse a rename, a removal or an open for a short time.
fn retry_while_in_use<T>(path: &Path, mut operation: impl FnMut() -> std::io::Result<T>) -> std::io::Result<T> {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
    loop {
        match operation() {
            // ERROR_ACCESS_DENIED, ERROR_SHARING_VIOLATION, ERROR_LOCK_VIOLATION
            Err(e) if cfg!(windows)
                && matches!(e.raw_os_error(), Some(5 | 32 | 33))
                && std::time::Instant::now() < deadline
                // Here the refusal is permanent.
                && !std::fs::metadata(path).is_ok_and(|m| m.is_dir() || m.permissions().readonly()) =>
            {
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            other => return other,
        }
    }
}

pub(crate) fn read_file(path: &Path) -> std::io::Result<Vec<u8>> {
    retry_while_in_use(path, || std::fs::read(path))
}

/// Remove a file; one that is already gone is fine.
pub(crate) fn remove_file(path: &Path) -> std::io::Result<()> {
    match retry_while_in_use(path, || std::fs::remove_file(path)) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        other => other,
    }
}

/// Atomically write a file: temp file, fsync, then rename over the target.
pub fn atomic_write(path: &Path, data: &[u8]) -> KvResult<()> {
    static SERIAL: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let parent = path.parent().ok_or_else(|| KvError::invalid_arg("no parent for path"))?;
    let name = path.file_name().ok_or_else(|| KvError::invalid_arg("no file name in path"))?;
    std::fs::create_dir_all(parent).map_err(|e| KvError::io(format!("create dir: {}", e)))?;
    // The name is unique to this call, so two writers of one target never
    // share a temporary file.
    let mut tmp_name = name.to_os_string();
    tmp_name.push(format!("{}{}-{}", TEMP_MARK, std::process::id(), SERIAL.fetch_add(1, std::sync::atomic::Ordering::Relaxed)));
    let tmp = parent.join(tmp_name);
    let written = (|| {
        let mut f = std::fs::File::create(&tmp).map_err(|e| KvError::io(format!("create temp: {}", e)))?;
        use std::io::Write as _;
        f.write_all(data).map_err(|e| KvError::io(format!("write temp: {}", e)))?;
        f.sync_all().map_err(|e| KvError::io(format!("fsync temp: {}", e)))?;
        drop(f);
        retry_while_in_use(path, || std::fs::rename(&tmp, path)).map_err(|e| KvError::io(format!("rename to final: {}", e)))
    })();
    if written.is_err() {
        let _ = remove_file(&tmp);
        return written;
    }
    // Best-effort directory sync to make the rename durable.
    if let Ok(d) = std::fs::File::open(parent) {
        let _ = d.sync_all();
    }
    Ok(())
}

/// Remove temporary files that a crashed process left in `dir`. The caller
/// makes sure that nobody writes there at the same time.
pub fn sweep_temp_files(dir: &Path) {
    if let Ok(entries) = std::fs::read_dir(dir) {
        for entry in entries.flatten() {
            if entry.file_name().to_string_lossy().contains(TEMP_MARK) {
                let _ = std::fs::remove_file(entry.path());
            }
        }
    }
}

/// Exclusive use of a data directory. The operating system gives the lock back
/// when the holder ends, however it ends.
#[derive(Debug)]
pub struct DirLock {
    _file: std::fs::File,
}

impl DirLock {
    fn open(dir: &Path, name: &str) -> KvResult<std::fs::File> {
        std::fs::create_dir_all(dir).map_err(|e| KvError::io(format!("create {}: {}", dir.display(), e)))?;
        let path = dir.join(name);
        std::fs::OpenOptions::new().read(true).write(true).create(true).truncate(false).open(&path)
            .map_err(|e| KvError::io(format!("open {}: {}", path.display(), e)))
    }

    /// Take the lock, or fail at once when another process holds it.
    pub fn try_acquire(dir: &Path, name: &str) -> KvResult<DirLock> {
        let file = Self::open(dir, name)?;
        match file.try_lock() {
            Ok(()) => Ok(DirLock { _file: file }),
            Err(std::fs::TryLockError::WouldBlock) =>
                Err(KvError::conflict(format!("{} is in use by another process", dir.display()))),
            Err(std::fs::TryLockError::Error(e)) => Err(KvError::io(format!("lock {}: {}", dir.display(), e))),
        }
    }

    /// Take the lock, and wait while another process holds it.
    fn acquire(dir: &Path, name: &str) -> KvResult<DirLock> {
        let file = Self::open(dir, name)?;
        file.lock().map_err(|e| KvError::io(format!("lock {}: {}", dir.display(), e)))?;
        Ok(DirLock { _file: file })
    }
}

fn meta_path(root: &Path, id: ObjectId) -> PathBuf {
    root.join(META_DIR).join(format!("{}.meta", id))
}

fn block_path(root: &Path, block: BlockId) -> PathBuf {
    root.join(BLOCK_DIR).join(format!("{}.blk", block))
}

/// Where a commit keeps the metadata until the manifest lists it.
fn next_meta_path(root: &Path, id: ObjectId) -> PathBuf {
    root.join(META_DIR).join(format!("{}.meta.next", id))
}

/// What a start found in the durable store.
pub struct Recovery {
    /// Objects whose metadata is valid and whose blocks verify.
    pub objects: Vec<(KvMetadata, Vec<(BlockId, Vec<u8>)>)>,
    /// Objects that are listed but cannot be served, with the reason.
    pub rejected: Vec<(ObjectId, KvError)>,
}

/// A durable object store with a manifest index and integrity recovery.
pub struct DurableStore {
    root: PathBuf,
    capacity: u64,
    /// Serializes access to the files. The manifest is rewritten as a whole,
    /// so two unsynchronized writers would drop each other's entry. The lock
    /// file does the same between processes.
    commit_lock: std::sync::Mutex<()>,
}

impl DurableStore {
    pub fn new(root: impl Into<PathBuf>) -> KvResult<DurableStore> {
        Self::with_capacity(root, u64::MAX)
    }

    /// A store that refuses an object when its files would exceed `capacity`.
    pub fn with_capacity(root: impl Into<PathBuf>, capacity: u64) -> KvResult<DurableStore> {
        let root: PathBuf = root.into();
        std::fs::create_dir_all(&root).map_err(|e| KvError::io(format!("create root: {}", e)))?;
        std::fs::create_dir_all(root.join(META_DIR)).map_err(|e| KvError::io(format!("create meta dir: {}", e)))?;
        std::fs::create_dir_all(root.join(BLOCK_DIR)).map_err(|e| KvError::io(format!("create block dir: {}", e)))?;
        Ok(DurableStore { root, capacity, commit_lock: std::sync::Mutex::new(()) })
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Run `f` while no other thread or process works on the files.
    fn exclusive<T>(&self, f: impl FnOnce() -> KvResult<T>) -> KvResult<T> {
        let _thread = self.commit_lock.lock().map_err(|_| KvError::internal("durable store lock poisoned"))?;
        let _process = DirLock::acquire(&self.root, LOCK_FILE)?;
        f()
    }

    /// Total bytes used on disk (best-effort recursive sum).
    pub fn used(&self) -> u64 {
        let mut total = 0u64;
        if let Ok(rd) = std::fs::read_dir(&self.root) {
            for e in rd.flatten() {
                let p = e.path();
                if p.is_dir() {
                    if let Ok(rdd) = std::fs::read_dir(&p) {
                        for f in rdd.flatten() {
                            if let Ok(md) = f.metadata() { total += md.len(); }
                        }
                    }
                } else if let Ok(md) = e.metadata() { total += md.len(); }
            }
        }
        total
    }

    /// Persist an object: blocks first, then metadata, then manifest.
    ///
    /// Blocks that belong to other content than the stored copy have other ids,
    /// so the files of the stored copy stay complete until the new one is
    /// committed.
    pub fn store_object(&self, meta: &KvMetadata, blocks: &[(&BlockId, &[u8])]) -> KvResult<()> {
        meta.validate()?;
        self.exclusive(|| {
            let mut manifest = self.read_manifest()?;
            if manifest.iter().any(|o| o.object_id == meta.object_id && o.generation > meta.generation.get()) {
                return Err(KvError::stale_generation("a newer generation of the object is already durable"));
            }
            let stored = manifest.iter().find(|o| o.object_id == meta.object_id);
            let before = match stored {
                Some(entry) => {
                    // This commit is about to reuse the second name.
                    self.settle(entry)?;
                    self.block_ids_of(entry).unwrap_or_default()
                }
                None => Vec::new(),
            };
            manifest.retain(|o| o.object_id != meta.object_id);
            manifest.push(ManifestEntry {
                object_id: meta.object_id,
                generation: meta.generation.get(),
                content_digest: meta.content_digest,
                block_count: meta.block_count,
            });
            let index = encode_manifest(&manifest)?;
            let encoded = KvMetadata { manifest_anchor: meta.recompute_manifest_anchor(), ..meta.clone() }.encode();
            let mut incoming = encoded.len() as u64;
            for (bid, payload) in blocks {
                if !before.contains(*bid) {
                    incoming = incoming.saturating_add(payload.len() as u64);
                }
            }
            if self.used().saturating_add(incoming) > self.capacity {
                return Err(KvError::capacity("storage capacity exceeded"));
            }
            // The metadata of the stored copy stays until the manifest lists the
            // new one: without it a refused commit would replace that copy.
            let next = next_meta_path(&self.root, meta.object_id);
            let committed = (|| {
                // Blocks first so a crash before the manifest cannot reference them.
                for (bid, payload) in blocks {
                    atomic_write(&block_path(&self.root, **bid), payload)?;
                }
                atomic_write(&next, &encoded)?;
                atomic_write(&self.root.join(MANIFEST), &index)
            })();
            match committed {
                Ok(()) => {
                    // Committed. What fails from here on is made up for later.
                    if let Some(entry) = manifest.last() {
                        let _ = self.settle(entry);
                    }
                    let gone = before.into_iter().filter(|b| !meta.block_ids.contains(b)).collect();
                    self.remove_unshared_blocks(gone, &manifest);
                    Ok(())
                }
                Err(e) => {
                    // Give the space of a refused copy back.
                    let _ = remove_file(&next);
                    self.sweep();
                    Err(e)
                }
            }
        })
    }

    /// Load a persisted object (metadata and all block payloads) with integrity.
    pub fn load_object(&self, id: ObjectId) -> KvResult<(KvMetadata, Vec<(BlockId, Vec<u8>)>)> {
        self.exclusive(|| {
            // Files without a manifest entry never crossed the durable boundary.
            match self.read_manifest()?.iter().find(|o| o.object_id == id) {
                Some(entry) => self.load_files(entry),
                None => Err(KvError::not_found("object is not in the durable store")),
            }
        })
    }

    /// Finish what a commit left open after it wrote the metadata: that of a
    /// listed copy gets its final name, that of any other copy is removed.
    fn settle(&self, entry: &ManifestEntry) -> KvResult<()> {
        let next = next_meta_path(&self.root, entry.object_id);
        let settled = match read_file(&next) {
            Ok(bytes) if KvMetadata::decode(&bytes).is_ok_and(|meta| entry.lists(&meta)) => {
                let path = meta_path(&self.root, entry.object_id);
                retry_while_in_use(&path, || std::fs::rename(&next, &path))
            }
            Ok(_) => remove_file(&next),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(e),
        };
        settled.map_err(|e| KvError::io(format!("settle metadata file: {}", e)))
    }

    /// Block ids of a listed object, or `None` when its metadata does not tell.
    fn block_ids_of(&self, entry: &ManifestEntry) -> Option<Vec<BlockId>> {
        self.settle(entry).ok()?;
        match read_file(&meta_path(&self.root, entry.object_id)) {
            Ok(bytes) => KvMetadata::decode(&bytes).ok().map(|meta| meta.block_ids),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Some(Vec::new()),
            Err(_) => None,
        }
    }

    fn load_files(&self, entry: &ManifestEntry) -> KvResult<(KvMetadata, Vec<(BlockId, Vec<u8>)>)> {
        self.settle(entry)?;
        // A listed object with a file missing is damaged; any other error may
        // pass.
        let failed = |what: &str, e: std::io::Error| match e.kind() {
            std::io::ErrorKind::NotFound => KvError::corrupt(format!("the {} is missing", what)),
            _ => KvError::io(format!("read {}: {}", what, e)),
        };
        let meta_bytes = read_file(&meta_path(&self.root, entry.object_id)).map_err(|e| failed("metadata file", e))?;
        let meta = KvMetadata::decode(&meta_bytes)?;
        if !entry.lists(&meta) {
            return Err(KvError::corrupt("the metadata is not that of the committed copy"));
        }
        // Copies stored by earlier versions have no anchor.
        if meta.manifest_anchor != [0u8; 32] && meta.manifest_anchor != meta.recompute_manifest_anchor() {
            return Err(KvError::integrity("object metadata does not match its anchor"));
        }
        let mut block_shas = Vec::with_capacity(meta.block_ids.len());
        let mut payloads = Vec::with_capacity(meta.block_ids.len());
        for bid in &meta.block_ids {
            let bytes = read_file(&block_path(&self.root, *bid)).map_err(|e| failed("block file", e))?;
            block_shas.push(crate::hash::sha256(&bytes));
            payloads.push((*bid, bytes));
        }
        let digest = content_digest(&block_shas);
        if digest != meta.content_digest {
            return Err(KvError::integrity("object content digest mismatch"));
        }
        Ok((meta, payloads))
    }

    /// Remove an object. The manifest entry goes first: from then on the object
    /// is gone, whatever happens to its files.
    pub fn remove_object(&self, id: ObjectId) -> KvResult<()> {
        self.exclusive(|| {
            let mut manifest = self.read_manifest()?;
            // The metadata file is the only record of which block files belong
            // to the object, so it is read before it is deleted.
            let own = manifest.iter().find(|o| o.object_id == id).and_then(|o| self.block_ids_of(o)).unwrap_or_default();
            let listed = manifest.len();
            manifest.retain(|o| o.object_id != id);
            if manifest.len() != listed {
                atomic_write(&self.root.join(MANIFEST), &encode_manifest(&manifest)?)?;
            }
            self.remove_unshared_blocks(own, &manifest);
            let _ = remove_file(&meta_path(&self.root, id));
            let _ = remove_file(&next_meta_path(&self.root, id));
            Ok(())
        })
    }

    /// Delete block files, except those that a listed object still uses.
    fn remove_unshared_blocks(&self, blocks: Vec<BlockId>, manifest: &[ManifestEntry]) {
        if blocks.is_empty() {
            return;
        }
        let mut shared = std::collections::HashSet::new();
        for entry in manifest {
            match self.block_ids_of(entry) {
                Some(ids) => shared.extend(ids),
                // Unknown whether it uses one of them: keep all.
                None => return,
            }
        }
        for bid in blocks {
            if !shared.contains(&bid) {
                let _ = remove_file(&block_path(&self.root, bid));
            }
        }
    }

    /// Whether the manifest lists an object.
    pub fn contains(&self, id: ObjectId) -> bool {
        self.exclusive(|| self.read_manifest()).map(|m| m.iter().any(|o| o.object_id == id)).unwrap_or(false)
    }

    fn read_manifest(&self) -> KvResult<Vec<ManifestEntry>> {
        match read_file(&self.root.join(MANIFEST)) {
            Ok(data) => decode_manifest(&data),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
            Err(e) => Err(KvError::io(format!("read manifest: {}", e))),
        }
    }

    /// Recover all objects whose metadata is valid and whose blocks verify.
    /// Corrupt or incomplete objects are left out.
    pub fn recover(&self) -> KvResult<Vec<(KvMetadata, Vec<(BlockId, Vec<u8>)>)>> {
        self.recover_all().map(|r| r.objects)
    }

    /// Like [`DurableStore::recover`], and also reports what was left out.
    pub fn recover_all(&self) -> KvResult<Recovery> {
        self.exclusive(|| {
            let mut out = Recovery { objects: Vec::new(), rejected: Vec::new() };
            for entry in self.read_manifest()? {
                match self.load_files(&entry) {
                    Ok(pair) => out.objects.push(pair),
                    Err(e) => out.rejected.push((entry.object_id, e)),
                }
            }
            self.sweep();
            Ok(out)
        })
    }

    /// Delete the files of interrupted commits and removals: temporary files,
    /// metadata that the manifest does not list, and blocks that no listed
    /// object uses. Runs under the lock, so no commit is in progress.
    fn sweep(&self) {
        for dir in [self.root.clone(), self.root.join(META_DIR), self.root.join(BLOCK_DIR)] {
            sweep_temp_files(&dir);
        }
        let Ok(manifest) = self.read_manifest() else {
            return;
        };
        let mut blocks = std::collections::HashSet::new();
        for entry in &manifest {
            match self.block_ids_of(entry) {
                Some(ids) => blocks.extend(ids.into_iter().map(|b| block_path(&self.root, b))),
                None => return,
            }
        }
        let metas: std::collections::HashSet<PathBuf> = manifest.iter().map(|e| meta_path(&self.root, e.object_id)).collect();
        // The listed objects are settled: what is left in "next" is uncommitted.
        for (dir, used, extension) in [(META_DIR, &metas, "meta"), (META_DIR, &metas, "next"), (BLOCK_DIR, &blocks, "blk")] {
            let Ok(entries) = std::fs::read_dir(self.root.join(dir)) else {
                continue;
            };
            for path in entries.flatten().map(|e| e.path()) {
                if path.extension().is_some_and(|e| e == extension) && !used.contains(&path) {
                    let _ = std::fs::remove_file(&path);
                }
            }
        }
    }
}

/// A manifest entry (durable index of a committed object).
#[derive(Debug, Clone, PartialEq)]
pub struct ManifestEntry {
    pub object_id: ObjectId,
    pub generation: u64,
    pub content_digest: [u8; 32],
    pub block_count: u32,
}

impl ManifestEntry {
    /// Whether this is the entry of the copy that `meta` describes.
    fn lists(&self, meta: &KvMetadata) -> bool {
        self.object_id == meta.object_id && self.generation == meta.generation.get() && self.content_digest == meta.content_digest
    }
}

const MANIFEST_VERSION: u32 = 1;

/// Most objects in one manifest or coordinator snapshot. Both writers refuse
/// more, because the reader does.
pub(crate) const MAX_ENTRIES: usize = crate::bytes::MAX_NODES * 256;

fn encode_manifest(entries: &[ManifestEntry]) -> KvResult<Vec<u8>> {
    if entries.len() > MAX_ENTRIES {
        return Err(KvError::capacity("manifest is full"));
    }
    let mut b = crate::bytes::Buffer::new();
    b.u32(MANIFEST_VERSION);
    b.u32(entries.len() as u32);
    for e in entries {
        b.u128(e.object_id.to_u128());
        b.u64(e.generation);
        b.len_bytes(&e.content_digest);
        b.u32(e.block_count);
    }
    Ok(b.into_vec())
}

fn decode_manifest(data: &[u8]) -> KvResult<Vec<ManifestEntry>> {
    let mut c = crate::bytes::Cursor::new(data);
    let ver = c.u32()?;
    if ver != MANIFEST_VERSION {
        return Err(KvError::invalid_format(format!("unsupported manifest version {}", ver)));
    }
    let n = c.u32()? as usize;
    if n > MAX_ENTRIES {
        return Err(KvError::protocol("manifest entry count exceeds bound"));
    }
    let mut entries = Vec::new();
    for _ in 0..n {
        let object_id = ObjectId::from_u128(c.u128()?);
        let generation = c.u64()?;
        let content_digest = c.len_array::<32>()?;
        let block_count = c.u32()?;
        entries.push(ManifestEntry { object_id, generation, content_digest, block_count });
    }
    c.finish()?;
    Ok(entries)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::id::Generation;
    use crate::metadata::KvMetadata;
    use crate::rng::deterministic_rng;

    fn make_meta(rng: &mut crate::rng::Xoshiro256, ns: &str, nblocks: u32) -> (KvMetadata, Vec<(BlockId, Vec<u8>)>) {
        let mut m = KvMetadata::new(crate::id::random_object_id(rng), Generation::one(), ns);
        m.token_count = nblocks * 64;
        m.token_end = m.token_count;
        m.block_count = nblocks;
        m.byte_size = nblocks as u64 * 512;
        m.dtype = "float16".into();
        m.compat_key = compatible_vec(rng, ns);
        let mut blocks = Vec::new();
        let mut shas = Vec::new();
        for i in 0..nblocks {
            let bid = crate::id::random_block_id(rng);
            let payload = vec![i as u8; 512];
            m.block_ids.push(bid);
            shas.push(crate::hash::sha256(&payload));
            blocks.push((bid, payload));
        }
        m.content_digest = content_digest(&shas);
        (m, blocks)
    }
    fn compatible_vec(rng: &mut crate::rng::Xoshiro256, ns: &str) -> [u8; 32] {
        let mut k = [0u8; 32];
        k[..ns.len().min(32)].copy_from_slice(&ns.as_bytes()[..ns.len().min(32)]);
        let _ = rng.next_u64();
        k
    }

    #[test]
    fn store_load_recover_roundtrip() {
        let dir = std::env::temp_dir().join(format!("kvfabric-dur-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut rng = deterministic_rng(20);
        let store = DurableStore::new(&dir).unwrap();
        let (meta, blocks) = make_meta(&mut rng, "ns", 3);
        let refs: Vec<(&BlockId, &[u8])> = blocks.iter().map(|(b, p)| (b, p.as_slice())).collect();
        store.store_object(&meta, &refs).unwrap();
        let (lm, lp) = store.load_object(meta.object_id).unwrap();
        assert_eq!(lm.object_id, meta.object_id);
        assert_eq!(lp.len(), 3);
        let recovered = store.recover().unwrap();
        assert_eq!(recovered.len(), 1);
        // A fresh store over the same dir recovers from scratch.
        let store2 = DurableStore::new(&dir).unwrap();
        assert_eq!(store2.recover().unwrap().len(), 1);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn corruption_is_detected_and_not_recovered() {
        let dir = std::env::temp_dir().join(format!("kvfabric-dur2-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut rng = deterministic_rng(21);
        let store = DurableStore::new(&dir).unwrap();
        let (meta, blocks) = make_meta(&mut rng, "ns", 2);
        let refs: Vec<(&BlockId, &[u8])> = blocks.iter().map(|(b, p)| (b, p.as_slice())).collect();
        store.store_object(&meta, &refs).unwrap();
        // Corrupt one block payload on disk.
        let bid = blocks[0].0;
        let p = block_path(&dir, bid);
        let mut data = std::fs::read(&p).unwrap();
        data[0] ^= 0xff;
        atomic_write(&p, &data).unwrap();
        assert!(store.load_object(meta.object_id).is_err());
        assert_eq!(store.recover().unwrap().len(), 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn remove_object_cleans_up() {
        let dir = std::env::temp_dir().join(format!("kvfabric-dur3-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut rng = deterministic_rng(22);
        let store = DurableStore::new(&dir).unwrap();
        let (meta, blocks) = make_meta(&mut rng, "ns", 1);
        let refs: Vec<(&BlockId, &[u8])> = blocks.iter().map(|(b, p)| (b, p.as_slice())).collect();
        store.store_object(&meta, &refs).unwrap();
        assert!(store.contains(meta.object_id));
        store.remove_object(meta.object_id).unwrap();
        assert!(!store.contains(meta.object_id));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn remove_object_deletes_its_block_files() {
        let dir = std::env::temp_dir().join(format!("kvfabric-dur5-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut rng = deterministic_rng(23);
        let store = DurableStore::new(&dir).unwrap();
        let (gone, gone_blocks) = make_meta(&mut rng, "ns", 3);
        let (kept, kept_blocks) = make_meta(&mut rng, "ns", 2);
        for (meta, blocks) in [(&gone, &gone_blocks), (&kept, &kept_blocks)] {
            let refs: Vec<(&BlockId, &[u8])> = blocks.iter().map(|(b, p)| (b, p.as_slice())).collect();
            store.store_object(meta, &refs).unwrap();
        }
        let with_both = store.used();
        store.remove_object(gone.object_id).unwrap();
        for (bid, _) in &gone_blocks {
            assert!(!block_path(&dir, *bid).exists(), "block file of a removed object was left behind");
        }
        assert!(!meta_path(&dir, gone.object_id).exists());
        assert!(store.used() + 3 * 512 <= with_both, "removal must give the block bytes back");
        // The other object is untouched.
        assert_eq!(store.load_object(kept.object_id).unwrap().1.len(), 2);
        assert_eq!(store.recover().unwrap().len(), 1);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn remove_object_keeps_block_files_another_object_lists() {
        let dir = std::env::temp_dir().join(format!("kvfabric-dur6-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut rng = deterministic_rng(24);
        let store = DurableStore::new(&dir).unwrap();
        // Two objects that list the same block ids (and so the same files).
        let (first, blocks) = make_meta(&mut rng, "ns", 2);
        let mut second = first.clone();
        second.object_id = crate::id::random_object_id(&mut rng);
        let refs: Vec<(&BlockId, &[u8])> = blocks.iter().map(|(b, p)| (b, p.as_slice())).collect();
        store.store_object(&first, &refs).unwrap();
        store.store_object(&second, &refs).unwrap();
        store.remove_object(first.object_id).unwrap();
        assert!(!store.contains(first.object_id));
        assert_eq!(store.load_object(second.object_id).unwrap().1.len(), 2);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn concurrent_commits_all_reach_the_manifest() {
        const THREADS: usize = 8;
        const PER_THREAD: usize = 5;
        let dir = std::env::temp_dir().join(format!("kvfabric-dur7-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let store = DurableStore::new(&dir).unwrap();
        let start = std::sync::Barrier::new(THREADS);
        // Every commit is attempted; failures are counted, not unwound, so the
        // comparison below always runs.
        let failed = std::sync::atomic::AtomicUsize::new(0);
        let mut ids = Vec::new();
        std::thread::scope(|s| {
            let mut workers = Vec::new();
            for t in 0..THREADS {
                let (store, start, failed) = (&store, &start, &failed);
                workers.push(s.spawn(move || {
                    let mut rng = deterministic_rng(100 + t as u64);
                    let mut mine = Vec::new();
                    start.wait();
                    for _ in 0..PER_THREAD {
                        let (meta, blocks) = make_meta(&mut rng, "ns", 1);
                        let refs: Vec<(&BlockId, &[u8])> = blocks.iter().map(|(b, p)| (b, p.as_slice())).collect();
                        if store.store_object(&meta, &refs).is_err() {
                            failed.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        }
                        mine.push(meta.object_id);
                    }
                    mine
                }));
            }
            for w in workers {
                ids.extend(w.join().unwrap());
            }
        });
        assert_eq!(failed.load(std::sync::atomic::Ordering::SeqCst), 0, "a durable commit failed");
        let missing = ids.iter().filter(|id| !store.contains(**id)).count();
        assert_eq!(missing, 0, "committed objects are missing from the manifest");
        assert_eq!(store.recover().unwrap().len(), THREADS * PER_THREAD);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn storing_again_replaces_the_blocks_and_never_goes_back() {
        let dir = std::env::temp_dir().join(format!("kvfabric-dur8-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let store = DurableStore::new(&dir).unwrap();
        let (first, first_blocks) = make_meta(&mut deterministic_rng(25), "ns", 2);
        let (mut second, second_blocks) = make_meta(&mut deterministic_rng(26), "ns", 1);
        second.object_id = first.object_id;
        second.generation = first.generation.next();
        let refs = |b: &'_ [(BlockId, Vec<u8>)]| b.iter().map(|(b, p)| (*b, p.clone())).collect::<Vec<_>>();
        let put = |m: &KvMetadata, b: &[(BlockId, Vec<u8>)]| {
            let owned = refs(b);
            store.store_object(m, &owned.iter().map(|(b, p)| (b, p.as_slice())).collect::<Vec<_>>())
        };
        put(&first, &first_blocks).unwrap();
        put(&second, &second_blocks).unwrap();
        assert_eq!(std::fs::read_dir(dir.join(BLOCK_DIR)).unwrap().count(), 1, "blocks of the replaced copy remain");
        assert_eq!(put(&first, &first_blocks).unwrap_err().kind(), crate::error::ErrorKind::StaleGeneration);
        assert_eq!(store.load_object(first.object_id).unwrap().0.generation, second.generation);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn the_manifest_decides_about_an_interrupted_commit() {
        let dir = std::env::temp_dir().join(format!("kvfabric-dur10-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let store = DurableStore::new(&dir).unwrap();
        let (first, first_blocks) = make_meta(&mut deterministic_rng(28), "ns", 1);
        let (mut second, second_blocks) = make_meta(&mut deterministic_rng(29), "ns", 1);
        second.object_id = first.object_id;
        second.generation = first.generation.next();
        store.store_object(&first, &[(&first_blocks[0].0, first_blocks[0].1.as_slice())]).unwrap();
        let (path, next) = (meta_path(&dir, first.object_id), next_meta_path(&dir, first.object_id));
        let old = std::fs::read(&path).unwrap();
        // Interrupted before the manifest: the stored copy is the committed one.
        atomic_write(&block_path(&dir, second_blocks[0].0), &second_blocks[0].1).unwrap();
        atomic_write(&next, &second.encode()).unwrap();
        assert_eq!(store.recover().unwrap()[0].0.generation, first.generation);
        assert!(!next.exists() && !block_path(&dir, second_blocks[0].0).exists());
        // Interrupted right after it: the new copy is.
        store.store_object(&second, &[(&second_blocks[0].0, second_blocks[0].1.as_slice())]).unwrap();
        std::fs::rename(&path, &next).unwrap();
        std::fs::write(&path, &old).unwrap();
        assert_eq!(store.recover().unwrap()[0].0.generation, second.generation);
        assert!(!next.exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn a_missing_block_is_damage_and_not_a_passing_error() {
        let dir = std::env::temp_dir().join(format!("kvfabric-dur9-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let store = DurableStore::new(&dir).unwrap();
        let (meta, blocks) = make_meta(&mut deterministic_rng(27), "ns", 1);
        store.store_object(&meta, &[(&blocks[0].0, blocks[0].1.as_slice())]).unwrap();
        std::fs::remove_file(block_path(&dir, blocks[0].0)).unwrap();
        let recovered = store.recover_all().unwrap();
        assert!(recovered.objects.is_empty());
        assert_eq!(recovered.rejected.len(), 1);
        assert_eq!(recovered.rejected[0].1.kind(), crate::error::ErrorKind::Corrupt);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn truncated_manifest_is_tolerated() {
        let dir = std::env::temp_dir().join(format!("kvfabric-dur4-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let store = DurableStore::new(&dir).unwrap();
        atomic_write(&dir.join(MANIFEST), &[1u8, 2, 3]).unwrap();
        assert!(store.read_manifest().is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
