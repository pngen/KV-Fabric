//! Tests for faults in recovery, authority, serving and the command line.

use std::io::{BufRead, BufReader};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use kvfabric::api::{KvFabric, KvFabricOptions};
use kvfabric::compat::CompatibilitySpec;
use kvfabric::config::{Config, NamespaceQuota};
use kvfabric::coordinator::Coordinator;
use kvfabric::error::ErrorKind;
use kvfabric::id::{Generation, NodeId, ObjectId, PrefixId, Token};
use kvfabric::lease::LeaseKind;
use kvfabric::lifecycle::{LifecycleState, PersistenceState, ResidencyState};
use kvfabric::metadata::{token_digest, KvMetadata};
use kvfabric::node::NodeRuntime;
use kvfabric::persistence::DirLock;
use kvfabric::protocol::{self, read_frame, write_frame, Op};
use kvfabric::storage::{StorageStore, TierStore};
use kvfabric::time::MockClock;

const COMPAT: [u8; 32] = [7u8; 32];
const TOKENS: [Token; 3] = [1, 2, 3];

/// A directory of its own per test, removed at the end.
struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> TempDir {
        let dir = std::env::temp_dir().join(format!("kvfabric-hard-{}-{}", name, std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        TempDir(dir)
    }
    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn config() -> Config {
    let mut cfg = Config::default();
    cfg.persistence_enabled = true;
    cfg.host_capacity_bytes = 1 << 20;
    cfg.accelerator_capacity_bytes = Some(1 << 20);
    cfg
}

fn node_with(cfg: Config, id: u64, dir: &Path) -> NodeRuntime {
    NodeRuntime::new(Arc::new(cfg), NodeId(id), 0xa0 + id as u128, dir.to_path_buf()).unwrap()
}

fn node(id: u64, dir: &Path) -> NodeRuntime {
    node_with(config(), id, dir)
}

/// Create, fill and commit an object for `TOKENS`.
fn build(n: &NodeRuntime, id: u128, blocks: &[&[u8]]) -> ObjectId {
    let id = ObjectId::from_u128(id);
    n.create_object("ns", KvMetadata::new(id, Generation::one(), "ns")).unwrap();
    for (i, b) in blocks.iter().enumerate() {
        n.append_block(id, i as u32, b).unwrap();
    }
    n.commit_object("ns", &COMPAT, &TOKENS, id).unwrap();
    id
}

fn is_hit(n: &NodeRuntime, id: ObjectId) -> bool {
    n.lookup("ns", &COMPAT, &TOKENS).is_some_and(|m| m.candidates.iter().any(|c| c.object_id == id))
}

/// Change one byte of every block file.
fn damage_blocks(store: &Path) {
    for entry in std::fs::read_dir(store.join("blocks")).unwrap().flatten() {
        let mut data = std::fs::read(entry.path()).unwrap();
        data[0] ^= 0xff;
        std::fs::write(entry.path(), data).unwrap();
    }
}

fn files(dir: &Path) -> usize {
    std::fs::read_dir(dir).map(|d| d.count()).unwrap_or(0)
}

fn fabric(dir: &Path, nodes: usize) -> KvFabric {
    let mut o = KvFabricOptions::default();
    o.data_dir = dir.to_string_lossy().into_owned();
    o.node_count = nodes;
    KvFabric::new(o).unwrap()
}

fn commit(f: &KvFabric, tokens: &[Token]) -> ObjectId {
    let spec = CompatibilitySpec { model_identity: "m".into(), ..Default::default() };
    let meta = f.new_object_metadata("ns", &spec);
    let id = meta.object_id;
    f.create_object("ns", meta).unwrap();
    f.append_block(id, 0, &[5u8; 64]).unwrap();
    f.commit("ns", &spec.key(), tokens, id).unwrap();
    id
}

fn found(f: &KvFabric, tokens: &[Token]) -> usize {
    let spec = CompatibilitySpec { model_identity: "m".into(), ..Default::default() };
    f.lookup("ns", &spec.key(), tokens).unwrap().token_len
}

// ---------------- node ----------------

#[test]
fn an_object_is_only_found_by_its_own_tokens() {
    let dir = TempDir::new("own-tokens");
    let n = node(1, dir.path());
    let id = build(&n, 1, &[b"block"]);
    let other = [9u32, 8, 7];
    assert_eq!(n.index_prefix("ns", &COMPAT, &other, id).unwrap_err().kind(), ErrorKind::Rejected);
    assert!(n.lookup("ns", &COMPAT, &other).is_none(), "state of other tokens was served");
    n.index_prefix("ns", &COMPAT, &TOKENS, id).unwrap();
    assert!(is_hit(&n, id));
}

#[test]
fn a_lookup_finds_only_what_the_node_can_serve() {
    let dir = TempDir::new("servable");
    let n = node(1, dir.path());
    let retired = build(&n, 1, &[b"one"]);
    n.retire(retired).unwrap();
    assert!(!is_hit(&n, retired), "a retired object was found");
    // Reclaimed without a durable copy: the bytes exist nowhere.
    let lost = build(&n, 2, &[b"two"]);
    n.reclaim(lost).unwrap();
    assert!(!is_hit(&n, lost), "an object without any bytes was found");
    // With a durable copy it can be restored.
    let kept = build(&n, 3, &[b"three"]);
    n.persist(kept).unwrap();
    n.reclaim(kept).unwrap();
    assert!(is_hit(&n, kept));
}

#[test]
fn a_block_that_is_sent_again_is_charged_once() {
    let dir = TempDir::new("resend");
    let mut cfg = config();
    cfg.host_capacity_bytes = 1000;
    let n = node_with(cfg, 1, dir.path());
    let id = ObjectId::from_u128(1);
    n.create_object("ns", KvMetadata::new(id, Generation::one(), "ns")).unwrap();
    n.append_block(id, 0, &[1u8; 600]).unwrap();
    n.append_block(id, 0, &[2u8; 600]).unwrap();
    assert_eq!(n.append_block(id, 1, &[3u8; 600]).unwrap_err().kind(), ErrorKind::Capacity);
    n.commit_object("ns", &COMPAT, &TOKENS, id).unwrap();
    assert_eq!(n.host_used(), 600);
}

#[test]
fn a_demoted_or_persisted_object_can_be_promoted_again() {
    let dir = TempDir::new("promote-again");
    let n = node(1, dir.path());
    let id = build(&n, 1, &[b"block"]);
    n.promote_to_accelerator(id).unwrap();
    n.demote_to_host(id).unwrap();
    n.promote_to_accelerator(id).unwrap();
    n.persist(id).unwrap();
    n.demote_to_host(id).unwrap();
    n.persist(id).unwrap();
    n.promote_to_accelerator(id).unwrap();
    assert_eq!(n.object_metadata(id).unwrap().residency, ResidencyState::AcceleratorResident);
    n.verify(id).unwrap();
}

#[test]
fn verify_covers_the_durable_copy() {
    let dir = TempDir::new("verify-durable");
    let n = node(1, dir.path());
    let id = build(&n, 1, &[b"block"]);
    n.persist(id).unwrap();
    n.reclaim(id).unwrap();
    n.verify(id).unwrap();
    damage_blocks(dir.path());
    assert_eq!(n.verify(id).unwrap_err().kind(), ErrorKind::Integrity);
    assert_eq!(n.object_metadata(id).unwrap().lifecycle, LifecycleState::Quarantined);
    assert!(!is_hit(&n, id), "a damaged object was found");
    // An object without any copy is not a damaged one.
    let lost = build(&n, 2, &[b"other"]);
    n.reclaim(lost).unwrap();
    let before = n.snapshot().integrity_failures;
    assert_eq!(n.verify(lost).unwrap_err().kind(), ErrorKind::Rejected);
    assert_eq!(n.snapshot().integrity_failures, before);
}

#[test]
fn a_resident_copy_repairs_a_damaged_durable_one() {
    let dir = TempDir::new("repair");
    let n = node(1, dir.path());
    let id = build(&n, 1, &[b"block"]);
    n.persist(id).unwrap();
    damage_blocks(dir.path());
    assert_eq!(n.restore(id).unwrap_err().kind(), ErrorKind::Integrity);
    assert_ne!(n.object_metadata(id).unwrap().persistence, PersistenceState::Durable);
    assert!(is_hit(&n, id), "the resident copy is intact");
    n.persist(id).unwrap();
    n.reclaim(id).unwrap();
    n.restore(id).unwrap();
    n.verify(id).unwrap();
}

#[test]
fn an_import_never_replaces_newer_state() {
    let dir = TempDir::new("import");
    let src = node(1, &dir.path().join("src"));
    let dst = node(2, &dir.path().join("dst"));
    let id = build(&src, 1, &[b"block"]);
    src.persist(id).unwrap();
    let meta = src.object_metadata(id).unwrap();
    let mut newer = meta.clone();
    newer.generation = Generation::new(5);
    dst.import_object(&newer, src.export_blocks(id).unwrap()).unwrap();
    // Durable at the source is not durable here.
    assert_ne!(dst.object_metadata(id).unwrap().persistence, PersistenceState::Durable);
    let refused = dst.import_object(&meta, src.export_blocks(id).unwrap()).unwrap_err();
    assert_eq!(refused.kind(), ErrorKind::StaleGeneration);
    assert_eq!(dst.object_metadata(id).unwrap().generation, Generation::new(5));
    // Nor is an object under construction replaced.
    let third = node(3, &dir.path().join("third"));
    third.create_object("ns", KvMetadata::new(id, Generation::one(), "ns")).unwrap();
    third.append_block(id, 0, b"mine").unwrap();
    assert_eq!(third.import_object(&meta, src.export_blocks(id).unwrap()).unwrap_err().kind(), ErrorKind::Rejected);
    third.commit_object("ns", &COMPAT, &TOKENS, id).unwrap();
}

#[test]
fn an_import_with_other_content_needs_a_newer_generation() {
    let dir = TempDir::new("import-content");
    let src = node(1, &dir.path().join("src"));
    let dst = node(2, &dir.path().join("dst"));
    let id = build(&src, 1, &[b"other"]);
    build(&dst, 1, &[b"block"]);
    let mut meta = src.object_metadata(id).unwrap();
    let refused = dst.import_object(&meta, src.export_blocks(id).unwrap()).unwrap_err();
    assert_eq!(refused.kind(), ErrorKind::StaleGeneration);
    assert_eq!(dst.export_blocks(id).unwrap()[&0], b"block");
    meta.generation = Generation::new(2);
    dst.import_object(&meta, src.export_blocks(id).unwrap()).unwrap();
}

#[test]
fn an_object_without_an_intact_copy_is_not_reported_durable() {
    let dir = TempDir::new("false-durable");
    let n = node(1, dir.path());
    let id = build(&n, 1, &[b"block"]);
    n.persist(id).unwrap();
    damage_blocks(dir.path());
    assert_eq!(n.restore(id).unwrap_err().kind(), ErrorKind::Integrity);
    // The store still lists the damaged copy, and the intact one is gone.
    n.reclaim(id).unwrap();
    assert_eq!(n.persist(id).unwrap_err().kind(), ErrorKind::Rejected);
    assert_ne!(n.object_metadata(id).unwrap().persistence, PersistenceState::Durable);
    assert!(!is_hit(&n, id), "an object without any intact copy was found");
}

#[test]
fn a_namespace_stays_within_its_quota() {
    let dir = TempDir::new("quota");
    let mut cfg = config();
    cfg.namespace_quotas.insert("ns".into(), NamespaceQuota { max_objects: 2, max_bytes: 100, ..Default::default() });
    let n = node_with(cfg, 1, dir.path());
    let a = build(&n, 1, &[&[1u8; 60]]);
    let b = ObjectId::from_u128(2);
    n.create_object("ns", KvMetadata::new(b, Generation::one(), "ns")).unwrap();
    assert_eq!(n.append_block(b, 0, &[2u8; 60]).unwrap_err().kind(), ErrorKind::QuotaExceeded);
    n.append_block(b, 0, &[2u8; 40]).unwrap();
    let c = KvMetadata::new(ObjectId::from_u128(3), Generation::one(), "ns");
    assert_eq!(n.create_object("ns", c.clone()).unwrap_err().kind(), ErrorKind::QuotaExceeded);
    // Another namespace has its own quota, and a retired object frees its share.
    n.create_object("other", c.clone()).unwrap();
    n.retire(a).unwrap();
    n.append_block(b, 1, &[3u8; 60]).unwrap();
    assert_eq!(n.snapshot().quota_violations, 2);
}

// ---------------- durable store ----------------

#[test]
fn the_storage_capacity_is_enforced() {
    let dir = TempDir::new("storage-cap");
    let mut cfg = config();
    cfg.storage_capacity_bytes = 4096;
    let n = node_with(cfg, 1, dir.path());
    let big = build(&n, 1, &[&[1u8; 8000]]);
    assert_eq!(n.persist(big).unwrap_err().kind(), ErrorKind::Capacity);
    assert_ne!(n.object_metadata(big).unwrap().persistence, PersistenceState::Durable);
    assert_eq!(files(&dir.path().join("blocks")), 0);
    let small = build(&n, 2, &[&[2u8; 1000]]);
    n.persist(small).unwrap();
}

#[test]
fn other_content_never_shares_a_block_file() {
    // Storing an object again must not overwrite the files of the committed
    // copy: a crash in between would leave neither of them complete.
    let dir = TempDir::new("block-ids");
    let a = node(1, &dir.path().join("a"));
    let b = node(2, &dir.path().join("b"));
    let first = build(&a, 1, &[b"first content"]);
    let second = build(&b, 1, &[b"other content"]);
    assert_eq!(first, second);
    assert_ne!(a.object_metadata(first).unwrap().block_ids, b.object_metadata(second).unwrap().block_ids);
}

#[cfg(windows)]
#[test]
fn a_refused_commit_leaves_the_stored_copy_as_it_was() {
    use std::os::windows::fs::OpenOptionsExt;
    let dir = TempDir::new("refused-commit");
    let store = dir.path().join("a");
    let n = node(1, &store);
    let id = build(&n, 1, &[b"first"]);
    n.persist(id).unwrap();
    let other = node(2, &dir.path().join("b"));
    build(&other, 1, &[b"second"]);
    let mut newer = other.object_metadata(id).unwrap();
    newer.generation = Generation::new(2);
    n.import_object(&newer, other.export_blocks(id).unwrap()).unwrap();
    {
        // While another process reads the manifest it cannot be replaced.
        let _reader = std::fs::OpenOptions::new().read(true).share_mode(1).open(store.join("manifest")).unwrap();
        assert!(n.persist(id).is_err());
    }
    drop(n);
    let n = node(1, &store);
    assert_eq!(n.object_metadata(id).unwrap().generation, Generation::one(), "a refused commit came back");
    assert_eq!(n.export_blocks(id).unwrap()[&0], b"first");
}

#[test]
fn damaged_metadata_is_detected() {
    let dir = TempDir::new("damaged-meta");
    let id = {
        let n = node(1, dir.path());
        let id = build(&n, 1, &[b"block"]);
        n.persist(id).unwrap();
        id
    };
    // One changed byte moves the object to namespace "nt".
    let path = dir.path().join("meta").join(format!("{}.meta", id));
    let mut data = std::fs::read(&path).unwrap();
    let namespace = 4 + 16 + 8 + 4;
    assert_eq!(&data[namespace..namespace + 2], b"ns");
    data[namespace + 1] = b't';
    std::fs::write(&path, data).unwrap();
    let n = node(1, dir.path());
    assert_eq!(n.object_count(), 0, "an object was recovered into another namespace");
    assert_eq!(n.snapshot().integrity_failures, 1);
}

#[test]
fn a_start_removes_what_interrupted_commits_left() {
    let dir = TempDir::new("sweep");
    let id = {
        let n = node(1, dir.path());
        let id = build(&n, 1, &[b"block"]);
        n.persist(id).unwrap();
        id
    };
    let (blocks, meta) = (dir.path().join("blocks"), dir.path().join("meta"));
    let kept = (files(&blocks), files(&meta));
    std::fs::write(blocks.join(format!("{:032x}.blk", 77)), b"orphan").unwrap();
    std::fs::write(blocks.join(format!("{:032x}.blk.tmp-1-1", 78)), b"half").unwrap();
    std::fs::write(meta.join(format!("{:032x}.meta", 79)), b"orphan").unwrap();
    let n = node(1, dir.path());
    assert_eq!((files(&blocks), files(&meta)), kept);
    n.verify(id).unwrap();
}

#[test]
fn a_damaged_object_is_reported_and_can_be_retired() {
    let dir = TempDir::new("retire-damaged");
    let id = {
        let n = node(1, dir.path());
        let id = build(&n, 1, &[b"block"]);
        n.persist(id).unwrap();
        id
    };
    damage_blocks(dir.path());
    let n = node(1, dir.path());
    assert_eq!(n.object_count(), 0);
    assert_eq!(n.snapshot().integrity_failures, 1);
    n.retire(id).unwrap();
    assert_eq!(files(&dir.path().join("blocks")), 0);
    drop(n);
    assert_eq!(node(1, dir.path()).snapshot().integrity_failures, 0);
}

#[test]
fn a_failed_write_leaves_no_temporary_file() {
    let dir = TempDir::new("atomic");
    // The target is a directory, so the rename cannot succeed.
    let target = dir.path().join("target");
    std::fs::create_dir_all(target.join("inside")).unwrap();
    assert!(kvfabric::persistence::atomic_write(&target, b"data").is_err());
    assert_eq!(files(dir.path()), 1);
}

#[test]
fn replacing_a_stored_entry_charges_only_the_difference() {
    let dir = TempDir::new("tier-store");
    let s = StorageStore::new(dir.path(), 10).unwrap();
    s.write(b"k", b"123456").unwrap();
    s.write(b"k", b"abcdef").unwrap();
    assert_eq!(s.read(b"k").unwrap(), b"abcdef");
    assert_eq!(s.write(b"other", b"12345").unwrap_err().kind(), ErrorKind::Capacity);
    assert_eq!(s.read(b"missing").unwrap_err().kind(), ErrorKind::NotFound);
}

// ---------------- coordinator ----------------

fn coordinator(dir: Option<&Path>) -> Coordinator {
    Coordinator::new(Arc::new(Config::default()), Arc::new(MockClock::new()), dir.map(Path::to_path_buf)).unwrap()
}

fn register(c: &Coordinator, id: u64, boot: u128) {
    c.register(NodeId(id), boot, "127.0.0.1:7000".parse().unwrap(), vec![]).unwrap();
}

fn committed(id: u128) -> KvMetadata {
    let mut m = KvMetadata::new(ObjectId::from_u128(id), Generation::one(), "ns");
    m.lifecycle = LifecycleState::Committed;
    m
}

#[test]
fn every_start_has_a_new_epoch() {
    let dir = TempDir::new("epoch");
    let epochs: Vec<u64> = (0..3).map(|_| coordinator(Some(dir.path())).epoch()).collect();
    assert!(epochs[0] < epochs[1] && epochs[1] < epochs[2], "epochs: {:?}", epochs);
}

#[test]
fn an_object_that_is_not_durable_is_not_registered() {
    let dir = TempDir::new("snapshot-fail");
    let c = coordinator(Some(dir.path()));
    register(&c, 1, 0xaa);
    c.register_object(&committed(1), NodeId(1), 0xaa).unwrap();
    // The snapshot cannot be replaced any more.
    let snapshot = dir.path().join("coordinator.snapshot");
    std::fs::remove_file(&snapshot).unwrap();
    std::fs::create_dir_all(snapshot.join("inside")).unwrap();
    assert!(c.register_object(&committed(2), NodeId(1), 0xaa).is_err(), "a lost registration was acknowledged");
    assert_eq!(c.object_count(), 1);
}

#[test]
fn a_restarted_owner_gets_its_object_back() {
    let dir = TempDir::new("reclaim-owner");
    let object = committed(1);
    {
        let c = coordinator(Some(dir.path()));
        register(&c, 1, 0xaa);
        c.register_object(&object, NodeId(1), 0xaa).unwrap();
    }
    let c = coordinator(Some(dir.path()));
    register(&c, 1, 0xbb);
    register(&c, 2, 0xcc);
    assert!(c.owner_of(object.object_id).is_none());
    let mut other = object.clone();
    other.content_digest = [9u8; 32];
    assert_eq!(c.register_object(&other, NodeId(1), 0xbb).unwrap_err().kind(), ErrorKind::StaleGeneration);
    c.register_object(&object, NodeId(1), 0xbb).unwrap();
    assert_eq!(c.owner_of(object.object_id).map(|(n, b, _)| (n, b)), Some((NodeId(1), 0xbb)));
    // With a current owner nobody else can claim it.
    assert_eq!(c.register_object(&object, NodeId(2), 0xcc).unwrap_err().kind(), ErrorKind::StaleGeneration);
}

#[test]
fn a_write_lease_of_an_earlier_boot_does_not_block_the_owner() {
    let c = coordinator(None);
    let object = committed(1);
    register(&c, 1, 0xaa);
    c.register_object(&object, NodeId(1), 0xaa).unwrap();
    let _ = c.acquire_lease(object.object_id, NodeId(1), 0xaa, LeaseKind::Write, 600).unwrap();
    register(&c, 1, 0xbb);
    c.register_object(&object, NodeId(1), 0xbb).unwrap();
    let _ = c.acquire_lease(object.object_id, NodeId(1), 0xbb, LeaseKind::Write, 600).unwrap();
    assert_eq!(c.lease_count(object.object_id), 1);
}

#[test]
fn a_lease_of_the_previous_owner_does_not_block_the_new_one() {
    let c = coordinator(None);
    let object = committed(1);
    register(&c, 1, 0xaa);
    register(&c, 2, 0xcc);
    c.register_object(&object, NodeId(1), 0xaa).unwrap();
    let _ = c.acquire_lease(object.object_id, NodeId(1), 0xaa, LeaseKind::Write, 600).unwrap();
    // Node 1 restarts, and node 2 claims the object with its replica.
    register(&c, 1, 0xbb);
    c.register_object(&object, NodeId(2), 0xcc).unwrap();
    let _ = c.acquire_lease(object.object_id, NodeId(2), 0xcc, LeaseKind::Write, 600).unwrap();
    assert_eq!(c.lease_count(object.object_id), 1);
}

#[test]
fn an_object_is_not_taken_from_its_owner() {
    let c = coordinator(None);
    let object = committed(1);
    register(&c, 1, 0xaa);
    register(&c, 2, 0xcc);
    c.register_object(&object, NodeId(1), 0xaa).unwrap();
    let mut newer = object.clone();
    newer.generation = Generation::new(2);
    newer.content_digest = [9u8; 32];
    assert_eq!(c.register_object(&newer, NodeId(2), 0xcc).unwrap_err().kind(), ErrorKind::Unauthorized);
    assert_eq!(c.owner_of(object.object_id).map(|(n, _, _)| n), Some(NodeId(1)));
    c.register_object(&newer, NodeId(1), 0xaa).unwrap();
}

#[test]
fn a_newer_generation_is_only_found_by_its_own_tokens() {
    let c = coordinator(None);
    register(&c, 1, 0xaa);
    let mut object = committed(1);
    object.token_count = 2;
    object.token_digest = token_digest(&[1, 2]);
    c.register_object(&object, NodeId(1), 0xaa).unwrap();
    c.index_prefix(&[1, 2], object.object_id).unwrap();
    object.generation = Generation::new(2);
    object.content_digest = [9u8; 32];
    object.token_digest = token_digest(&[3, 4]);
    c.register_object(&object, NodeId(1), 0xaa).unwrap();
    c.index_prefix(&[3, 4], object.object_id).unwrap();
    assert!(c.lookup("ns", &object.compat_key, &[1, 2]).is_none(), "state of other tokens was found");
    assert!(c.lookup("ns", &object.compat_key, &[3, 4]).is_some());
}

#[test]
fn a_prefix_id_of_a_node_does_not_reach_the_index() {
    let c = coordinator(None);
    register(&c, 1, 0xaa);
    let add = |id: u128, tokens: &[Token]| {
        let mut object = committed(id);
        object.token_count = tokens.len() as u32;
        c.register_object(&object, NodeId(1), 0xaa).unwrap();
        c.index_prefix(tokens, object.object_id).unwrap();
    };
    let retire = |id: u128| c.retire_object(ObjectId::from_u128(id), NodeId(1), 0xaa).unwrap();
    add(1, &[1, 2, 3]);
    add(2, &[9]);
    retire(1);
    add(3, &[1]);
    // Registered with the prefix id it has at its node, and never indexed here.
    let mut object = committed(4);
    object.prefix_id = Some(PrefixId::from_u64(4));
    c.register_object(&object, NodeId(1), 0xaa).unwrap();
    retire(4);
    add(5, &[5, 6]);
    add(6, &[7, 8]);
    let found = |tokens: &[Token]| c.lookup("ns", &object.compat_key, tokens).map(|m| (m.token_len, m.candidates[0].object_id.to_u128()));
    assert_eq!(found(&[5, 8]), None, "state of other tokens was found");
    assert_eq!(found(&[5, 6]), Some((2, 5)));
    assert_eq!(found(&[7, 8]), Some((2, 6)));
}

#[test]
fn no_lease_is_granted_while_an_object_moves() {
    let dir = TempDir::new("lease-move");
    let c = coordinator(Some(dir.path()));
    register(&c, 1, 0xaa);
    register(&c, 2, 0xcc);
    let mut both = 0;
    for round in 1..=40u64 {
        let object = committed(round as u128);
        let id = object.object_id;
        c.register_object(&object, NodeId(1), 0xaa).unwrap();
        let start = std::sync::Barrier::new(2);
        let (moved, leased) = std::thread::scope(|s| {
            let mover = s.spawn(|| {
                start.wait();
                c.migrate_commit(id, NodeId(2), 0xcc, Generation::new(2), NodeId(1), 0xaa).is_ok()
            });
            start.wait();
            // Each round a little later, to meet the write of the snapshot.
            let asked = Instant::now();
            while asked.elapsed() < Duration::from_micros(20 * round) {
                std::hint::spin_loop();
            }
            let leased = c.acquire_lease(id, NodeId(1), 0xaa, LeaseKind::Read, 600).is_ok();
            (mover.join().unwrap(), leased)
        });
        both += usize::from(moved && leased);
    }
    assert_eq!(both, 0, "objects were moved although their owner had just got a read lease");
}

// ---------------- facade and migration ----------------

#[test]
fn a_leased_object_is_neither_moved_nor_reclaimed() {
    let dir = TempDir::new("leased");
    let f = fabric(dir.path(), 2);
    let id = commit(&f, &TOKENS);
    let owner = f.node(0).unwrap();
    let _ = f.coordinator().acquire_lease(id, owner.id(), owner.boot_id, LeaseKind::Read, 600).unwrap();
    assert!(f.migrate(id, 0, 1).is_err(), "a leased object was moved");
    assert_eq!(f.reclaim(id).unwrap_err().kind(), ErrorKind::Busy);
    assert_eq!(f.retire(id).unwrap_err().kind(), ErrorKind::Busy);
    assert_eq!(f.node(1).unwrap().object_count(), 0);
    f.verify(id).unwrap();
}

#[test]
fn no_lease_is_granted_while_an_object_is_retired() {
    let dir = TempDir::new("lease-retire");
    let f = fabric(dir.path(), 1);
    let id = commit(&f, &TOKENS);
    let owner = f.node(0).unwrap();
    // Another process uses the store, so the retirement has to wait half-way.
    let store = DirLock::try_acquire(&dir.path().join("node-0"), "commit.lock").unwrap();
    let (retired, leased) = std::thread::scope(|s| {
        let retire = s.spawn(|| f.retire(id).is_ok());
        std::thread::sleep(Duration::from_millis(300));
        let lease = s.spawn(|| f.coordinator().acquire_lease(id, owner.id(), owner.boot_id, LeaseKind::Read, 600).is_ok());
        std::thread::sleep(Duration::from_millis(300));
        drop(store);
        (retire.join().unwrap(), lease.join().unwrap())
    });
    assert!(!(retired && leased), "a leased object was retired");
}

#[test]
fn a_refused_migration_leaves_no_copy_behind() {
    let dir = TempDir::new("migrate-undo");
    let f = fabric(dir.path(), 2);
    let id = commit(&f, &TOKENS);
    f.persist(id).unwrap();
    // The destination registered with another boot in the meantime.
    f.coordinator().register(NodeId(2), 0x99, "127.0.0.1:7001".parse().unwrap(), vec![]).unwrap();
    assert!(f.migrate(id, 0, 1).is_err());
    let destination = f.node(1).unwrap();
    assert_eq!(destination.object_count(), 0);
    assert_eq!(destination.host_used(), 0);
    assert_eq!(files(&dir.path().join("node-1").join("blocks")), 0);
    f.verify(id).unwrap();
}

#[test]
fn a_migrated_object_belongs_to_its_new_node_only() {
    let dir = TempDir::new("migrate-durable");
    let id = {
        let f = fabric(dir.path(), 2);
        let id = commit(&f, &TOKENS);
        f.persist(id).unwrap();
        f.migrate(id, 0, 1).unwrap();
        assert!(f.node(0).unwrap().object_metadata(id).is_none(), "the source kept the object");
        let moved = f.node(1).unwrap().object_metadata(id).unwrap();
        assert_eq!(moved.generation, Generation::new(2));
        assert_eq!(moved.persistence, PersistenceState::Durable);
        assert_eq!(found(&f, &TOKENS), 3, "the object is not found after the migration");
        // Operations go to the node that owns the object.
        f.verify(id).unwrap();
        f.persist(id).unwrap();
        id
    };
    let f = fabric(dir.path(), 2);
    assert_eq!(f.coordinator().owner_of(id).map(|(n, _, _)| n), Some(NodeId(2)));
    assert!(f.node(0).unwrap().object_metadata(id).is_none());
    f.verify(id).unwrap();
    f.retire(id).unwrap();
    assert_eq!(f.coordinator().object_count(), 0);
    drop(f);
    assert_eq!(fabric(dir.path(), 2).stats().object_count, 0);
}

#[test]
fn a_stale_replica_is_not_served() {
    let dir = TempDir::new("stale-replica");
    let f = fabric(dir.path(), 3);
    let id = commit(&f, &TOKENS);
    f.replicate_to(id, 2).unwrap();
    let spec = CompatibilitySpec { model_identity: "m".into(), ..Default::default() };
    f.index_prefix("ns", &spec.key(), &TOKENS, id).unwrap();
    f.migrate(id, 0, 1).unwrap();
    // The owner loses its bytes; what is left is the replica of generation 1.
    f.reclaim(id).unwrap();
    assert_eq!(found(&f, &TOKENS), 0, "a replica of an older generation was served");
}

#[test]
fn a_refused_commit_leaves_the_object_under_construction() {
    let dir = TempDir::new("commit-undo");
    let f = fabric(dir.path(), 1);
    let id = commit(&f, &TOKENS);
    // The node lost the object, but the coordinator still has it on record.
    let n = f.node(0).unwrap();
    n.retire(id).unwrap();
    let spec = CompatibilitySpec { model_identity: "m".into(), ..Default::default() };
    let mut meta = f.new_object_metadata("ns", &spec);
    meta.object_id = id;
    f.create_object("ns", meta).unwrap();
    f.append_block(id, 0, b"other content").unwrap();
    assert_eq!(f.commit("ns", &spec.key(), &TOKENS, id).unwrap_err().kind(), ErrorKind::StaleGeneration);
    assert_eq!(n.object_metadata(id).unwrap().lifecycle, LifecycleState::Constructing);
    assert_eq!(found(&f, &TOKENS), 0, "an object without an owner was served");
}

#[test]
fn exact_and_partial_hits_are_counted() {
    let dir = TempDir::new("hit-count");
    let f = fabric(dir.path(), 1);
    commit(&f, &TOKENS);
    assert_eq!(found(&f, &TOKENS), 3);
    assert_eq!(found(&f, &[1, 2, 3, 4]), 3);
    let s = f.stats();
    assert_eq!((s.hits, s.exact_hits), (2, 1));
}

// ---------------- protocol and serving ----------------

#[test]
fn a_short_field_is_refused() {
    // A compatibility key of 3 bytes where 32 are expected.
    let mut b = kvfabric::bytes::Buffer::new();
    b.len_str("ns");
    b.len_bytes(&[1, 2, 3]);
    b.u32(0);
    assert!(protocol::decode_lookup(&b.into_vec()).is_err());
    // The same in stored metadata: version, id, generation, namespace, key.
    let mut stored = KvMetadata::new(ObjectId::from_u128(1), Generation::one(), "ns").encode();
    let key_len = 4 + 16 + 8 + 4 + 2;
    assert_eq!(stored[key_len..key_len + 4], 32u32.to_be_bytes());
    stored[key_len..key_len + 4].copy_from_slice(&5u32.to_be_bytes());
    assert!(KvMetadata::decode(&stored).is_err());
}

#[test]
fn a_long_candidate_list_still_reaches_the_peer() {
    let r = protocol::LookupResult {
        prefix_id: Some(1),
        token_len: 3,
        object_ids: (1..=2000u128).map(ObjectId::from_u128).collect(),
    };
    let back = protocol::decode_lookup_result(&protocol::encode_lookup_result(&r)).unwrap();
    assert_eq!(back.object_ids[..], r.object_ids[..back.object_ids.len()]);
    assert!(!back.object_ids.is_empty());
}

/// Serve a node on a free port for the rest of the test process.
fn serve(n: &Arc<NodeRuntime>) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let n = n.clone();
    std::thread::spawn(move || {
        let _ = n.serve(listener);
    });
    addr
}

fn ask(addr: SocketAddr, op: Op, payload: &[u8]) -> (Op, Vec<u8>) {
    let mut s = TcpStream::connect(addr).unwrap();
    s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
    write_frame(&mut s, 7, op, payload).unwrap();
    let f = read_frame(&mut s).expect("the node does not answer");
    assert_eq!(f.request_id, 7);
    (f.op, f.payload)
}

fn error_kind(answer: (Op, Vec<u8>)) -> ErrorKind {
    assert_eq!(answer.0, Op::ErrCode);
    ErrorKind::from_u32(kvfabric::bytes::Cursor::new(&answer.1).u32().unwrap())
}

#[test]
fn an_idle_peer_does_not_keep_others_waiting() {
    let dir = TempDir::new("idle-peer");
    let n = Arc::new(node(1, dir.path()));
    let addr = serve(&n);
    let _idle = TcpStream::connect(addr).unwrap();
    std::thread::sleep(Duration::from_millis(100));
    assert_eq!(ask(addr, Op::Status, b"").0, Op::Reply);
}

#[test]
fn a_node_serves_the_documented_operations() {
    use protocol::{encode_fetch_blocks, encode_object_op, FetchBlocksMsg, ObjectOpKind, ObjectOpMsg};
    let dir = TempDir::new("node-ops");
    let n = Arc::new(node(1, dir.path()));
    let id = build(&n, 1, &[b"block"]);
    let addr = serve(&n);
    let op = |kind| encode_object_op(&ObjectOpMsg { object_id: id, kind, target_tier: 0 });
    let fetch = |from_generation| encode_fetch_blocks(&FetchBlocksMsg { object_id: id, from_generation });
    assert_eq!(ask(addr, Op::FetchBlocks, &fetch(1)).0, Op::Reply);
    assert_eq!(error_kind(ask(addr, Op::FetchBlocks, &fetch(2))), ErrorKind::StaleGeneration);
    for kind in [ObjectOpKind::Promote, ObjectOpKind::Demote, ObjectOpKind::Persist, ObjectOpKind::Reclaim] {
        assert_eq!(ask(addr, Op::ObjectOp, &op(kind)).0, Op::Reply, "{}", kind.as_str());
    }
    // An empty answer would look like an object without blocks.
    assert_eq!(error_kind(ask(addr, Op::FetchBlocks, &fetch(1))), ErrorKind::NotReady);
    assert_eq!(ask(addr, Op::ObjectOp, &op(ObjectOpKind::Restore)).0, Op::Reply);
    let (reply, stats) = ask(addr, Op::Stats, b"");
    assert_eq!(reply, Op::Reply);
    let stats = kvfabric::bytes::Cursor::new(&stats).len_str(4096).unwrap();
    assert!(stats.contains("promotions=1") && stats.contains("storage_restores=1"), "{}", stats);
    assert_eq!(ask(addr, Op::ObjectOp, &op(ObjectOpKind::Retire)).0, Op::Reply);
    assert_eq!(n.object_count(), 0);
}

// ---------------- command line ----------------

/// Run the program in `dir`, so that a default folder would show up there.
fn cli(dir: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_kvfabric")).args(args).current_dir(dir).output().unwrap()
}

fn cli_ok(dir: &Path, args: &[&str]) -> String {
    let out = cli(dir, args);
    assert!(out.status.success(), "{:?}: {}", args, String::from_utf8_lossy(&out.stderr));
    String::from_utf8_lossy(&out.stdout).into_owned()
}

/// Create an object and return its id.
fn cli_create(dir: &Path, tokens: &str) -> String {
    let out = cli_ok(dir, &["create", "--tokens", tokens, "--size", "64", "--data", "store"]);
    out.split_whitespace().nth(2).unwrap().to_string()
}

#[test]
fn cli_lookup_finds_only_the_committed_tokens() {
    let dir = TempDir::new("cli-lookup");
    cli_create(dir.path(), "1,2,3,4");
    let lookup = |tokens: &str| cli_ok(dir.path(), &["lookup", "--tokens", tokens, "--data", "store"]);
    assert_eq!(lookup("9,9,9").trim(), "miss");
    assert_eq!(lookup("5,6,7,8").trim(), "miss");
    assert!(lookup("1,2,3,4").contains("len=4"));
    assert!(lookup("1,2,3,4,5").contains("len=4"));
    assert_eq!(lookup("1,2,3").trim(), "miss");
}

#[test]
fn cli_migrate_moves_the_object() {
    let dir = TempDir::new("cli-migrate");
    let id = cli_create(dir.path(), "1,2,3,4");
    cli_ok(dir.path(), &["migrate", "--object", &id, "--from", "0", "--to", "1", "--data", "store"]);
    let objects = cli_ok(dir.path(), &["objects", "--data", "store"]);
    let lines: Vec<&str> = objects.lines().filter(|l| l.contains(&id)).collect();
    assert!(lines.len() == 1 && lines[0].starts_with("node=1 "), "{}", objects);
    cli_ok(dir.path(), &["verify", &id, "--data", "store"]);
    assert!(cli_ok(dir.path(), &["lookup", "--tokens", "1,2,3,4", "--data", "store"]).contains("len=4"));
}

#[test]
fn cli_refuses_incomplete_and_unknown_options() {
    let dir = TempDir::new("cli-options");
    for args in [
        &["create", "--tokens", "1,2", "--data"][..],
        &["create", "--tokens", "1,2", "--dta", "store"],
        &["create", "--tokens", ",", "--data", "store"],
        &["objects", "store"],
        &["lookup", "--tokens", "--data", "store"],
    ] {
        let out = cli(dir.path(), args);
        assert!(!out.status.success(), "{:?} was accepted", args);
        assert!(!out.stderr.is_empty(), "{:?} failed without a message", args);
    }
    assert!(!dir.path().join("kvfabric-data").exists(), "the default folder was used instead");
}

#[test]
fn cli_benchmark_keeps_the_store() {
    let dir = TempDir::new("cli-bench");
    let id = cli_create(dir.path(), "1,2,3,4");
    cli_ok(dir.path(), &["benchmark", "--data", "store"]);
    cli_ok(dir.path(), &["verify", &id, "--data", "store"]);
    let left: Vec<_> = std::fs::read_dir(dir.path().join("store")).unwrap().flatten().map(|e| e.file_name()).collect();
    assert_eq!(left, ["node-0"], "the benchmark left files behind");
}

#[test]
fn cli_reports_a_damaged_object() {
    let dir = TempDir::new("cli-damaged");
    let id = cli_create(dir.path(), "1,2,3,4");
    damage_blocks(&dir.path().join("store").join("node-0"));
    let objects = cli_ok(dir.path(), &["objects", "--data", "store"]);
    assert!(objects.contains(&id) && objects.contains("unusable"), "{}", objects);
    let out = cli(dir.path(), &["verify", &id, "--data", "store"]);
    assert!(String::from_utf8_lossy(&out.stderr).contains("integrity"), "{:?}", out);
    cli_ok(dir.path(), &["retire", &id, "--data", "store"]);
    assert_eq!(cli_ok(dir.path(), &["objects", "--data", "store"]).trim(), "");
}

#[test]
fn processes_that_share_a_store_keep_each_others_objects() {
    let dir = TempDir::new("cli-parallel");
    let children: Vec<Child> = (0..8)
        .map(|i| {
            let tokens = format!("{},1,2", i);
            Command::new(env!("CARGO_BIN_EXE_kvfabric"))
                .args(["create", "--tokens", &tokens, "--size", "64", "--data", "store"])
                .current_dir(dir.path())
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap()
        })
        .collect();
    for child in children {
        let out = child.wait_with_output().unwrap();
        assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
    }
    let objects = cli_ok(dir.path(), &["objects", "--data", "store"]);
    assert_eq!(objects.lines().filter(|l| l.contains("durable=true")).count(), 8, "{}", objects);
}

// ---------------- coordinator and node processes ----------------

/// A running coordinator or node, ended with the test.
struct Service {
    child: Child,
    ready: String,
}

impl Service {
    /// Start the program and wait for the line that says it is listening.
    fn start(dir: &Path, args: &[&str]) -> Option<Service> {
        let mut child = Command::new(env!("CARGO_BIN_EXE_kvfabric"))
            .args(args)
            .current_dir(dir)
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let mut ready = String::new();
        let _ = BufReader::new(child.stdout.take().unwrap()).read_line(&mut ready);
        if ready.is_empty() {
            let _ = child.wait();
            return None;
        }
        Some(Service { child, ready: ready.trim().to_string() })
    }
    fn addr(&self) -> &str {
        self.ready.split_whitespace().last().unwrap()
    }
}

impl Drop for Service {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn eventually(what: &str, mut done: impl FnMut() -> bool) {
    let start = Instant::now();
    while !done() {
        assert!(start.elapsed() < Duration::from_secs(30), "timed out waiting for {}", what);
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn a_node_registers_again_after_a_coordinator_restart() {
    let dir = TempDir::new("reregister");
    let coordinator = |listen: &str| Service::start(dir.path(), &["coordinator", "--listen", listen, "--data", "coord"]);
    let nodes = |addr: &str| {
        let out = cli(dir.path(), &["status", "--coordinator", addr]);
        String::from_utf8_lossy(&out.stdout).contains("nodes=1")
    };
    let first = coordinator("127.0.0.1:0").unwrap();
    let addr = first.addr().to_string();
    let node = Service::start(dir.path(), &["node", "--id", "3", "--coordinator", &addr, "--listen", "127.0.0.1:0", "--data", "node"]).unwrap();
    assert!(!node.addr().ends_with(":0"), "the node reports no usable address: {}", node.ready);
    assert!(nodes(&addr));
    // A second one on the same folder would hand out the same authority.
    assert!(coordinator("127.0.0.1:0").is_none(), "two coordinators share one folder");
    drop(first);
    let mut second = None;
    eventually("the coordinator to start again", || {
        second = coordinator(&addr);
        second.is_some()
    });
    eventually("the node to register again", || nodes(&addr));
}

#[test]
fn a_node_that_cannot_listen_is_not_registered() {
    let dir = TempDir::new("no-listen");
    let coordinator = Service::start(dir.path(), &["coordinator", "--listen", "127.0.0.1:0", "--data", "coord"]).unwrap();
    let taken = TcpListener::bind("127.0.0.1:0").unwrap();
    let listen = taken.local_addr().unwrap().to_string();
    let out = cli(dir.path(), &["node", "--id", "3", "--coordinator", coordinator.addr(), "--listen", &listen, "--data", "node"]);
    assert!(!out.status.success());
    let status = cli_ok(dir.path(), &["status", "--coordinator", coordinator.addr()]);
    assert!(status.contains("nodes=0"), "{}", status);
}
