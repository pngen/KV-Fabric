//! Coordinator: global control-plane authority.
//!
//! The coordinator owns the authority epoch, the node registry, canonical
//! object ownership, placement, the global prefix index, leases and namespace
//! quotas. Its durable state is snapshotted atomically. On restart the epoch is
//! advanced and all workers must re-register with a fresh boot id, so stale
//! workers never retain authority simply because they were valid before the
//! restart.

use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr, TcpListener};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use crate::config::Config;
use crate::error::{KvError, KvResult};
use crate::id::{Generation, NodeId, ObjectId, Token};
use crate::lease::{Lease, LeaseKind, LeaseRegistry};
use crate::lifecycle::LifecycleState;
use crate::metadata::KvMetadata;
use crate::prefix::{PrefixMatch, PrefixStore};
use crate::time::Clock;

/// A registered node (worker) record.
#[derive(Debug, Clone)]
pub struct NodeRecord {
    pub node_id: NodeId,
    pub boot_id: u128,
    pub addr: SocketAddr,
    pub last_epoch: u64,
    pub capabilities: Vec<String>,
}

/// Global object authority state.
#[derive(Debug, Clone)]
pub struct ObjectState {
    pub meta: KvMetadata,
    pub owner: NodeId,
    pub owner_boot: u128,
    pub authority_epoch: u64,
}

/// Result of a register request.
#[derive(Debug, Clone, PartialEq)]
pub struct RegisterResult {
    pub epoch: u64,
    pub node_id: NodeId,
}

/// The coordinator.
pub struct Coordinator {
    config: Arc<Config>,
    clock: Arc<dyn Clock>,
    epoch: AtomicU64,
    nodes: RwLock<HashMap<NodeId, NodeRecord>>,
    objects: RwLock<HashMap<ObjectId, ObjectState>>,
    prefixes: PrefixStore,
    leases: LeaseRegistry,
    snapshot_dir: Option<PathBuf>,
    /// Serializes the changes of the durable state. A change is written to the
    /// snapshot first and applied in memory only when that succeeded. A lease is
    /// granted under it too, so none appears while an object is being moved.
    change_lock: Mutex<()>,
    rng: Mutex<crate::rng::Xoshiro256>,
}

/// Require `boot` to be the boot currently registered for `node`. A boot id
/// that a later registration of the same node replaced holds no authority.
fn require_current_boot(nodes: &HashMap<NodeId, NodeRecord>, node: NodeId, boot: u128) -> KvResult<()> {
    match nodes.get(&node) {
        Some(rec) if rec.boot_id == boot => Ok(()),
        Some(_) => Err(KvError::stale_authority("node boot identity is stale")),
        None => Err(KvError::unauthorized("node is not registered")),
    }
}

impl Coordinator {
    pub fn new(config: Arc<Config>, clock: Arc<dyn Clock>, snapshot_dir: Option<PathBuf>) -> KvResult<Coordinator> {
        let rng = crate::rng::os_rng();
        if let Some(dir) = &snapshot_dir {
            std::fs::create_dir_all(dir).map_err(|e| KvError::io(format!("create coord dir: {}", e)))?;
            crate::persistence::sweep_temp_files(dir);
        }
        let mut coord = Coordinator {
            config: config.clone(),
            clock,
            epoch: AtomicU64::new(1),
            nodes: RwLock::new(HashMap::new()),
            objects: RwLock::new(HashMap::new()),
            prefixes: PrefixStore::new(),
            leases: LeaseRegistry::new(),
            snapshot_dir,
            change_lock: Mutex::new(()),
            rng: Mutex::new(rng),
        };
        // Recover durable state (epoch, objects).
        coord.recover_from_snapshot()?;
        // Advancing the epoch invalidates all authority from before restart.
        let e = coord.epoch.load(Ordering::SeqCst).saturating_add(1);
        coord.epoch.store(e, Ordering::SeqCst);
        // The epoch is durable before anybody sees it. Otherwise the next start
        // would hand out the same one again.
        coord.write_snapshot(&coord.objects_list())?;
        Ok(coord)
    }

    pub fn epoch(&self) -> u64 {
        self.epoch.load(Ordering::SeqCst)
    }

    /// A fresh, globally-unique object identity from the coordinator RNG.
    pub fn next_object_id(&self) -> ObjectId {
        let mut guard = match self.rng.lock() {
            Ok(g) => g,
            Err(_) => return crate::id::random_object_id(&mut crate::rng::os_rng()),
        };
        crate::id::random_object_id(&mut guard)
    }

    pub fn config(&self) -> &Config {
        &self.config
    }

    pub fn register(&self, node_id: NodeId, boot_id: u128, addr: SocketAddr, caps: Vec<String>) -> KvResult<RegisterResult> {
        let epoch = self.epoch();
        let rec = NodeRecord { node_id, boot_id, addr, last_epoch: epoch, capabilities: caps };
        let mut nodes = self.nodes.write().map_err(|_| KvError::internal("nodes lock poisoned"))?;
        // A restarted node with the same id is a new authoritative boot.
        nodes.insert(node_id, rec);
        Ok(RegisterResult { epoch, node_id })
    }

    pub fn heartbeat(&self, node_id: NodeId, boot_id: u128) -> KvResult<u64> {
        let epoch = self.epoch();
        let mut nodes = self.nodes.write().map_err(|_| KvError::internal("nodes lock poisoned"))?;
        let rec = nodes.get_mut(&node_id).ok_or_else(|| KvError::not_found("node not registered"))?;
        if rec.boot_id != boot_id {
            return Err(KvError::stale_authority("node boot identity is stale"));
        }
        rec.last_epoch = epoch;
        Ok(epoch)
    }

    pub fn node(&self, node_id: NodeId) -> Option<NodeRecord> {
        self.nodes.read().ok().and_then(|m| m.get(&node_id).cloned())
    }

    pub fn nodes(&self) -> Vec<NodeRecord> {
        self.nodes.read().map(|m| m.values().cloned().collect()).unwrap_or_default()
    }

    /// Owner of an object, if known and authoritative in the current epoch.
    pub fn owner_of(&self, object_id: ObjectId) -> Option<(NodeId, u128, u64)> {
        let nodes = self.nodes.read().ok()?;
        let objects = self.objects.read().ok()?;
        let o = objects.get(&object_id)?;
        if o.authority_epoch != self.epoch() {
            return None;
        }
        // An owner whose boot has since been replaced is not authoritative.
        require_current_boot(&nodes, o.owner, o.owner_boot).ok()?;
        Some((o.owner, o.owner_boot, o.authority_epoch))
    }

    /// Whether the recorded owner of an object still has authority over it.
    fn owner_is_current(&self, nodes: &HashMap<NodeId, NodeRecord>, st: &ObjectState) -> bool {
        st.authority_epoch == self.epoch() && require_current_boot(nodes, st.owner, st.owner_boot).is_ok()
    }

    /// Record the ownership of a committed object.
    ///
    /// An object is accepted when its generation is newer than the recorded
    /// one, unless another node has authority over it: that one hands it over
    /// by migration. The same content is also accepted again when the recorded
    /// owner lost its authority, which every restart causes: the claiming node
    /// then becomes the owner, at the recorded generation or a newer one.
    pub fn register_object(&self, meta: &KvMetadata, owner: NodeId, owner_boot: u128) -> KvResult<()> {
        use LifecycleState::{Constructing, Invalid, Quarantined, Retired};
        if matches!(meta.lifecycle, Constructing | Invalid | Quarantined | Retired) {
            return Err(KvError::rejected("only committed objects may be registered"));
        }
        meta.validate()?;
        let _change = self.change_lock.lock().map_err(|_| KvError::internal("change lock poisoned"))?;
        let mut new_owner = false;
        let state = {
            // Ownership is only recorded for the boot the node is registered
            // with now (the registry is always locked before the objects).
            let nodes = self.nodes.read().map_err(|_| KvError::internal("nodes lock poisoned"))?;
            require_current_boot(&nodes, owner, owner_boot)?;
            let objects = self.objects.read().map_err(|_| KvError::internal("objects lock poisoned"))?;
            let mut state = ObjectState { meta: meta.clone(), owner, owner_boot, authority_epoch: self.epoch() };
            state.meta.owner = owner;
            state.meta.owner_boot_id = owner_boot;
            // The prefix id of the node means nothing in the index kept here.
            state.meta.prefix_id = None;
            if let Some(existing) = objects.get(&meta.object_id) {
                if existing.meta.generation >= meta.generation {
                    if existing.meta.content_digest != meta.content_digest {
                        return Err(KvError::stale_generation("object generation not newer"));
                    }
                    if self.owner_is_current(&nodes, existing) {
                        if existing.owner == owner {
                            return Ok(());
                        }
                        return Err(KvError::stale_generation("object generation not newer"));
                    }
                    state.meta.generation = existing.meta.generation;
                } else if existing.owner != owner && self.owner_is_current(&nodes, existing) {
                    return Err(KvError::unauthorized("another node owns the object"));
                }
                let (old, new) = (&existing.meta, &mut state.meta);
                if old.namespace == new.namespace && old.compat_key == new.compat_key
                    && old.token_count == new.token_count && old.token_digest == new.token_digest
                {
                    new.prefix_id = old.prefix_id;
                }
                new_owner = existing.owner != owner || existing.owner_boot != owner_boot;
            }
            self.check_quota(&objects, &state.meta)?;
            state
        };
        self.commit_change(meta.object_id, Some(state))?;
        if new_owner {
            // Leases end with the ownership they were granted for.
            self.leases.drop_object(meta.object_id);
        }
        Ok(())
    }

    /// Refuse an object that takes its namespace over the quota.
    fn check_quota(&self, objects: &HashMap<ObjectId, ObjectState>, meta: &KvMetadata) -> KvResult<()> {
        let quota = self.config.quota_for(&meta.namespace);
        let (mut count, mut bytes, mut blocks) = (1u64, meta.byte_size, meta.block_count as u64);
        for st in objects.values().filter(|st| st.meta.namespace == meta.namespace && st.meta.object_id != meta.object_id) {
            count += 1;
            bytes = bytes.saturating_add(st.meta.byte_size);
            blocks = blocks.saturating_add(st.meta.block_count as u64);
        }
        if count > quota.max_objects || bytes > quota.max_bytes || blocks > quota.max_blocks {
            return Err(KvError::quota(meta.namespace.as_str(), "the object exceeds the quota"));
        }
        Ok(())
    }

    /// Make one change of the object table durable, then visible, together with
    /// the prefix index. The caller holds the change lock.
    fn commit_change(&self, object_id: ObjectId, state: Option<ObjectState>) -> KvResult<()> {
        if self.snapshot_dir.is_some() {
            let mut next = self.objects_list();
            next.retain(|st| st.meta.object_id != object_id);
            next.extend(state.clone());
            self.write_snapshot(&next)?;
        }
        let mut objects = self.objects.write().map_err(|_| KvError::internal("objects lock poisoned"))?;
        let (generation, indexed) = state.as_ref().map(|st| (st.meta.generation, st.meta.prefix_id)).unwrap_or_default();
        let previous = match state {
            Some(st) => objects.insert(object_id, st),
            None => objects.remove(&object_id),
        };
        if let Some(old) = previous.map(|st| st.meta) {
            match old.prefix_id {
                Some(id) if indexed == Some(id) => self.prefixes.set_generation(&old.namespace, &old.compat_key, id, object_id, generation),
                Some(id) => self.prefixes.remove(&old.namespace, &old.compat_key, id, object_id),
                None => {}
            }
        }
        Ok(())
    }

    /// Index a registered object under the token sequence it was committed for.
    /// The index is not part of the snapshot: it is rebuilt after a restart.
    pub fn index_prefix(&self, tokens: &[Token], object_id: ObjectId) -> KvResult<()> {
        let _change = self.change_lock.lock().map_err(|_| KvError::internal("change lock poisoned"))?;
        let mut objects = self.objects.write().map_err(|_| KvError::internal("objects lock poisoned"))?;
        let st = objects.get_mut(&object_id).ok_or_else(|| KvError::not_found("object unknown"))?;
        if st.meta.matches_tokens(tokens) == Some(false) {
            return Err(KvError::rejected("the object was committed for another token sequence"));
        }
        let m = &mut st.meta;
        let epoch = self.clock.epoch_secs();
        m.prefix_id = Some(self.prefixes.commit(&m.namespace, &m.compat_key, tokens, object_id, m.generation, epoch)?);
        Ok(())
    }

    /// Longest reusable prefix among the objects that have a current owner.
    pub fn lookup(&self, namespace: &str, compat_key: &[u8; 32], tokens: &[Token]) -> Option<PrefixMatch> {
        let nodes = self.nodes.read().ok()?;
        let objects = self.objects.read().ok()?;
        self.prefixes.longest_prefix_where(namespace, compat_key, tokens, |c| {
            objects.get(&c.object_id).is_some_and(|st| self.owner_is_current(&nodes, st))
        })
    }

    /// Forget an object that its owner retired.
    pub fn retire_object(&self, object_id: ObjectId, caller: NodeId, caller_boot: u128) -> KvResult<()> {
        let _change = self.change_lock.lock().map_err(|_| KvError::internal("change lock poisoned"))?;
        self.forget_object(object_id, caller, caller_boot)
    }

    /// Like `retire_object`, for a caller that holds the change lock.
    pub(crate) fn forget_object(&self, object_id: ObjectId, caller: NodeId, caller_boot: u128) -> KvResult<()> {
        self.owned_by(object_id, caller, caller_boot)?;
        self.commit_change(object_id, None)?;
        self.leases.drop_object(object_id);
        Ok(())
    }

    /// Run `f` while nobody has a lease on the object, and grant none before it
    /// is done. `f` runs under the change lock.
    pub(crate) fn while_unleased<T>(&self, object_id: ObjectId, f: impl FnOnce() -> KvResult<T>) -> KvResult<T> {
        let _change = self.change_lock.lock().map_err(|_| KvError::internal("change lock poisoned"))?;
        if self.is_leased(object_id) {
            return Err(KvError::busy("object is actively leased"));
        }
        f()
    }

    /// Metadata of an object, if `caller` is its owner with current authority.
    fn owned_by(&self, object_id: ObjectId, caller: NodeId, caller_boot: u128) -> KvResult<KvMetadata> {
        let nodes = self.nodes.read().map_err(|_| KvError::internal("nodes lock poisoned"))?;
        let objects = self.objects.read().map_err(|_| KvError::internal("objects lock poisoned"))?;
        let st = objects.get(&object_id).ok_or_else(|| KvError::not_found("object unknown"))?;
        if st.authority_epoch != self.epoch() {
            return Err(KvError::stale_authority("old authority epoch"));
        }
        if st.owner != caller || st.owner_boot != caller_boot {
            return Err(KvError::unauthorized("not the current owner"));
        }
        require_current_boot(&nodes, caller, caller_boot)?;
        Ok(st.meta.clone())
    }

    /// Grant a lease on an object to its owner. The id in the answer is needed
    /// to release it.
    pub fn acquire_lease(&self, object_id: ObjectId, holder: NodeId, boot: u128, kind: LeaseKind, ttl: u64) -> KvResult<Lease> {
        let epoch = self.epoch();
        let _change = self.change_lock.lock().map_err(|_| KvError::internal("change lock poisoned"))?;
        // Authority: object must exist and be owned by this holder in this epoch.
        let nodes = self.nodes.read().map_err(|_| KvError::internal("nodes lock poisoned"))?;
        let objects = self.objects.read().map_err(|_| KvError::internal("objects lock poisoned"))?;
        let st = objects.get(&object_id).ok_or_else(|| KvError::not_found("object unknown"))?;
        if st.owner != holder || st.owner_boot != boot || st.authority_epoch != epoch {
            return Err(KvError::unauthorized("holder has no authority over this object"));
        }
        // ...and the holder's boot must still be the registered one: a node
        // that re-registered left its previous boot without authority.
        require_current_boot(&nodes, holder, boot)?;
        // The leases of that boot must not block the current one.
        self.leases.drop_replaced_boots(object_id, holder, boot);
        self.leases.acquire(object_id, holder, boot, kind, epoch, ttl, self.clock.as_ref())
    }

    pub fn release_lease(&self, object_id: ObjectId, lease_id: crate::id::LeaseId, holder: NodeId, boot: u128) -> KvResult<()> {
        self.leases.release(object_id, lease_id, holder, boot)
    }

    pub fn is_leased(&self, object_id: ObjectId) -> bool {
        self.leases.is_leased(object_id, self.clock.as_ref())
    }

    pub fn lease_count(&self, object_id: ObjectId) -> usize {
        self.leases.live_lease_count(object_id, self.clock.as_ref())
    }

    /// Object metadata (canonical).
    pub fn object_metadata(&self, object_id: ObjectId) -> Option<KvMetadata> {
        self.objects.read().ok().and_then(|m| m.get(&object_id).map(|s| s.meta.clone()))
    }

    /// Canonical generation of an object.
    pub fn generation_of(&self, object_id: ObjectId) -> Option<Generation> {
        self.objects.read().ok().and_then(|m| m.get(&object_id).map(|s| s.meta.generation))
    }

    pub fn object_count(&self) -> usize {
        self.objects.read().map(|m| m.len()).unwrap_or(0)
    }

    pub fn objects_list(&self) -> Vec<ObjectState> {
        self.objects.read().map(|m| m.values().cloned().collect()).unwrap_or_default()
    }

    /// Apply a migration commit: transfer canonical ownership.
    pub fn migrate_commit(&self, object_id: ObjectId, new_owner: NodeId, new_owner_boot: u128, new_gen: Generation, caller: NodeId, caller_boot: u128) -> KvResult<()> {
        let _change = self.change_lock.lock().map_err(|_| KvError::internal("change lock poisoned"))?;
        // Neither side of an ownership change may be a boot that a later
        // registration of the same node has replaced.
        let mut meta = self.owned_by(object_id, caller, caller_boot)?;
        {
            let nodes = self.nodes.read().map_err(|_| KvError::internal("nodes lock poisoned"))?;
            require_current_boot(&nodes, new_owner, new_owner_boot)?;
        }
        if new_gen.get() <= meta.generation.get() {
            return Err(KvError::stale_generation("target generation not newer"));
        }
        self.require_no_readers(object_id, caller, caller_boot)?;
        meta.generation = new_gen;
        meta.owner = new_owner;
        meta.owner_boot_id = new_owner_boot;
        self.commit_change(object_id, Some(ObjectState { meta, owner: new_owner, owner_boot: new_owner_boot, authority_epoch: self.epoch() }))?;
        // Leases end with the ownership they were granted for.
        self.leases.drop_object(object_id);
        Ok(())
    }

    /// Refuse to move an object while its owner holds a read lease on it.
    pub fn require_no_readers(&self, object_id: ObjectId, owner: NodeId, owner_boot: u128) -> KvResult<()> {
        if self.leases.has_live(object_id, owner, owner_boot, LeaseKind::Read, self.clock.as_ref()) {
            return Err(KvError::busy("object is actively leased"));
        }
        Ok(())
    }

    /// Serve the control plane on a listener. This blocks; run it in a thread.
    pub fn serve(&self, listener: TcpListener) -> KvResult<()> {
        crate::server::serve_connections(&listener, |stream| {
            if let Ok(peer) = stream.peer_addr() {
                let _ = crate::server::serve_connection(stream, |op, payload| self.answer(peer.ip(), op, payload));
            }
        })
    }

    /// Answer one request of a peer.
    fn answer(&self, peer: IpAddr, op: crate::protocol::Op, payload: &[u8]) -> KvResult<Vec<u8>> {
        use crate::protocol::*;
        let mut b = crate::bytes::Buffer::new();
        match op {
            Op::Register => {
                let m = decode_register(payload)?;
                if m.listen_port == 0 {
                    return Err(KvError::invalid_arg("the node has to name the port it listens on"));
                }
                b.u64(self.register(m.node_id, m.boot_id, SocketAddr::new(peer, m.listen_port), m.capabilities)?.epoch);
            }
            Op::Heartbeat => {
                let m = decode_register(payload)?;
                b.u64(self.heartbeat(m.node_id, m.boot_id)?);
            }
            Op::Lookup => {
                let m = decode_lookup(payload)?;
                let found = self.lookup(&m.namespace, &m.compat_key, &m.tokens);
                return Ok(encode_lookup_result(&LookupResult {
                    prefix_id: found.as_ref().map(|f| f.prefix_id.to_u64()),
                    token_len: found.as_ref().map(|f| f.token_len).unwrap_or(0),
                    object_ids: found.map(|f| f.candidates.iter().map(|c| c.object_id).collect()).unwrap_or_default(),
                }));
            }
            Op::LeaseAcquire => {
                let m = decode_lease_acquire(payload)?;
                let kind = LeaseKind::from_code(m.kind).ok_or_else(|| KvError::protocol("bad lease kind"))?;
                let lease = self.acquire_lease(m.object_id, m.holder, m.boot_id, kind, m.ttl)?;
                b.u128(lease.id.to_u128());
                b.u64(lease.expires_epoch);
            }
            Op::LeaseRelease => {
                let m = decode_lease_release(payload)?;
                self.release_lease(m.object_id, crate::id::LeaseId::from_u128(m.lease_id), m.holder, m.boot_id)?;
            }
            Op::MigrateCommit => {
                let m = decode_migrate_commit(payload)?;
                if m.authority_epoch != self.epoch() {
                    return Err(KvError::stale_authority("old authority epoch"));
                }
                self.migrate_commit(m.object_id, m.new_owner, m.new_owner_boot, Generation::new(m.generation), m.caller, m.caller_boot)?;
            }
            Op::Status => {
                b.len_str(&format!("epoch={} nodes={} objects={}", self.epoch(), self.nodes().len(), self.object_count()));
            }
            Op::Stats => {
                let leases: usize = self.objects_list().iter().map(|st| self.lease_count(st.meta.object_id)).sum();
                b.len_str(&format!("epoch={} nodes={} objects={} leases={}", self.epoch(), self.nodes().len(), self.object_count(), leases));
            }
            _ => return Err(KvError::unsupported(format!("the coordinator does not serve {:?}", op))),
        }
        Ok(b.into_vec())
    }

    fn write_snapshot(&self, objects: &[ObjectState]) -> KvResult<()> {
        let Some(dir) = &self.snapshot_dir else { return Ok(()); };
        crate::persistence::atomic_write(&dir.join("coordinator.snapshot"), &encode_snapshot(self.epoch(), objects)?)
    }

    fn recover_from_snapshot(&mut self) -> KvResult<()> {
        let Some(dir) = &self.snapshot_dir else { return Ok(()); };
        let path = dir.join("coordinator.snapshot");
        let data = match crate::persistence::read_file(&path) {
            Ok(data) => data,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(KvError::io(format!("read snapshot: {}", e))),
        };
        let (epoch, objects) = decode_snapshot(&data)?;
        self.epoch.store(epoch, Ordering::SeqCst);
        let mut map = self.objects.write().map_err(|_| KvError::internal("objects lock poisoned"))?;
        for mut st in objects {
            // The prefix index is not durable.
            st.meta.prefix_id = None;
            map.insert(st.meta.object_id, st);
        }
        Ok(())
    }
}

const SNAPSHOT_VERSION: u32 = 1;

fn encode_snapshot(epoch: u64, objects: &[ObjectState]) -> KvResult<Vec<u8>> {
    if objects.len() > crate::persistence::MAX_ENTRIES {
        return Err(KvError::capacity("the coordinator holds too many objects"));
    }
    let mut b = crate::bytes::Buffer::new();
    b.u32(SNAPSHOT_VERSION);
    b.u64(epoch);
    b.u32(objects.len() as u32);
    for st in objects {
        let meta = st.meta.encode();
        if meta.len() > crate::protocol::MAX_FRAME_PAYLOAD {
            return Err(KvError::invalid_arg("object metadata is too large"));
        }
        b.len_bytes(&meta);
        b.u64(st.owner.to_u64());
        b.u128(st.owner_boot);
        b.u64(st.authority_epoch);
    }
    Ok(b.into_vec())
}

fn decode_snapshot(data: &[u8]) -> KvResult<(u64, Vec<ObjectState>)> {
    let mut c = crate::bytes::Cursor::new(data);
    let ver = c.u32()?;
    if ver != SNAPSHOT_VERSION {
        return Err(KvError::invalid_format(format!("unsupported snapshot version {}", ver)));
    }
    let epoch = c.u64()?;
    let n = c.u32()? as usize;
    if n > crate::persistence::MAX_ENTRIES {
        return Err(KvError::protocol("snapshot object count exceeds bound"));
    }
    let mut out = Vec::new();
    for _ in 0..n {
        let meta = KvMetadata::decode(&c.len_bytes(crate::protocol::MAX_FRAME_PAYLOAD)?)?;
        let owner = NodeId::from_u64(c.u64()?);
        let owner_boot = c.u128()?;
        let authority_epoch = c.u64()?;
        out.push(ObjectState { meta, owner, owner_boot, authority_epoch });
    }
    c.finish()?;
    Ok((epoch, out))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::time::MockClock;

    fn coord() -> Coordinator {
        let cfg = Arc::new(Config::default());
        Coordinator::new(cfg, Arc::new(MockClock::new()), None).unwrap()
    }

    #[test]
    fn register_and_heartbeat() {
        let c = coord();
        let es = c.epoch();
        let r = c.register(NodeId(1), 0xaa, "127.0.0.1:7000".parse().unwrap(), vec!["cpu".into()]).unwrap();
        assert_eq!(r.epoch, es);
        assert_eq!(c.heartbeat(NodeId(1), 0xaa).unwrap(), es);
        // Stale boot rejected.
        assert_eq!(c.heartbeat(NodeId(1), 0xbb).unwrap_err().kind(), crate::error::ErrorKind::StaleAuthority);
    }

    #[test]
    fn restart_advances_epoch() {
        let dir = std::env::temp_dir().join(format!("kvfabric-coord-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let cfg = Arc::new(Config::default());
        let c1 = Coordinator::new(cfg.clone(), Arc::new(MockClock::new()), Some(dir.clone())).unwrap();
        let e1 = c1.epoch();
        let _ = c1.register(NodeId(5), 0x1, "127.0.0.1:1".parse().unwrap(), vec![]).unwrap();
        // A second coordinator over the same snapshot dir recovers and bumps epoch.
        let c2 = Coordinator::new(cfg, Arc::new(MockClock::new()), Some(dir.clone())).unwrap();
        assert!(c2.epoch() > e1, "epoch must advance after restart");
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn committed(id: u128) -> KvMetadata {
        let mut m = KvMetadata::new(ObjectId::from_u128(id), Generation::one(), "ns");
        m.lifecycle = crate::lifecycle::LifecycleState::Committed;
        m
    }

    fn addr(port: u16) -> SocketAddr {
        format!("127.0.0.1:{}", port).parse().unwrap()
    }

    #[test]
    fn a_replaced_boot_holds_no_authority() {
        use crate::error::ErrorKind;
        let c = coord();
        c.register(NodeId(1), 0xaa, addr(7000), vec![]).unwrap();
        c.register(NodeId(2), 0xcc, addr(7001), vec![]).unwrap();
        let obj = committed(1);
        let id = obj.object_id;
        c.register_object(&obj, NodeId(1), 0xaa).unwrap();
        c.acquire_lease(id, NodeId(1), 0xaa, LeaseKind::Read, 60).unwrap();
        assert_eq!(c.lease_count(id), 1);

        // Node 1 restarts and registers a new boot: 0xaa is now stale.
        c.register(NodeId(1), 0xbb, addr(7000), vec![]).unwrap();
        assert_eq!(c.acquire_lease(id, NodeId(1), 0xaa, LeaseKind::Write, 60).unwrap_err().kind(), ErrorKind::StaleAuthority);
        assert_eq!(c.lease_count(id), 1, "no lease may be granted to the replaced boot");
        assert_eq!(
            c.migrate_commit(id, NodeId(2), 0xcc, Generation::new(2), NodeId(1), 0xaa).unwrap_err().kind(),
            ErrorKind::StaleAuthority
        );
        assert_eq!(c.object_metadata(id).unwrap().generation, Generation::one(), "ownership must not have moved");
        assert!(c.owner_of(id).is_none(), "a replaced boot is not an authoritative owner");

        // The replaced boot cannot claim new objects either; nor can a node
        // that never registered. The current boot can.
        let other = committed(2);
        assert_eq!(c.register_object(&other, NodeId(1), 0xaa).unwrap_err().kind(), ErrorKind::StaleAuthority);
        assert_eq!(c.register_object(&other, NodeId(9), 0x1).unwrap_err().kind(), ErrorKind::Unauthorized);
        assert_eq!(c.object_count(), 1);
        c.register_object(&other, NodeId(1), 0xbb).unwrap();
        c.acquire_lease(other.object_id, NodeId(1), 0xbb, LeaseKind::Write, 60).unwrap();
        assert_eq!(c.owner_of(other.object_id).map(|(n, b, _)| (n, b)), Some((NodeId(1), 0xbb)));
    }

    #[test]
    fn a_granted_lease_can_be_released() {
        let c = coord();
        c.register(NodeId(1), 0xaa, addr(7000), vec![]).unwrap();
        let obj = committed(4);
        c.register_object(&obj, NodeId(1), 0xaa).unwrap();
        let lease = c.acquire_lease(obj.object_id, NodeId(1), 0xaa, LeaseKind::Read, 60).unwrap();
        assert!(c.is_leased(obj.object_id));
        assert!(c.release_lease(obj.object_id, lease.id, NodeId(1), 0xbb).is_err());
        c.release_lease(obj.object_id, lease.id, NodeId(1), 0xaa).unwrap();
        assert!(!c.is_leased(obj.object_id));
    }

    #[test]
    fn leases_end_with_the_ownership() {
        use crate::error::ErrorKind;
        let c = coord();
        c.register(NodeId(1), 0xaa, addr(7000), vec![]).unwrap();
        c.register(NodeId(2), 0xcc, addr(7001), vec![]).unwrap();
        let obj = committed(5);
        let id = obj.object_id;
        c.register_object(&obj, NodeId(1), 0xaa).unwrap();
        let read = c.acquire_lease(id, NodeId(1), 0xaa, LeaseKind::Read, 60).unwrap();
        c.acquire_lease(id, NodeId(1), 0xaa, LeaseKind::Write, 60).unwrap();
        let moved = || c.migrate_commit(id, NodeId(2), 0xcc, Generation::new(2), NodeId(1), 0xaa);
        assert_eq!(moved().unwrap_err().kind(), ErrorKind::Busy);
        c.release_lease(id, read.id, NodeId(1), 0xaa).unwrap();
        moved().unwrap();
        assert_eq!(c.lease_count(id), 0);
        c.acquire_lease(id, NodeId(2), 0xcc, LeaseKind::Write, 60).unwrap();
    }

    #[test]
    fn requests_of_a_peer_reach_the_coordinator() {
        use crate::error::ErrorKind;
        use crate::protocol::*;
        let c = coord();
        let peer: IpAddr = "10.1.2.3".parse().unwrap();
        let msg = |boot_id, listen_port| encode_register(&RegisterMsg { node_id: NodeId(1), boot_id, listen_port, capabilities: vec![] });
        c.answer(peer, Op::Register, &msg(0xaa, 7300)).unwrap();
        // The node is reachable where its request came from.
        assert_eq!(c.node(NodeId(1)).unwrap().addr, "10.1.2.3:7300".parse().unwrap());
        assert_eq!(c.answer(peer, Op::Register, &msg(0xaa, 0)).unwrap_err().kind(), ErrorKind::InvalidArgument);
        assert_eq!(c.answer(peer, Op::Heartbeat, &msg(0xbb, 7300)).unwrap_err().kind(), ErrorKind::StaleAuthority);
        c.register(NodeId(2), 0xcc, addr(7001), vec![]).unwrap();

        let mut obj = committed(6);
        obj.token_count = 2;
        let id = obj.object_id;
        c.register_object(&obj, NodeId(1), 0xaa).unwrap();
        c.index_prefix(&[4, 5], id).unwrap();
        let lookup = encode_lookup(&LookupMsg { namespace: "ns".into(), compat_key: obj.compat_key, tokens: vec![4, 5, 6] });
        let found = decode_lookup_result(&c.answer(peer, Op::Lookup, &lookup).unwrap()).unwrap();
        assert_eq!((found.token_len, found.object_ids), (2, vec![id]));

        let acquire = encode_lease_acquire(&LeaseAcquireMsg { object_id: id, holder: NodeId(1), boot_id: 0xaa, kind: LeaseKind::Read.code(), ttl: 60 });
        let granted = c.answer(peer, Op::LeaseAcquire, &acquire).unwrap();
        let lease_id = crate::bytes::Cursor::new(&granted).u128().unwrap();
        assert_eq!(c.lease_count(id), 1);
        let commit = |authority_epoch| encode_migrate_commit(&MigrateCommitMsg {
            object_id: id, caller: NodeId(1), caller_boot: 0xaa, new_owner: NodeId(2), new_owner_boot: 0xcc, generation: 2, authority_epoch,
        });
        assert_eq!(c.answer(peer, Op::MigrateCommit, &commit(c.epoch())).unwrap_err().kind(), ErrorKind::Busy);
        let release = encode_lease_release(&LeaseReleaseMsg { object_id: id, lease_id, holder: NodeId(1), boot_id: 0xaa });
        c.answer(peer, Op::LeaseRelease, &release).unwrap();
        assert_eq!(c.answer(peer, Op::MigrateCommit, &commit(c.epoch() - 1)).unwrap_err().kind(), ErrorKind::StaleAuthority);
        c.answer(peer, Op::MigrateCommit, &commit(c.epoch())).unwrap();
        assert_eq!(c.owner_of(id).map(|(n, _, _)| n), Some(NodeId(2)));
        let stats = c.answer(peer, Op::Stats, b"").unwrap();
        assert!(crate::bytes::Cursor::new(&stats).len_str(4096).unwrap().contains("objects=1 leases=0"));
        assert_eq!(c.answer(peer, Op::FetchBlocks, b"").unwrap_err().kind(), ErrorKind::Unsupported);
    }

    #[test]
    fn a_retired_object_is_forgotten() {
        let c = coord();
        c.register(NodeId(1), 0xaa, addr(7000), vec![]).unwrap();
        let obj = committed(7);
        c.register_object(&obj, NodeId(1), 0xaa).unwrap();
        c.index_prefix(&[], obj.object_id).unwrap();
        assert!(c.retire_object(obj.object_id, NodeId(2), 0xcc).is_err());
        c.retire_object(obj.object_id, NodeId(1), 0xaa).unwrap();
        assert_eq!(c.object_count(), 0);
        assert_eq!(c.prefixes.groups(), 0);
    }

    #[test]
    fn ownership_is_not_transferred_to_a_replaced_boot() {
        use crate::error::ErrorKind;
        let c = coord();
        c.register(NodeId(1), 0xaa, addr(7000), vec![]).unwrap();
        c.register(NodeId(2), 0xcc, addr(7001), vec![]).unwrap();
        let obj = committed(3);
        let id = obj.object_id;
        c.register_object(&obj, NodeId(1), 0xaa).unwrap();
        // The destination restarted after the migration was planned.
        c.register(NodeId(2), 0xdd, addr(7001), vec![]).unwrap();
        assert_eq!(
            c.migrate_commit(id, NodeId(2), 0xcc, Generation::new(2), NodeId(1), 0xaa).unwrap_err().kind(),
            ErrorKind::StaleAuthority
        );
        assert_eq!(c.owner_of(id).map(|(n, b, _)| (n, b)), Some((NodeId(1), 0xaa)));
        // Committing to the destination's current boot succeeds.
        c.migrate_commit(id, NodeId(2), 0xdd, Generation::new(2), NodeId(1), 0xaa).unwrap();
        assert_eq!(c.owner_of(id).map(|(n, b, _)| (n, b)), Some((NodeId(2), 0xdd)));
    }

    #[test]
    fn concurrent_registrations_all_reach_the_snapshot() {
        const THREADS: u128 = 8;
        const PER_THREAD: u128 = 4;
        let expected = (THREADS * PER_THREAD) as usize;
        let mut worst = expected;
        // A stale or torn snapshot only shows when writers overlap, so the
        // scenario is repeated; every round has to be complete.
        for round in 0..8u128 {
            let dir = std::env::temp_dir().join(format!("kvfabric-coord-snap-{}-{}", std::process::id(), round));
            let _ = std::fs::remove_dir_all(&dir);
            let cfg = Arc::new(Config::default());
            {
                let c = Coordinator::new(cfg.clone(), Arc::new(MockClock::new()), Some(dir.clone())).unwrap();
                c.register(NodeId(1), 0xaa, addr(7000), vec![]).unwrap();
                let start = std::sync::Barrier::new(THREADS as usize);
                std::thread::scope(|s| {
                    for t in 0..THREADS {
                        let (c, start) = (&c, &start);
                        s.spawn(move || {
                            start.wait();
                            for i in 0..PER_THREAD {
                                let _ = c.register_object(&committed(1 + round * 10_000 + t * 100 + i), NodeId(1), 0xaa);
                            }
                        });
                    }
                });
                worst = worst.min(c.object_count());
            }
            // A restarted coordinator sees exactly what was acknowledged.
            let recovered = Coordinator::new(cfg, Arc::new(MockClock::new()), Some(dir.clone()))
                .map(|c| c.object_count())
                .unwrap_or(0);
            worst = worst.min(recovered);
            let _ = std::fs::remove_dir_all(&dir);
        }
        assert_eq!(worst, expected, "a registered object is missing from the durable snapshot");
    }
}

