//! Public API facade.
//!
//! `KvFabric` ties a coordinator and one or more node runtimes together into a
//! single coherent, in-process runtime that exercises the full object lifecycle
//! with real authority, durability, integrity and residency policy. It is what
//! the examples and the integration tests use; the CLI drives the same
//! machinery in separate coordinator/node processes.

use std::sync::Arc;

use crate::compat::CompatibilitySpec;
use crate::config::Config;
use crate::coordinator::Coordinator;
use crate::error::{ErrorKind, KvError, KvResult};
use crate::id::{Generation, NodeId, ObjectId, Token};
use crate::metadata::KvMetadata;
use crate::node::NodeRuntime;
use crate::telemetry::TelemetrySnapshot;
use crate::time::{Clock, SystemClock};

/// How the runtime was configured.
#[derive(Debug, Clone)]
pub struct KvFabricOptions {
    pub node_count: usize,
    pub data_dir: String,
    pub accelerator_capacity_bytes: Option<u64>,
    pub host_capacity_bytes: Option<u64>,
    pub cuda_enabled: bool,
}

impl Default for KvFabricOptions {
    fn default() -> Self {
        KvFabricOptions { node_count: 1, data_dir: "./kvfabric-data".into(), accelerator_capacity_bytes: None, host_capacity_bytes: None, cuda_enabled: false }
    }
}

/// The runtime facade.
pub struct KvFabric {
    coord: Arc<Coordinator>,
    nodes: Vec<Arc<NodeRuntime>>,
    opts: KvFabricOptions,
}

impl KvFabric {
    /// Construct a single-node runtime with an in-process coordinator.
    pub fn new(opts: KvFabricOptions) -> KvResult<KvFabric> {
        Self::with_options(opts)
    }

    pub fn with_options(opts: KvFabricOptions) -> KvResult<KvFabric> {
        let mut cfg = Config::default();
        cfg.accelerator_capacity_bytes = opts.accelerator_capacity_bytes;
        if let Some(h) = opts.host_capacity_bytes {
            cfg.host_capacity_bytes = h;
        }
        cfg.cuda_enabled = opts.cuda_enabled;
        cfg.data_dir = std::path::PathBuf::from(&opts.data_dir);
        cfg.persistence_enabled = true;
        let clock: Arc<dyn Clock> = Arc::new(SystemClock);
        let coord = Arc::new(Coordinator::new(Arc::new(cfg.clone()), clock.clone(), None)?);
        let mut nodes = Vec::new();
        for i in 0..opts.node_count.max(1) {
            let id = NodeId::from_u64(1 + i as u64);
            let boot = crate::rng::os_rng().next_u64() as u128;
            let dir = std::path::PathBuf::from(&opts.data_dir).join(format!("node-{}", i));
            let node = Arc::new(NodeRuntime::new(Arc::new(cfg.clone()), id, boot, dir)?);
            let addr = format!("127.0.0.1:{}", 7000 + i as u16).parse().unwrap();
            coord.register(id, boot, addr, vec![format!("node{}", i)])?;
            nodes.push(node);
        }
        // Recovered objects get their owner back. When several nodes hold the
        // same object, the newest generation decides.
        let mut recovered: Vec<(KvMetadata, usize)> = Vec::new();
        for (i, node) in nodes.iter().enumerate() {
            recovered.extend(node.object_ids().into_iter().filter_map(|id| Some((node.object_metadata(id)?, i))));
        }
        recovered.sort_by_key(|(m, i)| (std::cmp::Reverse(m.generation), *i, m.object_id));
        for (meta, i) in &recovered {
            match coord.register_object(meta, nodes[*i].id(), nodes[*i].boot_id) {
                Err(e) if e.kind() != ErrorKind::StaleGeneration => return Err(e),
                _ => {}
            }
        }
        Ok(KvFabric { coord, nodes, opts })
    }

    /// The node to work on for an object: its owner, else any node that has it.
    fn holder(&self, object_id: ObjectId) -> &NodeRuntime {
        let owner = self.coord.owner_of(object_id).map(|(n, _, _)| n);
        self.nodes.iter().find(|n| Some(n.id()) == owner)
            .or_else(|| self.nodes.iter().find(|n| n.object_metadata(object_id).is_some()))
            .or_else(|| self.nodes.iter().find(|n| n.rejected_at_start().iter().any(|(id, _)| *id == object_id)))
            .unwrap_or(&self.nodes[0])
    }

    /// Metadata of an object at the node that holds it.
    pub fn object_metadata(&self, object_id: ObjectId) -> Option<KvMetadata> {
        self.holder(object_id).object_metadata(object_id)
    }

    fn require_not_leased(&self, object_id: ObjectId) -> KvResult<()> {
        if self.coord.is_leased(object_id) {
            return Err(KvError::busy("object is actively leased"));
        }
        Ok(())
    }

    pub fn coordinator(&self) -> &Coordinator { &self.coord }
    pub fn options(&self) -> &KvFabricOptions { &self.opts }
    pub fn node_count(&self) -> usize { self.nodes.len() }
    pub fn node(&self, i: usize) -> Option<&NodeRuntime> { self.nodes.get(i).map(|n| n.as_ref()) }
    pub fn primary(&self) -> &NodeRuntime { self.nodes[0].as_ref() }

    pub fn new_object_metadata(&self, namespace: &str, spec: &CompatibilitySpec) -> KvMetadata {
        let mut meta = KvMetadata::new(self.coord.next_object_id(), Generation::one(), namespace);
        meta.set_compat(spec);
        meta
    }

    /// Begin construction of an object on the primary node.
    pub fn create_object(&self, namespace: &str, meta: KvMetadata) -> KvResult<ObjectId> {
        self.primary().create_object(namespace, meta)
    }

    pub fn append_block(&self, object_id: ObjectId, index: u32, payload: &[u8]) -> KvResult<()> {
        self.primary().append_block(object_id, index, payload)
    }

    /// Commit a constructed object and register it with the coordinator.
    pub fn commit(&self, namespace: &str, compat: &[u8; 32], tokens: &[Token], object_id: ObjectId) -> KvResult<KvMetadata> {
        let node = self.primary();
        node.commit_object(namespace, compat, tokens, object_id)?;
        let meta = node.object_metadata(object_id).ok_or_else(|| KvError::not_found("object unknown"))?;
        let registered = self.coord.register_object(&meta, node.id(), node.boot_id)
            .and_then(|()| self.coord.index_prefix(tokens, object_id));
        if let Err(e) = registered {
            // Without an owner on record the object may not be served.
            node.undo_commit(object_id)?;
            return Err(e);
        }
        Ok(meta)
    }

    /// Compute and return the longest reusable prefix across all nodes. A
    /// namespace+compat mismatch is never a hit.
    pub fn lookup(&self, namespace: &str, compat: &[u8; 32], tokens: &[Token]) -> KvResult<LookupOutcome> {
        let mut best: Option<crate::prefix::PrefixMatch> = None;
        for node in &self.nodes {
            // A replica of an older generation than the canonical one is stale.
            let found = node.lookup_where(namespace, compat, tokens, |c| {
                self.coord.generation_of(c.object_id).is_none_or(|canonical| c.generation >= canonical)
            });
            if let Some(m) = found {
                if best.as_ref().map(|b| m.token_len > b.token_len).unwrap_or(true) {
                    best = Some(m);
                }
            }
        }
        self.primary().record_lookup(best.as_ref().map(|m| m.token_len), tokens.len());
        Ok(match best {
            Some(m) => LookupOutcome {
                prefix_id: Some(m.prefix_id),
                token_len: m.token_len,
                objects: m.candidates.iter().map(|c| c.object_id).collect(),
            },
            None => LookupOutcome { prefix_id: None, token_len: 0, objects: Vec::new() },
        })
    }

    pub fn index_prefix(&self, namespace: &str, compat: &[u8; 32], tokens: &[Token], object_id: ObjectId) -> KvResult<()> {
        for node in &self.nodes {
            node.index_prefix(namespace, compat, tokens, object_id)?;
        }
        match self.coord.index_prefix(tokens, object_id) {
            Err(e) if e.kind() != ErrorKind::NotFound => Err(e),
            _ => Ok(()),
        }
    }

    /// Bring recovered objects back into prefix service: every object that was
    /// committed for `tokens` or for a prefix of it is indexed again. Objects
    /// of other token sequences are left alone.
    pub fn reassociate(&self, namespace: &str, compat: &[u8; 32], tokens: &[Token]) -> KvResult<()> {
        for node in &self.nodes {
            for id in node.object_ids() {
                let m = match node.object_metadata(id) { Some(m) => m, None => continue };
                if m.namespace != namespace || &m.compat_key != compat {
                    continue;
                }
                let Some(own) = tokens.get(..m.token_count as usize) else { continue };
                if m.matches_tokens(own) == Some(true) {
                    self.index_prefix(namespace, compat, own, id)?;
                }
            }
        }
        Ok(())
    }

    pub fn promote(&self, object_id: ObjectId) -> KvResult<()> { self.holder(object_id).promote_to_accelerator(object_id) }
    pub fn demote(&self, object_id: ObjectId) -> KvResult<()> { self.holder(object_id).demote_to_host(object_id) }
    pub fn persist(&self, object_id: ObjectId) -> KvResult<()> { self.holder(object_id).persist(object_id) }
    pub fn restore(&self, object_id: ObjectId) -> KvResult<()> { self.holder(object_id).restore(object_id) }
    pub fn verify(&self, object_id: ObjectId) -> KvResult<()> { self.holder(object_id).verify(object_id) }

    pub fn reclaim(&self, object_id: ObjectId) -> KvResult<()> {
        self.require_not_leased(object_id)?;
        self.holder(object_id).reclaim(object_id)
    }

    /// Retire an object everywhere: its replicas, its owner's copy and the
    /// ownership record.
    pub fn retire(&self, object_id: ObjectId) -> KvResult<()> {
        self.require_not_leased(object_id)?;
        let owner = self.holder(object_id);
        for node in self.nodes.iter().filter(|n| n.id() != owner.id() && n.object_metadata(object_id).is_some()) {
            node.retire(object_id)?;
        }
        owner.retire(object_id)?;
        match self.coord.retire_object(object_id, owner.id(), owner.boot_id) {
            Err(e) if e.kind() != ErrorKind::NotFound => Err(e),
            _ => Ok(()),
        }
    }

    /// Micro-replica: copy a persisted object to a secondary node.
    pub fn replicate_to(&self, object_id: ObjectId, to_node: usize) -> KvResult<()> {
        if to_node >= self.nodes.len() {
            return Err(KvError::invalid_arg("target node out of range"));
        }
        let source = self.holder(object_id);
        if source.id() == self.nodes[to_node].id() {
            return Err(KvError::invalid_arg("the target node is the one that holds the object"));
        }
        let meta = source.object_metadata(object_id).ok_or_else(|| KvError::not_found("object unknown"))?;
        self.nodes[to_node].import_object(&meta, source.export_blocks(object_id)?)?;
        self.primary().telemetry().record_replica_fetch();
        self.primary().telemetry().record_bytes_transferred(meta.byte_size);
        Ok(())
    }

    /// Migrate an object from node `from` to node `to`.
    pub fn migrate(&self, object_id: ObjectId, from: usize, to: usize) -> KvResult<()> {
        if from >= self.nodes.len() || to >= self.nodes.len() {
            return Err(KvError::invalid_arg("node out of range"));
        }
        let caller = self.nodes[from].id();
        let caller_boot = self.nodes[from].boot_id;
        crate::migration::migrate(&self.coord, caller, caller_boot, &self.nodes[from], &self.nodes[to], object_id)
            .map_err(|e| KvError::new(ErrorKind::Conflict, format!("migration {}: {}", e.stage, e.error)))?;
        self.primary().telemetry().record_migration();
        if let Some(meta) = self.nodes[to].object_metadata(object_id) {
            self.primary().telemetry().record_bytes_transferred(meta.byte_size);
        }
        Ok(())
    }

    /// Statistics over all nodes. A replicated object counts once.
    pub fn stats(&self) -> RuntimeStats {
        let snapshots: Vec<_> = self.nodes.iter().map(|n| n.snapshot()).collect();
        let sum = |of: fn(&TelemetrySnapshot) -> u64| snapshots.iter().map(of).sum::<u64>();
        let used = |of: fn(&NodeRuntime) -> u64| self.nodes.iter().map(|n| of(n)).sum::<u64>();
        let objects: std::collections::HashSet<ObjectId> = self.nodes.iter().flat_map(|n| n.object_ids()).collect();
        RuntimeStats {
            object_count: objects.len(),
            coordinator_epoch: self.coord.epoch(),
            host_used: used(NodeRuntime::host_used),
            device_used: used(NodeRuntime::device_used),
            storage_used: used(NodeRuntime::storage_used),
            hits: sum(|t| t.hits),
            misses: sum(|t| t.misses),
            exact_hits: sum(|t| t.exact_hits),
            promotions: sum(|t| t.promotions),
            demotions: sum(|t| t.demotions),
            storage_restores: sum(|t| t.storage_restores),
            migrations: sum(|t| t.migrations),
            recomputations: sum(|t| t.recomputations),
            integrity_failures: sum(|t| t.integrity_failures),
            objects_admitted: sum(|t| t.objects_admitted),
            bytes_transferred: sum(|t| t.bytes_transferred),
        }
    }
}

/// Result of a prefix lookup.
#[derive(Debug, Clone, PartialEq)]
pub struct LookupOutcome {
    pub prefix_id: Option<crate::id::PrefixId>,
    pub token_len: usize,
    pub objects: Vec<ObjectId>,
}

/// A snapshot of runtime statistics.
#[derive(Debug, Clone, PartialEq)]
pub struct RuntimeStats {
    pub object_count: usize,
    pub coordinator_epoch: u64,
    pub host_used: u64,
    pub device_used: u64,
    pub storage_used: u64,
    pub hits: u64,
    pub misses: u64,
    pub exact_hits: u64,
    pub promotions: u64,
    pub demotions: u64,
    pub storage_restores: u64,
    pub migrations: u64,
    pub recomputations: u64,
    pub integrity_failures: u64,
    pub objects_admitted: u64,
    pub bytes_transferred: u64,
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn lifecycle_end_to_end() {
        let mut opts = KvFabricOptions::default();
        opts.data_dir = std::env::temp_dir().join(format!("kvfabric-fab-{}", std::process::id())).to_string_lossy().into_owned();
        let _ = std::fs::remove_dir_all(&opts.data_dir);
        let f = KvFabric::new(opts).unwrap();
        let spec = CompatibilitySpec { model_identity: "llama".into(), model_revision: "8b".into(), ..Default::default() };
        let meta = f.new_object_metadata("ns", &spec);
        let id = meta.object_id;
        f.create_object("ns", meta).unwrap();
        f.append_block(id, 0, &[4u8; 64]).unwrap();
        f.append_block(id, 1, &[5u8; 64]).unwrap();
        let compat = spec.key();
        let tokens = vec![10, 20, 30, 40];
        let m = f.commit("ns", &compat, &tokens, id).unwrap();
        assert_eq!(m.block_count, 2);
        let out = f.lookup("ns", &compat, &tokens).unwrap();
        assert_eq!(out.token_len, 4);
        assert_eq!(out.objects, vec![id]);
        f.promote(id).unwrap();
        f.demote(id).unwrap();
        f.persist(id).unwrap();
        f.reclaim(id).unwrap();
        f.restore(id).unwrap();
        f.verify(id).unwrap();
        let s = f.stats();
        assert!(s.hits >= 1);
        assert_eq!(s.object_count, 1);
        // Incompatible spec must not hit.
        let spec2 = CompatibilitySpec { model_identity: "gemma".into(), ..Default::default() };
        let no = f.lookup("ns", &spec2.key(), &tokens).unwrap();
        assert_eq!(no.token_len, 0);
        let _ = std::fs::remove_dir_all(&f.opts.data_dir);
    }
}