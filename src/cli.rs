//! Command-line interface for KV Fabric.
//!
//! The CLI can run a coordinator and node as separate processes (a real
//! multi-process control plane over framed TCP), query cluster status, and
//! drive the runtime lifecycle against a durable local store. Object
//! manipulation commands open the durable store for the configured data dir.

use std::io::Write as _;
use std::net::{SocketAddr, TcpListener};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use crate::api::{KvFabric, KvFabricOptions};
use crate::coordinator::Coordinator;
use crate::error::{ErrorKind, KvError, KvResult};
use crate::id::{ObjectId, Token};
use crate::persistence::DirLock;
use crate::protocol::*;
use crate::time::SystemClock;

/// Most nodes in one local data directory.
const MAX_LOCAL_NODES: usize = 64;

/// Time between two heartbeats of a node.
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(2);

const HELP: &str = "\
kvfabric 1.0.0 — vendor-neutral runtime for reusable KV inference state

USAGE:
  kvfabric <command> [options]

COMMANDS:
  coordinator --listen <addr> --data <dir>   Run the coordinator control plane
  node --id <n> --coordinator <addr> --listen <addr> --data <dir>   Run a node
  status --coordinator <addr>                 Query the cluster
  nodes  [--data <dir>]                       List registered nodes
  objects [--data <dir>]                      List objects in the durable store
  lookup --ns <ns> --model <m> --tokens <csv> [--data <dir>]
  inspect <id> [--data <dir>]                 Inspect an object
  create --ns <ns> --model <m> --tokens <csv> --size <n> [--data <dir>]  Create+commit
  promote|demote|persist|restore|reclaim|retire|verify <id> [--data <dir>]
  migrate --object <id> --from <a> --to <b> [--data <dir>]
  benchmark [--data <dir>]                    Run the in-process benchmark suite
  version                                     Print the version
  help                                        Print this help
";

/// Entry point. Returns the process exit code (0 = success).
pub fn run(args: Vec<String>) -> i32 {
    match run_inner(args) {
        Ok(()) => 0,
        Err(e) => {
            eprintln!("kvfabric: {}", e);
            1
        }
    }
}

/// Value of an option. An option without a value is an error: the default
/// would act on something the user did not name.
fn arg(args: &[String], key: &str) -> KvResult<Option<String>> {
    let Some(at) = args.iter().position(|a| a == key) else {
        return Ok(None);
    };
    match args.get(at + 1) {
        Some(value) if !value.starts_with("--") => Ok(Some(value.clone())),
        _ => Err(KvError::invalid_arg(format!("{} needs a value", key))),
    }
}

/// The argument that belongs to no option, such as an object id.
fn positional(args: &[String]) -> Option<&String> {
    let mut i = 1;
    while i < args.len() {
        if !args[i].starts_with("--") {
            return args.get(i);
        }
        i += 2;
    }
    None
}

/// Refuse options that the command does not know and arguments it would ignore.
fn check_args(args: &[String], options: &[&str], positionals: usize) -> KvResult<()> {
    let mut left = positionals;
    let mut i = 1;
    while i < args.len() {
        if args[i].starts_with("--") {
            if !options.contains(&args[i].as_str()) {
                return Err(KvError::invalid_arg(format!("unknown option {}", args[i])));
            }
            i += 2;
        } else {
            if left == 0 {
                return Err(KvError::invalid_arg(format!("unexpected argument '{}'", args[i])));
            }
            left -= 1;
            i += 1;
        }
    }
    Ok(())
}

fn run_inner(args: Vec<String>) -> KvResult<()> {
    let cmd = args.first().cloned().unwrap_or_else(|| "help".into());
    let (options, positionals): (&[&str], usize) = match cmd.as_str() {
        "coordinator" => (&["--listen", "--data"], 0),
        "node" => (&["--id", "--coordinator", "--listen", "--data"], 0),
        "status" => (&["--coordinator"], 0),
        "nodes" | "objects" | "benchmark" => (&["--data"], 0),
        "lookup" => (&["--ns", "--model", "--tokens", "--data"], 0),
        "create" => (&["--ns", "--model", "--tokens", "--size", "--data"], 0),
        "inspect" => (&["--id", "--data"], 1),
        "migrate" => (&["--object", "--from", "--to", "--data"], 1),
        "promote" | "demote" | "persist" | "restore" | "reclaim" | "retire" | "verify" => (&["--data"], 1),
        _ => (&[], usize::MAX),
    };
    check_args(&args, options, positionals)?;
    match cmd.as_str() {
        "help" | "--help" | "-h" => { print!("{}", HELP); Ok(()) }
        "version" | "--version" => { println!("kvfabric 1.0.0"); Ok(()) }
        "coordinator" => run_coordinator(&args),
        "node" => run_node(&args),
        "status" => cmd_status(&args),
        "nodes" => cmd_nodes(&args),
        "objects" => cmd_objects(&args),
        "lookup" => cmd_lookup(&args),
        "inspect" => cmd_inspect(&args),
        "create" => cmd_create(&args),
        "promote" => cmd_op(&args, "promote"),
        "demote" => cmd_op(&args, "demote"),
        "persist" => cmd_op(&args, "persist"),
        "restore" => cmd_op(&args, "restore"),
        "reclaim" => cmd_op(&args, "reclaim"),
        "retire" => cmd_op(&args, "retire"),
        "verify" => cmd_op(&args, "verify"),
        "migrate" => cmd_migrate(&args),
        "benchmark" => cmd_benchmark(&args),
        other => Err(KvError::invalid_arg(format!("unknown command: {}", other))),
    }
}

fn default_data_dir(args: &[String]) -> KvResult<String> {
    Ok(arg(args, "--data")?.unwrap_or_else(|| "./kvfabric-data".into()))
}

/// Open the local store with every node that has a directory there, and with at
/// least `nodes` of them.
fn open_fabric(args: &[String], nodes: usize) -> KvResult<KvFabric> {
    let mut opts = KvFabricOptions::default();
    opts.data_dir = default_data_dir(args)?;
    let present = (0..MAX_LOCAL_NODES).take_while(|i| std::path::Path::new(&opts.data_dir).join(format!("node-{}", i)).is_dir()).count();
    opts.node_count = nodes.max(present);
    std::fs::create_dir_all(&opts.data_dir).map_err(|e| KvError::io(format!("create {}: {}", opts.data_dir, e)))?;
    KvFabric::new(opts)
}

/// Report an object that is stored but could not be recovered.
fn require_recovered(f: &KvFabric, id: ObjectId) -> KvResult<()> {
    for i in 0..f.node_count() {
        let rejected = f.node(i).map(|n| n.rejected_at_start()).unwrap_or_default();
        if let Some((_, reason)) = rejected.iter().find(|(r, _)| *r == id) {
            return Err(KvError::new(reason.kind(), format!("object {} cannot be used: {}", id, reason.message)));
        }
    }
    Ok(())
}

fn run_coordinator(args: &[String]) -> KvResult<()> {
    let listen: SocketAddr = arg(args, "--listen")?.unwrap_or_else(|| "127.0.0.1:7200".into()).parse()?;
    let data = PathBuf::from(arg(args, "--data")?.unwrap_or_else(|| "./kvfabric-coordinator".into()));
    let _in_use = DirLock::try_acquire(&data, "coordinator.lock")?;
    let listener = TcpListener::bind(listen).map_err(|e| KvError::network(format!("bind: {}", e)))?;
    let cfg = Arc::new(crate::config::Config::default());
    let coord = Coordinator::new(cfg, Arc::new(SystemClock), Some(data))?;
    println!("coordinator listening on {}", listener.local_addr()?);
    coord.serve(listener)
}

/// The registration of a node process at its coordinator.
struct Registration {
    node: u64,
    coordinator: SocketAddr,
    message: Vec<u8>,
    connect_timeout: Duration,
    rpc_timeout: Duration,
}

impl Registration {
    /// Register or send a heartbeat. Returns the authority epoch.
    fn send(&self, op: Op) -> KvResult<u64> {
        let mut stream = connect(&self.coordinator, self.connect_timeout, self.rpc_timeout)?;
        let reply = call(&mut stream, 1, op, &self.message)?;
        crate::bytes::Cursor::new(&reply).u64()
    }

    /// Send heartbeats, and register again when the coordinator was restarted.
    /// Returns only when another process has taken over the node id.
    fn keep(&self) -> KvError {
        let mut silent = false;
        loop {
            std::thread::sleep(HEARTBEAT_INTERVAL);
            let result = match self.send(Op::Heartbeat) {
                Err(e) if e.kind() == ErrorKind::NotFound => self.send(Op::Register).map(|epoch| {
                    let _ = writeln!(std::io::stdout(), "node {} registered again (epoch {})", self.node, epoch);
                }),
                other => other.map(|_| ()),
            };
            match result {
                Ok(()) => silent = false,
                Err(e) if e.kind() == ErrorKind::StaleAuthority => return e,
                Err(e) => {
                    if !silent {
                        let _ = writeln!(std::io::stderr(), "kvfabric: no answer from the coordinator, trying again: {}", e);
                    }
                    silent = true;
                }
            }
        }
    }
}

fn run_node(args: &[String]) -> KvResult<()> {
    let id: u64 = arg(args, "--id")?.unwrap_or_else(|| "1".into()).parse()?;
    let coordinator: SocketAddr = arg(args, "--coordinator")?.ok_or_else(|| KvError::invalid_arg("--coordinator required"))?.parse()?;
    let listen: SocketAddr = arg(args, "--listen")?.unwrap_or_else(|| "127.0.0.1:7300".into()).parse()?;
    let data = PathBuf::from(arg(args, "--data")?.unwrap_or_else(|| format!("./kvfabric-node-{}", id)));
    let mut cfg = crate::config::Config::default();
    cfg.persistence_enabled = true;
    cfg.data_dir = data.clone();
    let _in_use = DirLock::try_acquire(&data, "node.lock")?;
    // Peers may connect as soon as the node is registered, so it listens first.
    let listener = TcpListener::bind(listen).map_err(|e| KvError::network(format!("bind: {}", e)))?;
    let listen = listener.local_addr()?;
    let boot = crate::rng::os_rng().next_u64() as u128;
    let cfg = Arc::new(cfg);
    let node = crate::node::NodeRuntime::new(cfg.clone(), crate::id::NodeId(id), boot, data)?;
    let message = RegisterMsg { node_id: crate::id::NodeId(id), boot_id: boot, listen_port: listen.port(), capabilities: vec!["cpu".into()] };
    let registration = Registration {
        node: id,
        coordinator,
        message: encode_register(&message),
        connect_timeout: cfg.connect_timeout,
        rpc_timeout: cfg.rpc_timeout,
    };
    let epoch = registration.send(Op::Register)?;
    println!("node {} registered with {} (epoch {}) and listening on {}", id, coordinator, epoch, listen);
    std::thread::Builder::new().name("kvfabric-heartbeat".into()).spawn(move || {
        let e = registration.keep();
        let _ = writeln!(std::io::stderr(), "kvfabric: node {} stops, its id is in use by a newer process: {}", id, e);
        std::process::exit(1);
    })?;
    node.serve(listener)
}

fn cmd_status(args: &[String]) -> KvResult<()> {
    let addr: SocketAddr = arg(args, "--coordinator")?.ok_or_else(|| KvError::invalid_arg("--coordinator required"))?.parse()?;
    let cfg = crate::config::Config::default();
    let mut stream = connect(&addr, cfg.connect_timeout, cfg.rpc_timeout)?;
    let reply = call(&mut stream, 1, Op::Status, b"")?;
    println!("{}", crate::bytes::Cursor::new(&reply).len_str(4096)?);
    Ok(())
}

fn cmd_nodes(args: &[String]) -> KvResult<()> {
    let f = open_fabric(args, 1)?;
    for r in f.coordinator().nodes() {
        println!("node={} boot={:016x} addr={}", r.node_id, r.boot_id, r.addr);
    }
    Ok(())
}

fn cmd_objects(args: &[String]) -> KvResult<()> {
    let f = open_fabric(args, 1)?;
    for i in 0..f.node_count() {
        let Some(node) = f.node(i) else { continue };
        for id in node.object_ids() {
            if let Some(m) = node.object_metadata(id) {
                println!("node={} object={} gen={} ns={} lifecycle={} residency={} durable={} bytes={}",
                    i, m.object_id, m.generation, m.namespace, m.lifecycle.as_str(), m.residency.as_str(),
                    m.persistence.code() == 2, m.byte_size);
            }
        }
        for (id, reason) in node.rejected_at_start() {
            println!("node={} object={} unusable: {}", i, id, reason);
        }
    }
    Ok(())
}

fn parse_tokens(args: &[String]) -> KvResult<Vec<Token>> {
    let csv = arg(args, "--tokens")?.ok_or_else(|| KvError::invalid_arg("--tokens required"))?;
    let tokens: Vec<Token> = csv.split(",").filter(|s| !s.trim().is_empty()).map(|s| s.trim().parse::<u32>()).collect::<Result<_, _>>()
        .map_err(|e| KvError::invalid_arg(format!("bad token: {}", e)))?;
    if tokens.is_empty() {
        return Err(KvError::invalid_arg("--tokens needs at least one token"));
    }
    Ok(tokens)
}

fn cmd_lookup(args: &[String]) -> KvResult<()> {
    let ns = arg(args, "--ns")?.unwrap_or_else(|| "default".into());
    let model = arg(args, "--model")?.unwrap_or_else(|| "llama".into());
    let tokens = parse_tokens(args)?;
    let spec = crate::compat::CompatibilitySpec { model_identity: model, ..Default::default() };
    let compat = spec.key();
    let f = open_fabric(args, 1)?;
    // Recovered objects are not indexed yet.
    f.reassociate(&ns, &compat, &tokens)?;
    let out = f.lookup(&ns, &compat, &tokens)?;
    if out.token_len > 0 {
        println!("hit prefix={:x} len={} objects={}", out.prefix_id.map(|p| p.to_u64()).unwrap_or(0), out.token_len, out.objects.len());
    } else {
        println!("miss");
    }
    Ok(())
}

fn cmd_inspect(args: &[String]) -> KvResult<()> {
    let id: ObjectId = arg(args, "--id")?.or_else(|| positional(args).cloned()).ok_or_else(|| KvError::invalid_arg("object id required"))?.parse()?;
    let f = open_fabric(args, 1)?;
    require_recovered(&f, id)?;
    let m = f.object_metadata(id).ok_or_else(|| KvError::not_found("object not found"))?;
    println!("object={} gen={} ns={} lifecycle={} residency={} blocks={} bytes={} dtype={}",
        m.object_id, m.generation, m.namespace, m.lifecycle.as_str(), m.residency.as_str(), m.block_count, m.byte_size, m.dtype);
    println!("  compat={}", crate::hash::hex_encode(&m.compat_key));
    println!("  content_digest={}", crate::hash::hex_encode(&m.content_digest));
    Ok(())
}

fn cmd_create(args: &[String]) -> KvResult<()> {
    let ns = arg(args, "--ns")?.unwrap_or_else(|| "default".into());
    let model = arg(args, "--model")?.unwrap_or_else(|| "llama".into());
    let tokens = parse_tokens(args)?;
    let size: usize = arg(args, "--size")?.unwrap_or_else(|| "4096".into()).parse()?;
    let spec = crate::compat::CompatibilitySpec { model_identity: model, ..Default::default() };
    let f = open_fabric(args, 1)?;
    let meta = f.new_object_metadata(&ns, &spec);
    let id = meta.object_id;
    f.create_object(&ns, meta)?;
    if size as u64 > f.primary().host_capacity() {
        return Err(KvError::capacity("--size exceeds the host capacity"));
    }
    let nblocks = tokens.len().max(1).div_ceil(2) as u32;
    for i in 0..nblocks {
        let payload: Vec<u8> = (0..size).map(|_| i as u8).collect();
        f.append_block(id, i, &payload)?;
    }
    f.commit(&ns, &spec.key(), &tokens, id)?;
    f.persist(id)?;
    println!("committed object {} with {} blocks lasting {} tokens", id, nblocks, tokens.len());
    Ok(())
}

fn cmd_op(args: &[String], op: &str) -> KvResult<()> {
    let id: ObjectId = positional(args).ok_or_else(|| KvError::invalid_arg(format!("object id required for {}", op)))?.parse()?;
    let f = open_fabric(args, 1)?;
    if op != "retire" {
        require_recovered(&f, id)?;
    }
    match op {
        "promote" => f.promote(id)?,
        "demote" => f.demote(id)?,
        "persist" => f.persist(id)?,
        "restore" => f.restore(id)?,
        "reclaim" => f.reclaim(id)?,
        "retire" => f.retire(id)?,
        "verify" => f.verify(id)?,
        _ => return Err(KvError::invalid_arg("unknown op")),
    }
    println!("{}: object {} ok", op, id);
    Ok(())
}

fn cmd_migrate(args: &[String]) -> KvResult<()> {
    let id: ObjectId = arg(args, "--object")?.or_else(|| positional(args).cloned()).ok_or_else(|| KvError::invalid_arg("--object required"))?.parse()?;
    let from: usize = arg(args, "--from")?.unwrap_or_else(|| "0".into()).parse()?;
    let to: usize = arg(args, "--to")?.unwrap_or_else(|| "1".into()).parse()?;
    if from.max(to) >= MAX_LOCAL_NODES {
        return Err(KvError::invalid_arg(format!("a node number is at most {}", MAX_LOCAL_NODES - 1)));
    }
    let f = open_fabric(args, from.max(to) + 1)?;
    require_recovered(&f, id)?;
    f.migrate(id, from, to)?;
    println!("migrated {} from node {} to node {} (owner={})", id, from, to, f.coordinator().owner_of(id).map(|(n, _, _)| n).unwrap_or(crate::id::NodeId(0)));
    Ok(())
}

fn cmd_benchmark(args: &[String]) -> KvResult<()> {
    let data = default_data_dir(args)?;
    crate::bench::bench_run(&data)?;
    Ok(())
}
