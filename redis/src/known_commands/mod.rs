//! Commands known to this crate.
//!
//! Every command is declared once, as a row of the `known_commands!` table below, which holds
//! everything the crate knows about it: its name, whether it only reads data and how it is
//! cached, where its keys are or how it is routed without keys, and how its responses are
//! combined in a cluster. To add a command, add a row.
//!
//! A command that isn't listed can still be sent with [`cmd`](crate::cmd()). It is treated as a
//! write, isn't cached, and is routed by its first argument.

#[cfg(any(feature = "cluster", feature = "cache-aio"))]
mod key_positions;

#[cfg(any(feature = "cluster", feature = "cache-aio"))]
use std::borrow::Cow;

use crate::RedisWrite;
#[cfg(feature = "cluster")]
use crate::cluster_handling::routing::{
    AggregateOp, ArrayAggregateOp, LogicalAggregateOp, ResponsePolicy,
};
#[cfg(any(feature = "cluster", feature = "cache-aio"))]
pub(crate) use key_positions::KeyPositions;
#[cfg(feature = "cluster")]
pub(crate) use key_positions::Keyless;

/// Whether a command only reads data, and how its response is cached client-side.
#[cfg(any(feature = "cluster", feature = "cache-aio"))]
// How a command is cached only matters to the cache.
#[cfg_attr(not(feature = "cache-aio"), allow(dead_code))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Access {
    /// Not known to only read data, so it is always sent to primaries.
    Write,
    /// Only reads data, so it can be sent to replicas. Its response isn't cached.
    ReadOnly,
    /// Only reads data, and its response is cached as a whole, under its first argument.
    Cached,
    /// Only reads data, and its response holds one value per key. Each value is cached on its
    /// own, as the response of the given single-key command: `MGET a b` is cached as `GET a` and
    /// `GET b`.
    CachedPerKey(KnownCommand),
}

/// A row of the `known_commands!` table.
struct CommandSpec {
    name: &'static str,
    sub_command: Option<&'static str>,
    #[cfg(any(feature = "cluster", feature = "cache-aio"))]
    access: Access,
    #[cfg(any(feature = "cluster", feature = "cache-aio"))]
    key_positions: KeyPositions,
    #[cfg(feature = "cluster")]
    response_policy: Option<ResponsePolicy>,
}

/// Declares the commands known to this crate, one per row:
///
/// `Variant => "NAME" ["SUB-COMMAND"]: Access, KeyPositions [, ResponsePolicy];`
///
/// The response policy says how the responses are combined when the command is sent to several
/// nodes. Giving one to a command that has keys also makes it split across the slots of its keys,
/// see [`KnownCommand::is_split_across_slots`].
macro_rules! known_commands {
    ($($variant:ident => $name:literal $($sub:literal)?:
        $access:expr, $key_positions:expr $(, $response_policy:expr)?;)*) => {
        /// A command known to this crate.
        #[derive(Clone, Copy, Debug, PartialEq, Eq)]
        // Without the features that parse commands from their arguments, the variants that
        // no typed command uses are never constructed.
        #[cfg_attr(
            not(any(feature = "cluster", feature = "cache-aio")),
            allow(dead_code)
        )]
        pub(crate) enum KnownCommand {
            $($variant,)*
        }

        impl KnownCommand {
            /// Every known command.
            #[cfg(all(test, any(feature = "cluster", feature = "cache-aio")))]
            pub(crate) const ALL: &'static [Self] = &[$(Self::$variant,)*];

            fn spec(self) -> &'static CommandSpec {
                #[cfg(any(feature = "cluster", feature = "cache-aio"))]
                use {Access::*, KeyPositions::*, key_positions::Keyless::*};
                #[cfg(feature = "cluster")]
                use ResponsePolicy::*;
                // In the order of the variants.
                static SPECS: &[CommandSpec] = &[$(CommandSpec {
                    name: $name,
                    sub_command: known_commands!(@option $($sub)?),
                    #[cfg(any(feature = "cluster", feature = "cache-aio"))]
                    access: $access,
                    #[cfg(any(feature = "cluster", feature = "cache-aio"))]
                    key_positions: $key_positions,
                    #[cfg(feature = "cluster")]
                    response_policy: known_commands!(@option $($response_policy)?),
                },)*];
                &SPECS[self as usize]
            }

            /// Finds a command by its uppercase name and sub-command.
            #[cfg(any(feature = "cluster", feature = "cache-aio"))]
            fn from_name(name: &[u8], sub_command: Option<&[u8]>) -> Option<Self> {
                #[allow(non_upper_case_globals)]
                mod names {
                    $(pub(super) const $variant: (&[u8], Option<&[u8]>) =
                        ($name.as_bytes(), known_commands!(@option $($sub.as_bytes())?));)*
                }
                match (name, sub_command) {
                    $(names::$variant => Some(Self::$variant),)*
                    _ => None,
                }
            }

            /// Returns `true` if the uppercase command `name` takes a sub-command.
            #[cfg(any(feature = "cluster", feature = "cache-aio"))]
            fn has_subcommands(name: &[u8]) -> bool {
                #[allow(non_upper_case_globals)]
                mod names {
                    // Only expands for rows with a sub-command.
                    $($(pub(super) const $variant: &[u8] = {
                        let _ = $sub;
                        $name.as_bytes()
                    };)?)*
                }
                // Each name is listed once per sub-command, so the later arms are unreachable.
                #[allow(unreachable_patterns)]
                match name {
                    $($(names::$variant => {
                        let _ = $sub;
                        true
                    })?)*
                    _ => false,
                }
            }
        }
    };
    (@option) => { None };
    (@option $value:expr) => { Some($value) };
}

known_commands! {
    AclCat => "ACL" "CAT": ReadOnly, Keyless(HashFirstArgument);
    AclDeluser => "ACL" "DELUSER": ReadOnly, Keyless(AllNodes), AllSucceeded;
    AclDryrun => "ACL" "DRYRUN": ReadOnly, Keyless(Random);
    AclGenpass => "ACL" "GENPASS": ReadOnly, Keyless(Random);
    AclGetuser => "ACL" "GETUSER": ReadOnly, Keyless(Random);
    AclHelp => "ACL" "HELP": ReadOnly, Keyless(Random);
    AclList => "ACL" "LIST": ReadOnly, Keyless(Random);
    AclLoad => "ACL" "LOAD": ReadOnly, Keyless(HashFirstArgument);
    AclLog => "ACL" "LOG": ReadOnly, Keyless(Random);
    AclSave => "ACL" "SAVE": ReadOnly, Keyless(AllNodes), AllSucceeded;
    AclSetuser => "ACL" "SETUSER": ReadOnly, Keyless(AllNodes), AllSucceeded;
    AclUsers => "ACL" "USERS": ReadOnly, Keyless(Random);
    AclWhoami => "ACL" "WHOAMI": ReadOnly, Keyless(Random);
    Append => "APPEND": Write, First;
    Asking => "ASKING": Write, Keyless(HashFirstArgument);
    Auth => "AUTH": ReadOnly, Keyless(AllNodes), AllSucceeded;
    BfAdd => "BF.ADD": Write, First;
    BfCard => "BF.CARD": ReadOnly, First;
    BfExists => "BF.EXISTS": ReadOnly, First;
    BfInfo => "BF.INFO": ReadOnly, First;
    BfInsert => "BF.INSERT": Write, First;
    BfLoadchunk => "BF.LOADCHUNK": Write, First;
    BfMadd => "BF.MADD": Write, First;
    BfMexists => "BF.MEXISTS": ReadOnly, First;
    BfReserve => "BF.RESERVE": Write, First;
    BfScandump => "BF.SCANDUMP": ReadOnly, First;
    Bgrewriteaof => "BGREWRITEAOF": ReadOnly, Keyless(AllPrimaries);
    Bgsave => "BGSAVE": ReadOnly, Keyless(AllPrimaries);
    Bitcount => "BITCOUNT": Cached, First;
    Bitfield => "BITFIELD": Write, First;
    BitfieldRo => "BITFIELD_RO": Cached, First;
    Bitop => "BITOP": Write, AllFrom(2);
    Bitpos => "BITPOS": Cached, First;
    Blmove => "BLMOVE": Write, FirstTwo;
    Blmpop => "BLMPOP": Write, AfterKeyCount(2);
    Blpop => "BLPOP": Write, AllExceptLast;
    Brpop => "BRPOP": Write, AllExceptLast;
    Brpoplpush => "BRPOPLPUSH": Write, FirstTwo;
    Bzmpop => "BZMPOP": Write, AfterKeyCount(2);
    Bzpopmax => "BZPOPMAX": Write, AllExceptLast;
    Bzpopmin => "BZPOPMIN": Write, AllExceptLast;
    ClientCaching => "CLIENT" "CACHING": ReadOnly, Keyless(HashFirstArgument);
    ClientCapa => "CLIENT" "CAPA": ReadOnly, Keyless(HashFirstArgument);
    ClientGetname => "CLIENT" "GETNAME": ReadOnly, Keyless(Random);
    ClientGetredir => "CLIENT" "GETREDIR": ReadOnly, Keyless(Random);
    ClientHelp => "CLIENT" "HELP": ReadOnly, Keyless(HashFirstArgument);
    ClientId => "CLIENT" "ID": ReadOnly, Keyless(Random);
    ClientInfo => "CLIENT" "INFO": ReadOnly, Keyless(Random);
    ClientKill => "CLIENT" "KILL": ReadOnly, Keyless(AllNodes), Aggregate(AggregateOp::Sum);
    ClientList => "CLIENT" "LIST": ReadOnly, Keyless(Random);
    ClientNoEvict => "CLIENT" "NO-EVICT": ReadOnly, Keyless(HashFirstArgument);
    ClientNoTouch => "CLIENT" "NO-TOUCH": ReadOnly, Keyless(HashFirstArgument);
    ClientPause => "CLIENT" "PAUSE": ReadOnly, Keyless(AllPrimaries), AllSucceeded;
    ClientReply => "CLIENT" "REPLY": ReadOnly, Keyless(Random);
    ClientSetinfo => "CLIENT" "SETINFO": ReadOnly, Keyless(AllNodes), AllSucceeded;
    ClientSetname => "CLIENT" "SETNAME": ReadOnly, Keyless(AllNodes), AllSucceeded;
    ClientTracking => "CLIENT" "TRACKING": ReadOnly, Keyless(HashFirstArgument);
    ClientTrackinginfo => "CLIENT" "TRACKINGINFO": ReadOnly, Keyless(Random);
    ClientUnblock => "CLIENT" "UNBLOCK": ReadOnly, Keyless(Random);
    ClientUnpause => "CLIENT" "UNPAUSE": ReadOnly, Keyless(AllPrimaries), AllSucceeded;
    ClusterAddslots => "CLUSTER" "ADDSLOTS": Write, Keyless(SlotArg);
    ClusterAddslotsrange => "CLUSTER" "ADDSLOTSRANGE": Write, Keyless(HashFirstArgument);
    ClusterBumpepoch => "CLUSTER" "BUMPEPOCH": Write, Keyless(HashFirstArgument);
    ClusterCountFailureReports => "CLUSTER" "COUNT-FAILURE-REPORTS": ReadOnly, Keyless(Random);
    ClusterCountkeysinslot => "CLUSTER" "COUNTKEYSINSLOT": ReadOnly, Keyless(SlotArg);
    ClusterDelslots => "CLUSTER" "DELSLOTS": Write, Keyless(SlotArg);
    ClusterDelslotsrange => "CLUSTER" "DELSLOTSRANGE": Write, Keyless(SlotArg);
    ClusterFailover => "CLUSTER" "FAILOVER": ReadOnly, Keyless(HashFirstArgument);
    ClusterFlushslots => "CLUSTER" "FLUSHSLOTS": Write, Keyless(HashFirstArgument);
    ClusterForget => "CLUSTER" "FORGET": Write, Keyless(HashFirstArgument);
    ClusterGetkeysinslot => "CLUSTER" "GETKEYSINSLOT": ReadOnly, Keyless(SlotArg);
    ClusterHelp => "CLUSTER" "HELP": ReadOnly, Keyless(HashFirstArgument);
    ClusterInfo => "CLUSTER" "INFO": ReadOnly, Keyless(Random);
    ClusterKeyslot => "CLUSTER" "KEYSLOT": ReadOnly, Keyless(Random);
    ClusterLinks => "CLUSTER" "LINKS": ReadOnly, Keyless(HashFirstArgument);
    ClusterMeet => "CLUSTER" "MEET": Write, Keyless(Random);
    ClusterMyid => "CLUSTER" "MYID": ReadOnly, Keyless(HashFirstArgument);
    ClusterMyshardid => "CLUSTER" "MYSHARDID": ReadOnly, Keyless(Random);
    ClusterNodes => "CLUSTER" "NODES": ReadOnly, Keyless(Random);
    ClusterReplicas => "CLUSTER" "REPLICAS": Write, Keyless(Random);
    ClusterReplicate => "CLUSTER" "REPLICATE": ReadOnly, Keyless(HashFirstArgument);
    ClusterReset => "CLUSTER" "RESET": Write, Keyless(Random);
    ClusterSaveconfig => "CLUSTER" "SAVECONFIG": ReadOnly, Keyless(HashFirstArgument);
    ClusterSetConfigEpoch => "CLUSTER" "SET-CONFIG-EPOCH": Write, Keyless(Random);
    ClusterSetslot => "CLUSTER" "SETSLOT": Write, Keyless(SlotArg);
    ClusterShards => "CLUSTER" "SHARDS": ReadOnly, Keyless(Random);
    ClusterSlaves => "CLUSTER" "SLAVES": Write, Keyless(HashFirstArgument);
    ClusterSlots => "CLUSTER" "SLOTS": ReadOnly, Keyless(Random);
    Command => "COMMAND": Write, Keyless(Random);
    CommandCount => "COMMAND" "COUNT": ReadOnly, Keyless(Random);
    CommandDocs => "COMMAND" "DOCS": ReadOnly, Keyless(HashFirstArgument);
    CommandGetkeys => "COMMAND" "GETKEYS": ReadOnly, Keyless(Random);
    CommandGetkeysandflags => "COMMAND" "GETKEYSANDFLAGS": ReadOnly, Keyless(HashFirstArgument);
    CommandHelp => "COMMAND" "HELP": ReadOnly, Keyless(HashFirstArgument);
    CommandInfo => "COMMAND" "INFO": ReadOnly, Keyless(HashFirstArgument);
    CommandList => "COMMAND" "LIST": ReadOnly, Keyless(Random);
    ConfigGet => "CONFIG" "GET": ReadOnly, Keyless(Random);
    ConfigHelp => "CONFIG" "HELP": ReadOnly, Keyless(HashFirstArgument);
    ConfigResetstat => "CONFIG" "RESETSTAT": ReadOnly, Keyless(AllNodes), AllSucceeded;
    ConfigRewrite => "CONFIG" "REWRITE": ReadOnly, Keyless(AllNodes), AllSucceeded;
    ConfigSet => "CONFIG" "SET": ReadOnly, Keyless(AllNodes), AllSucceeded;
    Copy => "COPY": Write, FirstTwo;
    Dbsize => "DBSIZE": ReadOnly, Keyless(AllPrimaries), Aggregate(AggregateOp::Sum);
    Debug => "DEBUG": Write, Keyless(AllPrimaries);
    Decr => "DECR": Write, First;
    Decrby => "DECRBY": Write, First;
    Del => "DEL": Write, AllFrom(1), Aggregate(AggregateOp::Sum);
    Delex => "DELEX": Write, First;
    Digest => "DIGEST": Write, First;
    Discard => "DISCARD": Write, Keyless(HashFirstArgument);
    Dump => "DUMP": Cached, First;
    Echo => "ECHO": ReadOnly, Keyless(Random);
    Eval => "EVAL": Write, AfterKeyCount(2);
    Evalsha => "EVALSHA": Write, AfterKeyCount(2);
    EvalshaRo => "EVALSHA_RO": ReadOnly, AfterKeyCount(2);
    EvalRo => "EVAL_RO": ReadOnly, AfterKeyCount(2);
    Exec => "EXEC": Write, Keyless(HashFirstArgument);
    Exists => "EXISTS": Cached, AllFrom(1), Aggregate(AggregateOp::Sum);
    Expire => "EXPIRE": Write, First;
    Expireat => "EXPIREAT": Write, First;
    Expiretime => "EXPIRETIME": ReadOnly, First;
    Failover => "FAILOVER": Write, Keyless(HashFirstArgument);
    Fcall => "FCALL": Write, AfterKeyCount(2);
    FcallRo => "FCALL_RO": ReadOnly, AfterKeyCount(2);
    Flushall => "FLUSHALL": Write, Keyless(AllPrimaries), AllSucceeded;
    Flushdb => "FLUSHDB": Write, Keyless(AllPrimaries), AllSucceeded;
    FtAggregate => "FT.AGGREGATE": ReadOnly, Keyless(PinnedByFirstArgument);
    FtAliasadd => "FT.ALIASADD": Write, Keyless(RandomPrimary);
    FtAliasdel => "FT.ALIASDEL": Write, Keyless(RandomPrimary);
    FtAliasupdate => "FT.ALIASUPDATE": Write, Keyless(RandomPrimary);
    FtAlter => "FT.ALTER": Write, Keyless(RandomPrimary);
    FtCreate => "FT.CREATE": Write, Keyless(RandomPrimary);
    FtDictadd => "FT.DICTADD": Write, Keyless(RandomPrimary);
    FtDictdel => "FT.DICTDEL": Write, Keyless(RandomPrimary);
    FtDropindex => "FT.DROPINDEX": Write, Keyless(RandomPrimary);
    FtExplain => "FT.EXPLAIN": ReadOnly, Keyless(PinnedByFirstArgument);
    FtExplaincli => "FT.EXPLAINCLI": ReadOnly, Keyless(PinnedByFirstArgument);
    FtInfo => "FT.INFO": ReadOnly, Keyless(PinnedByFirstArgument);
    FtProfile => "FT.PROFILE": ReadOnly, Keyless(PinnedByFirstArgument);
    FtSearch => "FT.SEARCH": ReadOnly, Keyless(PinnedByFirstArgument);
    FtSynupdate => "FT.SYNUPDATE": Write, Keyless(RandomPrimary);
    FtAliasList => "FT._ALIASLIST": ReadOnly, Keyless(AllPrimaries), CombineArrays;
    FtList => "FT._LIST": ReadOnly, Keyless(AllPrimaries), CombineArrays;
    FunctionDelete => "FUNCTION" "DELETE": Write, Keyless(AllPrimaries), AllSucceeded;
    FunctionDump => "FUNCTION" "DUMP": ReadOnly, Keyless(HashFirstArgument);
    FunctionFlush => "FUNCTION" "FLUSH": Write, Keyless(AllPrimaries), AllSucceeded;
    FunctionHelp => "FUNCTION" "HELP": ReadOnly, Keyless(HashFirstArgument);
    FunctionKill => "FUNCTION" "KILL": ReadOnly, Keyless(AllNodes), OneSucceeded;
    FunctionList => "FUNCTION" "LIST": ReadOnly, Keyless(Random);
    FunctionLoad => "FUNCTION" "LOAD": Write, Keyless(AllPrimaries), AllSucceeded;
    FunctionRestore => "FUNCTION" "RESTORE": Write, Keyless(AllPrimaries), AllSucceeded;
    FunctionStats => "FUNCTION" "STATS": ReadOnly, Keyless(AllNodes), Special;
    Geoadd => "GEOADD": Write, First;
    Geodist => "GEODIST": Cached, First;
    Geohash => "GEOHASH": Cached, First;
    Geopos => "GEOPOS": Cached, First;
    Georadius => "GEORADIUS": Write, First;
    Georadiusbymember => "GEORADIUSBYMEMBER": Write, First;
    GeoradiusbymemberRo => "GEORADIUSBYMEMBER_RO": ReadOnly, First;
    GeoradiusRo => "GEORADIUS_RO": ReadOnly, First;
    Geosearch => "GEOSEARCH": ReadOnly, First;
    Geosearchstore => "GEOSEARCHSTORE": Write, FirstTwo;
    Get => "GET": Cached, First;
    Getbit => "GETBIT": Cached, First;
    Getdel => "GETDEL": Write, First;
    Getex => "GETEX": Write, First;
    Getrange => "GETRANGE": Cached, First;
    Getset => "GETSET": Write, First;
    Hdel => "HDEL": Write, First;
    Hello => "HELLO": ReadOnly, Keyless(HashFirstArgument);
    Hexists => "HEXISTS": Cached, First;
    Hexpire => "HEXPIRE": Write, First;
    Hexpireat => "HEXPIREAT": Write, First;
    Hexpiretime => "HEXPIRETIME": Write, First;
    Hget => "HGET": Cached, First;
    Hgetall => "HGETALL": Cached, First;
    Hgetdel => "HGETDEL": Write, First;
    Hgetex => "HGETEX": Write, First;
    Hincrby => "HINCRBY": Write, First;
    Hincrbyfloat => "HINCRBYFLOAT": Write, First;
    Hkeys => "HKEYS": Cached, First;
    Hlen => "HLEN": Cached, First;
    Hmget => "HMGET": Cached, First;
    Hmset => "HMSET": Write, First;
    Hotkeys => "HOTKEYS": Write, Keyless(HashFirstArgument);
    Hpersist => "HPERSIST": Write, First;
    Hpexpire => "HPEXPIRE": Write, First;
    Hpexpireat => "HPEXPIREAT": Write, First;
    Hpexpiretime => "HPEXPIRETIME": Write, First;
    Hpttl => "HPTTL": Write, First;
    Hrandfield => "HRANDFIELD": ReadOnly, First;
    Hscan => "HSCAN": ReadOnly, First;
    Hset => "HSET": Write, First;
    Hsetex => "HSETEX": Write, First;
    Hsetnx => "HSETNX": Write, First;
    Hstrlen => "HSTRLEN": Cached, First;
    Httl => "HTTL": Write, First;
    Hvals => "HVALS": Cached, First;
    Incr => "INCR": Write, First;
    Incrby => "INCRBY": Write, First;
    Incrbyfloat => "INCRBYFLOAT": Write, First;
    Increx => "INCREX": Write, First;
    Info => "INFO": ReadOnly, Keyless(AllPrimaries), Special;
    JsonArrappend => "JSON.ARRAPPEND": Write, First;
    JsonArrindex => "JSON.ARRINDEX": Cached, First;
    JsonArrinsert => "JSON.ARRINSERT": Write, First;
    JsonArrlen => "JSON.ARRLEN": Cached, First;
    JsonArrpop => "JSON.ARRPOP": Write, First;
    JsonArrtrim => "JSON.ARRTRIM": Write, First;
    JsonClear => "JSON.CLEAR": Write, First;
    JsonDebug => "JSON.DEBUG": ReadOnly, At(2);
    JsonDel => "JSON.DEL": Write, First;
    JsonGet => "JSON.GET": Cached, First;
    JsonMget => "JSON.MGET": CachedPerKey(KnownCommand::JsonGet), AllExceptLast, CombineArrays;
    JsonMset => "JSON.MSET": Write, Triples, AllSucceeded;
    JsonNumincrby => "JSON.NUMINCRBY": Write, First;
    JsonObjkeys => "JSON.OBJKEYS": Cached, First;
    JsonObjlen => "JSON.OBJLEN": Cached, First;
    JsonResp => "JSON.RESP": Cached, First;
    JsonSet => "JSON.SET": Write, First;
    JsonStrappend => "JSON.STRAPPEND": Write, First;
    JsonStrlen => "JSON.STRLEN": Cached, First;
    JsonToggle => "JSON.TOGGLE": Write, First;
    JsonType => "JSON.TYPE": Cached, First;
    Keys => "KEYS": ReadOnly, Keyless(AllPrimaries), CombineArrays;
    Lastsave => "LASTSAVE": ReadOnly, Keyless(Random);
    LatencyDoctor => "LATENCY" "DOCTOR": ReadOnly, Keyless(AllPrimaries), Special;
    LatencyGraph => "LATENCY" "GRAPH": ReadOnly, Keyless(AllPrimaries), Special;
    LatencyHelp => "LATENCY" "HELP": ReadOnly, Keyless(HashFirstArgument);
    LatencyHistogram => "LATENCY" "HISTOGRAM": ReadOnly, Keyless(AllPrimaries), Special;
    LatencyHistory => "LATENCY" "HISTORY": ReadOnly, Keyless(AllPrimaries), Special;
    LatencyLatest => "LATENCY" "LATEST": ReadOnly, Keyless(AllPrimaries), Special;
    LatencyReset => "LATENCY" "RESET": ReadOnly, Keyless(AllPrimaries), Aggregate(AggregateOp::Sum);
    Lcs => "LCS": Cached, FirstTwo;
    Lindex => "LINDEX": Cached, First;
    Linsert => "LINSERT": Write, First;
    Llen => "LLEN": Cached, First;
    Lmove => "LMOVE": Write, FirstTwo;
    Lmpop => "LMPOP": Write, AfterKeyCount(1);
    Lolwut => "LOLWUT": ReadOnly, Keyless(Random);
    Lpop => "LPOP": Write, First;
    Lpos => "LPOS": Cached, First;
    Lpush => "LPUSH": Write, First;
    Lpushx => "LPUSHX": Write, First;
    Lrange => "LRANGE": Cached, First;
    Lrem => "LREM": Write, First;
    Lset => "LSET": Write, First;
    Ltrim => "LTRIM": Write, First;
    MemoryDoctor => "MEMORY" "DOCTOR": ReadOnly, Keyless(AllPrimaries), Special;
    MemoryHelp => "MEMORY" "HELP": ReadOnly, Keyless(HashFirstArgument);
    MemoryMallocStats => "MEMORY" "MALLOC-STATS": ReadOnly, Keyless(AllPrimaries), Special;
    MemoryPurge => "MEMORY" "PURGE": ReadOnly, Keyless(AllPrimaries), AllSucceeded;
    MemoryStats => "MEMORY" "STATS": ReadOnly, Keyless(AllPrimaries), Special;
    MemoryUsage => "MEMORY" "USAGE": ReadOnly, At(2);
    Mget => "MGET": CachedPerKey(KnownCommand::Get), AllFrom(1), CombineArrays;
    Migrate => "MIGRATE": Write, At(3);
    ModuleHelp => "MODULE" "HELP": ReadOnly, Keyless(HashFirstArgument);
    ModuleList => "MODULE" "LIST": ReadOnly, Keyless(Random);
    ModuleLoad => "MODULE" "LOAD": ReadOnly, Keyless(Random);
    ModuleLoadex => "MODULE" "LOADEX": ReadOnly, Keyless(Random);
    ModuleUnload => "MODULE" "UNLOAD": ReadOnly, Keyless(Random);
    Monitor => "MONITOR": Write, Keyless(HashFirstArgument);
    Move => "MOVE": Write, First;
    Mset => "MSET": Write, Pairs, AllSucceeded;
    Msetex => "MSETEX": Write, PairsAfterKeyCount(1);
    Msetnx => "MSETNX": Write, Pairs;
    Multi => "MULTI": Write, Keyless(HashFirstArgument);
    ObjectEncoding => "OBJECT" "ENCODING": ReadOnly, At(2);
    ObjectFreq => "OBJECT" "FREQ": ReadOnly, At(2);
    ObjectHelp => "OBJECT" "HELP": ReadOnly, Keyless(HashFirstArgument);
    ObjectIdletime => "OBJECT" "IDLETIME": ReadOnly, At(2);
    ObjectRefcount => "OBJECT" "REFCOUNT": ReadOnly, At(2);
    Persist => "PERSIST": Write, First;
    Pexpire => "PEXPIRE": Write, First;
    Pexpireat => "PEXPIREAT": Write, First;
    Pexpiretime => "PEXPIRETIME": ReadOnly, First;
    Pfadd => "PFADD": Write, First;
    Pfcount => "PFCOUNT": ReadOnly, AllFrom(1);
    Pfdebug => "PFDEBUG": Write, At(2);
    Pfmerge => "PFMERGE": Write, AllFrom(1);
    Pfselftest => "PFSELFTEST": Write, Keyless(HashFirstArgument);
    Ping => "PING": ReadOnly, Keyless(AllPrimaries), AllSucceeded;
    Psetex => "PSETEX": Write, First;
    Psubscribe => "PSUBSCRIBE": Write, Keyless(PinnedByFirstArgument);
    Psync => "PSYNC": Write, Keyless(HashFirstArgument);
    Pttl => "PTTL": ReadOnly, First;
    Publish => "PUBLISH": ReadOnly, First;
    PubsubChannels => "PUBSUB" "CHANNELS": ReadOnly, Keyless(AllNodes), CombineArrays;
    PubsubHelp => "PUBSUB" "HELP": ReadOnly, Keyless(HashFirstArgument);
    PubsubNumpat => "PUBSUB" "NUMPAT": ReadOnly, Keyless(AllNodes), Aggregate(AggregateOp::Sum);
    PubsubNumsub => "PUBSUB" "NUMSUB": ReadOnly, Keyless(AllNodes), CombineMaps;
    PubsubShardchannels => "PUBSUB" "SHARDCHANNELS": ReadOnly, Keyless(AllNodes), CombineArrays;
    PubsubShardnumsub => "PUBSUB" "SHARDNUMSUB": ReadOnly, Keyless(AllNodes), CombineMaps;
    Punsubscribe => "PUNSUBSCRIBE": Write, Keyless(PinnedByFirstArgument);
    Quit => "QUIT": Write, Keyless(HashFirstArgument);
    Randomkey => "RANDOMKEY": ReadOnly, Keyless(AllPrimaries), FirstSucceededNonEmptyOrAllEmpty;
    Readonly => "READONLY": Write, Keyless(Random);
    Readwrite => "READWRITE": Write, Keyless(Random);
    Rename => "RENAME": Write, FirstTwo;
    Renamenx => "RENAMENX": Write, FirstTwo;
    Replconf => "REPLCONF": Write, Keyless(HashFirstArgument);
    Replicaof => "REPLICAOF": ReadOnly, Keyless(Undefined);
    Reset => "RESET": ReadOnly, Keyless(AllNodes), AllSucceeded;
    Restore => "RESTORE": Write, First;
    RestoreAsking => "RESTORE-ASKING": Write, First;
    Role => "ROLE": ReadOnly, Keyless(HashFirstArgument);
    Rpop => "RPOP": Write, First;
    Rpoplpush => "RPOPLPUSH": Write, FirstTwo;
    Rpush => "RPUSH": Write, First;
    Rpushx => "RPUSHX": Write, First;
    Sadd => "SADD": Write, First;
    Save => "SAVE": ReadOnly, Keyless(AllPrimaries), AllSucceeded;
    Scan => "SCAN": ReadOnly, Keyless(Undefined);
    Scard => "SCARD": Cached, First;
    ScriptDebug => "SCRIPT" "DEBUG": ReadOnly, Keyless(HashFirstArgument);
    ScriptExists => "SCRIPT" "EXISTS": ReadOnly, Keyless(AllPrimaries), AggregateLogical(LogicalAggregateOp::And);
    ScriptFlush => "SCRIPT" "FLUSH": ReadOnly, Keyless(AllNodes), AllSucceeded;
    ScriptHelp => "SCRIPT" "HELP": Write, Keyless(HashFirstArgument);
    ScriptKill => "SCRIPT" "KILL": ReadOnly, Keyless(AllNodes), OneSucceeded;
    ScriptLoad => "SCRIPT" "LOAD": ReadOnly, Keyless(AllNodes), AllSucceeded;
    ScriptShow => "SCRIPT" "SHOW": ReadOnly, Keyless(Random);
    Sdiff => "SDIFF": Cached, AllFrom(1);
    Sdiffstore => "SDIFFSTORE": Write, AllFrom(1);
    Select => "SELECT": ReadOnly, Keyless(AllNodes), AllSucceeded;
    SentinelGetMasterAddrByName => "SENTINEL" "GET-MASTER-ADDR-BY-NAME": Write, Keyless(HashFirstArgument);
    SentinelMaster => "SENTINEL" "MASTER": Write, Keyless(HashFirstArgument);
    SentinelMasters => "SENTINEL" "MASTERS": Write, Keyless(HashFirstArgument);
    SentinelMonitor => "SENTINEL" "MONITOR": Write, Keyless(HashFirstArgument);
    SentinelRemove => "SENTINEL" "REMOVE": Write, Keyless(HashFirstArgument);
    SentinelSentinels => "SENTINEL" "SENTINELS": Write, Keyless(HashFirstArgument);
    SentinelSet => "SENTINEL" "SET": Write, Keyless(HashFirstArgument);
    SentinelSlaves => "SENTINEL" "SLAVES": Write, Keyless(HashFirstArgument);
    Set => "SET": Write, First;
    Setbit => "SETBIT": Write, First;
    Setex => "SETEX": Write, First;
    Setnx => "SETNX": Write, First;
    Setrange => "SETRANGE": Write, First;
    Shutdown => "SHUTDOWN": ReadOnly, Keyless(Undefined);
    Sinter => "SINTER": Cached, AllFrom(1);
    Sintercard => "SINTERCARD": Cached, AfterKeyCount(1);
    Sinterstore => "SINTERSTORE": Write, AllFrom(1);
    Sismember => "SISMEMBER": Cached, First;
    Slaveof => "SLAVEOF": Write, Keyless(Undefined);
    SlowlogGet => "SLOWLOG" "GET": ReadOnly, Keyless(AllNodes), CombineArrays;
    SlowlogHelp => "SLOWLOG" "HELP": ReadOnly, Keyless(HashFirstArgument);
    SlowlogLen => "SLOWLOG" "LEN": ReadOnly, Keyless(AllNodes), Aggregate(AggregateOp::Sum);
    SlowlogReset => "SLOWLOG" "RESET": ReadOnly, Keyless(AllNodes), AllSucceeded;
    Smembers => "SMEMBERS": Cached, First;
    Smismember => "SMISMEMBER": Cached, First;
    Smove => "SMOVE": Write, FirstTwo;
    Sort => "SORT": Write, First;
    SortRo => "SORT_RO": ReadOnly, First;
    Spop => "SPOP": Write, First;
    Spublish => "SPUBLISH": ReadOnly, First;
    Srandmember => "SRANDMEMBER": ReadOnly, First;
    Srem => "SREM": Write, First;
    Sscan => "SSCAN": ReadOnly, First;
    Ssubscribe => "SSUBSCRIBE": ReadOnly, AllFrom(1);
    Strlen => "STRLEN": Cached, First;
    Subscribe => "SUBSCRIBE": ReadOnly, AllFrom(1);
    Substr => "SUBSTR": Cached, First;
    Sunion => "SUNION": Cached, AllFrom(1);
    Sunionstore => "SUNIONSTORE": Write, AllFrom(1);
    Sunsubscribe => "SUNSUBSCRIBE": ReadOnly, AllFrom(1);
    Swapdb => "SWAPDB": Write, Keyless(HashFirstArgument);
    Sync => "SYNC": Write, Keyless(HashFirstArgument);
    Tfcall => "TFCALL": Write, Keyless(Random);
    Tfcallasync => "TFCALLASYNC": Write, Keyless(Random);
    TfunctionDelete => "TFUNCTION" "DELETE": Write, Keyless(HashFirstArgument);
    TfunctionList => "TFUNCTION" "LIST": Write, Keyless(HashFirstArgument);
    TfunctionLoad => "TFUNCTION" "LOAD": Write, Keyless(HashFirstArgument);
    Time => "TIME": ReadOnly, Keyless(Random);
    Touch => "TOUCH": ReadOnly, AllFrom(1), Aggregate(AggregateOp::Sum);
    Ttl => "TTL": ReadOnly, First;
    Type => "TYPE": Cached, First;
    Unlink => "UNLINK": Write, AllFrom(1), Aggregate(AggregateOp::Sum);
    Unsubscribe => "UNSUBSCRIBE": ReadOnly, AllFrom(1);
    Unwatch => "UNWATCH": Write, Keyless(AllPrimaries), AllSucceeded;
    Vadd => "VADD": Write, First;
    Vcard => "VCARD": Write, First;
    Vdim => "VDIM": Write, First;
    Vemb => "VEMB": Write, First;
    Vgetattr => "VGETATTR": Write, First;
    Vinfo => "VINFO": Write, First;
    Vlinks => "VLINKS": Write, First;
    Vrandmember => "VRANDMEMBER": Write, First;
    Vrem => "VREM": Write, First;
    Vsetattr => "VSETATTR": Write, First;
    Vsim => "VSIM": Write, First;
    Wait => "WAIT": Write, Keyless(AllPrimaries), Aggregate(AggregateOp::Min);
    Waitaof => "WAITAOF": Write, Keyless(AllPrimaries), AggregateArray(ArrayAggregateOp::Min);
    Watch => "WATCH": Write, AllFrom(1), AllSucceeded;
    Xack => "XACK": Write, First;
    Xackdel => "XACKDEL": Write, First;
    Xadd => "XADD": Write, First;
    Xautoclaim => "XAUTOCLAIM": Write, First;
    Xcfgset => "XCFGSET": Write, First;
    Xclaim => "XCLAIM": Write, First;
    Xdel => "XDEL": Write, First;
    Xdelex => "XDELEX": Write, First;
    XgroupCreate => "XGROUP" "CREATE": Write, At(2);
    XgroupCreateconsumer => "XGROUP" "CREATECONSUMER": Write, At(2);
    XgroupDelconsumer => "XGROUP" "DELCONSUMER": Write, At(2);
    XgroupDestroy => "XGROUP" "DESTROY": Write, At(2);
    XgroupHelp => "XGROUP" "HELP": Write, Keyless(HashFirstArgument);
    XgroupSetid => "XGROUP" "SETID": Write, At(2);
    XinfoConsumers => "XINFO" "CONSUMERS": ReadOnly, At(2);
    XinfoGroups => "XINFO" "GROUPS": ReadOnly, At(2);
    XinfoHelp => "XINFO" "HELP": ReadOnly, Keyless(HashFirstArgument);
    XinfoStream => "XINFO" "STREAM": ReadOnly, At(2);
    Xlen => "XLEN": ReadOnly, First;
    Xnack => "XNACK": Write, First;
    Xpending => "XPENDING": ReadOnly, First;
    Xrange => "XRANGE": ReadOnly, First;
    Xread => "XREAD": ReadOnly, AfterStreams;
    Xreadgroup => "XREADGROUP": Write, AfterStreams;
    Xrevrange => "XREVRANGE": ReadOnly, First;
    Xsetid => "XSETID": Write, First;
    Xtrim => "XTRIM": Write, First;
    Zadd => "ZADD": Write, First;
    Zcard => "ZCARD": Cached, First;
    Zcount => "ZCOUNT": Cached, First;
    Zdiff => "ZDIFF": Cached, AfterKeyCount(1);
    Zdiffstore => "ZDIFFSTORE": Write, FirstAndAfterKeyCount(2);
    Zincrby => "ZINCRBY": Write, First;
    Zinter => "ZINTER": Cached, AfterKeyCount(1);
    Zintercard => "ZINTERCARD": Cached, AfterKeyCount(1);
    Zinterstore => "ZINTERSTORE": Write, FirstAndAfterKeyCount(2);
    Zlexcount => "ZLEXCOUNT": Cached, First;
    Zmpop => "ZMPOP": Write, AfterKeyCount(1);
    Zmscore => "ZMSCORE": Cached, First;
    Zpopmax => "ZPOPMAX": Write, First;
    Zpopmin => "ZPOPMIN": Write, First;
    Zrandmember => "ZRANDMEMBER": ReadOnly, First;
    Zrange => "ZRANGE": Cached, First;
    Zrangebylex => "ZRANGEBYLEX": Cached, First;
    Zrangebyscore => "ZRANGEBYSCORE": Cached, First;
    Zrangestore => "ZRANGESTORE": Write, FirstTwo;
    Zrank => "ZRANK": Cached, First;
    Zrem => "ZREM": Write, First;
    Zremrangebylex => "ZREMRANGEBYLEX": Write, First;
    Zremrangebyrank => "ZREMRANGEBYRANK": Write, First;
    Zremrangebyscore => "ZREMRANGEBYSCORE": Write, First;
    Zrevrange => "ZREVRANGE": Cached, First;
    Zrevrangebylex => "ZREVRANGEBYLEX": Cached, First;
    Zrevrangebyscore => "ZREVRANGEBYSCORE": Cached, First;
    Zrevrank => "ZREVRANK": Cached, First;
    Zscan => "ZSCAN": ReadOnly, First;
    Zscore => "ZSCORE": Cached, First;
    Zunion => "ZUNION": Cached, AfterKeyCount(1);
    Zunionstore => "ZUNIONSTORE": Write, FirstAndAfterKeyCount(2);
}

impl KnownCommand {
    /// Returns the command's name and, if present, its sub-command.
    pub(crate) fn name_parts(self) -> (&'static str, Option<&'static str>) {
        let spec = self.spec();
        (spec.name, spec.sub_command)
    }

    /// Returns how many arguments the command's name takes, and their total length.
    pub(crate) fn name_size(self) -> (usize, usize) {
        match self.name_parts() {
            (name, None) => (1, name.len()),
            (name, Some(sub_command)) => (2, name.len() + sub_command.len()),
        }
    }

    /// Writes the command's name as the first arguments of a command.
    pub(crate) fn write_name(self, out: &mut impl RedisWrite) {
        let (name, sub_command) = self.name_parts();
        out.write_arg(name.as_bytes());
        if let Some(sub_command) = sub_command {
            out.write_arg(sub_command.as_bytes());
        }
    }
}

/// Returns `name` in uppercase. It is only copied if it isn't in uppercase already, which names
/// usually are.
#[cfg(any(feature = "cluster", feature = "cache-aio"))]
fn to_uppercase(name: &[u8]) -> Cow<'_, [u8]> {
    if name.iter().any(u8::is_ascii_lowercase) {
        Cow::Owned(name.to_ascii_uppercase())
    } else {
        Cow::Borrowed(name)
    }
}

#[cfg(any(feature = "cluster", feature = "cache-aio"))]
impl KnownCommand {
    /// Finds a command by its first one or two arguments, ignoring ASCII case.
    ///
    /// The second argument is only used when the first names a command that takes a
    /// sub-command. If it isn't one of that command's sub-commands, the command is unknown.
    pub(crate) fn from_parts(first: &[u8], second: Option<&[u8]>) -> Option<Self> {
        let name = to_uppercase(first);
        let sub_command = second
            .filter(|_| Self::has_subcommands(&name))
            .map(to_uppercase);
        Self::from_name(&name, sub_command.as_deref())
    }

    /// Returns where this command's keys are, or how it is routed if it has none.
    pub(crate) fn key_positions(self) -> KeyPositions {
        self.spec().key_positions
    }

    /// Returns whether this command only reads data, and how its response is cached.
    pub(crate) fn access(self) -> Access {
        self.spec().access
    }
}

#[cfg(feature = "cluster")]
impl KnownCommand {
    /// Returns `true` if this command only reads data.
    pub(crate) fn is_readonly(self) -> bool {
        self.access() != Access::Write
    }

    /// Returns how this command's responses are combined when it is sent to several nodes.
    pub(crate) fn response_policy(self) -> Option<ResponsePolicy> {
        self.spec().response_policy
    }

    /// Returns `true` if this command is split into one command per slot of its keys when they
    /// are in different slots, and the responses of these commands are combined.
    ///
    /// These are the commands with keys that have a response policy, and their key positions must
    /// have a [`KeyPositions::multi_slot_pattern`].
    pub(crate) fn is_split_across_slots(self) -> bool {
        !matches!(self.key_positions(), KeyPositions::Keyless(_))
            && self.response_policy().is_some()
    }
}

#[cfg(all(test, any(feature = "cluster", feature = "cache-aio")))]
mod tests {
    use super::*;

    #[test]
    fn names_round_trip_in_any_case() {
        for &command in KnownCommand::ALL {
            let (name, sub) = command.name_parts();
            assert_eq!(
                KnownCommand::from_parts(name.as_bytes(), sub.map(str::as_bytes)),
                Some(command)
            );
            let (name, sub) = (name.to_lowercase(), sub.map(str::to_lowercase));
            assert_eq!(
                KnownCommand::from_parts(name.as_bytes(), sub.as_deref().map(str::as_bytes)),
                Some(command)
            );
            // Only one of the parts is in uppercase.
            assert_eq!(
                KnownCommand::from_parts(
                    name.as_bytes(),
                    command.name_parts().1.map(str::as_bytes)
                ),
                Some(command)
            );
        }
    }

    #[test]
    fn the_second_argument_is_only_used_for_sub_commands() {
        assert_eq!(
            KnownCommand::from_parts(b"GET", Some(b"FOO")),
            Some(KnownCommand::Get)
        );
        assert_eq!(
            KnownCommand::from_parts(b"COMMAND", None),
            Some(KnownCommand::Command)
        );
        assert_eq!(KnownCommand::from_parts(b"COMMAND", Some(b"FOO")), None);
        assert_eq!(KnownCommand::from_parts(b"CLIENT", Some(b"FOO")), None);
        assert_eq!(KnownCommand::from_parts(b"CLIENT", None), None);
        // A sub-command has to be passed on its own.
        assert_eq!(KnownCommand::from_parts(b"CLIENT ID", None), None);
    }

    #[test]
    fn long_or_non_ascii_names_are_unknown() {
        assert_eq!(KnownCommand::from_parts(&[b'A'; 100], None), None);
        assert_eq!(
            KnownCommand::from_parts(b"CLIENT", Some(&[b'A'; 100])),
            None
        );
        assert_eq!(KnownCommand::from_parts("GÉT".as_bytes(), None), None);
        assert_eq!(KnownCommand::from_parts(b"", None), None);
    }

    /// The cache stores a response under the command's first argument, which has to be a key for
    /// the response to be evicted when the key changes.
    #[test]
    fn cached_commands_start_with_a_key() {
        for &command in KnownCommand::ALL {
            let key_positions = command.key_positions();
            let is_supported = match command.access() {
                Access::Write | Access::ReadOnly => true,
                Access::Cached => matches!(
                    key_positions,
                    KeyPositions::First
                        | KeyPositions::FirstTwo
                        | KeyPositions::AllFrom(1)
                        // Known flaw: the response is stored under the number of keys.
                        | KeyPositions::AfterKeyCount(1)
                ),
                Access::CachedPerKey(_) => matches!(
                    key_positions,
                    KeyPositions::AllFrom(1) | KeyPositions::AllExceptLast
                ),
            };
            assert!(is_supported, "{command:?}: {key_positions:?}");
        }
    }
}
