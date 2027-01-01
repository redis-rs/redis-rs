//! Commands known to this crate.
//!
//! Every command is declared once, as a row of the `known_commands!` table below, which holds
//! everything the crate knows about it: its name, whether it only reads data and how it is
//! cached, where its keys are or how it is routed without keys, how its responses are combined in
//! a cluster, whether it can be sent in a cluster pipeline, and whether it invalidates the
//! client-side cache. To add a command, add a row.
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
/// `Variant => "NAME" ["SUB-COMMAND"] [[Flag, ...]]: Access, KeyPositions [, ResponsePolicy];`
///
/// `NotInPipeline` marks the commands that a [`ClusterPipeline`] rejects. `InvalidatesCache`
/// marks the commands after which replies cached client-side may no longer refer to the same
/// data, because the command changes the connection's database or authenticated user, swaps or
/// flushes databases, or changes client tracking, so the whole client-side cache is dropped.
///
/// The response policy says how the responses are combined when the command is sent to several
/// nodes. Giving one to a command that has keys also makes it split across the slots of its keys,
/// see [`KnownCommand::is_split_across_slots`].
///
/// [`ClusterPipeline`]: crate::cluster::ClusterPipeline
macro_rules! known_commands {
    ($($variant:ident => $name:literal $($sub:literal)? $([$($flag:ident),+])?:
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

            const fn spec(self) -> &'static CommandSpec {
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

            /// Returns `true` if this command can't be sent in a cluster pipeline.
            #[cfg(feature = "cluster")]
            pub(crate) const fn is_illegal_in_pipeline(self) -> bool {
                // In the order of the variants. This isn't in `CommandSpec`, because only
                // cluster pipelines use it.
                static IS_ILLEGAL: &[bool] =
                    &[$(known_commands!(@not_in_pipeline $($($flag),+)?),)*];
                IS_ILLEGAL[self as usize]
            }

            /// Returns `true` if replies cached client-side before this command may no longer
            /// refer to the same data after it, so the client-side cache must be dropped.
            #[cfg(feature = "cache-aio")]
            pub(crate) fn invalidates_cache(self) -> bool {
                // In the order of the variants. This isn't in `CommandSpec`, because only
                // the client-side cache uses it.
                static INVALIDATES_CACHE: &[bool] =
                    &[$(known_commands!(@invalidates_cache $($($flag),+)?),)*];
                INVALIDATES_CACHE[self as usize]
            }

            /// Finds a command by its uppercase name and sub-command.
            #[cfg(any(feature = "cluster", feature = "cache-aio"))]
            const fn from_name(name: &[u8], sub_command: Option<&[u8]>) -> Option<Self> {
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
            const fn has_subcommands(name: &[u8]) -> bool {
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
    (@not_in_pipeline) => { false };
    (@not_in_pipeline NotInPipeline $(, $rest:ident)*) => { true };
    (@not_in_pipeline InvalidatesCache $(, $rest:ident)*) => {
        known_commands!(@not_in_pipeline $($rest),*)
    };
    (@invalidates_cache) => { false };
    (@invalidates_cache InvalidatesCache $(, $rest:ident)*) => { true };
    (@invalidates_cache NotInPipeline $(, $rest:ident)*) => {
        known_commands!(@invalidates_cache $($rest),*)
    };
}

known_commands! {
    AclCat => "ACL" "CAT": ReadOnly, Keyless(Random);
    AclDeluser => "ACL" "DELUSER": ReadOnly, Keyless(AllNodes), AllSucceeded;
    AclDryrun => "ACL" "DRYRUN": ReadOnly, Keyless(Random);
    AclGenpass => "ACL" "GENPASS": ReadOnly, Keyless(Random);
    AclGetuser => "ACL" "GETUSER": ReadOnly, Keyless(Random);
    AclHelp => "ACL" "HELP": ReadOnly, Keyless(Random);
    AclList => "ACL" "LIST": ReadOnly, Keyless(Random);
    AclLoad => "ACL" "LOAD": ReadOnly, Keyless(Random);
    AclLog => "ACL" "LOG": ReadOnly, Keyless(Random);
    AclSave => "ACL" "SAVE": ReadOnly, Keyless(AllNodes), AllSucceeded;
    AclSetuser => "ACL" "SETUSER": ReadOnly, Keyless(AllNodes), AllSucceeded;
    AclUsers => "ACL" "USERS": ReadOnly, Keyless(Random);
    AclWhoami => "ACL" "WHOAMI": ReadOnly, Keyless(Random);
    Append => "APPEND": Write, First;
    Asking => "ASKING": Write, Keyless(Random);
    Auth => "AUTH" [InvalidatesCache]: ReadOnly, Keyless(AllNodes), AllSucceeded;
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
    Bgrewriteaof => "BGREWRITEAOF" [NotInPipeline]: ReadOnly, Keyless(AllPrimaries);
    Bgsave => "BGSAVE" [NotInPipeline]: ReadOnly, Keyless(AllPrimaries);
    Bitcount => "BITCOUNT": Cached, First;
    Bitfield => "BITFIELD": Write, First;
    BitfieldRo => "BITFIELD_RO": Cached, First;
    Bitop => "BITOP" [NotInPipeline]: Write, AllFrom(2);
    Bitpos => "BITPOS": Cached, First;
    Blmove => "BLMOVE": Write, FirstTwo;
    Blmpop => "BLMPOP": Write, AfterKeyCount(2);
    Blpop => "BLPOP": Write, AllExceptLast;
    Brpop => "BRPOP": Write, AllExceptLast;
    Brpoplpush => "BRPOPLPUSH" [NotInPipeline]: Write, FirstTwo;
    Bzmpop => "BZMPOP": Write, AfterKeyCount(2);
    Bzpopmax => "BZPOPMAX": Write, AllExceptLast;
    Bzpopmin => "BZPOPMIN": Write, AllExceptLast;
    ClientCaching => "CLIENT" "CACHING" [NotInPipeline]: ReadOnly, Keyless(Random);
    ClientCapa => "CLIENT" "CAPA" [NotInPipeline]: ReadOnly, Keyless(Random);
    ClientGetname => "CLIENT" "GETNAME" [NotInPipeline]: ReadOnly, Keyless(Random);
    ClientGetredir => "CLIENT" "GETREDIR" [NotInPipeline]: ReadOnly, Keyless(Random);
    ClientHelp => "CLIENT" "HELP" [NotInPipeline]: ReadOnly, Keyless(Random);
    ClientId => "CLIENT" "ID" [NotInPipeline]: ReadOnly, Keyless(Random);
    ClientInfo => "CLIENT" "INFO" [NotInPipeline]: ReadOnly, Keyless(Random);
    ClientKill => "CLIENT" "KILL" [NotInPipeline]: ReadOnly, Keyless(AllNodes), Aggregate(AggregateOp::Sum);
    ClientList => "CLIENT" "LIST" [NotInPipeline]: ReadOnly, Keyless(Random);
    ClientNoEvict => "CLIENT" "NO-EVICT" [NotInPipeline]: ReadOnly, Keyless(Random);
    ClientNoTouch => "CLIENT" "NO-TOUCH" [NotInPipeline]: ReadOnly, Keyless(Random);
    ClientPause => "CLIENT" "PAUSE" [NotInPipeline]: ReadOnly, Keyless(AllPrimaries), AllSucceeded;
    ClientReply => "CLIENT" "REPLY" [NotInPipeline, InvalidatesCache]: ReadOnly, Keyless(Random);
    ClientSetinfo => "CLIENT" "SETINFO" [NotInPipeline]: ReadOnly, Keyless(AllNodes), AllSucceeded;
    ClientSetname => "CLIENT" "SETNAME" [NotInPipeline]: ReadOnly, Keyless(AllNodes), AllSucceeded;
    ClientTracking => "CLIENT" "TRACKING" [NotInPipeline, InvalidatesCache]: ReadOnly, Keyless(Random);
    ClientTrackinginfo => "CLIENT" "TRACKINGINFO" [NotInPipeline]: ReadOnly, Keyless(Random);
    ClientUnblock => "CLIENT" "UNBLOCK" [NotInPipeline]: ReadOnly, Keyless(Random);
    ClientUnpause => "CLIENT" "UNPAUSE" [NotInPipeline]: ReadOnly, Keyless(AllPrimaries), AllSucceeded;
    ClusterAddslots => "CLUSTER" "ADDSLOTS": Write, Keyless(SlotArg);
    ClusterAddslotsrange => "CLUSTER" "ADDSLOTSRANGE": Write, Keyless(Random);
    ClusterBumpepoch => "CLUSTER" "BUMPEPOCH": Write, Keyless(Random);
    ClusterCountFailureReports => "CLUSTER" "COUNT-FAILURE-REPORTS": ReadOnly, Keyless(Random);
    ClusterCountkeysinslot => "CLUSTER" "COUNTKEYSINSLOT": ReadOnly, Keyless(SlotArg);
    ClusterDelslots => "CLUSTER" "DELSLOTS": Write, Keyless(SlotArg);
    ClusterDelslotsrange => "CLUSTER" "DELSLOTSRANGE": Write, Keyless(SlotArg);
    ClusterFailover => "CLUSTER" "FAILOVER": ReadOnly, Keyless(Random);
    ClusterFlushslots => "CLUSTER" "FLUSHSLOTS": Write, Keyless(Random);
    ClusterForget => "CLUSTER" "FORGET": Write, Keyless(Random);
    ClusterGetkeysinslot => "CLUSTER" "GETKEYSINSLOT": ReadOnly, Keyless(SlotArg);
    ClusterHelp => "CLUSTER" "HELP": ReadOnly, Keyless(Random);
    ClusterInfo => "CLUSTER" "INFO": ReadOnly, Keyless(Random);
    ClusterKeyslot => "CLUSTER" "KEYSLOT": ReadOnly, Keyless(Random);
    ClusterLinks => "CLUSTER" "LINKS": ReadOnly, Keyless(Random);
    ClusterMeet => "CLUSTER" "MEET": Write, Keyless(Random);
    ClusterMyid => "CLUSTER" "MYID": ReadOnly, Keyless(Random);
    ClusterMyshardid => "CLUSTER" "MYSHARDID": ReadOnly, Keyless(Random);
    ClusterNodes => "CLUSTER" "NODES": ReadOnly, Keyless(Random);
    ClusterReplicas => "CLUSTER" "REPLICAS": Write, Keyless(Random);
    ClusterReplicate => "CLUSTER" "REPLICATE": ReadOnly, Keyless(Random);
    ClusterReset => "CLUSTER" "RESET": Write, Keyless(Random);
    ClusterSaveconfig => "CLUSTER" "SAVECONFIG": ReadOnly, Keyless(Random);
    ClusterSetConfigEpoch => "CLUSTER" "SET-CONFIG-EPOCH": Write, Keyless(Random);
    ClusterSetslot => "CLUSTER" "SETSLOT": Write, Keyless(SlotArg);
    ClusterShards => "CLUSTER" "SHARDS": ReadOnly, Keyless(Random);
    ClusterSlaves => "CLUSTER" "SLAVES": Write, Keyless(Random);
    ClusterSlots => "CLUSTER" "SLOTS": ReadOnly, Keyless(Random);
    Command => "COMMAND": Write, Keyless(Random);
    CommandCount => "COMMAND" "COUNT": ReadOnly, Keyless(Random);
    CommandDocs => "COMMAND" "DOCS": ReadOnly, Keyless(Random);
    CommandGetkeys => "COMMAND" "GETKEYS": ReadOnly, Keyless(Random);
    CommandGetkeysandflags => "COMMAND" "GETKEYSANDFLAGS": ReadOnly, Keyless(Random);
    CommandHelp => "COMMAND" "HELP": ReadOnly, Keyless(Random);
    CommandInfo => "COMMAND" "INFO": ReadOnly, Keyless(Random);
    CommandList => "COMMAND" "LIST": ReadOnly, Keyless(Random);
    ConfigGet => "CONFIG" "GET" [NotInPipeline]: ReadOnly, Keyless(Random);
    ConfigHelp => "CONFIG" "HELP" [NotInPipeline]: ReadOnly, Keyless(Random);
    ConfigResetstat => "CONFIG" "RESETSTAT" [NotInPipeline]: ReadOnly, Keyless(AllNodes), AllSucceeded;
    ConfigRewrite => "CONFIG" "REWRITE" [NotInPipeline]: ReadOnly, Keyless(AllNodes), AllSucceeded;
    ConfigSet => "CONFIG" "SET" [NotInPipeline]: ReadOnly, Keyless(AllNodes), AllSucceeded;
    Copy => "COPY": Write, FirstTwo;
    Dbsize => "DBSIZE" [NotInPipeline]: ReadOnly, Keyless(AllPrimaries), Aggregate(AggregateOp::Sum);
    Debug => "DEBUG": Write, Keyless(AllPrimaries);
    Decr => "DECR": Write, First;
    Decrby => "DECRBY": Write, First;
    Del => "DEL": Write, AllFrom(1), Aggregate(AggregateOp::Sum);
    Delex => "DELEX": Write, First;
    Digest => "DIGEST": ReadOnly, First;
    Discard => "DISCARD": Write, Keyless(Random);
    Dump => "DUMP": Cached, First;
    Echo => "ECHO" [NotInPipeline]: ReadOnly, Keyless(Random);
    Eval => "EVAL": Write, AfterKeyCount(2);
    Evalsha => "EVALSHA": Write, AfterKeyCount(2);
    EvalshaRo => "EVALSHA_RO": ReadOnly, AfterKeyCount(2);
    EvalRo => "EVAL_RO": ReadOnly, AfterKeyCount(2);
    Exec => "EXEC": Write, Keyless(Random);
    Exists => "EXISTS": Cached, AllFrom(1), Aggregate(AggregateOp::Sum);
    Expire => "EXPIRE": Write, First;
    Expireat => "EXPIREAT": Write, First;
    Expiretime => "EXPIRETIME": ReadOnly, First;
    Failover => "FAILOVER": Write, Keyless(Random);
    Fcall => "FCALL": Write, AfterKeyCount(2);
    FcallRo => "FCALL_RO": ReadOnly, AfterKeyCount(2);
    Flushall => "FLUSHALL" [NotInPipeline, InvalidatesCache]: Write, Keyless(AllPrimaries), AllSucceeded;
    Flushdb => "FLUSHDB" [NotInPipeline, InvalidatesCache]: Write, Keyless(AllPrimaries), AllSucceeded;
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
    FtInfo => "FT.INFO": ReadOnly, Keyless(Random);
    FtProfile => "FT.PROFILE": ReadOnly, Keyless(PinnedByFirstArgument);
    FtSearch => "FT.SEARCH": ReadOnly, Keyless(PinnedByFirstArgument);
    FtSynupdate => "FT.SYNUPDATE": Write, Keyless(RandomPrimary);
    FtAliasList => "FT._ALIASLIST": ReadOnly, Keyless(Random);
    FtList => "FT._LIST": ReadOnly, Keyless(Random);
    FunctionDelete => "FUNCTION" "DELETE": Write, Keyless(AllPrimaries), AllSucceeded;
    FunctionDump => "FUNCTION" "DUMP": ReadOnly, Keyless(Random);
    FunctionFlush => "FUNCTION" "FLUSH": Write, Keyless(AllPrimaries), AllSucceeded;
    FunctionHelp => "FUNCTION" "HELP": ReadOnly, Keyless(Random);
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
    Hello => "HELLO" [InvalidatesCache]: ReadOnly, Keyless(Random);
    Hexists => "HEXISTS": Cached, First;
    Hexpire => "HEXPIRE": Write, First;
    Hexpireat => "HEXPIREAT": Write, First;
    Hexpiretime => "HEXPIRETIME": ReadOnly, First;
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
    Hotkeys => "HOTKEYS": Write, Keyless(Random);
    Hpersist => "HPERSIST": Write, First;
    Hpexpire => "HPEXPIRE": Write, First;
    Hpexpireat => "HPEXPIREAT": Write, First;
    Hpexpiretime => "HPEXPIRETIME": ReadOnly, First;
    Hpttl => "HPTTL": ReadOnly, First;
    Hrandfield => "HRANDFIELD": ReadOnly, First;
    Hscan => "HSCAN": ReadOnly, First;
    Hset => "HSET": Write, First;
    Hsetex => "HSETEX": Write, First;
    Hsetnx => "HSETNX": Write, First;
    Hstrlen => "HSTRLEN": Cached, First;
    Httl => "HTTL": ReadOnly, First;
    Hvals => "HVALS": Cached, First;
    Incr => "INCR": Write, First;
    Incrby => "INCRBY": Write, First;
    Incrbyfloat => "INCRBYFLOAT": Write, First;
    Increx => "INCREX": Write, First;
    Info => "INFO" [NotInPipeline]: ReadOnly, Keyless(AllPrimaries), Special;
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
    Keys => "KEYS" [NotInPipeline]: ReadOnly, Keyless(AllPrimaries), CombineArrays;
    Lastsave => "LASTSAVE" [NotInPipeline]: ReadOnly, Keyless(Random);
    LatencyDoctor => "LATENCY" "DOCTOR": ReadOnly, Keyless(AllPrimaries), Special;
    LatencyGraph => "LATENCY" "GRAPH": ReadOnly, Keyless(AllPrimaries), Special;
    LatencyHelp => "LATENCY" "HELP": ReadOnly, Keyless(Random);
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
    MemoryHelp => "MEMORY" "HELP": ReadOnly, Keyless(Random);
    MemoryMallocStats => "MEMORY" "MALLOC-STATS": ReadOnly, Keyless(AllPrimaries), Special;
    MemoryPurge => "MEMORY" "PURGE": ReadOnly, Keyless(AllPrimaries), AllSucceeded;
    MemoryStats => "MEMORY" "STATS": ReadOnly, Keyless(AllPrimaries), Special;
    MemoryUsage => "MEMORY" "USAGE": ReadOnly, At(2);
    Mget => "MGET" [NotInPipeline]: CachedPerKey(KnownCommand::Get), AllFrom(1), CombineArrays;
    Migrate => "MIGRATE": Write, At(3);
    ModuleHelp => "MODULE" "HELP": ReadOnly, Keyless(Random);
    ModuleList => "MODULE" "LIST": ReadOnly, Keyless(Random);
    ModuleLoad => "MODULE" "LOAD": ReadOnly, Keyless(Random);
    ModuleLoadex => "MODULE" "LOADEX": ReadOnly, Keyless(Random);
    ModuleUnload => "MODULE" "UNLOAD": ReadOnly, Keyless(Random);
    Monitor => "MONITOR": Write, Keyless(Random);
    Move => "MOVE" [NotInPipeline]: Write, First;
    Mset => "MSET" [NotInPipeline]: Write, Pairs, AllSucceeded;
    Msetex => "MSETEX" [NotInPipeline]: Write, PairsAfterKeyCount(1);
    Msetnx => "MSETNX" [NotInPipeline]: Write, Pairs;
    Multi => "MULTI": Write, Keyless(Random);
    ObjectEncoding => "OBJECT" "ENCODING": ReadOnly, At(2);
    ObjectFreq => "OBJECT" "FREQ": ReadOnly, At(2);
    ObjectHelp => "OBJECT" "HELP": ReadOnly, Keyless(Random);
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
    Pfselftest => "PFSELFTEST": Write, Keyless(Random);
    Ping => "PING" [NotInPipeline]: ReadOnly, Keyless(AllPrimaries), AllSucceeded;
    Psetex => "PSETEX": Write, First;
    Psubscribe => "PSUBSCRIBE": Write, Keyless(PinnedByFirstArgument);
    Psync => "PSYNC": Write, Keyless(Random);
    Pttl => "PTTL": ReadOnly, First;
    Publish => "PUBLISH" [NotInPipeline]: ReadOnly, First;
    PubsubChannels => "PUBSUB" "CHANNELS": ReadOnly, Keyless(AllNodes), CombineArrays;
    PubsubHelp => "PUBSUB" "HELP": ReadOnly, Keyless(Random);
    PubsubNumpat => "PUBSUB" "NUMPAT": ReadOnly, Keyless(AllNodes), Aggregate(AggregateOp::Sum);
    PubsubNumsub => "PUBSUB" "NUMSUB": ReadOnly, Keyless(AllNodes), CombineMaps;
    PubsubShardchannels => "PUBSUB" "SHARDCHANNELS": ReadOnly, Keyless(AllNodes), CombineArrays;
    PubsubShardnumsub => "PUBSUB" "SHARDNUMSUB": ReadOnly, Keyless(AllNodes), CombineMaps;
    Punsubscribe => "PUNSUBSCRIBE": Write, Keyless(PinnedByFirstArgument);
    Quit => "QUIT": Write, Keyless(Random);
    Randomkey => "RANDOMKEY" [NotInPipeline]: ReadOnly, Keyless(AllPrimaries), FirstSucceededNonEmptyOrAllEmpty;
    Readonly => "READONLY": Write, Keyless(Random);
    Readwrite => "READWRITE": Write, Keyless(Random);
    Rename => "RENAME" [NotInPipeline]: Write, FirstTwo;
    Renamenx => "RENAMENX" [NotInPipeline]: Write, FirstTwo;
    Replconf => "REPLCONF": Write, Keyless(Random);
    Replicaof => "REPLICAOF": ReadOnly, Keyless(Undefined);
    Reset => "RESET" [InvalidatesCache]: ReadOnly, Keyless(AllNodes), AllSucceeded;
    Restore => "RESTORE": Write, First;
    RestoreAsking => "RESTORE-ASKING": Write, First;
    Role => "ROLE": ReadOnly, Keyless(Random);
    Rpop => "RPOP": Write, First;
    Rpoplpush => "RPOPLPUSH" [NotInPipeline]: Write, FirstTwo;
    Rpush => "RPUSH": Write, First;
    Rpushx => "RPUSHX": Write, First;
    Sadd => "SADD": Write, First;
    Save => "SAVE" [NotInPipeline]: ReadOnly, Keyless(AllPrimaries), AllSucceeded;
    Scan => "SCAN" [NotInPipeline]: ReadOnly, Keyless(Undefined);
    Scard => "SCARD": Cached, First;
    ScriptDebug => "SCRIPT" "DEBUG" [NotInPipeline]: ReadOnly, Keyless(Random);
    ScriptExists => "SCRIPT" "EXISTS" [NotInPipeline]: ReadOnly, Keyless(AllPrimaries), AggregateLogical(LogicalAggregateOp::And);
    ScriptFlush => "SCRIPT" "FLUSH" [NotInPipeline]: ReadOnly, Keyless(AllNodes), AllSucceeded;
    ScriptHelp => "SCRIPT" "HELP" [NotInPipeline]: Write, Keyless(Random);
    ScriptKill => "SCRIPT" "KILL" [NotInPipeline]: ReadOnly, Keyless(AllNodes), OneSucceeded;
    ScriptLoad => "SCRIPT" "LOAD" [NotInPipeline]: ReadOnly, Keyless(AllNodes), AllSucceeded;
    ScriptShow => "SCRIPT" "SHOW" [NotInPipeline]: ReadOnly, Keyless(Random);
    Sdiff => "SDIFF" [NotInPipeline]: Cached, AllFrom(1);
    Sdiffstore => "SDIFFSTORE" [NotInPipeline]: Write, AllFrom(1);
    Select => "SELECT" [InvalidatesCache]: ReadOnly, Keyless(AllNodes), AllSucceeded;
    SentinelGetMasterAddrByName => "SENTINEL" "GET-MASTER-ADDR-BY-NAME" [NotInPipeline]: Write, Keyless(Random);
    SentinelMaster => "SENTINEL" "MASTER" [NotInPipeline]: Write, Keyless(Random);
    SentinelMasters => "SENTINEL" "MASTERS" [NotInPipeline]: Write, Keyless(Random);
    SentinelMonitor => "SENTINEL" "MONITOR" [NotInPipeline]: Write, Keyless(Random);
    SentinelRemove => "SENTINEL" "REMOVE" [NotInPipeline]: Write, Keyless(Random);
    SentinelSentinels => "SENTINEL" "SENTINELS" [NotInPipeline]: Write, Keyless(Random);
    SentinelSet => "SENTINEL" "SET" [NotInPipeline]: Write, Keyless(Random);
    SentinelSlaves => "SENTINEL" "SLAVES" [NotInPipeline]: Write, Keyless(Random);
    Set => "SET": Write, First;
    Setbit => "SETBIT": Write, First;
    Setex => "SETEX": Write, First;
    Setnx => "SETNX": Write, First;
    Setrange => "SETRANGE": Write, First;
    Shutdown => "SHUTDOWN" [NotInPipeline]: ReadOnly, Keyless(Undefined);
    Sinter => "SINTER" [NotInPipeline]: Cached, AllFrom(1);
    Sintercard => "SINTERCARD": Cached, AfterKeyCount(1);
    Sinterstore => "SINTERSTORE" [NotInPipeline]: Write, AllFrom(1);
    Sismember => "SISMEMBER": Cached, First;
    Slaveof => "SLAVEOF" [NotInPipeline]: Write, Keyless(Undefined);
    SlowlogGet => "SLOWLOG" "GET" [NotInPipeline]: ReadOnly, Keyless(AllNodes), CombineArrays;
    SlowlogHelp => "SLOWLOG" "HELP" [NotInPipeline]: ReadOnly, Keyless(Random);
    SlowlogLen => "SLOWLOG" "LEN" [NotInPipeline]: ReadOnly, Keyless(AllNodes), Aggregate(AggregateOp::Sum);
    SlowlogReset => "SLOWLOG" "RESET" [NotInPipeline]: ReadOnly, Keyless(AllNodes), AllSucceeded;
    Smembers => "SMEMBERS": Cached, First;
    Smismember => "SMISMEMBER": Cached, First;
    Smove => "SMOVE" [NotInPipeline]: Write, FirstTwo;
    Sort => "SORT" [NotInPipeline]: Write, First;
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
    Sunion => "SUNION" [NotInPipeline]: Cached, AllFrom(1);
    Sunionstore => "SUNIONSTORE" [NotInPipeline]: Write, AllFrom(1);
    Sunsubscribe => "SUNSUBSCRIBE": ReadOnly, AllFrom(1);
    Swapdb => "SWAPDB" [InvalidatesCache]: Write, Keyless(Random);
    Sync => "SYNC": Write, Keyless(Random);
    Tfcall => "TFCALL": Write, Keyless(Random);
    Tfcallasync => "TFCALLASYNC": Write, Keyless(Random);
    TfunctionDelete => "TFUNCTION" "DELETE": Write, Keyless(Random);
    TfunctionList => "TFUNCTION" "LIST": Write, Keyless(Random);
    TfunctionLoad => "TFUNCTION" "LOAD": Write, Keyless(Random);
    Time => "TIME" [NotInPipeline]: ReadOnly, Keyless(Random);
    Touch => "TOUCH": ReadOnly, AllFrom(1), Aggregate(AggregateOp::Sum);
    Ttl => "TTL": ReadOnly, First;
    Type => "TYPE": Cached, First;
    Unlink => "UNLINK": Write, AllFrom(1), Aggregate(AggregateOp::Sum);
    Unsubscribe => "UNSUBSCRIBE": ReadOnly, AllFrom(1);
    Unwatch => "UNWATCH": Write, Keyless(AllPrimaries), AllSucceeded;
    Vadd => "VADD": Write, First;
    Vcard => "VCARD": ReadOnly, First;
    Vdim => "VDIM": ReadOnly, First;
    Vemb => "VEMB": ReadOnly, First;
    Vgetattr => "VGETATTR": ReadOnly, First;
    Vinfo => "VINFO": ReadOnly, First;
    Vlinks => "VLINKS": ReadOnly, First;
    Vrandmember => "VRANDMEMBER": ReadOnly, First;
    Vrem => "VREM": Write, First;
    Vsetattr => "VSETATTR": Write, First;
    Vsim => "VSIM": ReadOnly, First;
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
    XgroupHelp => "XGROUP" "HELP": Write, Keyless(Random);
    XgroupSetid => "XGROUP" "SETID": Write, At(2);
    XinfoConsumers => "XINFO" "CONSUMERS": ReadOnly, At(2);
    XinfoGroups => "XINFO" "GROUPS": ReadOnly, At(2);
    XinfoHelp => "XINFO" "HELP": ReadOnly, Keyless(Random);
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
    pub(crate) const fn name_parts(self) -> (&'static str, Option<&'static str>) {
        let spec = self.spec();
        (spec.name, spec.sub_command)
    }

    /// Returns how many arguments the command's name takes, and their total length.
    pub(crate) const fn name_size(self) -> (usize, usize) {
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
    pub(crate) const fn key_positions(self) -> KeyPositions {
        self.spec().key_positions
    }

    /// Returns whether this command only reads data, and how its response is cached.
    pub(crate) const fn access(self) -> Access {
        self.spec().access
    }
}

#[cfg(feature = "cluster")]
impl KnownCommand {
    /// Returns `true` if this command only reads data.
    pub(crate) const fn is_readonly(self) -> bool {
        !matches!(self.access(), Access::Write)
    }

    /// Returns how this command's responses are combined when it is sent to several nodes.
    pub(crate) const fn response_policy(self) -> Option<ResponsePolicy> {
        self.spec().response_policy
    }

    /// Returns `true` if this command is split into one command per slot of its keys when they
    /// are in different slots, and the responses of these commands are combined.
    ///
    /// These are the commands with keys that have a response policy, and their key positions must
    /// have a [`KeyPositions::multi_slot_pattern`].
    pub(crate) const fn is_split_across_slots(self) -> bool {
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

    #[cfg(feature = "cache-aio")]
    #[test]
    fn cache_invalidating_commands_are_declared_in_the_table() {
        for command in [
            KnownCommand::Auth,
            KnownCommand::ClientReply,
            KnownCommand::ClientTracking,
            KnownCommand::Flushall,
            KnownCommand::Flushdb,
            KnownCommand::Hello,
            KnownCommand::Reset,
            KnownCommand::Select,
            KnownCommand::Swapdb,
        ] {
            assert!(command.invalidates_cache(), "{command:?}");
        }
        // Only the sub-commands that change the connection context invalidate the cache,
        // not every two-part command, and ordinary writes rely on server invalidations.
        // CLIENT CACHING only decides whether the next command is tracked, so it does not
        // invalidate replies that are already cached either.
        for command in [
            KnownCommand::ClientCaching,
            KnownCommand::ClientGetname,
            KnownCommand::ClientTrackinginfo,
            KnownCommand::Get,
            KnownCommand::Set,
        ] {
            assert!(!command.invalidates_cache(), "{command:?}");
        }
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
