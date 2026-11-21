//! Where the keys of each command are.

#[cfg(feature = "cluster")]
use crate::cluster_handling::routing::MultiSlotArgPattern;

/// Where a command's keys are among its arguments, or how a command without keys is routed in a
/// cluster.
///
/// Indices count from the first word of the command's name, as in the key specifications of
/// `COMMAND INFO`: index `1` is the argument after a one-word name, and for a command with a
/// sub-command (`MEMORY USAGE key`) the sub-command is argument `1` and the first argument after
/// the name is argument `2`.
///
/// Cluster routing derives where a command goes from it. Client-side caching stores a response
/// under the command's first argument, and only uses it to tell whether a multi-key command ends
/// with a path. Whether a command with keys is split between the slots of its keys is a routing
/// property, see
/// [`super::KnownCommand::is_split_across_slots`].
///
/// The layouts follow the commands' key specifications. Where a layout can't be described by
/// position, the variant that covers the keys that can is used, and the command is listed on the
/// variant.
///
/// Pub/sub channels are described as keys on purpose, so that they are routed by their slot
/// like keys are, although the server only has key specifications for the sharded commands
/// (`SPUBLISH`, `SSUBSCRIBE`, `SUNSUBSCRIBE`). The patterns of `PSUBSCRIBE` match channels of all
/// slots, so they aren't.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum KeyPositions {
    /// The command has no keys, and is routed as described.
    Keyless(Keyless),
    /// A key at index 1: `GET key`.
    ///
    /// Also used for the commands whose first key can be followed by keys that are introduced by
    /// a keyword, or that are found only by parsing the options: `SORT key [STORE destination]`,
    /// `GEORADIUS key ... [STORE destination]`. Only the first key is described for them.
    First,
    /// Keys at indices 1 and 2: `RENAME key newkey`.
    FirstTwo,
    /// A key at the given index, which is at least 2: `MEMORY USAGE key`,
    /// `MIGRATE host port key ...`.
    ///
    /// `MIGRATE host port "" db timeout KEYS key [key ...]` has its keys after the `KEYS`
    /// keyword, which isn't described.
    At(usize),
    /// Every argument from the given index on is a key: `DEL key [key ...]`,
    /// `BITOP AND destination key [key ...]`.
    AllFrom(usize),
    /// Every argument after the name is a key except for the last one:
    /// `BLPOP key [key ...] timeout`, `JSON.MGET key [key ...] path`.
    AllExceptLast,
    /// The arguments after the name are key-value pairs: `MSET key value [key value ...]`.
    Pairs,
    /// The arguments after the name are keys, each followed by two arguments:
    /// `JSON.MSET key path value [key path value ...]`.
    Triples,
    /// A key at index 1, followed by the number of keys at the given index, and then by these
    /// keys: `ZUNIONSTORE destination numkeys key [key ...]`.
    FirstAndAfterKeyCount(usize),
    /// The argument at the given index is the number of keys, which follow it:
    /// `ZUNION numkeys key [key ...]`.
    AfterKeyCount(usize),
    /// Like [`Self::AfterKeyCount`], but every key is followed by a value:
    /// `MSETEX numkeys key value [key value ...]`.
    PairsAfterKeyCount(usize),
    /// The keys are the first half of the arguments after the `STREAMS` argument, which are
    /// followed by their IDs: `XREAD STREAMS key [key ...] id [id ...]`.
    AfterStreams,
}

/// How a command without keys is routed in a cluster.
// Without cluster support, only the key positions of the commands are used.
#[cfg_attr(not(feature = "cluster"), allow(dead_code))]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Keyless {
    /// To every node.
    ///
    /// Also for `PUBSUB NUMSUB` and `PUBSUB SHARDNUMSUB`, although they take channels, which are
    /// keys elsewhere: each node counts its own subscribers, and the responses are merged.
    AllNodes,
    /// To every primary.
    AllPrimaries,
    /// To a random node.
    ///
    /// Also for `TFCALL` and `TFCALLASYNC`, which have keys after their number of keys. They are
    /// described as keyless because the keys are only used for routing, which sends these commands
    /// to a random node, and they are neither read-only nor cacheable.
    Random,
    /// To a random primary: the search commands that write (`FT.CREATE`, `FT.ALTER`, ...), which a
    /// replica rejects with a `READONLY` error.
    RandomPrimary,
    /// To the primary of the slot given in the command's second argument.
    SlotArg,
    /// To the node of the slot of the command's first argument, which isn't a key, so that
    /// requests with the same first argument reach the same node: the pattern subscriptions of a
    /// connection (`PSUBSCRIBE`, `PUNSUBSCRIBE`) have to land on one deterministic node, and the
    /// search commands (`FT.SEARCH`, ...) are sent to the node of their index name.
    PinnedByFirstArgument,
    /// To the node of the slot of the command's first argument, if it has one, which isn't a
    /// key. This is how the command was routed before its key layout was described.
    // TODO: remove, the commands should go to a random node.
    HashFirstArgument,
    /// The command can't be routed automatically.
    Undefined,
}

#[cfg(feature = "cluster")]
impl KeyPositions {
    /// How the arguments of a command that is split between slots are laid out, if it can be.
    pub(crate) fn multi_slot_pattern(self) -> Option<MultiSlotArgPattern> {
        match self {
            Self::AllFrom(1) => Some(MultiSlotArgPattern::KeysOnly),
            Self::Pairs => Some(MultiSlotArgPattern::KeyValuePairs),
            Self::AllExceptLast => Some(MultiSlotArgPattern::KeysAndLastArg),
            Self::Triples => Some(MultiSlotArgPattern::KeyWithTwoArgTriples),
            Self::Keyless(_)
            | Self::First
            | Self::FirstTwo
            | Self::At(_)
            | Self::AllFrom(_)
            | Self::FirstAndAfterKeyCount(_)
            | Self::AfterKeyCount(_)
            | Self::PairsAfterKeyCount(_)
            | Self::AfterStreams => None,
        }
    }
}
