use rand::RngExt;

use super::NodeAddress;
use crate::cluster_handling::slot_map::SLOT_SIZE;
use crate::cmd::{Arg, Cmd, CmdRef};
use crate::known_commands::{KeyPositions, Keyless, KnownCommand};
use crate::types::Value;
use crate::{ErrorKind, RedisError, RedisResult};
use std::borrow::Cow;
use std::cmp::min;
use std::collections::HashMap;

#[derive(Clone, PartialEq, Debug)]
pub(crate) enum Redirect {
    Moved(NodeAddress),
    Ask(NodeAddress),
}

/// Logical bitwise aggregating operators.
#[derive(Debug, Clone, Copy, PartialEq)]
#[non_exhaustive]
pub enum LogicalAggregateOp {
    /// Aggregate by bitwise &&
    And,
    // Or, omitted due to dead code warnings. ATM this value isn't constructed anywhere
}

/// Numerical aggregating operators.
#[derive(Debug, Clone, Copy, PartialEq)]
#[non_exhaustive]
pub enum AggregateOp {
    /// Choose minimal value
    Min,
    /// Sum all values
    Sum,
    // Max, omitted due to dead code warnings. ATM this value isn't constructed anywhere
}

/// Array aggregating operators for element-wise operations.
#[derive(Debug, Clone, Copy, PartialEq)]
#[non_exhaustive]
pub enum ArrayAggregateOp {
    /// Choose minimal value for each array element
    Min,
}

/// Policy defining how to combine multiple responses into one.
///
/// Except with [`ResponsePolicy::Special`], a node that replies with an error fails its part of
/// the request, like a node that couldn't be reached. An error from a request that was sent to
/// several nodes might still mean that the request succeeded on some of them.
#[derive(Debug, Clone, Copy, PartialEq)]
#[non_exhaustive]
pub enum ResponsePolicy {
    /// Wait for one request to succeed and return its results. Return error if all requests fail.
    OneSucceeded,
    /// Returns the first succeeded non-empty result; if all results are empty, returns `Nil`; otherwise, returns the last received error.
    FirstSucceededNonEmptyOrAllEmpty,
    /// Waits for all the requests, and returns one of the successes if they all succeeded, or one of the errors otherwise.
    AllSucceeded,
    /// Aggregate success results according to a logical bitwise operator. Return error on any failed request or on a response that doesn't conform to 0 or 1.
    AggregateLogical(LogicalAggregateOp),
    /// Aggregate success results according to a numeric operator. Return error on any failed request or on a response that isn't an integer.
    Aggregate(AggregateOp),
    /// Aggregate array responses element-wise according to a numeric operator. Return error on any failed request or on a response that isn't an array of integers.
    AggregateArray(ArrayAggregateOp),
    /// Aggregate array responses into a single array. Return error on any failed request or on a response that isn't an array.
    CombineArrays,
    /// Handling is not defined by the Redis standard. Returns a map from each node's address to its reply.
    Special,
    /// Combines multiple map responses into a single map.
    CombineMaps,
}

/// Defines whether a request should be routed to a single node, or multiple ones.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum RoutingInfo {
    /// Route to single node
    SingleNode(SingleNodeRoutingInfo),
    /// Route to multiple nodes. Without a response policy, the replies are combined as with [`ResponsePolicy::Special`].
    MultiNode((MultipleNodeRoutingInfo, Option<ResponsePolicy>)),
}

/// Defines which single node should receive a request.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum SingleNodeRoutingInfo {
    /// Route to any node at random
    Random,
    /// Route to any *primary* node
    RandomPrimary,
    /// Route to the node that matches the [Route]
    SpecificNode(Route),
    /// Route to the node with the given address.
    ByAddress {
        /// DNS hostname of the node
        host: String,
        /// port of the node
        port: u16,
    },
}

impl From<Option<Route>> for SingleNodeRoutingInfo {
    fn from(value: Option<Route>) -> Self {
        value
            .map(SingleNodeRoutingInfo::SpecificNode)
            .unwrap_or(Self::Random)
    }
}

/// Defines which collection of nodes should receive a request
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum MultipleNodeRoutingInfo {
    /// Route to all nodes in the clusters
    AllNodes,
    /// Route to all primaries in the cluster
    AllMasters,
    /// Routes the request to multiple slots.
    /// This variant contains instructions for splitting a multi-slot command (e.g., MGET, MSET) into sub-commands.
    /// Each tuple consists of a `Route` representing the target node for the subcommand,
    /// and a vector of argument indices from the original command that should be copied to each subcommand.
    /// The `MultiSlotArgPattern` specifies the pattern of the command’s arguments, indicating how they are organized
    /// (e.g., only keys, key-value pairs, etc).
    MultiSlot((Vec<(Route, Vec<usize>)>, MultiSlotArgPattern)),
}

/// Takes a routable and an iterator of indices, which is assued to be created from`MultipleNodeRoutingInfo::MultiSlot`,
/// and returns a command with the arguments matching the indices.
pub(crate) fn command_for_multi_slot_indices<'a, 'b>(
    original_cmd: &'a impl Routable,
    indices: impl Iterator<Item = &'b usize> + 'a,
) -> Cmd
where
    'b: 'a,
{
    let mut new_cmd = Cmd::new();
    let command_length = 1; // TODO - the +1 should change if we have multi-slot commands with 2 command words.
    new_cmd.arg(original_cmd.arg_idx(0));
    for index in indices {
        new_cmd.arg(original_cmd.arg_idx(index + command_length));
    }
    new_cmd
}

/// Aggreagte numeric responses.
pub(crate) fn aggregate(values: Vec<Value>, op: AggregateOp) -> RedisResult<Value> {
    let initial_value = match op {
        AggregateOp::Min => i64::MAX,
        AggregateOp::Sum => 0,
    };
    let result = values.into_iter().try_fold(initial_value, |acc, curr| {
        let int = match curr {
            Value::Int(int) => int,
            _ => {
                return RedisResult::Err(
                    (
                        ErrorKind::UnexpectedReturnType,
                        "expected array of integers as response",
                    )
                        .into(),
                );
            }
        };
        let acc = match op {
            AggregateOp::Min => min(acc, int),
            AggregateOp::Sum => acc + int,
        };
        Ok(acc)
    })?;
    Ok(Value::Int(result))
}

/// Aggreagte numeric responses by a boolean operator.
pub(crate) fn logical_aggregate(values: Vec<Value>, op: LogicalAggregateOp) -> RedisResult<Value> {
    let initial_value = match op {
        LogicalAggregateOp::And => true,
    };
    let results = values.into_iter().try_fold(Vec::new(), |acc, curr| {
        let values = match curr {
            Value::Array(values) => values,
            _ => {
                return RedisResult::Err(
                    (
                        ErrorKind::UnexpectedReturnType,
                        "expected array of integers as response",
                    )
                        .into(),
                );
            }
        };
        let mut acc = if acc.is_empty() {
            vec![initial_value; values.len()]
        } else {
            if values.len() != acc.len() {
                return Err((
                    ErrorKind::UnexpectedReturnType,
                    "expected all shards to return the same number of results",
                )
                    .into());
            }
            acc
        };
        for (index, value) in values.into_iter().enumerate() {
            let int = match value {
                Value::Int(int) => int,
                _ => {
                    return Err((
                        ErrorKind::UnexpectedReturnType,
                        "expected array of integers as response",
                    )
                        .into());
                }
            };
            acc[index] = match op {
                LogicalAggregateOp::And => acc[index] && (int > 0),
            };
        }
        Ok(acc)
    })?;
    Ok(Value::Array(
        results
            .into_iter()
            .map(|result| Value::Int(result as i64))
            .collect(),
    ))
}

/// Aggregate array responses element-wise according to a numeric operator.
pub(crate) fn aggregate_array(values: Vec<Value>, op: ArrayAggregateOp) -> RedisResult<Value> {
    let initial_value = match op {
        ArrayAggregateOp::Min => i64::MAX,
    };
    let results = values.into_iter().try_fold(Vec::new(), |acc, curr| {
        let values = match curr {
            Value::Array(values) => values,
            _ => {
                return RedisResult::Err(
                    (
                        ErrorKind::UnexpectedReturnType,
                        "expected array of integers as response",
                    )
                        .into(),
                );
            }
        };
        let mut acc = if acc.is_empty() {
            vec![initial_value; values.len()]
        } else {
            if values.len() != acc.len() {
                return Err((
                    ErrorKind::UnexpectedReturnType,
                    "expected all shards to return the same number of results",
                )
                    .into());
            }
            acc
        };
        for (index, value) in values.into_iter().enumerate() {
            let int = match value {
                Value::Int(int) => int,
                _ => {
                    return Err((
                        ErrorKind::UnexpectedReturnType,
                        "expected array of integers as response",
                    )
                        .into());
                }
            };
            acc[index] = match op {
                ArrayAggregateOp::Min => min(acc[index], int),
            };
        }
        Ok(acc)
    })?;
    Ok(Value::Array(results.into_iter().map(Value::Int).collect()))
}

/// Aggregate array responses into a single map.
pub(crate) fn combine_map_results(values: Vec<Value>) -> RedisResult<Value> {
    let mut map: HashMap<Vec<u8>, i64> = HashMap::new();

    for value in values {
        match value {
            Value::Array(elements) => {
                let mut iter = elements.into_iter();

                while let Some(key) = iter.next() {
                    if let Value::BulkString(key_bytes) = key {
                        if let Some(Value::Int(value)) = iter.next() {
                            *map.entry(key_bytes).or_insert(0) += value;
                        } else {
                            return Err((
                                ErrorKind::UnexpectedReturnType,
                                "expected integer value",
                            )
                                .into());
                        }
                    } else {
                        return Err((ErrorKind::UnexpectedReturnType, "expected string key").into());
                    }
                }
            }
            _ => {
                return Err((
                    ErrorKind::UnexpectedReturnType,
                    "expected array of values as response",
                )
                    .into());
            }
        }
    }

    let result_vec: Vec<(Value, Value)> = map
        .into_iter()
        .map(|(k, v)| (Value::BulkString(k), Value::Int(v)))
        .collect();

    Ok(Value::Map(result_vec))
}

/// Aggregate array responses into a single array.
pub(crate) fn combine_array_results(values: Vec<Value>) -> RedisResult<Value> {
    let mut results = Vec::new();

    for value in values {
        match value {
            Value::Array(values) => results.extend(values),
            _ => {
                return Err((
                    ErrorKind::UnexpectedReturnType,
                    "expected array of values as response",
                )
                    .into());
            }
        }
    }

    Ok(Value::Array(results))
}

// An iterator that yields `Cow<[usize]>` representing grouped result indices according to a specified argument pattern.
// This type is used to combine multi-slot array responses.
type MultiSlotResIdxIter<'a> = std::iter::Map<
    std::slice::Iter<'a, (Route, Vec<usize>)>,
    fn(&'a (Route, Vec<usize>)) -> Cow<'a, [usize]>,
>;

/// Generates an iterator that yields a vector of result indices for each slot within the final merged results array for a multi-slot command response.
/// The indices are calculated based on the `args_pattern` and the positions of the arguments for each slot-specific request in the original multi-slot request,
/// ensuring that the results are ordered according to the structure of the initial multi-slot command.
///
/// # Arguments
/// * `route_arg_indices` - A reference to a vector where each element is a tuple containing a route and
///   the corresponding argument indices for that route.
/// * `args_pattern` - Specifies the argument pattern (e.g., `KeysOnly`, `KeyValuePairs`, ..), which defines how the indices are grouped for each slot.
///
/// # Returns
/// An iterator yielding `Cow<[usize]>` with the grouped result indices based on the specified argument pattern.
///
/// /// For example, given the command `MSET foo bar foo2 bar2 {foo}foo3 bar3` with the `KeyValuePairs` pattern:
/// - `route_arg_indices` would include:
///   - Slot of "foo" with argument indices `[0, 1, 4, 5]` (where `{foo}foo3` hashes to the same slot as "foo" due to curly braces).
///   - Slot of "foo2" with argument indices `[2, 3]`.
/// - Using the `KeyValuePairs` pattern, each key-value pair contributes a single response, yielding three responses total.
/// - Therefore, the iterator generated by this function would yield grouped result indices as follows:
///   - Slot "foo" is mapped to `[0, 2]` in the final result order.
///   - Slot "foo2" is mapped to `[1]`.
fn calculate_multi_slot_result_indices<'a>(
    route_arg_indices: &'a [(Route, Vec<usize>)],
    args_pattern: &MultiSlotArgPattern,
) -> RedisResult<MultiSlotResIdxIter<'a>> {
    let check_indices_input = |step_count: usize| {
        for (_, indices) in route_arg_indices {
            if indices.len() % step_count != 0 {
                return Err(RedisError::from((
                    ErrorKind::Client,
                    "Invalid indices input detected",
                    format!(
                        "Expected argument pattern with tuples of size {step_count}, but found indices: {indices:?}"
                    ),
                )));
            }
        }
        Ok(())
    };

    match args_pattern {
        MultiSlotArgPattern::KeysOnly => Ok(route_arg_indices
            .iter()
            .map(|(_, indices)| Cow::Borrowed(indices))),
        MultiSlotArgPattern::KeysAndLastArg => {
            // The last index corresponds to the path, skip it
            Ok(route_arg_indices
                .iter()
                .map(|(_, indices)| Cow::Borrowed(&indices[..indices.len() - 1])))
        }
        MultiSlotArgPattern::KeyWithTwoArgTriples => {
            // For each triplet (key, path, value) we receive a single response.
            // For example, for argument indices: [(_, [0,1,2]), (_, [3,4,5,9,10,11]), (_, [6,7,8])]
            // The resulting grouped indices would be: [0], [1, 3], [2]
            check_indices_input(3)?;
            Ok(route_arg_indices.iter().map(|(_, indices)| {
                Cow::Owned(
                    indices
                        .iter()
                        .step_by(3)
                        .map(|idx| idx / 3)
                        .collect::<Vec<usize>>(),
                )
            }))
        }
        MultiSlotArgPattern::KeyValuePairs =>
        // For each pair (key, value) we receive a single response.
        // For example, for argument indices: [(_, [0,1]), (_, [2,3,6,7]), (_, [4,5])]
        // The resulting grouped indices would be: [0], [1, 3], [2]
        {
            check_indices_input(2)?;
            Ok(route_arg_indices.iter().map(|(_, indices)| {
                Cow::Owned(
                    indices
                        .iter()
                        .step_by(2)
                        .map(|idx| idx / 2)
                        .collect::<Vec<usize>>(),
                )
            }))
        }
    }
}

/// Merges the results of a multi-slot command from the `values` field, where each entry is expected to be an array of results.
/// The combined results are ordered according to the sequence in which they appeared in the original command.
///
/// # Arguments
///
/// * `values` - A vector of `Value`s, where each `Value` is expected to be an array representing results
///   from separate slots in a multi-slot command. Each `Value::Array` within `values` corresponds to
///   the results associated with a specific slot, as indicated by `route_arg_indices`.
///
/// * `route_arg_indices` - A reference to a vector of tuples, where each tuple represents a route and a vector of
///   argument indices associated with that route. The route indicates the slot, while the indices vector
///   specifies the positions of arguments relevant to this slot. This is used to construct `sorting_order`,
///   which guides the placement of results in the final array.
///
/// * `args_pattern` - Specifies the argument pattern (e.g., `KeysOnly`, `KeyValuePairs`, ...).
///   The pattern defines how the argument indices are grouped for each slot and determines
///   the ordering of results from `values` as they are placed in the final combined array.
///
/// # Returns
///
/// Returns a `RedisResult<Value>` containing the final ordered array (`Value::Array`) of combined results.
pub(crate) fn combine_and_sort_array_results(
    values: Vec<Value>,
    route_arg_indices: &[(Route, Vec<usize>)],
    args_pattern: &MultiSlotArgPattern,
) -> RedisResult<Value> {
    let result_indices = calculate_multi_slot_result_indices(route_arg_indices, args_pattern)?;
    let mut results = Vec::new();
    results.resize(
        values.iter().fold(0, |acc, value| match value {
            Value::Array(values) => values.len() + acc,
            _ => 0,
        }),
        Value::Nil,
    );
    if values.len() != result_indices.len() {
        return Err(RedisError::from((
            ErrorKind::Client,
            "Mismatch in the number of multi-slot results compared to the expected result count.",
            format!(
                "Expected: {:?}, Found: {:?}",
                values.len(),
                result_indices.len()
            ),
        )));
    }

    for (key_indices, value) in result_indices.into_iter().zip(values) {
        match value {
            Value::Array(values) => {
                if values.len() != key_indices.len() {
                    return Err(RedisError::from((
                        ErrorKind::Client,
                        "Mismatch in the number of results returned by a shard in a multi-slot command.",
                        format!(
                            "Expected: {:?}, Found: {:?}",
                            key_indices.len(),
                            values.len()
                        ),
                    )));
                }
                for (index, value) in key_indices.iter().zip(values) {
                    results[*index] = value;
                }
            }
            _ => {
                return Err((
                    ErrorKind::UnexpectedReturnType,
                    "expected array of values as response",
                )
                    .into());
            }
        }
    }

    Ok(Value::Array(results))
}

fn get_route(is_readonly: bool, key: &[u8]) -> Route {
    if is_readonly {
        Route::with_key(key, SlotAddr::ReplicaOptional)
    } else {
        Route::with_key(key, SlotAddr::Master)
    }
}

/// Represents the pattern of argument structures in multi-slot commands,
/// defining how the arguments are organized in the command.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum MultiSlotArgPattern {
    /// Pattern where only keys are provided in the command.
    /// For example: `MGET key1 key2`
    KeysOnly,

    /// Pattern where each key is followed by a corresponding value.
    /// For example: `MSET key1 value1 key2 value2`
    KeyValuePairs,

    /// Pattern where a list of keys is followed by a shared parameter.
    /// For example: `JSON.MGET key1 key2 key3 path`
    KeysAndLastArg,

    /// Pattern where each key is followed by two associated arguments, forming key-argument-argument triples.
    /// For example: `JSON.MSET key1 path1 value1 key2 path2 value2`
    KeyWithTwoArgTriples,
}

/// Takes the given `routable` and creates a multi-slot routing info.
/// This is used for commands like MSET & MGET, where if the command's keys
/// are hashed to multiple slots, the command should be split into sub-commands,
/// each targetting a single slot. The results of these sub-commands are then
/// usually reassembled using `combine_and_sort_array_results`. In order to do this,
/// `MultipleNodeRoutingInfo::MultiSlot` contains the routes for each sub-command, and
/// the indices in the final combined result for each result from the sub-command.
///
/// If all keys are routed to the same slot, there's no need to split the command,
/// so a single node routing info will be returned.
///
/// # Arguments
/// * `routable` - The command or structure containing key-related data that can be routed.
/// * `cmd` - The known command (e.g., [`KnownCommand::Mget`]).
/// * `args_pattern` - Specifies how keys and values are patterned in the command (e.g., `OnlyKeys`, `KeyValuePairs`).
///
/// # Returns
/// `Some(RoutingInfo)` if routing info is created, indicating the command targets multiple slots or a single slot;
/// `None` if no routing info could be derived.
fn multi_shard<R>(
    routable: &R,
    cmd: KnownCommand,
    args_pattern: MultiSlotArgPattern,
) -> Option<RoutingInfo>
where
    R: Routable + ?Sized,
{
    // The keys of every command that can be split start right after its name.
    const FIRST_KEY_INDEX: usize = 1;
    let is_readonly = cmd.is_readonly();
    let mut routes = HashMap::new();
    let mut curr_arg_idx = 0;
    let incr_add_next_arg = |arg_indices: &mut Vec<usize>, mut curr_arg_idx: usize| {
        curr_arg_idx += 1;
        // Ensure there's a value following the key
        routable.arg_idx(curr_arg_idx)?;
        arg_indices.push(curr_arg_idx);
        Some(curr_arg_idx)
    };
    while let Some(arg) = routable.arg_idx(FIRST_KEY_INDEX + curr_arg_idx) {
        let route = get_route(is_readonly, arg);
        let arg_indices = routes.entry(route).or_insert(Vec::new());

        arg_indices.push(curr_arg_idx);

        match args_pattern {
            MultiSlotArgPattern::KeysOnly => {} // no additional handling needed for keys-only commands
            MultiSlotArgPattern::KeyValuePairs => {
                // Increment to the value paired with the current key and add its index
                curr_arg_idx = incr_add_next_arg(arg_indices, curr_arg_idx)?;
            }
            MultiSlotArgPattern::KeysAndLastArg => {
                // Check if the command has more keys or if the next argument is a path
                if routable
                    .arg_idx(FIRST_KEY_INDEX + curr_arg_idx + 2)
                    .is_none()
                {
                    // Last key reached; add the path argument index for each route and break
                    let path_idx = curr_arg_idx + 1;
                    for arg_indices in routes.values_mut() {
                        arg_indices.push(path_idx);
                    }
                    break;
                }
            }
            MultiSlotArgPattern::KeyWithTwoArgTriples => {
                // Increment to the first argument associated with the current key and add its index
                curr_arg_idx = incr_add_next_arg(arg_indices, curr_arg_idx)?;
                // Increment to the second argument associated with the current key and add its index
                curr_arg_idx = incr_add_next_arg(arg_indices, curr_arg_idx)?;
            }
        }
        curr_arg_idx += 1;
    }

    let mut routes: Vec<(Route, Vec<usize>)> = routes.into_iter().collect();
    if routes.is_empty() {
        return None;
    }

    Some(if routes.len() == 1 {
        RoutingInfo::SingleNode(SingleNodeRoutingInfo::SpecificNode(routes.pop().unwrap().0))
    } else {
        RoutingInfo::MultiNode((
            MultipleNodeRoutingInfo::MultiSlot((routes, args_pattern)),
            cmd.response_policy(),
        ))
    })
}

impl RoutingInfo {
    /// Returns the routing info for `r`.
    pub(crate) fn for_routable<R>(r: &R) -> Option<Self>
    where
        R: Routable + ?Sized,
    {
        let Some(cmd) = r.command() else {
            // Commands unknown to this crate are routed by their first key, if any.
            r.arg_idx(0)?;
            return Some(match r.arg_idx(1) {
                Some(key) => Self::for_key(false, key),
                None => Self::SingleNode(SingleNodeRoutingInfo::Random),
            });
        };
        let readonly = cmd.is_readonly();
        if cmd.is_split_across_slots() {
            return multi_shard(r, cmd, cmd.key_positions().multi_slot_pattern()?);
        }
        match cmd.key_positions() {
            KeyPositions::Keyless(Keyless::AllNodes) => Some(Self::MultiNode((
                MultipleNodeRoutingInfo::AllNodes,
                cmd.response_policy(),
            ))),

            KeyPositions::Keyless(Keyless::AllPrimaries) => Some(Self::MultiNode((
                MultipleNodeRoutingInfo::AllMasters,
                cmd.response_policy(),
            ))),

            KeyPositions::Keyless(Keyless::Random) => {
                Some(Self::SingleNode(SingleNodeRoutingInfo::Random))
            }

            KeyPositions::Keyless(Keyless::RandomPrimary) => {
                Some(Self::SingleNode(SingleNodeRoutingInfo::RandomPrimary))
            }

            KeyPositions::Keyless(Keyless::SlotArg) => r
                .arg_idx(2)
                .and_then(|arg| std::str::from_utf8(arg).ok())
                .and_then(|slot| slot.parse::<u16>().ok())
                .and_then(Slot::new)
                .map(|slot| {
                    Self::SingleNode(SingleNodeRoutingInfo::SpecificNode(Route::with_slot(
                        slot,
                        SlotAddr::Master,
                    )))
                }),

            KeyPositions::Keyless(Keyless::Undefined) => None,

            // A command without its first argument goes to a random node.
            KeyPositions::Keyless(Keyless::PinnedByFirstArgument)
            | KeyPositions::First
            | KeyPositions::FirstTwo
            | KeyPositions::AllFrom(1)
            | KeyPositions::AllExceptLast
            | KeyPositions::Pairs
            | KeyPositions::Triples
            | KeyPositions::FirstAndAfterKeyCount(_) => Some(match r.arg_idx(1) {
                Some(key) => Self::for_key(readonly, key),
                None => Self::SingleNode(SingleNodeRoutingInfo::Random),
            }),

            KeyPositions::At(index) | KeyPositions::AllFrom(index) => {
                r.arg_idx(index).map(|key| Self::for_key(readonly, key))
            }

            KeyPositions::AfterKeyCount(count_index)
            | KeyPositions::PairsAfterKeyCount(count_index) => {
                let key_count = r
                    .arg_idx(count_index)
                    .and_then(|x| std::str::from_utf8(x).ok())
                    .and_then(|x| x.parse::<u64>().ok())?;
                if key_count == 0 {
                    Some(Self::SingleNode(SingleNodeRoutingInfo::Random))
                } else {
                    r.arg_idx(count_index + 1)
                        .map(|key| Self::for_key(readonly, key))
                }
            }

            KeyPositions::AfterStreams => {
                let streams_position = r.position(b"STREAMS")?;
                r.arg_idx(streams_position + 1)
                    .map(|key| Self::for_key(readonly, key))
            }
        }
    }

    fn for_key(readonly: bool, key: &[u8]) -> Self {
        Self::SingleNode(SingleNodeRoutingInfo::SpecificNode(get_route(
            readonly, key,
        )))
    }
}

/// Objects that implement this trait define a request that can be routed by a cluster client to different nodes in the cluster.
pub(crate) trait Routable {
    /// Returns the known command represented by this routable, if any.
    fn command(&self) -> Option<KnownCommand> {
        KnownCommand::from_parts(self.arg_idx(0)?, self.arg_idx(1))
    }

    /// Returns a reference to the data for the argument at `idx`.
    fn arg_idx(&self, idx: usize) -> Option<&[u8]>;

    /// Returns index of argument that matches `candidate`, if it exists
    fn position(&self, candidate: &[u8]) -> Option<usize>;
}

impl Routable for Cmd {
    fn arg_idx(&self, idx: usize) -> Option<&[u8]> {
        self.arg_idx(idx)
    }

    fn position(&self, candidate: &[u8]) -> Option<usize> {
        self.args_iter().position(|a| match a {
            Arg::Simple(d) => d.eq_ignore_ascii_case(candidate),
            Arg::Cursor => false,
        })
    }
}

impl Routable for CmdRef<'_> {
    fn arg_idx(&self, idx: usize) -> Option<&[u8]> {
        CmdRef::arg_idx(self, idx)
    }

    fn position(&self, candidate: &[u8]) -> Option<usize> {
        self.args_iter().position(|a| match a {
            Arg::Simple(d) => d.eq_ignore_ascii_case(candidate),
            Arg::Cursor => false,
        })
    }
}

impl Routable for Value {
    fn arg_idx(&self, idx: usize) -> Option<&[u8]> {
        match self {
            Self::Array(args) => match args.get(idx) {
                Some(Self::BulkString(data)) => Some(&data[..]),
                _ => None,
            },
            _ => None,
        }
    }

    fn position(&self, candidate: &[u8]) -> Option<usize> {
        match self {
            Self::Array(args) => args.iter().position(|a| match a {
                Self::BulkString(d) => d.eq_ignore_ascii_case(candidate),
                _ => false,
            }),
            _ => None,
        }
    }
}

/// What type of node should a request be routed to, assuming read from replica is enabled.
#[derive(Eq, PartialEq, Clone, Copy, Debug, Hash)]
#[non_exhaustive]
pub enum SlotAddr {
    /// The request must be routed to primary node
    Master,
    /// The request may be routed to a replica node.
    /// For example, a GET command can be routed either to replica or primary.
    ReplicaOptional,
    /// The request must be routed to replica node, if one exists.
    /// For example, by user requested routing.
    ReplicaRequired,
}

/// Defines the slot and the [`SlotAddr`] to which
/// a command should be sent
#[derive(Eq, PartialEq, Clone, Copy, Debug, Hash)]
pub struct Route(u16, SlotAddr);

impl Route {
    /// Returns a new Route.
    ///
    /// Since this function allows creating route for non-existing slot,
    /// it's recommended to use [`with_slot`] instead.
    ///
    /// [`with_slot`]: Self::with_slot
    pub fn new(slot: u16, slot_addr: SlotAddr) -> Self {
        // TODO: Deprecate and remove this function in the future release
        Self(slot, slot_addr)
    }

    /// Creates Route for specified slot and SlotAddr
    pub fn with_slot(slot: Slot, slot_addr: SlotAddr) -> Self {
        Self(slot.0, slot_addr)
    }

    /// Craetes Route for specified key and SlotAddr
    pub fn with_key(key: impl AsRef<[u8]>, slot_addr: SlotAddr) -> Self {
        Self::with_slot(Slot::for_key(key), slot_addr)
    }

    /// Returns the slot number of the route.
    pub(crate) fn slot(self) -> u16 {
        self.0
    }

    /// Returns the slot address of the route.
    pub(crate) fn slot_addr(self) -> SlotAddr {
        self.1
    }

    /// Returns a new Route for a random primary node
    pub(crate) fn new_random_primary() -> Self {
        Self::with_slot(Slot::new_random(), SlotAddr::Master)
    }
}

/// Defines the valid redis key slot.
// Type invariant: Slot.0 must be 0..SLOT_SIZE (inclusive lower bound, exclusive upper bound)
#[derive(Eq, PartialEq, Clone, Copy, Debug, Hash)]
pub struct Slot(u16);

impl Slot {
    /// Creates new slot with precomputed slot number
    ///
    /// Returns None if the slot number is out of bounds.
    pub const fn new(slot: u16) -> Option<Self> {
        if slot < SLOT_SIZE {
            Some(Self(slot))
        } else {
            None
        }
    }

    /// Computes slot number for the specified key
    pub fn for_key(key: impl AsRef<[u8]>) -> Self {
        // prevent
        fn impl_(key: &[u8]) -> Slot {
            Slot(
                crc16::State::<crc16::XMODEM>::calculate(get_hashtag(key).unwrap_or(key))
                    % SLOT_SIZE,
            )
        }

        impl_(key.as_ref())
    }

    /// Choose a random slot from `0..SLOT_SIZE` (excluding)
    pub(crate) fn new_random() -> Self {
        let mut rng = rand::rng();
        Self(rng.random_range(0..SLOT_SIZE))
    }
}

fn get_hashtag(key: &[u8]) -> Option<&[u8]> {
    let open = key.iter().position(|v| *v == b'{')?;

    let close = key[open..].iter().position(|v| *v == b'}')?;

    let rv = &key[open + 1..open + close];
    (!rv.is_empty()).then_some(rv)
}

#[cfg(test)]
mod tests_routing {
    use super::{
        AggregateOp, ArrayAggregateOp, LogicalAggregateOp, MultiSlotArgPattern,
        MultipleNodeRoutingInfo, ResponsePolicy, Routable, Route, RoutingInfo,
        SingleNodeRoutingInfo, SlotAddr, command_for_multi_slot_indices,
    };
    use crate::known_commands::KnownCommand;
    use crate::{Value, cmd, parser::parse_redis_value};
    use core::panic;
    use std::assert_matches;

    #[test]
    fn test_routing_info_mixed_capatalization() {
        let mut upper = cmd("XREAD");
        upper.arg("STREAMS").arg("foo").arg(0);

        let mut lower = cmd("xread");
        lower.arg("streams").arg("foo").arg(0);

        assert_eq!(
            RoutingInfo::for_routable(&upper).unwrap(),
            RoutingInfo::for_routable(&lower).unwrap()
        );

        let mut mixed = cmd("xReAd");
        mixed.arg("StReAmS").arg("foo").arg(0);

        assert_eq!(
            RoutingInfo::for_routable(&lower).unwrap(),
            RoutingInfo::for_routable(&mixed).unwrap()
        );
    }

    #[test]
    fn test_routing_info() {
        let mut test_cmds = vec![];

        // RoutingInfo::AllMasters
        let mut test_cmd = cmd("FLUSHALL");
        test_cmd.arg("");
        test_cmds.push(test_cmd);

        // RoutingInfo::AllNodes
        test_cmd = cmd("ECHO");
        test_cmd.arg("");
        test_cmds.push(test_cmd);

        // Routing key is 2nd arg ("42")
        test_cmd = cmd("SET");
        test_cmd.arg("42");
        test_cmds.push(test_cmd);

        // Routing key is 3rd arg ("FOOBAR")
        test_cmd = cmd("XINFO");
        test_cmd.arg("GROUPS").arg("FOOBAR");
        test_cmds.push(test_cmd);

        // Routing key is 3rd or 4th arg (3rd = "0" == RoutingInfo::SingleNode(SingleNodeRoutingInfo::Random))
        test_cmd = cmd("EVAL");
        test_cmd.arg("FOO").arg("0").arg("BAR");
        test_cmds.push(test_cmd);

        // Routing key is 3rd or 4th arg (3rd != "0" == RoutingInfo::Slot)
        test_cmd = cmd("EVAL");
        test_cmd.arg("FOO").arg("4").arg("BAR");
        test_cmds.push(test_cmd);

        // Routing key position is variable, 3rd arg
        test_cmd = cmd("XREAD");
        test_cmd.arg("STREAMS").arg("4");
        test_cmds.push(test_cmd);

        // Routing key position is variable, 4th arg
        test_cmd = cmd("XREAD");
        test_cmd.arg("FOO").arg("STREAMS").arg("4");
        test_cmds.push(test_cmd);

        for cmd in test_cmds {
            let value = parse_redis_value(&cmd.get_packed_command()).unwrap();
            assert_eq!(
                RoutingInfo::for_routable(&value).unwrap(),
                RoutingInfo::for_routable(&cmd).unwrap(),
            );
        }

        // Assert expected RoutingInfo explicitly:

        for cmd in [cmd("FLUSHALL"), cmd("FLUSHDB"), cmd("PING")] {
            assert_eq!(
                RoutingInfo::for_routable(&cmd),
                Some(RoutingInfo::MultiNode((
                    MultipleNodeRoutingInfo::AllMasters,
                    Some(ResponsePolicy::AllSucceeded)
                )))
            );
        }

        assert_eq!(
            RoutingInfo::for_routable(&cmd("DBSIZE")),
            Some(RoutingInfo::MultiNode((
                MultipleNodeRoutingInfo::AllMasters,
                Some(ResponsePolicy::Aggregate(AggregateOp::Sum))
            )))
        );

        assert_eq!(
            RoutingInfo::for_routable(cmd("SCRIPT").arg("KILL")),
            Some(RoutingInfo::MultiNode((
                MultipleNodeRoutingInfo::AllNodes,
                Some(ResponsePolicy::OneSucceeded)
            )))
        );

        assert_eq!(
            RoutingInfo::for_routable(&cmd("INFO")),
            Some(RoutingInfo::MultiNode((
                MultipleNodeRoutingInfo::AllMasters,
                Some(ResponsePolicy::Special)
            )))
        );

        assert_eq!(
            RoutingInfo::for_routable(&cmd("KEYS")),
            Some(RoutingInfo::MultiNode((
                MultipleNodeRoutingInfo::AllMasters,
                Some(ResponsePolicy::CombineArrays)
            )))
        );

        for cmd in [
            cmd("SCAN"),
            cmd("SHUTDOWN"),
            cmd("SLAVEOF"),
            cmd("REPLICAOF"),
        ] {
            assert_eq!(
                RoutingInfo::for_routable(&cmd),
                None,
                "{}",
                std::str::from_utf8(cmd.arg_idx(0).unwrap()).unwrap()
            );
        }

        for cmd in [
            cmd("EVAL").arg(r#"redis.call("PING");"#).arg(0),
            cmd("EVALSHA").arg(r#"redis.call("PING");"#).arg(0),
        ] {
            assert_eq!(
                RoutingInfo::for_routable(cmd),
                Some(RoutingInfo::SingleNode(SingleNodeRoutingInfo::Random))
            );
        }

        // While FCALL with N keys is expected to be routed to a specific node
        assert_eq!(
            RoutingInfo::for_routable(cmd("FCALL").arg("foo").arg(1).arg("mykey")),
            Some(RoutingInfo::SingleNode(
                SingleNodeRoutingInfo::SpecificNode(Route::with_key(b"mykey", SlotAddr::Master))
            ))
        );

        for (cmd, expected) in [
            (
                cmd("EVAL")
                    .arg(r#"redis.call("GET, KEYS[1]");"#)
                    .arg(1)
                    .arg("foo"),
                Some(RoutingInfo::SingleNode(
                    SingleNodeRoutingInfo::SpecificNode(Route::with_key(b"foo", SlotAddr::Master)),
                )),
            ),
            (
                cmd("XGROUP")
                    .arg("CREATE")
                    .arg("mystream")
                    .arg("workers")
                    .arg("$")
                    .arg("MKSTREAM"),
                Some(RoutingInfo::SingleNode(
                    SingleNodeRoutingInfo::SpecificNode(Route::with_key(
                        b"mystream",
                        SlotAddr::Master,
                    )),
                )),
            ),
            (
                cmd("XINFO").arg("GROUPS").arg("foo"),
                Some(RoutingInfo::SingleNode(
                    SingleNodeRoutingInfo::SpecificNode(Route::with_key(
                        b"foo",
                        SlotAddr::ReplicaOptional,
                    )),
                )),
            ),
            (
                cmd("XREADGROUP")
                    .arg("GROUP")
                    .arg("wkrs")
                    .arg("consmrs")
                    .arg("STREAMS")
                    .arg("mystream"),
                Some(RoutingInfo::SingleNode(
                    SingleNodeRoutingInfo::SpecificNode(Route::with_key(
                        b"mystream",
                        SlotAddr::Master,
                    )),
                )),
            ),
            (
                cmd("XREAD")
                    .arg("COUNT")
                    .arg("2")
                    .arg("STREAMS")
                    .arg("mystream")
                    .arg("writers")
                    .arg("0-0")
                    .arg("0-0"),
                Some(RoutingInfo::SingleNode(
                    SingleNodeRoutingInfo::SpecificNode(Route::with_key(
                        b"mystream",
                        SlotAddr::ReplicaOptional,
                    )),
                )),
            ),
        ] {
            assert_eq!(
                RoutingInfo::for_routable(cmd),
                expected,
                "{}",
                std::str::from_utf8(cmd.arg_idx(0).unwrap()).unwrap()
            );
        }
    }

    #[test]
    fn test_search_writes_are_routed_to_a_random_primary() {
        // The index name is not a key, so these commands must not be routed by their first
        // argument. They write, so they must not reach a replica.
        for cmd in [
            cmd("FT.CREATE")
                .arg("idx")
                .arg("ON")
                .arg("HASH")
                .arg("SCHEMA")
                .arg("title")
                .arg("TEXT"),
            cmd("FT.ALTER")
                .arg("idx")
                .arg("SCHEMA")
                .arg("ADD")
                .arg("body")
                .arg("TEXT"),
            cmd("FT.DROPINDEX").arg("idx"),
            cmd("FT.ALIASADD").arg("alias").arg("idx"),
            cmd("FT.ALIASUPDATE").arg("alias").arg("idx"),
            cmd("FT.ALIASDEL").arg("alias"),
            cmd("FT.DICTADD").arg("dict").arg("term"),
            cmd("FT.DICTDEL").arg("dict").arg("term"),
            cmd("FT.SYNUPDATE").arg("idx").arg("group").arg("term"),
        ] {
            assert_eq!(
                RoutingInfo::for_routable(cmd),
                Some(RoutingInfo::SingleNode(
                    SingleNodeRoutingInfo::RandomPrimary
                )),
                "{}",
                std::str::from_utf8(cmd.arg_idx(0).unwrap()).unwrap()
            );
        }
    }

    #[test]
    fn test_search_lists_are_routed_to_a_single_node() {
        // Every node knows all the indexes and aliases, so combining the replies of several nodes
        // would repeat each name.
        for cmd in [cmd("FT._LIST"), cmd("FT._ALIASLIST")] {
            assert_eq!(
                RoutingInfo::for_routable(&cmd),
                Some(RoutingInfo::SingleNode(SingleNodeRoutingInfo::Random)),
                "{}",
                std::str::from_utf8(cmd.arg_idx(0).unwrap()).unwrap()
            );
        }
    }

    #[cfg(feature = "search")]
    #[test]
    fn test_ft_create_command_builder_is_routed_to_a_random_primary() {
        use crate::schema;
        use crate::search::{FtCreateCommand, SchemaTextField};

        let cmd =
            FtCreateCommand::new("idx", schema! { "title" => SchemaTextField::new() }).into_cmd();

        assert_eq!(
            RoutingInfo::for_routable(&cmd),
            Some(RoutingInfo::SingleNode(
                SingleNodeRoutingInfo::RandomPrimary
            ))
        );
    }

    /// Returns the routing of `command`, with multi-slot routes sorted, since they come from a
    /// hash map.
    fn routing_in_slot_order(command: &impl Routable) -> Option<RoutingInfo> {
        let mut routing = RoutingInfo::for_routable(command);
        if let Some(RoutingInfo::MultiNode((MultipleNodeRoutingInfo::MultiSlot((routes, _)), _))) =
            &mut routing
        {
            routes.sort_by_key(|(route, _)| route.slot());
        }
        routing
    }

    #[test]
    fn test_standalone_and_pipelined_commands_route_the_same() {
        use crate::{Cmd, Direction, MSetOptions, SetExpiry, SortedSetOperationOptions};

        #[cfg_attr(not(any(feature = "json", feature = "streams")), allow(unused_mut))]
        let mut commands = vec![
            Cmd::get("foo"),
            Cmd::set("foo", "bar"),
            Cmd::mget(&["foo", "{bar}1", "baz", "{bar}2"]),
            Cmd::mset(&[("foo", "1"), ("bar", "2"), ("baz", "3")]),
            Cmd::mset_ex(
                &[("{user}:1", "a"), ("{user}:2", "b")],
                MSetOptions::default().with_expiration(SetExpiry::EX(60)),
            ),
            Cmd::del(&["foo", "bar", "baz"]),
            Cmd::unlink(&["foo", "bar"]),
            Cmd::exists(&["foo", "bar"]),
            Cmd::keys("*"),
            Cmd::ping(),
            Cmd::flushall(),
            Cmd::lmpop(&["foo", "bar"], Direction::Left, 1),
            Cmd::zinter(&["foo", "bar"], SortedSetOperationOptions::default()),
            Cmd::zunion(&["foo", "bar"], SortedSetOperationOptions::default()),
            Cmd::object_freq("foo"),
            Cmd::client_getname(),
            Cmd::bit_and("dst", &["a", "b"]),
            cmd("SCAN").cursor_arg(0).arg("MATCH").arg("*").clone(),
        ];
        #[cfg(feature = "streams")]
        commands.extend([
            Cmd::xgroup_create("foo", "group", "$"),
            Cmd::xinfo_stream("foo"),
            Cmd::xread(&["foo", "bar"], &["0", "0"]),
        ]);
        #[cfg(feature = "json")]
        commands.extend([
            Cmd::json_mget(&["foo", "bar"], "$"),
            Cmd::json_mset(&[("foo", "$", 1), ("bar", "$", 2)]).unwrap(),
        ]);

        for command in &commands {
            let mut pipeline = crate::pipe();
            pipeline.get("other").add_command(command.clone());
            let pipelined = pipeline.cmd_iter().nth(1).unwrap();
            assert_eq!(
                routing_in_slot_order(command),
                routing_in_slot_order(&pipelined),
                "routing differs for {command:?}"
            );
        }
    }

    #[test]
    fn test_keyless_commands_are_not_routed_by_their_arguments() {
        for command in [
            cmd("HELLO").arg("3"),
            cmd("SENTINEL").arg("MASTER").arg("name"),
            cmd("CLIENT").arg("TRACKING").arg("ON"),
            cmd("TFUNCTION").arg("LIST").arg("lib"),
            cmd("TFCALL").arg("lib.fn").arg("1").arg("key"),
            cmd("FT.INFO").arg("idx"),
        ] {
            assert_eq!(
                RoutingInfo::for_routable(command),
                Some(RoutingInfo::SingleNode(SingleNodeRoutingInfo::Random)),
                "{command:?}"
            );
        }
    }

    #[test]
    fn test_commands_routed_by_other_arguments() {
        for (command, expected) in [
            // Pinned by the first argument, which isn't a key.
            (
                cmd("PSUBSCRIBE").arg("news.*").arg("other"),
                Route::with_key("news.*", SlotAddr::Master),
            ),
            (
                cmd("FT.SEARCH").arg("index").arg("query"),
                Route::with_key("index", SlotAddr::ReplicaOptional),
            ),
            // The argument is the slot itself.
            (
                cmd("CLUSTER").arg("SETSLOT").arg("42").arg("STABLE"),
                Route::new(42, SlotAddr::Master),
            ),
            // The key follows the host and port.
            (
                cmd("MIGRATE").arg("host").arg("6379").arg("key").arg("0"),
                Route::with_key("key", SlotAddr::Master),
            ),
        ] {
            assert_eq!(
                RoutingInfo::for_routable(command),
                Some(RoutingInfo::SingleNode(
                    SingleNodeRoutingInfo::SpecificNode(expected)
                )),
                "{command:?}"
            );
        }
    }

    #[test]
    fn test_digest_hash_expiry_and_vector_set_reads_can_be_served_by_replicas() {
        for name in [
            "DIGEST",
            "HEXPIRETIME",
            "HPEXPIRETIME",
            "HPTTL",
            "HTTL",
            "VCARD",
            "VDIM",
            "VEMB",
            "VGETATTR",
            "VINFO",
            "VLINKS",
            "VRANDMEMBER",
            "VSIM",
        ] {
            assert_eq!(
                RoutingInfo::for_routable(cmd(name).arg("key")),
                Some(RoutingInfo::SingleNode(
                    SingleNodeRoutingInfo::SpecificNode(Route::with_key(
                        "key",
                        SlotAddr::ReplicaOptional
                    ))
                )),
                "{name}"
            );
        }
    }

    #[test]
    fn test_shard_channel_counts_are_asked_from_every_node_and_combined() {
        assert_eq!(
            RoutingInfo::for_routable(cmd("PUBSUB").arg("SHARDNUMSUB").arg("foo").arg("bar")),
            Some(RoutingInfo::MultiNode((
                MultipleNodeRoutingInfo::AllNodes,
                Some(ResponsePolicy::CombineMaps)
            )))
        );
    }

    /// Giving a command with keys a response policy makes it split across slots, so this checks
    /// that it wasn't done by accident.
    #[test]
    fn test_commands_that_are_split_across_slots() {
        let split: Vec<_> = KnownCommand::ALL
            .iter()
            .copied()
            .filter(|command| command.is_split_across_slots())
            .collect();
        assert_eq!(
            split,
            [
                KnownCommand::Del,
                KnownCommand::Exists,
                KnownCommand::JsonMget,
                KnownCommand::JsonMset,
                KnownCommand::Mget,
                KnownCommand::Mset,
                KnownCommand::Touch,
                KnownCommand::Unlink,
                KnownCommand::Watch,
            ]
        );
        for command in split {
            assert!(
                command.key_positions().multi_slot_pattern().is_some(),
                "{command:?}"
            );
            // Without keys, there is nothing to route by.
            assert_eq!(
                RoutingInfo::for_routable(&crate::Cmd::known(command)),
                None,
                "{command:?}"
            );
        }
    }

    #[test]
    fn test_unknown_commands_are_routed_by_their_first_argument() {
        assert_eq!(
            RoutingInfo::for_routable(cmd("NOT-A-COMMAND").arg("foo").arg("bar")),
            Some(RoutingInfo::SingleNode(
                SingleNodeRoutingInfo::SpecificNode(Route::with_key(b"foo", SlotAddr::Master))
            ))
        );
        // An unknown sub-command of a known command is unknown, too.
        assert_eq!(
            RoutingInfo::for_routable(cmd("CLIENT").arg("NOT-A-COMMAND").arg("foo")),
            Some(RoutingInfo::SingleNode(
                SingleNodeRoutingInfo::SpecificNode(Route::with_key(
                    b"NOT-A-COMMAND",
                    SlotAddr::Master
                ))
            ))
        );
        assert_eq!(
            RoutingInfo::for_routable(&cmd("NOT-A-COMMAND")),
            Some(RoutingInfo::SingleNode(SingleNodeRoutingInfo::Random))
        );
        assert_eq!(RoutingInfo::for_routable(&crate::Cmd::new()), None);
    }

    #[test]
    fn test_msetex_is_routed_by_its_first_key() {
        // MSETEX starts with the number of keys, so it must not be routed by its first argument.
        let expected = Some(RoutingInfo::SingleNode(
            SingleNodeRoutingInfo::SpecificNode(Route::with_key(b"{user}:1", SlotAddr::Master)),
        ));

        assert_eq!(
            RoutingInfo::for_routable(
                cmd("MSETEX")
                    .arg(2)
                    .arg("{user}:1")
                    .arg("a")
                    .arg("{user}:2")
                    .arg("b")
                    .arg("EX")
                    .arg(60)
            ),
            expected
        );
        assert_eq!(
            RoutingInfo::for_routable(&crate::Cmd::mset_ex(
                &[("{user}:1", "a"), ("{user}:2", "b")],
                crate::MSetOptions::default().with_expiration(crate::SetExpiry::EX(60)),
            )),
            expected
        );
    }

    #[test]
    fn test_slot_for_packed_cmd() {
        assert_matches!(RoutingInfo::for_routable(&parse_redis_value(&[
                42, 50, 13, 10, 36, 54, 13, 10, 69, 88, 73, 83, 84, 83, 13, 10, 36, 49, 54, 13, 10,
                244, 93, 23, 40, 126, 127, 253, 33, 89, 47, 185, 204, 171, 249, 96, 139, 13, 10
            ]).unwrap()), Some(RoutingInfo::SingleNode(SingleNodeRoutingInfo::SpecificNode(Route(slot, SlotAddr::ReplicaOptional)))) if slot == 964);

        assert_matches!(RoutingInfo::for_routable(&parse_redis_value(&[
                42, 54, 13, 10, 36, 51, 13, 10, 83, 69, 84, 13, 10, 36, 49, 54, 13, 10, 36, 241,
                197, 111, 180, 254, 5, 175, 143, 146, 171, 39, 172, 23, 164, 145, 13, 10, 36, 52,
                13, 10, 116, 114, 117, 101, 13, 10, 36, 50, 13, 10, 78, 88, 13, 10, 36, 50, 13, 10,
                80, 88, 13, 10, 36, 55, 13, 10, 49, 56, 48, 48, 48, 48, 48, 13, 10
            ]).unwrap()), Some(RoutingInfo::SingleNode(SingleNodeRoutingInfo::SpecificNode(Route(slot, SlotAddr::Master)))) if slot == 8352);

        assert_matches!(RoutingInfo::for_routable(&parse_redis_value(&[
                42, 54, 13, 10, 36, 51, 13, 10, 83, 69, 84, 13, 10, 36, 49, 54, 13, 10, 169, 233,
                247, 59, 50, 247, 100, 232, 123, 140, 2, 101, 125, 221, 66, 170, 13, 10, 36, 52,
                13, 10, 116, 114, 117, 101, 13, 10, 36, 50, 13, 10, 78, 88, 13, 10, 36, 50, 13, 10,
                80, 88, 13, 10, 36, 55, 13, 10, 49, 56, 48, 48, 48, 48, 48, 13, 10
            ]).unwrap()), Some(RoutingInfo::SingleNode(SingleNodeRoutingInfo::SpecificNode(Route(slot, SlotAddr::Master)))) if slot == 5210);
    }

    #[test]
    fn test_multi_shard_keys_only() {
        let mut cmd = cmd("DEL");
        cmd.arg("foo").arg("bar").arg("baz").arg("{bar}vaz");
        let routing = RoutingInfo::for_routable(&cmd);
        let mut expected = std::collections::HashMap::new();
        expected.insert(Route(4813, SlotAddr::Master), vec![2]);
        expected.insert(Route(5061, SlotAddr::Master), vec![1, 3]);
        expected.insert(Route(12182, SlotAddr::Master), vec![0]);

        assert_matches!(routing.clone(), Some(RoutingInfo::MultiNode((MultipleNodeRoutingInfo::MultiSlot((vec, args_pattern)), Some(ResponsePolicy::Aggregate(AggregateOp::Sum))))) if {
                let routes = vec.clone().into_iter().collect();
                expected == routes && args_pattern == MultiSlotArgPattern::KeysOnly
            }, "expected={expected:?}\nrouting={routing:?}");

        let mut cmd = crate::cmd("MGET");
        cmd.arg("foo").arg("bar").arg("baz").arg("{bar}vaz");
        let routing = RoutingInfo::for_routable(&cmd);
        let mut expected = std::collections::HashMap::new();
        expected.insert(Route(4813, SlotAddr::ReplicaOptional), vec![2]);
        expected.insert(Route(5061, SlotAddr::ReplicaOptional), vec![1, 3]);
        expected.insert(Route(12182, SlotAddr::ReplicaOptional), vec![0]);

        assert_matches!(routing.clone(), Some(RoutingInfo::MultiNode((MultipleNodeRoutingInfo::MultiSlot((vec, args_pattern)), Some(ResponsePolicy::CombineArrays)))) if {
                let routes = vec.clone().into_iter().collect();
                expected == routes && args_pattern == MultiSlotArgPattern::KeysOnly
            }, "expected={expected:?}\nrouting={routing:?}");
    }

    #[test]
    fn test_multi_shard_key_value_pairs() {
        let mut cmd = cmd("MSET");
        cmd.arg("foo") // key slot 12182
            .arg("bar") // value
            .arg("foo2") // key slot 1044
            .arg("bar2") // value
            .arg("{foo}foo3") // key slot 12182
            .arg("bar3"); // value
        let routing = RoutingInfo::for_routable(&cmd);
        let mut expected = std::collections::HashMap::new();
        expected.insert(Route(1044, SlotAddr::Master), vec![2, 3]);
        expected.insert(Route(12182, SlotAddr::Master), vec![0, 1, 4, 5]);

        assert_matches!(routing.clone(), Some(RoutingInfo::MultiNode((MultipleNodeRoutingInfo::MultiSlot((vec, args_pattern)), Some(ResponsePolicy::AllSucceeded)))) if {
                let routes = vec.clone().into_iter().collect();
                expected == routes && args_pattern == MultiSlotArgPattern::KeyValuePairs
            }, "expected={expected:?}\nrouting={routing:?}");
    }

    #[test]
    fn test_multi_shard_keys_and_path() {
        let mut cmd = cmd("JSON.MGET");
        cmd.arg("foo") // key slot 12182
            .arg("bar") // key slot 5061
            .arg("baz") // key slot 4813
            .arg("{bar}vaz") // key slot 5061
            .arg("$.f.a"); // path
        let routing = RoutingInfo::for_routable(&cmd);
        let mut expected = std::collections::HashMap::new();
        expected.insert(Route(4813, SlotAddr::ReplicaOptional), vec![2, 4]);
        expected.insert(Route(5061, SlotAddr::ReplicaOptional), vec![1, 3, 4]);
        expected.insert(Route(12182, SlotAddr::ReplicaOptional), vec![0, 4]);

        assert_matches!(routing.clone(), Some(RoutingInfo::MultiNode((MultipleNodeRoutingInfo::MultiSlot((vec, args_pattern)), Some(ResponsePolicy::CombineArrays)))) if {
                let routes = vec.clone().into_iter().collect();
                expected == routes && args_pattern == MultiSlotArgPattern::KeysAndLastArg
            }, "expected={expected:?}\nrouting={routing:?}");
    }

    #[test]
    fn test_multi_shard_key_with_two_arg_triples() {
        let mut cmd = cmd("JSON.MSET");
        cmd.arg("foo") // key slot 12182
            .arg("$.a") // path
            .arg("bar") // value
            .arg("foo2") // key slot 1044
            .arg("$.f.a") // path
            .arg("bar2") // value
            .arg("{foo}foo3") // key slot 12182
            .arg("$.f.a") // path
            .arg("bar3"); // value
        let routing = RoutingInfo::for_routable(&cmd);
        let mut expected = std::collections::HashMap::new();
        expected.insert(Route(1044, SlotAddr::Master), vec![3, 4, 5]);
        expected.insert(Route(12182, SlotAddr::Master), vec![0, 1, 2, 6, 7, 8]);

        assert_matches!(routing.clone(), Some(RoutingInfo::MultiNode((MultipleNodeRoutingInfo::MultiSlot((vec, args_pattern)), Some(ResponsePolicy::AllSucceeded)))) if {
                let routes = vec.clone().into_iter().collect();
                expected == routes && args_pattern == MultiSlotArgPattern::KeyWithTwoArgTriples
            }, "expected={expected:?}\nrouting={routing:?}");
    }

    #[test]
    fn test_command_creation_for_multi_shard() {
        let mut original_cmd = cmd("DEL");
        original_cmd
            .arg("foo")
            .arg("bar")
            .arg("baz")
            .arg("{bar}vaz");
        let routing = RoutingInfo::for_routable(&original_cmd);
        let expected = [vec![0], vec![1, 3], vec![2]];

        let mut indices: Vec<_> = match routing {
            Some(RoutingInfo::MultiNode((
                MultipleNodeRoutingInfo::MultiSlot((vec, MultiSlotArgPattern::KeysOnly)),
                _,
            ))) => vec.into_iter().map(|(_, indices)| indices).collect(),
            _ => panic!("unexpected routing: {routing:?}"),
        };
        indices.sort_by(|prev, next| prev.iter().next().unwrap().cmp(next.iter().next().unwrap())); // sorting because the `for_routable` doesn't return values in a consistent order between runs.

        for (index, indices) in indices.into_iter().enumerate() {
            let cmd = command_for_multi_slot_indices(&original_cmd, indices.iter());
            let expected_indices = &expected[index];
            assert_eq!(original_cmd.arg_idx(0), cmd.arg_idx(0));
            for (index, target_index) in expected_indices.iter().enumerate() {
                let target_index = target_index + 1;
                assert_eq!(original_cmd.arg_idx(target_index), cmd.arg_idx(index + 1));
            }
        }
    }

    #[test]
    fn test_combine_multi_shard_to_single_node_when_all_keys_are_in_same_slot() {
        let mut cmd = cmd("DEL");
        cmd.arg("foo").arg("{foo}bar").arg("{foo}baz");
        let routing = RoutingInfo::for_routable(&cmd);

        assert_matches!(
            routing,
            Some(RoutingInfo::SingleNode(
                SingleNodeRoutingInfo::SpecificNode(Route(12182, SlotAddr::Master))
            )),
            "{routing:?}"
        );
    }

    #[test]
    fn test_combining_results_into_single_array_only_keys() {
        // For example `MGET foo bar baz {baz}baz2 {bar}bar2 {foo}foo2`
        let res1 = Value::Array(vec![Value::Nil, Value::Okay]);
        let res2 = Value::Array(vec![
            Value::BulkString("1".as_bytes().to_vec()),
            Value::BulkString("4".as_bytes().to_vec()),
        ]);
        let res3 = Value::Array(vec![Value::SimpleString("2".to_string()), Value::Int(3)]);
        let results = super::combine_and_sort_array_results(
            vec![res1, res2, res3],
            &[
                (Route(4813, SlotAddr::Master), vec![2, 3]),
                (Route(5061, SlotAddr::Master), vec![1, 4]),
                (Route(12182, SlotAddr::Master), vec![0, 5]),
            ],
            &MultiSlotArgPattern::KeysOnly,
        );

        assert_eq!(
            results.unwrap(),
            Value::Array(vec![
                Value::SimpleString("2".to_string()),
                Value::BulkString("1".as_bytes().to_vec()),
                Value::Nil,
                Value::Okay,
                Value::BulkString("4".as_bytes().to_vec()),
                Value::Int(3),
            ])
        );
    }

    #[test]
    fn test_combining_results_into_single_array_key_value_paires() {
        // For example `MSET foo bar foo2 bar2 {foo}foo3 bar3`
        let res1 = Value::Array(vec![Value::Okay]);
        let res2 = Value::Array(vec![Value::BulkString("1".as_bytes().to_vec()), Value::Nil]);
        let results = super::combine_and_sort_array_results(
            vec![res1, res2],
            &[
                (Route(1044, SlotAddr::Master), vec![2, 3]),
                (Route(12182, SlotAddr::Master), vec![0, 1, 4, 5]),
            ],
            &MultiSlotArgPattern::KeyValuePairs,
        );

        assert_eq!(
            results.unwrap(),
            Value::Array(vec![
                Value::BulkString("1".as_bytes().to_vec()),
                Value::Okay,
                Value::Nil
            ])
        );
    }

    #[test]
    fn test_combining_results_into_single_array_keys_and_path() {
        // For example `JSON.MGET foo bar {foo}foo2 $.a`
        let res1 = Value::Array(vec![Value::Okay]);
        let res2 = Value::Array(vec![Value::BulkString("1".as_bytes().to_vec()), Value::Nil]);
        let results = super::combine_and_sort_array_results(
            vec![res1, res2],
            &[
                (Route(5061, SlotAddr::Master), vec![2, 3]),
                (Route(12182, SlotAddr::Master), vec![0, 1, 3]),
            ],
            &MultiSlotArgPattern::KeysAndLastArg,
        );

        assert_eq!(
            results.unwrap(),
            Value::Array(vec![
                Value::BulkString("1".as_bytes().to_vec()),
                Value::Nil,
                Value::Okay,
            ])
        );
    }

    #[test]
    fn test_combining_results_into_single_array_key_with_two_arg_triples() {
        // For example `JSON.MSET foo $.a bar foo2 $.f.a bar2 {foo}foo3 $.f bar3`
        let res1 = Value::Array(vec![Value::Okay]);
        let res2 = Value::Array(vec![Value::BulkString("1".as_bytes().to_vec()), Value::Nil]);
        let results = super::combine_and_sort_array_results(
            vec![res1, res2],
            &[
                (Route(5061, SlotAddr::Master), vec![3, 4, 5]),
                (Route(12182, SlotAddr::Master), vec![0, 1, 2, 6, 7, 8]),
            ],
            &MultiSlotArgPattern::KeyWithTwoArgTriples,
        );

        assert_eq!(
            results.unwrap(),
            Value::Array(vec![
                Value::BulkString("1".as_bytes().to_vec()),
                Value::Okay,
                Value::Nil
            ])
        );
    }

    #[test]
    fn test_combining_results_into_single_array_shard_with_too_few_results() {
        // A shard that returns fewer results than the number of keys routed to it
        // (e.g. `MGET k1 k2 k3 k4` where the second slot's shard returns a single value)
        // should produce an error, not a panic.
        let res1 = Value::Array(vec![Value::Nil, Value::Nil]);
        let res2 = Value::Array(vec![Value::Nil]);
        let results = super::combine_and_sort_array_results(
            vec![res1, res2],
            &[
                (Route(5061, SlotAddr::Master), vec![0, 1]),
                (Route(12182, SlotAddr::Master), vec![2, 3]),
            ],
            &MultiSlotArgPattern::KeysOnly,
        );

        let err = results.unwrap_err();
        assert_eq!(err.kind(), crate::ErrorKind::Client);
    }

    #[test]
    fn test_combining_results_into_single_array_shard_with_too_many_results() {
        // A shard that returns more results than the number of keys routed to it
        // (e.g. `MGET k1 k2 k3 k4` where the second slot's shard returns three values)
        // should produce an error, not a panic.
        let res1 = Value::Array(vec![Value::Nil, Value::Nil]);
        let res2 = Value::Array(vec![Value::Nil, Value::Nil, Value::Nil]);
        let results = super::combine_and_sort_array_results(
            vec![res1, res2],
            &[
                (Route(5061, SlotAddr::Master), vec![0, 1]),
                (Route(12182, SlotAddr::Master), vec![2, 3]),
            ],
            &MultiSlotArgPattern::KeysOnly,
        );

        let err = results.unwrap_err();
        assert_eq!(err.kind(), crate::ErrorKind::Client);
    }

    #[test]
    fn test_logical_aggregate() {
        let results = super::logical_aggregate(
            vec![
                Value::Array(vec![Value::Int(1), Value::Int(0)]),
                Value::Array(vec![Value::Int(1), Value::Int(1)]),
            ],
            LogicalAggregateOp::And,
        )
        .unwrap();

        assert_eq!(results, Value::Array(vec![Value::Int(1), Value::Int(0)]));
    }

    #[test]
    fn test_logical_aggregate_shards_with_mismatched_response_lengths() {
        // Shards respond to `SCRIPT EXISTS` with one boolean per script, so a shard
        // returning a different number of results (e.g. from a misbehaving server)
        // should produce an error, not an out-of-bounds panic.
        let results = super::logical_aggregate(
            vec![
                Value::Array(vec![Value::Int(1)]),
                Value::Array(vec![Value::Int(1), Value::Int(1)]),
            ],
            LogicalAggregateOp::And,
        );

        let err = results.unwrap_err();
        assert_eq!(err.kind(), crate::ErrorKind::UnexpectedReturnType);
    }

    #[test]
    fn test_combine_map_results() {
        let input = vec![];
        let result = super::combine_map_results(input).unwrap();
        assert_eq!(result, Value::Map(vec![]));

        let input = vec![
            Value::Array(vec![
                Value::BulkString(b"key1".to_vec()),
                Value::Int(5),
                Value::BulkString(b"key2".to_vec()),
                Value::Int(10),
            ]),
            Value::Array(vec![
                Value::BulkString(b"key1".to_vec()),
                Value::Int(3),
                Value::BulkString(b"key3".to_vec()),
                Value::Int(15),
            ]),
        ];
        let result = super::combine_map_results(input).unwrap();
        let mut expected = vec![
            (Value::BulkString(b"key1".to_vec()), Value::Int(8)),
            (Value::BulkString(b"key2".to_vec()), Value::Int(10)),
            (Value::BulkString(b"key3".to_vec()), Value::Int(15)),
        ];
        expected.sort_unstable_by(|a, b| match (&a.0, &b.0) {
            (Value::BulkString(a_bytes), Value::BulkString(b_bytes)) => a_bytes.cmp(b_bytes),
            _ => std::cmp::Ordering::Equal,
        });
        let mut result_vec = match result {
            Value::Map(v) => v,
            _ => panic!("Expected Map"),
        };
        result_vec.sort_unstable_by(|a, b| match (&a.0, &b.0) {
            (Value::BulkString(a_bytes), Value::BulkString(b_bytes)) => a_bytes.cmp(b_bytes),
            _ => std::cmp::Ordering::Equal,
        });
        assert_eq!(result_vec, expected);

        let input = vec![Value::Int(5)];
        let result = super::combine_map_results(input);
        assert_matches!(result, Err(_));
    }

    #[test]
    fn test_aggregate_array() {
        let results = super::aggregate_array(
            vec![
                Value::Array(vec![Value::Int(3), Value::Int(5)]),
                Value::Array(vec![Value::Int(1), Value::Int(7)]),
            ],
            ArrayAggregateOp::Min,
        )
        .unwrap();

        assert_eq!(results, Value::Array(vec![Value::Int(1), Value::Int(5)]));
    }

    #[test]
    fn test_aggregate_array_shards_with_mismatched_response_lengths() {
        let results = super::aggregate_array(
            vec![
                Value::Array(vec![Value::Int(1)]),
                Value::Array(vec![Value::Int(1), Value::Int(1)]),
            ],
            ArrayAggregateOp::Min,
        );

        let err = results.unwrap_err();
        assert_eq!(err.kind(), crate::ErrorKind::UnexpectedReturnType);
    }
}
