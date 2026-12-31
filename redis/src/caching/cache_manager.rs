use super::cmd::{CacheableCommand, CacheablePipeline, MultipleCachedCommandPart};
use super::sharded_lru::*;
use super::{CacheConfig, CacheMode, CacheStatistics};
use crate::cmd::{Arg, CmdRef};
use crate::known_commands::{Access, KeyPositions, KnownCommand};
use crate::{FromRedisValue, Pipeline, PushKind, Value};
use std::cmp::min;
use std::collections::HashSet;
use std::ops::Add;
use std::sync::Arc;
use std::time::{Duration, Instant};

pub(crate) enum PrepCacheItem<'a> {
    Cached(Value),
    NotCached(CacheableCommand<'a>),
    NotCacheable,
}

pub(crate) enum CachingResult<'a> {
    Item(PrepCacheItem<'a>),
    Ignored,
}

/// How a command affects the client-side cache. See `CacheManager::command_effect`.
#[derive(Clone, Copy, PartialEq, Eq)]
enum CommandEffect {
    /// Only reads data, so cached replies stay usable after it.
    Read,
    /// May write data. Cached replies for other keys stay usable, and the server
    /// invalidates the keys it writes, but a read of a written key later in the same
    /// pipeline must not be served from the cache, because the invalidation for the
    /// write has not arrived yet when the pipeline is prepared. If the written keys
    /// are not known, no later read in the pipeline may use the cache.
    MayWrite,
    /// Changes which data cached replies refer to, or whether invalidations are
    /// sent at all, so the whole cache is dropped. Declared per command in the
    /// known commands table, see `KnownCommand::invalidates_cache`.
    InvalidatesCache,
}

#[derive(Clone)]
pub(crate) struct CacheManager {
    lru: Arc<ShardedLRU>,
    pub(crate) cache_config: CacheConfig,
    epoch: usize,
}

impl CacheManager {
    pub(crate) fn new(cache_config: CacheConfig) -> Self {
        let lru = Arc::new(ShardedLRU::new(cache_config.size));
        let epoch = lru.increase_epoch();
        Self {
            lru,
            cache_config,
            epoch,
        }
    }

    // Clone the CacheManager and increase epoch from LRU,
    // this will eventually remove all keys created with previous
    // CacheManager's epoch.
    #[cfg(any(feature = "connection-manager", feature = "cluster-async"))]
    pub(crate) fn clone_and_increase_epoch(&self) -> Self {
        Self {
            lru: self.lru.clone(),
            cache_config: self.cache_config,
            epoch: self.lru.increase_epoch(),
        }
    }

    pub(crate) fn get<'a>(
        &self,
        redis_key: &'a [u8],
        redis_cmd: &'a [u8],
        redis_cmd_args: CmdArgs<'a>,
    ) -> Option<Value> {
        self.lru
            .get(redis_key, redis_cmd, redis_cmd_args, self.epoch)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn insert(
        &self,
        redis_key: &[u8],
        cmd_key: &[u8],
        cmd_args: CmdArgs<'_>,
        value: Value,
        client_side_expire_time: Instant,
        server_side_ttl_value: &Value,
        invalidation_count: usize,
    ) {
        let pttl: Result<i64, _> = FromRedisValue::from_redis_value_ref(server_side_ttl_value);
        let expire_time = match pttl {
            Ok(pttl) if pttl > 0 => {
                let server_side_expire_time =
                    Instant::now().add(Duration::from_millis(pttl as u64));
                min(server_side_expire_time, client_side_expire_time)
            }
            _ => client_side_expire_time,
        };
        self.lru.insert(
            redis_key,
            cmd_key,
            cmd_args,
            value,
            expire_time,
            self.epoch,
            invalidation_count,
        );
    }

    pub(crate) fn invalidation_count(&self, redis_key: &[u8]) -> usize {
        self.lru.invalidation_count(redis_key)
    }

    pub(crate) fn statistics(&self) -> CacheStatistics {
        self.lru.statistics.clone().into()
    }

    pub(crate) fn handle_push_value(&self, kind: &PushKind, data: &[Value]) {
        if kind != &PushKind::Invalidate {
            return;
        }
        match data.first() {
            Some(Value::Array(redis_keys)) => {
                for redis_key in redis_keys {
                    if let Ok(redis_key) = FromRedisValue::from_redis_value_ref(redis_key) {
                        self.lru.invalidate(&redis_key);
                    }
                }
            }
            // The server sends a null instead of a list of keys after FLUSHALL / FLUSHDB.
            Some(Value::Nil) => self.lru.invalidate_all(),
            _ => {}
        }
    }

    /// The command's entry in the known commands table. The first two arguments are
    /// passed, so that two-part names such as `CLIENT TRACKING` are told apart from
    /// `CLIENT GETNAME`.
    fn known_command(cmd: CmdRef<'_>) -> Option<KnownCommand> {
        cmd.arg_idx(0)
            .and_then(|name| KnownCommand::from_parts(name, cmd.arg_idx(1)))
    }

    /// How a command affects the cache, from its entry in the known commands table.
    fn command_effect(cmd: CmdRef<'_>) -> CommandEffect {
        let Some(known) = Self::known_command(cmd) else {
            // An unknown command is treated as a write, as documented for the table.
            return CommandEffect::MayWrite;
        };
        if known.invalidates_cache() {
            CommandEffect::InvalidatesCache
        } else if known.access() == Access::Write {
            CommandEffect::MayWrite
        } else {
            CommandEffect::Read
        }
    }

    /// The keys a command reads or writes, from where its entry in the known commands
    /// table says its keys are. Returns `None` if the keys cannot be told from the
    /// arguments, so that the caller treats every key as affected.
    fn command_keys<'a>(command: KnownCommand, cmd: CmdRef<'a>) -> Option<Vec<&'a [u8]>> {
        // A script may access keys it did not declare, and MIGRATE may take its keys
        // after a KEYS keyword, so neither one's keys can be told from its arguments.
        // The read-only script commands are declared ReadOnly and never reach the
        // write side of this, because the server rejects writes in them.
        if matches!(
            command,
            KnownCommand::Eval
                | KnownCommand::Evalsha
                | KnownCommand::Fcall
                | KnownCommand::Migrate
        ) {
            return None;
        }
        let args: Vec<Option<&'a [u8]>> = cmd
            .args_iter()
            .map(|arg| match arg {
                Arg::Simple(arg) => Some(arg),
                Arg::Cursor => None,
            })
            .collect();
        let arg = |index: usize| args.get(index).copied().flatten();
        let keys_from = |start: usize, count: usize| -> Option<Vec<&'a [u8]>> {
            (start..start.checked_add(count)?).map(arg).collect()
        };
        let key_count =
            |index: usize| -> Option<usize> { std::str::from_utf8(arg(index)?).ok()?.parse().ok() };
        let keys = match command.key_positions() {
            KeyPositions::Keyless(_) => return None,
            KeyPositions::First => {
                let mut keys = vec![arg(1)?];
                // SORT and GEORADIUS also write the key after STORE / STOREDIST,
                // which the table does not describe.
                if matches!(
                    command,
                    KnownCommand::Sort | KnownCommand::Georadius | KnownCommand::Georadiusbymember
                ) {
                    for (index, argument) in args.iter().enumerate().skip(2) {
                        if argument.is_some_and(|argument| {
                            argument.eq_ignore_ascii_case(b"STORE")
                                || argument.eq_ignore_ascii_case(b"STOREDIST")
                        }) {
                            keys.push(arg(index + 1)?);
                        }
                    }
                }
                keys
            }
            KeyPositions::FirstTwo => vec![arg(1)?, arg(2)?],
            KeyPositions::At(index) => vec![arg(index)?],
            KeyPositions::AllFrom(index) => keys_from(index, args.len().checked_sub(index)?)?,
            KeyPositions::AllExceptLast => keys_from(1, args.len().checked_sub(2)?)?,
            KeyPositions::Pairs => (1..args.len()).step_by(2).map(arg).collect::<Option<_>>()?,
            KeyPositions::Triples => (1..args.len()).step_by(3).map(arg).collect::<Option<_>>()?,
            KeyPositions::FirstAndAfterKeyCount(index) => {
                let mut keys = vec![arg(1)?];
                keys.extend(keys_from(index + 1, key_count(index)?)?);
                keys
            }
            KeyPositions::AfterKeyCount(index) => keys_from(index + 1, key_count(index)?)?,
            KeyPositions::PairsAfterKeyCount(index) => (0..key_count(index)?)
                .map(|key| arg(index + 1 + key * 2))
                .collect::<Option<_>>()?,
            KeyPositions::AfterStreams => {
                let streams = args.iter().position(|argument| {
                    argument.is_some_and(|argument| argument.eq_ignore_ascii_case(b"STREAMS"))
                })?;
                let rest = args.len() - streams - 1;
                if !rest.is_multiple_of(2) {
                    return None;
                }
                keys_from(streams + 1, rest / 2)?
            }
        };
        // A command without keys where keys are expected is malformed and will be
        // rejected by the server, but its effect cannot be told, so be safe.
        (!keys.is_empty()).then_some(keys)
    }

    pub(crate) fn get_cached_cmd<'a>(&self, cmd: CmdRef<'a>) -> PrepCacheItem<'a> {
        // A single command that changes the connection context (database, authenticated
        // user, tracking) makes every reply cached before it unsafe to serve after it,
        // so the whole cache is dropped. An ordinary write needs no such handling: the
        // server invalidates the keys it writes, and other keys stay cached.
        if Self::command_effect(cmd) == CommandEffect::InvalidatesCache {
            self.lru.invalidate_all();
        }
        self.prepare_cached_cmd(cmd)
    }

    fn prepare_cached_cmd<'a>(&self, cmd: CmdRef<'a>) -> PrepCacheItem<'a> {
        match self.cache_config.mode {
            CacheMode::All => self.get_cached_cmd_inner(cmd),
            CacheMode::OptIn => {
                let has_opt_in = cmd
                    .get_cache_config()
                    .as_ref()
                    .is_some_and(|c| c.enable_cache);
                if has_opt_in {
                    self.get_cached_cmd_inner(cmd)
                } else {
                    PrepCacheItem::NotCacheable
                }
            }
        }
    }

    fn calculate_expiration_time(&self, cmd: CmdRef<'_>) -> Instant {
        let client_side_ttl = cmd
            .get_cache_config()
            .as_ref()
            .and_then(|cache| cache.client_side_ttl)
            .unwrap_or(self.cache_config.default_client_ttl);

        Instant::now().add(client_side_ttl)
    }

    /// Builds the command key of the single-key variant (e.g. `GET key` for `MGET`) in the
    /// same layout as `Cmd` keeps it: concatenated arguments plus the end offset of each one,
    /// so that an entry created by `GET` is found by `MGET` and vice versa.
    fn prepare_key_buffer(
        &self,
        buffer: &mut Vec<u8>,
        args: &mut Vec<Arg<usize>>,
        single_command_name: &[u8],
        redis_key: &[u8],
        json_path_key: Option<&[u8]>,
    ) {
        buffer.clear();
        args.clear();
        for part in [Some(single_command_name), Some(redis_key), json_path_key]
            .into_iter()
            .flatten()
        {
            buffer.extend_from_slice(part);
            args.push(Arg::Simple(buffer.len()));
        }
    }

    fn extract_simple_arguments<'a>(&self, cmd: CmdRef<'a>) -> Vec<&'a [u8]> {
        cmd.args_iter()
            .skip(1) // Skip the command name
            .filter_map(|arg| match arg {
                crate::cmd::Arg::Simple(simple_arg) => Some(simple_arg),
                crate::cmd::Arg::Cursor => None,
            })
            .collect()
    }

    fn process_multi_key_arguments<'a>(
        &self,
        cmd: CmdRef<'a>,
        has_trailing_path: bool,
        single_command_name: &[u8],
        commands: &mut Vec<(usize, MultipleCachedCommandPart<'a>)>,
        response: &mut Vec<Value>,
        tail_args: &mut Vec<&'a [u8]>,
    ) {
        let mut arguments = self.extract_simple_arguments(cmd);
        let json_path_key = has_trailing_path
            .then(|| arguments.pop().inspect(|k| tail_args.push(k)))
            .flatten();
        let mut key_test_buffer: Vec<u8> = Vec::new();
        let mut key_test_args: Vec<Arg<usize>> = Vec::new();

        for (i, redis_key) in arguments.iter().enumerate() {
            self.prepare_key_buffer(
                &mut key_test_buffer,
                &mut key_test_args,
                single_command_name,
                redis_key,
                json_path_key,
            );

            match self.get(redis_key, &key_test_buffer, CmdArgs::new(&key_test_args, 0)) {
                Some(value) => response.push(value),
                None => {
                    response.push(Value::Nil);
                    commands.push((
                        i,
                        MultipleCachedCommandPart {
                            redis_key,
                            cmd_key: key_test_buffer.clone(),
                            cmd_args: key_test_args.clone(),
                            invalidation_count: self.invalidation_count(redis_key),
                        },
                    ));
                }
            }
        }
    }

    fn handle_multi_key_command<'a>(
        &self,
        cmd: CmdRef<'a>,
        command: KnownCommand,
        single_command: KnownCommand,
        client_side_expire: Instant,
    ) -> PrepCacheItem<'a> {
        let mut commands = Vec::new();
        let mut tail_args: Vec<&'a [u8]> = Vec::new();
        let mut response = Vec::new();

        let has_trailing_path = command.key_positions() == KeyPositions::AllExceptLast;

        self.process_multi_key_arguments(
            cmd,
            has_trailing_path,
            single_command.name_parts().0.as_bytes(),
            &mut commands,
            &mut response,
            &mut tail_args,
        );

        if commands.is_empty() {
            return PrepCacheItem::Cached(Value::Array(response));
        }

        PrepCacheItem::NotCached(CacheableCommand::Multiple {
            command_name: command.name_parts().0,
            commands,
            response,
            client_side_expire,
            tail_args,
        })
    }

    fn handle_single_key_command<'a>(
        &self,
        cmd: CmdRef<'a>,
        client_side_expire: Instant,
    ) -> PrepCacheItem<'a> {
        let redis_key = match cmd.arg_idx(1) {
            Some(key) => key,
            None => return PrepCacheItem::NotCacheable,
        };

        // The argument offsets are part of the key, otherwise commands whose arguments
        // concatenate to the same bytes (`HMGET h a b` and `HMGET h ab`) share an entry.
        let cmd_key = cmd.data();
        let (offsets, base) = cmd.arg_offsets();
        let cmd_args = CmdArgs::new(offsets, base);

        if let Some(value) = self.get(redis_key, cmd_key, cmd_args) {
            return PrepCacheItem::Cached(value);
        }

        PrepCacheItem::NotCached(CacheableCommand::Single(
            crate::caching::cmd::SingleCachedCommand {
                redis_key,
                cmd_key,
                cmd_args,
                cmd,
                client_side_expire,
                invalidation_count: self.invalidation_count(redis_key),
            },
        ))
    }

    /// Checks if there is enough information to resolve Cmd exists in cache,
    /// if it exists then returns PrepCacheItem::Cached.
    /// If there isn't enough information in cache but Cmd is cacheable then packs enough information
    /// into CacheableCommand and returns PrepareCacheResult::NotCached.
    /// If Cmd doesn't support client side caching then it returns PrepareCacheResult::NotCacheable.
    fn get_cached_cmd_inner<'a>(&self, cmd: CmdRef<'a>) -> PrepCacheItem<'a> {
        if cmd.encoded_len() < 2 {
            return PrepCacheItem::NotCacheable;
        }

        let Some(command) = cmd
            .arg_idx(0)
            .and_then(|name| KnownCommand::from_parts(name, cmd.arg_idx(1)))
        else {
            return PrepCacheItem::NotCacheable;
        };

        match command.access() {
            Access::Cached => {
                self.handle_single_key_command(cmd, self.calculate_expiration_time(cmd))
            }
            Access::CachedPerKey(single) => self.handle_multi_key_command(
                cmd,
                command,
                single,
                self.calculate_expiration_time(cmd),
            ),
            Access::ReadOnly | Access::Write => PrepCacheItem::NotCacheable,
        }
    }

    /// Creates new Pipeline and stores enough information in CacheablePipeline
    /// to resolve it when redis responses back.
    pub(crate) fn get_cached_pipeline<'a>(
        &self,
        requested_pipeline: &'a Pipeline,
    ) -> (CacheablePipeline<'a>, Pipeline, (usize, usize)) {
        let mut commands = vec![];
        let transaction_mode = requested_pipeline.transaction_mode;
        let mut packed_pipeline = Pipeline::new();

        // A read later in the pipeline than a write of its key goes to the server
        // and its reply is not stored, because the invalidation for the write has
        // not arrived yet when the pipeline is prepared. A write of other keys does
        // not stop it from using the cache: `SET foo` does not prevent `GET bar`
        // from being served from the cache or stored in it. If a write's keys are
        // not known, as with a script, which may access keys it did not declare,
        // or an unknown command, every later read goes to the server. Reads before
        // a write may still use the cache, because they precede it in the
        // pipeline's order, and an ordinary write does not drop cached replies for
        // other keys; the server invalidates the keys it writes.
        //
        // A command that changes the connection context drops the whole cache,
        // because replies cached before it may refer to other data after it, and
        // later reads in the same pipeline are not stored either: they may have
        // been read in another database or as another user, or with tracking off,
        // so caching them could serve them later in the wrong context or without
        // invalidation.
        //
        // CLIENT CACHING only decides whether the next command is tracked, so it
        // does not drop the cache. The next command still goes to the server, so
        // that the server sees it as the command CLIENT CACHING applies to, and
        // its reply is not stored.
        let mut written_keys: HashSet<Vec<u8>> = HashSet::new();
        let mut bypass_all = false;
        let mut bypass_next = false;
        for cmd in requested_pipeline.cmd_iter() {
            let known = Self::known_command(cmd);
            let bypass_cache = bypass_all
                || bypass_next
                || (!written_keys.is_empty()
                    && known.is_some_and(|known| {
                        matches!(known.access(), Access::Cached | Access::CachedPerKey(_))
                            && Self::command_keys(known, cmd).is_none_or(|keys| {
                                keys.iter().any(|key| written_keys.contains::<[u8]>(key))
                            })
                    }));
            bypass_next = false;
            if cmd.is_ignored() {
                commands.push(CachingResult::Ignored);
                packed_pipeline.add_command_ref(cmd);
            } else {
                let cacheable_command = if bypass_cache {
                    PrepCacheItem::NotCacheable
                } else {
                    self.prepare_cached_cmd(cmd)
                };
                match cacheable_command {
                    PrepCacheItem::Cached(_) => {}
                    PrepCacheItem::NotCached(ref cc) => {
                        cc.pack_command(self, &mut packed_pipeline);
                    }
                    PrepCacheItem::NotCacheable => {
                        // It must be added to packed_pipeline manually, since it's not packed via pack_command.
                        packed_pipeline.add_command_ref(cmd);
                    }
                }
                commands.push(CachingResult::Item(cacheable_command));
            }
            // The command's own effect applies to the reads after it.
            match known {
                Some(KnownCommand::ClientCaching) => bypass_next = true,
                Some(known) if known.invalidates_cache() => {
                    self.lru.invalidate_all();
                    bypass_all = true;
                }
                Some(known) if known.access() == Access::Write => {
                    match Self::command_keys(known, cmd) {
                        Some(keys) => {
                            written_keys.extend(keys.into_iter().map(<[u8]>::to_vec));
                        }
                        None => bypass_all = true,
                    }
                }
                Some(_) => {}
                // An unknown command is treated as a write of unknown keys, as
                // documented for the table.
                None => bypass_all = true,
            }
        }

        let pipeline_response_counts = if transaction_mode {
            packed_pipeline.atomic();
            (packed_pipeline.len() + 1, 1)
        } else {
            (0, packed_pipeline.len())
        };
        let cp = CacheablePipeline {
            commands,
            transaction_mode,
        };
        (cp, packed_pipeline, pipeline_response_counts)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Cmd;
    use rstest::rstest;

    #[test]
    fn test_custom_command_ttl() {
        let redis_key = b"test_redis_key".as_slice();
        let redis_key_2 = b"test_redis_key_2".as_slice();
        let redis_key_3 = b"test_redis_key_3".as_slice();
        let cmd = crate::cmd("HGET")
            .arg("test_redis_key")
            .arg("field")
            .clone();
        let cmd = CmdRef::from_cmd(&cmd);
        let cmd_key = cmd.data();
        let (offsets, base) = cmd.arg_offsets();
        let cmd_args = CmdArgs::new(offsets, base);

        let cache_manager = CacheManager::new(CacheConfig::new());
        let secs_10 = Instant::now().add(Duration::from_secs(10));
        let ms_5 = Instant::now().add(Duration::from_millis(5));
        let ms_50 = Instant::now().add(Duration::from_millis(50));

        cache_manager.insert(
            redis_key,
            cmd_key,
            cmd_args,
            Value::Int(1),
            secs_10,
            &Value::Int(5),
            0,
        );
        cache_manager.insert(
            redis_key_2,
            cmd_key,
            cmd_args,
            Value::Int(2),
            ms_5,
            &Value::Int(500),
            0,
        );
        cache_manager.insert(
            redis_key_3,
            cmd_key,
            cmd_args,
            Value::Int(3),
            ms_50,
            &Value::Int(500),
            0,
        );

        assert_eq!(
            cache_manager.get(redis_key, cmd_key, cmd_args),
            Some(Value::Int(1))
        );
        assert_eq!(
            cache_manager.get(redis_key_2, cmd_key, cmd_args),
            Some(Value::Int(2))
        );
        assert_eq!(
            cache_manager.get(redis_key_3, cmd_key, cmd_args),
            Some(Value::Int(3))
        );

        std::thread::sleep(Duration::from_millis(6));
        assert_eq!(
            cache_manager.get(redis_key, cmd_key, cmd_args),
            None,
            "Key must be expired, server value must be picked"
        );
        assert_eq!(
            cache_manager.get(redis_key_2, cmd_key, cmd_args),
            None,
            "Key must be expired, client value must be picked"
        );
        assert_eq!(
            cache_manager.get(redis_key_3, cmd_key, cmd_args),
            Some(Value::Int(3)),
            "Key must be alive, client value must be picked"
        );
    }

    #[rstest]
    #[case::hmget(
        crate::cmd("HMGET").arg("hash").arg("a").arg("b").clone(),
        crate::cmd("HMGET").arg("hash").arg("ab").clone()
    )]
    #[case::getrange(
        crate::cmd("GETRANGE").arg("str").arg(1).arg(23).clone(),
        crate::cmd("GETRANGE").arg("str").arg(12).arg(3).clone()
    )]
    fn test_argument_boundaries_are_part_of_cmd_key(#[case] first: Cmd, #[case] second: Cmd) {
        let cache_manager = CacheManager::new(CacheConfig::new());
        let expire = Instant::now().add(Duration::from_secs(10));

        let PrepCacheItem::NotCached(CacheableCommand::Single(scc)) =
            cache_manager.get_cached_cmd(CmdRef::from_cmd(&first))
        else {
            panic!("first command must be cacheable and not cached yet");
        };
        cache_manager.insert(
            scc.redis_key,
            scc.cmd_key,
            scc.cmd_args,
            Value::Int(1),
            expire,
            &Value::Nil,
            scc.invalidation_count,
        );
        assert!(matches!(
            cache_manager.get_cached_cmd(CmdRef::from_cmd(&first)),
            PrepCacheItem::Cached(Value::Int(1))
        ));
        assert!(
            matches!(
                cache_manager.get_cached_cmd(CmdRef::from_cmd(&second)),
                PrepCacheItem::NotCached(_)
            ),
            "{second:?} must not be served from the cache entry of {first:?}"
        );
    }

    #[test]
    fn test_get_and_mget_share_cache_entries() {
        let cache_manager = CacheManager::new(CacheConfig::new());
        let expire = Instant::now().add(Duration::from_secs(10));

        let get = crate::cmd("GET").arg("key").clone();
        let PrepCacheItem::NotCached(CacheableCommand::Single(scc)) =
            cache_manager.get_cached_cmd(CmdRef::from_cmd(&get))
        else {
            panic!("GET must be cacheable and not cached yet");
        };
        cache_manager.insert(
            scc.redis_key,
            scc.cmd_key,
            scc.cmd_args,
            Value::Int(2),
            expire,
            &Value::Nil,
            scc.invalidation_count,
        );
        let mget = crate::cmd("MGET").arg("key").clone();
        assert!(matches!(
            cache_manager.get_cached_cmd(CmdRef::from_cmd(&mget)),
            PrepCacheItem::Cached(Value::Array(values)) if values == vec![Value::Int(2)]
        ));
    }

    #[test]
    fn test_typed_and_manual_commands_share_an_entry() {
        let cache_manager = CacheManager::new(CacheConfig::new());
        let expire = Instant::now().add(Duration::from_secs(10));

        let typed_get = Cmd::get("key");
        let PrepCacheItem::NotCached(CacheableCommand::Single(scc)) =
            cache_manager.get_cached_cmd(CmdRef::from_cmd(&typed_get))
        else {
            panic!("GET must be cacheable and not cached yet");
        };
        cache_manager.insert(
            scc.redis_key,
            scc.cmd_key,
            scc.cmd_args,
            Value::Int(2),
            expire,
            &Value::Nil,
            scc.invalidation_count,
        );

        let manual_get = crate::cmd("GET").arg("key").clone();
        assert!(matches!(
            cache_manager.get_cached_cmd(CmdRef::from_cmd(&manual_get)),
            PrepCacheItem::Cached(Value::Int(2))
        ));
        assert!(matches!(
            cache_manager.get_cached_cmd(CmdRef::from_cmd(&typed_get)),
            PrepCacheItem::Cached(Value::Int(2))
        ));

        // Names are matched without regard to case.
        let lowercase_get = crate::cmd("get").arg("key").clone();
        assert!(matches!(
            cache_manager.get_cached_cmd(CmdRef::from_cmd(&lowercase_get)),
            PrepCacheItem::NotCached(_)
        ));

        // The same arguments under a different command must not share the entry.
        let strlen = Cmd::strlen("key");
        assert!(matches!(
            cache_manager.get_cached_cmd(CmdRef::from_cmd(&strlen)),
            PrepCacheItem::NotCached(_)
        ));
    }

    #[test]
    fn test_invalidate_push_messages() {
        let redis_key = b"test_redis_key".as_slice();
        let redis_key_2 = b"test_redis_key_2".as_slice();
        let redis_key_3 = b"test_redis_key_3".as_slice();
        let cmd = crate::cmd("HGET")
            .arg("test_redis_key")
            .arg("field")
            .clone();
        let cmd = CmdRef::from_cmd(&cmd);
        let cmd_key = cmd.data();
        let (offsets, base) = cmd.arg_offsets();
        let cmd_args = CmdArgs::new(offsets, base);

        let cache_manager = CacheManager::new(CacheConfig::new());
        let secs_10 = Instant::now().add(Duration::from_secs(10));
        let do_inserts = || {
            for (i, key) in [redis_key, redis_key_2, redis_key_3]
                .into_iter()
                .enumerate()
            {
                cache_manager.insert(
                    key,
                    cmd_key,
                    cmd_args,
                    Value::Int(i as i64),
                    secs_10,
                    &Value::Int(-1),
                    0,
                );
            }
        };

        do_inserts();
        // A single invalidation message can carry several keys.
        cache_manager.handle_push_value(
            &PushKind::Invalidate,
            &[Value::Array(vec![
                Value::BulkString(redis_key.to_vec()),
                Value::BulkString(redis_key_2.to_vec()),
            ])],
        );
        assert_eq!(cache_manager.get(redis_key, cmd_key, cmd_args), None);
        assert_eq!(cache_manager.get(redis_key_2, cmd_key, cmd_args), None);
        assert_eq!(
            cache_manager.get(redis_key_3, cmd_key, cmd_args),
            Some(Value::Int(2))
        );

        do_inserts();
        // FLUSHALL / FLUSHDB are reported with a null instead of a list of keys.
        cache_manager.handle_push_value(&PushKind::Invalidate, &[Value::Nil]);
        assert_eq!(cache_manager.get(redis_key, cmd_key, cmd_args), None);
        assert_eq!(cache_manager.get(redis_key_2, cmd_key, cmd_args), None);
        assert_eq!(cache_manager.get(redis_key_3, cmd_key, cmd_args), None);
    }

    #[test]
    #[cfg(feature = "connection-manager")]
    fn test_epoch_on_shared_cache_managers() {
        let redis_key = b"test_redis_key".as_slice();
        let redis_key_2 = b"test_redis_key_2".as_slice();
        let redis_key_3 = b"test_redis_key_3".as_slice();
        let cmd = crate::cmd("HGET")
            .arg("test_redis_key")
            .arg("field")
            .clone();
        let cmd = CmdRef::from_cmd(&cmd);
        let cmd_key = cmd.data();
        let (offsets, base) = cmd.arg_offsets();
        let cmd_args = CmdArgs::new(offsets, base);

        let shared_cache_manager = CacheManager::new(CacheConfig::new());

        let cache_manager_1 = shared_cache_manager.clone_and_increase_epoch();
        let cache_manager_2 = shared_cache_manager.clone_and_increase_epoch();
        let cache_manager_3 = shared_cache_manager.clone_and_increase_epoch();

        let secs_10 = Instant::now().add(Duration::from_secs(10));

        let do_inserts = |cm1: &CacheManager, cm2: &CacheManager, cm3: &CacheManager| {
            cm1.insert(
                redis_key,
                cmd_key,
                cmd_args,
                Value::Int(1),
                secs_10,
                &Value::Int(5),
                0,
            );
            cm2.insert(
                redis_key_2,
                cmd_key,
                cmd_args,
                Value::Int(2),
                secs_10,
                &Value::Int(5),
                0,
            );
            cm3.insert(
                redis_key_3,
                cmd_key,
                cmd_args,
                Value::Int(3),
                secs_10,
                &Value::Int(5),
                0,
            );
        };

        let do_hit_gets = |cm1: &CacheManager, cm2: &CacheManager, cm3: &CacheManager| {
            assert_eq!(cm1.get(redis_key, cmd_key, cmd_args), Some(Value::Int(1)));
            assert_eq!(cm2.get(redis_key_2, cmd_key, cmd_args), Some(Value::Int(2)));
            assert_eq!(cm3.get(redis_key_3, cmd_key, cmd_args), Some(Value::Int(3)));
        };

        let do_miss_gets = |cm1: &CacheManager, cm2: &CacheManager, cm3: &CacheManager| {
            assert_eq!(cm1.get(redis_key, cmd_key, cmd_args), None);
            assert_eq!(cm2.get(redis_key_2, cmd_key, cmd_args), None);
            assert_eq!(cm3.get(redis_key_3, cmd_key, cmd_args), None);
        };

        do_inserts(&cache_manager_1, &cache_manager_2, &cache_manager_3);
        do_hit_gets(&cache_manager_1, &cache_manager_2, &cache_manager_3);
        // Different CacheManagers has different epochs so all must return None
        do_miss_gets(&cache_manager_2, &cache_manager_3, &cache_manager_1);

        // Check when only one CacheManager has increased the epoch
        do_inserts(&cache_manager_1, &cache_manager_2, &cache_manager_3);
        do_hit_gets(&cache_manager_1, &cache_manager_2, &cache_manager_3);

        let cache_manager_1 = cache_manager_1.clone_and_increase_epoch();
        assert_eq!(cache_manager_1.get(redis_key, cmd_key, cmd_args), None);

        assert_eq!(
            cache_manager_2.get(redis_key_2, cmd_key, cmd_args),
            Some(Value::Int(2))
        );
        assert_eq!(
            cache_manager_3.get(redis_key_3, cmd_key, cmd_args),
            Some(Value::Int(3))
        );
    }

    /// A cache primed as earlier `GET key` and `GET other` replies would prime it.
    /// Every case below starts from its own primed cache, so that one case cannot
    /// empty the cache for the next.
    fn primed_cache_manager() -> CacheManager {
        let cache_manager = CacheManager::new(CacheConfig::new());
        let expire = Instant::now().add(Duration::from_secs(10));
        for (key, value) in [("key", 1), ("other", 2)] {
            let get = crate::cmd("GET").arg(key).clone();
            let PrepCacheItem::NotCached(CacheableCommand::Single(scc)) =
                cache_manager.get_cached_cmd(CmdRef::from_cmd(&get))
            else {
                panic!("GET {key} must be cacheable and not cached yet");
            };
            cache_manager.insert(
                scc.redis_key,
                scc.cmd_key,
                scc.cmd_args,
                Value::Int(value),
                expire,
                &Value::Nil,
                scc.invalidation_count,
            );
        }
        cache_manager
    }

    fn assert_get(cache_manager: &CacheManager, key: &str, expected: Option<i64>) {
        let get = crate::cmd("GET").arg(key).clone();
        match (
            cache_manager.get_cached_cmd(CmdRef::from_cmd(&get)),
            expected,
        ) {
            (PrepCacheItem::Cached(Value::Int(value)), Some(expected)) => {
                assert_eq!(value, expected, "GET {key}");
            }
            (PrepCacheItem::NotCached(_), None) => {}
            (item, expected) => panic!(
                "GET {key}: expected {}, got {}",
                if expected.is_some() {
                    "a cache hit"
                } else {
                    "a cache miss"
                },
                match item {
                    PrepCacheItem::Cached(_) => "a cache hit",
                    PrepCacheItem::NotCached(_) => "a cache miss",
                    PrepCacheItem::NotCacheable => "not cacheable",
                }
            ),
        }
    }

    #[test]
    fn test_pipeline_of_reads_only_uses_the_cache() {
        let cache_manager = primed_cache_manager();

        let mut reads = crate::pipe();
        reads.cmd("PING");
        reads.cmd("GET").arg("key");
        // A two-part read that does not change the connection context.
        reads.cmd("CLIENT").arg("GETNAME");
        reads.cmd("GET").arg("other");
        let (cacheable, packed, _) = cache_manager.get_cached_pipeline(&reads);
        assert!(matches!(
            cacheable.commands[1],
            CachingResult::Item(PrepCacheItem::Cached(Value::Int(1)))
        ));
        assert!(matches!(
            cacheable.commands[3],
            CachingResult::Item(PrepCacheItem::Cached(Value::Int(2)))
        ));
        // Only PING and CLIENT GETNAME are sent to the server.
        assert_eq!(packed.len(), 2);
    }

    #[test]
    fn test_pipeline_read_before_a_write_uses_the_cache() {
        let cache_manager = primed_cache_manager();

        let mut pipeline = crate::pipe();
        pipeline.cmd("GET").arg("key");
        pipeline.cmd("SET").arg("key").arg(3).ignore();
        let (cacheable, packed, _) = cache_manager.get_cached_pipeline(&pipeline);
        // The read precedes the write, so the cached reply is still in order.
        assert!(matches!(
            cacheable.commands[0],
            CachingResult::Item(PrepCacheItem::Cached(Value::Int(1)))
        ));
        assert_eq!(packed.len(), 1);
    }

    #[test]
    fn test_pipeline_read_after_a_write_is_not_served_from_cache() {
        // Each write gets a freshly primed cache. The writes name the key they
        // write, including the two-part write, so a read of the other key in the
        // same pipeline still uses the cache.
        for write in [
            vec!["SET", "key", "3"],
            vec!["DEL", "key"],
            vec!["set", "key", "3"],
            vec!["MSET", "key", "3", "third", "4"],
            vec!["XGROUP", "CREATE", "key", "group", "0"],
            // SORT also writes the key after STORE.
            vec!["SORT", "third", "STORE", "key"],
        ] {
            let cache_manager = primed_cache_manager();

            let mut pipeline = crate::pipe();
            pipeline.cmd(write[0]).arg(&write[1..]).ignore();
            pipeline.cmd("GET").arg("key");
            pipeline.cmd("GET").arg("other");
            let (cacheable, packed, _) = cache_manager.get_cached_pipeline(&pipeline);
            // NotCacheable, not NotCached: the GET is sent as-is and its reply
            // is not stored, so no PTTL is packed for it either.
            assert!(
                matches!(
                    cacheable.commands[1],
                    CachingResult::Item(PrepCacheItem::NotCacheable)
                ),
                "GET key after {write:?} in one pipeline must go to the server"
            );
            assert!(
                matches!(
                    cacheable.commands[2],
                    CachingResult::Item(PrepCacheItem::Cached(Value::Int(2)))
                ),
                "GET other after {write:?} in one pipeline must use the cache"
            );
            assert_eq!(packed.len(), 2, "GET key after {write:?} must be packed");
            // The write does not drop the whole cache: the other key stays
            // cached, and the server invalidates the written key.
            assert_get(&cache_manager, "other", Some(2));
        }
    }

    #[test]
    fn test_pipeline_read_after_a_write_of_unknown_keys_is_not_served_from_cache() {
        // Each command gets a freshly primed cache. A script may access keys it
        // did not declare, so even a read of a key it did not name must go to the
        // server. An unknown command is treated the same way.
        for write in [
            vec!["EVAL", "return 1", "1", "key"],
            vec!["EVALSHA", "0123456789abcdef", "1", "key"],
            vec!["FCALL", "function", "1", "key"],
            vec!["NOSUCHCOMMAND", "key"],
        ] {
            let cache_manager = primed_cache_manager();

            let mut pipeline = crate::pipe();
            pipeline.cmd(write[0]).arg(&write[1..]).ignore();
            pipeline.cmd("GET").arg("key");
            pipeline.cmd("GET").arg("other");
            let (cacheable, packed, _) = cache_manager.get_cached_pipeline(&pipeline);
            for index in [1, 2] {
                assert!(
                    matches!(
                        cacheable.commands[index],
                        CachingResult::Item(PrepCacheItem::NotCacheable)
                    ),
                    "read {index} after {write:?} in one pipeline must go to the server"
                );
            }
            assert_eq!(packed.len(), 3, "reads after {write:?} must be packed");
            // The cache itself is not dropped: the server invalidates the keys
            // the command actually writes.
            assert_get(&cache_manager, "other", Some(2));
        }

        // The read-only script commands cannot write, so reads after them may
        // still use the cache.
        for read in [
            vec!["EVAL_RO", "return 1", "1", "key"],
            vec!["EVALSHA_RO", "0123456789abcdef", "1", "key"],
            vec!["FCALL_RO", "function", "1", "key"],
        ] {
            let cache_manager = primed_cache_manager();

            let mut pipeline = crate::pipe();
            pipeline.cmd(read[0]).arg(&read[1..]).ignore();
            pipeline.cmd("GET").arg("key");
            let (cacheable, packed, _) = cache_manager.get_cached_pipeline(&pipeline);
            assert!(
                matches!(
                    cacheable.commands[1],
                    CachingResult::Item(PrepCacheItem::Cached(Value::Int(1)))
                ),
                "GET key after {read:?} in one pipeline must use the cache"
            );
            assert_eq!(packed.len(), 1, "only {read:?} must be packed");
        }
    }

    #[test]
    fn test_pipeline_client_caching_bypasses_only_the_next_command() {
        let cache_manager = primed_cache_manager();

        let mut pipeline = crate::pipe();
        pipeline.cmd("CLIENT").arg("CACHING").arg("NO").ignore();
        pipeline.cmd("GET").arg("key");
        pipeline.cmd("GET").arg("other");
        let (cacheable, packed, _) = cache_manager.get_cached_pipeline(&pipeline);
        // CLIENT CACHING applies to the next command the server sees, so that
        // command goes to the server and its reply is not stored. It does not
        // drop the cache, so the read after it still uses the cache.
        assert!(matches!(
            cacheable.commands[1],
            CachingResult::Item(PrepCacheItem::NotCacheable)
        ));
        assert!(matches!(
            cacheable.commands[2],
            CachingResult::Item(PrepCacheItem::Cached(Value::Int(2)))
        ));
        assert_eq!(packed.len(), 2);
        assert_get(&cache_manager, "key", Some(1));
        assert_get(&cache_manager, "other", Some(2));
    }

    #[test]
    fn test_pipeline_multi_key_read_after_a_write_is_not_served_from_cache() {
        let cache_manager = primed_cache_manager();

        let mut pipeline = crate::pipe();
        pipeline.cmd("SET").arg("key").arg(3);
        pipeline.cmd("MGET").arg("other");
        pipeline.cmd("MGET").arg("key").arg("other");
        let (cacheable, packed, _) = cache_manager.get_cached_pipeline(&pipeline);
        // A multi-key read that does not name the written key uses the cache,
        // one that does goes to the server as a whole.
        assert!(matches!(
            cacheable.commands[1],
            CachingResult::Item(PrepCacheItem::Cached(Value::Array(ref values)))
                if *values == vec![Value::Int(2)]
        ));
        assert!(matches!(
            cacheable.commands[2],
            CachingResult::Item(PrepCacheItem::NotCacheable)
        ));
        assert_eq!(packed.len(), 2);
        assert_get(&cache_manager, "other", Some(2));
    }

    #[test]
    fn test_pipeline_read_after_a_context_change_is_not_served_from_cache() {
        // Each command gets a freshly primed cache. These change the database,
        // the authenticated user or client tracking, so replies cached before
        // them may refer to other data, or no invalidation may follow.
        for change in [
            vec!["SELECT", "1"],
            vec!["select", "1"],
            vec!["AUTH", "password"],
            vec!["HELLO", "3"],
            vec!["RESET"],
            vec!["CLIENT", "TRACKING", "OFF"],
            vec!["CLIENT", "REPLY", "OFF"],
            vec!["SWAPDB", "0", "1"],
            vec!["FLUSHDB"],
        ] {
            let cache_manager = primed_cache_manager();

            let mut pipeline = crate::pipe();
            pipeline.cmd(change[0]).arg(&change[1..]).ignore();
            pipeline.cmd("GET").arg("key");
            let (cacheable, packed, _) = cache_manager.get_cached_pipeline(&pipeline);
            assert!(
                matches!(
                    cacheable.commands[1],
                    CachingResult::Item(PrepCacheItem::NotCacheable)
                ),
                "GET after {change:?} in one pipeline must go to the server"
            );
            assert_eq!(packed.len(), 2, "GET after {change:?} must be packed");
            // The whole cache is dropped, including keys the command did not name.
            assert_get(&cache_manager, "key", None);
            assert_get(&cache_manager, "other", None);
        }
    }

    #[test]
    fn test_single_write_keeps_other_keys_and_single_context_change_drops_the_cache() {
        let cache_manager = primed_cache_manager();
        let set = crate::cmd("SET").arg("key").arg(3).clone();
        assert!(matches!(
            cache_manager.get_cached_cmd(CmdRef::from_cmd(&set)),
            PrepCacheItem::NotCacheable
        ));
        assert_get(&cache_manager, "other", Some(2));

        let cache_manager = primed_cache_manager();
        let select = crate::cmd("SELECT").arg(1).clone();
        assert!(matches!(
            cache_manager.get_cached_cmd(CmdRef::from_cmd(&select)),
            PrepCacheItem::NotCacheable
        ));
        assert_get(&cache_manager, "key", None);
        assert_get(&cache_manager, "other", None);

        // CLIENT CACHING only decides whether the next command is tracked, so a
        // single one drops nothing either.
        let cache_manager = primed_cache_manager();
        let caching = crate::cmd("CLIENT").arg("CACHING").arg("NO").clone();
        assert!(matches!(
            cache_manager.get_cached_cmd(CmdRef::from_cmd(&caching)),
            PrepCacheItem::NotCacheable
        ));
        assert_get(&cache_manager, "key", Some(1));
        assert_get(&cache_manager, "other", Some(2));

        // A two-part read that does not change the context drops nothing.
        let cache_manager = primed_cache_manager();
        let getname = crate::cmd("CLIENT").arg("GETNAME").clone();
        assert!(matches!(
            cache_manager.get_cached_cmd(CmdRef::from_cmd(&getname)),
            PrepCacheItem::NotCacheable
        ));
        assert_get(&cache_manager, "key", Some(1));
        assert_get(&cache_manager, "other", Some(2));
    }
}
