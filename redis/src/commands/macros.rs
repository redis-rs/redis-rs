// Generate implementation for function skeleton, we use this for `AsyncTypedCommands` because we want to be able to handle having a return type specified or unspecified with a fallback

/// Selects a value depending on whether the first argument is `RedisResult`
///
/// The following `$action`s (second argument) are supported:
///
/// * `strip_redisresult` - If `$selector` is a `RedisResult<SomeType>`, yield `SomeType`.
///   Otherwise, yield the unmodified `$selector`.
///
///   This action does not take a `$target` argument, as it operates directly on `$selector`.
/// * `try` - If `$selector` is a `RedisResult<...>`, yield `$target?`, otherwise `$target`.
/// * `wrap_ok` - If `$selector` is a `RedisResult<...>`, yield `Ok($target)`, otherwise `$target`.
/// * `wrap_redisresult` - If `$selector` is a `RedisResult<...>`, yield `RedisResult<$target>`,
///   otherwise `$target`.
///
/// # Arguments
///
/// * `$selector` -  If it's a `RedisResult`, yield the result of executing `$action` on `$target`.
///   Otherwise, yield the unmodified `$target`.
/// * `$action` - The action to take. See this function's description for available actions.
/// * `$target` - The target `tt` to take the action on.
macro_rules! if_redisresult {
    ((RedisResult<$type:ty>), strip_redisresult) => {
        ($type)
    };
    ((RedisResult<$unused:ty>), try, $target:tt) => {
        (($target)?)
    };
    ((RedisResult<$unused:ty>), wrap_ok, $target:tt) => {
        (Ok($target))
    };
    ((RedisResult<$unused:ty>), wrap_redisresult, $target:tt) => {
        (RedisResult<$target>)
    };
    ($other_type:ty, $i:ident, $target:tt) => {
        $target
    };
    ($other_type:ty, $i:ident) => {
        $other_type
    };
}

/// Converts the returned value for typed commands
///
/// This macro is used to resolve the `via` for typed commands
///
/// For typed commands without a `via`, the `$body` is used as is. (The `$body` return value is
/// converted by `$rettype`'s [`FromRedisValue`](crate::FromRedisValue) implementation)
///
/// For typed commands with `via`, the `$ret_conv_fn` gets applied to `$body`.
///
/// # Arguments
///
/// * `$ret_conv_fn` - (optional) If present, convert `$body`'s output  using this function. It
///   has to take a `Value` as input and map it to `Result<T, ParsingError>`, where `T` is the typed
///   commands final output type. If missing, `$body` is returned as is.
/// * `$body` - The command's implementation. It has to yield a `Value`
macro_rules! convert_ret {
    ($ret_conv_fn:ident, { $($body:tt)* }) => {
        Ok($ret_conv_fn({ $($body)* }?)?)
    };
    (, { $($body:tt)* }) => {
        $($body)*
    };
}

/// Attaches a command's `reply_hook` to the command that `$target` builds.
///
/// `cmd` takes an owned [`Cmd`](crate::Cmd). `pipeline` takes a pipeline whose last command is
/// the one to change.
macro_rules! attach_reply_hook {
    ($kind:ident, , $target:expr) => {
        $target
    };
    (cmd, $hook:ident, $target:expr) => {{
        let mut cmd = $target;
        cmd.set_reply_hook($hook);
        cmd
    }};
    (pipeline, $hook:ident, $target:expr) => {
        $target.set_reply_hook($hook)
    };
}

#[cfg(feature = "aio")]
macro_rules! implement_command_async {
    // Expand the `Generic` return type to `RV`
    (
        $(#[$attr:meta])+
        fn $name:ident<$($tyargs:ident : $ty:ident),*>(
            $($argname:ident: $argty:ty),*) -> Generic $(via $ret_conv_fn:ident)?
    ) => {
        implement_command_async!(
            $(#[$attr])+
            fn $name<$($tyargs : $ty,)* RV: FromRedisValue>(
                $($argname: $argty),*) -> RV $(via $ret_conv_fn)?
        );
    };

    // Expand the `RedisResult<Generic>` return type to `RedisResult<RV>`
    (
        $(#[$attr:meta])+
        fn $name:ident<$($tyargs:ident : $ty:ident),*>(
            $($argname:ident: $argty:ty),*) -> (RedisResult<Generic>) $(via $ret_conv_fn:ident)?
    ) => {
        implement_command_async!(
            $(#[$attr])+
            fn $name<$($tyargs : $ty,)* RV: FromRedisValue>(
                $($argname: $argty),*) -> (RedisResult<RV>) $(via $ret_conv_fn)?
        );
    };

    // Actual implementation of the command
    (
        $(#[$attr:meta])+
        fn $name:ident<$($tyargs:ident : $ty:ident),*>(
            $($argname:ident: $argty:ty),*) -> $rettype:tt $(via $ret_conv_fn:ident)?
    ) => {
        $(#[$attr])*
        #[inline]
        #[allow(clippy::extra_unused_lifetimes, clippy::needless_lifetimes)]
        fn $name<$($tyargs: $ty + Send + Sync,)*>(
            &mut self
            $(, $argname: $argty)*
        ) -> impl Future<Output = RedisResult<if_redisresult!($rettype, strip_redisresult)>> + Send

        {
            async move {
                convert_ret!($($ret_conv_fn)?, {
                    if_redisresult!($rettype, try, (Cmd::$name($($argname),*)))
                        .query_async(self)
                        .await
                    })
            }
        }
    };
}

macro_rules! implement_command_sync {
    // Expand the `Generic` return type to `RV`
    (
        $(#[$attr:meta])+
        fn $name:ident<$($tyargs:ident : $ty:ident),*>(
            $($argname:ident: $argty:ty),*) -> Generic $(via $ret_conv_fn:ident)?
    ) => {
        implement_command_sync!(
            $(#[$attr])+
            fn $name<$($tyargs : $ty,)* RV: FromRedisValue>(
                $($argname: $argty),*) -> RV $(via $ret_conv_fn)?
        );
    };

    // Expand the `Generic` return type to `RedisResult<RV>`
    (
        $(#[$attr:meta])+
        fn $name:ident<$($tyargs:ident : $ty:ident),*>(
            $($argname:ident: $argty:ty),*) -> (RedisResult<Generic>) $(via $ret_conv_fn:ident)?
    ) => {
        implement_command_sync!(
            $(#[$attr])+
            fn $name<$($tyargs : $ty,)* RV: FromRedisValue>(
                $($argname: $argty),*) -> (RedisResult<RV>) $(via $ret_conv_fn)?
        );
    };

    // Actual implementation of the command
    (
        $(#[$attr:meta])+
        fn $name:ident<$($tyargs:ident : $ty:ident),*>(
            $($argname:ident: $argty:ty),*) -> $rettype:tt $(via $ret_conv_fn:ident)?
    ) => {
        $(#[$attr])*
        #[inline]
        #[allow(clippy::extra_unused_lifetimes, clippy::needless_lifetimes)]
        fn $name<$($tyargs: $ty + Send + Sync,)*>(
            &mut self
            $(, $argname: $argty)*
        ) -> RedisResult<if_redisresult!($rettype, strip_redisresult)>

        {
            convert_ret!($($ret_conv_fn)?, {
                if_redisresult!($rettype, try, { (Cmd::$name($($argname),*)) })
                .query(self)
            })
        }
    };
}

macro_rules! ready_cmd {
    ($name:expr $(, $arg:expr)*) => {{
        let name = $name;
        let args_count = 1usize;
        let args_size = name.len();
        $(
            let (next_args_count, next_args_size) = $arg.num_of_args_and_size();
            let args_count = args_count + next_args_count;
            let args_size = args_size + next_args_size;
        )*
        let mut cmd = Cmd::with_capacity(args_count, args_size);
        cmd.arg(name);
        $(cmd.arg($arg);)*
        cmd
    }};
}

macro_rules! write_pipeline_command {
    ($self:expr, { ready_cmd!($name:expr $(, $arg:expr)*).take() }) => {{
        let name = $name;
        let args_count = 1usize;
        let args_size = name.len();
        $(
            let (next_args_count, next_args_size) = $arg.num_of_args_and_size();
            let args_count = args_count + next_args_count;
            let args_size = args_size + next_args_size;
        )*
        $self.reserve_for_args(args_count)
          .reserve_for_data(args_size);
        $self.start_command();
        $crate::types::RedisWrite::write_arg($self, name.as_bytes());
        $($self.arg($arg);)*
        $self
    }};

    ($self:expr, $cmd:expr) => {{
        $self.add_command($cmd)
    }};
}

macro_rules! implement_iterators {
    ($lifetime: lifetime, $iter:expr, $ret:ty) => {
        /// Incrementally iterate the keys space.
        #[inline]
        fn scan<$lifetime, RV: FromRedisValue + $lifetime>(&$lifetime mut self) -> $ret {
            let mut c = cmd("SCAN");
            c.cursor_arg(0);
            $iter(c, self)
        }

        /// Incrementally iterate the keys space with options.
        #[inline]
        fn scan_options<$lifetime, RV: FromRedisValue + $lifetime>(&$lifetime mut self, opts: ScanOptions) -> $ret {
            let mut c = cmd("SCAN");
            c.cursor_arg(0).arg(opts);
            $iter(c, self)
        }

        /// Incrementally iterate the keys space for keys matching a pattern.
        #[inline]
        fn scan_match<$lifetime, P: ToSingleRedisArg, RV: FromRedisValue + $lifetime>(&$lifetime mut self, pattern: P) -> $ret {
            let mut c = cmd("SCAN");
            c.cursor_arg(0).arg("MATCH").arg(pattern);
            $iter(c, self)
        }

        /// Incrementally iterate hash fields and associated values.
        #[inline]
        fn hscan<$lifetime, K: ToSingleRedisArg, RV: FromRedisValue + $lifetime>(&$lifetime mut self, key: K) -> $ret {
            let mut c = cmd("HSCAN");
            c.arg(key).cursor_arg(0);
            $iter(c, self)
        }

        /// Incrementally iterate hash fields and associated values for
        /// field names matching a pattern.
        #[inline]
        fn hscan_match<$lifetime, K: ToSingleRedisArg, P: ToSingleRedisArg, RV: FromRedisValue + $lifetime>(
            &$lifetime mut self,
            key: K,
            pattern: P,
        ) -> $ret {
            let mut c = cmd("HSCAN");
            c.arg(key).cursor_arg(0).arg("MATCH").arg(pattern);
            $iter(c, self)
        }

        /// Incrementally iterate set elements.
        #[inline]
        fn sscan<$lifetime, K: ToSingleRedisArg, RV: FromRedisValue + $lifetime>(&$lifetime mut self, key: K) -> $ret {
            let mut c = cmd("SSCAN");
            c.arg(key).cursor_arg(0);
            $iter(c, self)
        }

        /// Incrementally iterate set elements for elements matching a pattern.
        #[inline]
        fn sscan_match<$lifetime, K: ToSingleRedisArg, P: ToSingleRedisArg, RV: FromRedisValue + $lifetime>(
            &$lifetime mut self,
            key: K,
            pattern: P,
        ) -> $ret {
            let mut c = cmd("SSCAN");
            c.arg(key).cursor_arg(0).arg("MATCH").arg(pattern);
            $iter(c, self)
        }

        /// Incrementally iterate sorted set elements.
        #[inline]
        fn zscan<$lifetime, K: ToSingleRedisArg, RV: FromRedisValue + $lifetime>(&$lifetime mut self, key: K) -> $ret {
            let mut c = cmd("ZSCAN");
            c.arg(key).cursor_arg(0);
            $iter(c, self)
        }

        /// Incrementally iterate sorted set elements for elements matching a pattern.
        #[inline]
        fn zscan_match<$lifetime, K: ToSingleRedisArg, P: ToSingleRedisArg, RV: FromRedisValue + $lifetime>(
            &$lifetime mut self,
            key: K,
            pattern: P,
        ) -> $ret {
            let mut c = cmd("ZSCAN");
            c.arg(key).cursor_arg(0).arg("MATCH").arg(pattern);
            $iter(c, self)
        }
    };
}

/// Generates the command methods on `Cmd`, `Pipeline`, `ClusterPipeline` and the command traits.
///
/// After the return type, a command can name up to two functions, in this order:
///
/// * `via $ret_conv_fn` - converts the parsed reply into the final type. Only
///   `TypedCommands` and `AsyncTypedCommands` run it. See [`convert_ret`].
/// * `reply_hook $reply_hook` - a [`ReplyHook`](crate::cmd::ReplyHook) that rewrites the reply
///   before `FromRedisValue` parses it. The hook is stored on the command, so every API that
///   parses the reply runs it: `Cmd::query`, the command traits, and pipelines.
///
/// ```text
/// fn ft_search<K: ToSingleRedisArg, Q: ToSingleRedisArg>(
///     index_name: K,
///     query: Q,
///     options: &SearchOptions
/// ) -> (SearchReply) reply_hook search_reply_hook {
///     ready_cmd!("FT.SEARCH", index_name, query, options).take()
/// }
/// ```
macro_rules! implement_commands {
    (
        $(
            $(#[$attr:meta])+
            fn $name:ident<$($tyargs:ident : $ty:ident),*>(
                $($argname:ident: $argty:ty),*) -> $rettype:tt $(via $ret_conv_fn:ident)? $(reply_hook $reply_hook:ident)? { $($body:tt)* }
        )*
    ) =>
    (
        /// Implements common redis commands for connection like objects.
        ///
        /// This allows you to send commands straight to a connection or client.
        /// It is also implemented for redis results of clients which makes for
        /// very convenient access in some basic cases.
        ///
        /// This allows you to use nicer syntax for some common operations.
        /// For instance this code:
        ///
        /// ```rust,no_run
        /// # fn do_something() -> redis::RedisResult<()> {
        /// let client = redis::Client::open("redis://127.0.0.1/")?;
        /// let mut con = client.get_connection()?;
        /// redis::cmd("SET").arg("my_key").arg(42).exec(&mut con).unwrap();
        /// assert_eq!(redis::cmd("GET").arg("my_key").query(&mut con), Ok(42));
        /// # Ok(()) }
        /// ```
        ///
        /// Will become this:
        ///
        /// ```rust,no_run
        /// # fn do_something() -> redis::RedisResult<()> {
        /// use redis::Commands;
        /// let client = redis::Client::open("redis://127.0.0.1/")?;
        /// let mut con = client.get_connection()?;
        /// let _: () = con.set("my_key", 42)?;
        /// assert_eq!(con.get("my_key"), Ok(42));
        /// # Ok(()) }
        /// ```
        pub trait Commands : ConnectionLike+Sized {
            $(
                $(#[$attr])*
                #[inline]
                #[allow(clippy::extra_unused_lifetimes, clippy::needless_lifetimes)]
                fn $name<$($tyargs: $ty, )* RV: FromRedisValue>(
                    &mut self $(, $argname: $argty)*) -> RedisResult<RV>
                    {
                        if_redisresult!($rettype, try, (Cmd::$name($($argname),*)))
                            .query(self)
                    }
            )*

            implement_iterators! {
                'a,
                |c: Cmd, this| c.iter(this),
                RedisResult<Iter<'a, RV>>
            }
        }

        impl Cmd {
            $(
                $(#[$attr])*
                #[inline]
                #[allow(clippy::extra_unused_lifetimes, clippy::needless_lifetimes)]
                pub fn $name<$($tyargs: $ty),*>($($argname: $argty),*) -> if_redisresult!($rettype, wrap_redisresult, Self) {
                    if_redisresult!($rettype, wrap_ok, (attach_reply_hook!(cmd, $($reply_hook)?, { $($body)* })))
                }
            )*
        }

        /// Implements common redis commands over asynchronous connections.
        ///
        /// This allows you to send commands straight to a connection or client.
        ///
        /// This allows you to use nicer syntax for some common operations.
        /// For instance this code:
        ///
        /// ```rust,no_run
        /// use redis::AsyncCommands;
        /// # async fn do_something() -> redis::RedisResult<()> {
        /// let client = redis::Client::open("redis://127.0.0.1/")?;
        /// let mut con = client.get_multiplexed_async_connection().await?;
        /// redis::cmd("SET").arg("my_key").arg(42i32).exec_async(&mut con).await?;
        /// assert_eq!(redis::cmd("GET").arg("my_key").query_async(&mut con).await, Ok(42i32));
        /// # Ok(()) }
        /// ```
        ///
        /// Will become this:
        ///
        /// ```rust,no_run
        /// use redis::AsyncCommands;
        /// # async fn do_something() -> redis::RedisResult<()> {
        /// use redis::Commands;
        /// let client = redis::Client::open("redis://127.0.0.1/")?;
        /// let mut con = client.get_multiplexed_async_connection().await?;
        /// let _: () = con.set("my_key", 42i32).await?;
        /// assert_eq!(con.get("my_key").await, Ok(42i32));
        /// # Ok(()) }
        /// ```
        #[cfg(feature = "aio")]
        pub trait AsyncCommands : crate::aio::ConnectionLike + Send + Sized {
            $(
                $(#[$attr])*
                #[inline]
                #[allow(clippy::extra_unused_lifetimes, clippy::needless_lifetimes)]
                fn $name<$($tyargs: $ty + Send + Sync,)* RV>(
                    &mut self
                    $(, $argname: $argty)*
                ) -> impl Future<Output = RedisResult<RV>> + Send
                where
                    RV: FromRedisValue,
                {
                    async move {
                        if_redisresult!($rettype, try, (Cmd::$name($($argname),*)))
                            .query_async(self)
                            .await
                    }
                }
            )*

            implement_iterators! {
                'a,
                |c: Cmd, this| async move { c.iter_async(this).await },
                impl Future<Output = RedisResult<crate::cmd::AsyncIter<'a, RV>>> + Send
            }
        }

        /// Implements common redis commands.
        /// The return types are concrete and opinionated. If you want to choose the return type you should use the `Commands` trait.
        pub trait TypedCommands : ConnectionLike+Sized {
            $(
                implement_command_sync! {
                    $(#[$attr])*
                    fn $name<$($tyargs: $ty),*>(
                        $($argname: $argty),*
                    ) -> $rettype $(via $ret_conv_fn)?
                }
            )*

            implement_iterators! {
                'a,
                |c: Cmd, this| c.iter(this),
                RedisResult<Iter<'a, RV>>
            }

            /// Get a value from Redis and convert it to an `Option<isize>`.
            fn get_int<K: ToSingleRedisArg>(&mut self, key: K) -> RedisResult<Option<isize>> {
                cmd("GET").arg(key).query(self)
            }

            /// Get values from Redis and convert them to `Option<isize>`s.
            fn mget_ints<K: ToRedisArgs>(&mut self, key: K) -> RedisResult<Vec<Option<isize>>> {
                cmd("MGET").arg(key).query(self)
            }
        }

        /// Implements common redis commands over asynchronous connections.
        /// The return types are concrete and opinionated. If you want to choose the return type you should use the `AsyncCommands` trait.
        #[cfg(feature = "aio")]
        pub trait AsyncTypedCommands : crate::aio::ConnectionLike + Send + Sized {
            $(
                implement_command_async! {
                    $(#[$attr])*
                    fn $name<$($tyargs: $ty),*>(
                        $($argname: $argty),*
                    ) -> $rettype $(via $ret_conv_fn)?
                }
            )*

            implement_iterators! {
                'a,
                |c: Cmd, this| async move { c.iter_async(this).await },
                impl Future<Output = RedisResult<crate::cmd::AsyncIter<'a, RV>>>
            }

            /// Get a value from Redis and convert it to an `Option<isize>`.
            fn get_int<K: ToSingleRedisArg + Send + Sync>(&mut self, key: K) -> impl Future<Output = RedisResult<Option<isize>>> + Send {
                async move { cmd("GET").arg(key).query_async(self).await }
            }

            /// Get values from Redis and convert them to `Option<isize>`s.
            fn mget_ints<K: ToRedisArgs + Send + Sync>(&mut self, key: K) -> impl Future<Output = RedisResult<Vec<Option<isize>>>> + Send {
                async move { cmd("MGET").arg(key).query_async(self).await }
            }
        }

        /// Implements common redis commands for pipelines.  Unlike the regular
        /// commands trait, this returns the pipeline rather than a result
        /// directly.  Other than that it works the same however.
        impl Pipeline {
            $(
                $(#[$attr])*
                #[inline]
                #[allow(clippy::extra_unused_lifetimes, clippy::needless_lifetimes)]
                pub fn $name<$($tyargs: $ty),*>(
                    &mut self $(, $argname: $argty)*
                ) -> if_redisresult!($rettype, wrap_redisresult, (&mut Self)) {
                    if_redisresult!($rettype, wrap_ok, (attach_reply_hook!(pipeline, $($reply_hook)?, write_pipeline_command!(self, { $($body)* }))))
                }
            )*
        }

        // Implements common redis commands for cluster pipelines.  Unlike the regular
        // commands trait, this returns the cluster pipeline rather than a result
        // directly.  Other than that it works the same however.
        #[cfg(feature = "cluster")]
        impl ClusterPipeline {
            $(
                $(#[$attr])*
                #[inline]
                #[allow(clippy::extra_unused_lifetimes, clippy::needless_lifetimes)]
                pub fn $name<$($tyargs: $ty),*>(
                    &mut self $(, $argname: $argty)*
                ) -> if_redisresult!($rettype, wrap_redisresult, (&mut Self)) {
                    if_redisresult!($rettype, wrap_ok, (attach_reply_hook!(pipeline, $($reply_hook)?, write_pipeline_command!(self, { $($body)* }))))
                }
            )*
        }
    );
}
