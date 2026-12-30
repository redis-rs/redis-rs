# Coding Conventions

Be sure to also read the [contribution docs](CONTRIBUTING.md) and [development docs](DEVELOPMENT.md) before working on a pull request.

## General

* All `struct`s with public members, `enum`s and their variants have to be marked as `#[non_exhaustive]`.

  (This helps with semantic versioning when extending the `struct`s/`enum`s)

## Redis Commands

* Don't add new options to existing Redis commands. Instead build an `_options` variant with a dedicated type that manages the options.
   E.g.: Instead of adding a third parameter to `foo(bar:..., baz:...)`, leave `foo` alone and instead add a new command `foo_options(bar:..., baz:..., options: FooOptions)`

* If a Rust argument should always translate into a single Redis argument, use `ToSingleRedisArg` instead of `ToRedisArgs`.

* Every typed command needs a row in the `known_commands!` table in `redis/src/known_commands/mod.rs`, which describes how it is routed in a cluster and whether it is cached.

## Tests

* Don't use `.expect()`/`.expect_err()`. The contained messages don't contribute value. Use plain `unwrap()`/`unwrap_err()` instead.
