#![cfg(feature = "search")]

mod support;
use crate::support::*;
use redis::Commands;
use redis::schema;
use redis::search::*;
use redis_test::server::Module;
use redis_test::{run_test_if_version_supported, skip_if_context_does_not_support};
use std::collections::HashMap;

static TEXT_FIELD_NAME: &str = "title";
static NUMERIC_FIELD_NAME: &str = "price";
static TAG_FIELD_NAME: &str = "condition";
static GEO_FIELD_NAME: &str = "location";
static VECTOR_FIELD_NAME: &str = "embedding";
static GEOSHAPE_FIELD_NAME: &str = "area";

/// One modifier applies a single setting to a field (or to the create options) and returns it.
type Modifier<T> = fn(T) -> T;

/// Tells whether an FT.INFO reply shows the setting of one modifier.
type Check = fn(&InfoReply) -> bool;

/// A named modifier and its check. The check is `None` when the reply can't show that the
/// setting was sent.
type Entry<T> = (&'static str, Modifier<T>, Option<Check>);

/// Read the index back with FT.INFO and assert every check against the reply.
fn assert_info_shows<C>(
    con: &mut C,
    index_name: &str,
    checks: &[(&str, Option<Check>)],
) -> InfoReply
where
    C: redis::ConnectionLike,
{
    let info: InfoReply = con.ft_info(index_name).unwrap();
    for (name, check) in checks {
        if let Some(check) = check {
            assert!(
                check(&info),
                "FT.INFO {index_name} doesn't show `{name}`: {info:#?}"
            );
        }
    }
    info
}

fn attribute<'a>(info: &'a InfoReply, identifier: &str) -> &'a AttributeInfo {
    info.attributes
        .iter()
        .find(|attribute| attribute.identifier == identifier)
        .unwrap()
}

fn has_flag(info: &InfoReply, identifier: &str, flag: &str) -> bool {
    attribute(info, identifier)
        .flags
        .iter()
        .any(|reported| reported == flag)
}

fn has_index_option(info: &InfoReply, option: &str) -> bool {
    info.index_options.iter().any(|reported| reported == option)
}

fn has_stopwords(info: &InfoReply, stopwords: &[&str]) -> bool {
    info.stopwords_list
        .as_ref()
        .is_some_and(|list| stopwords.iter().all(|word| list.iter().any(|w| w == word)))
}

fn vector(info: &InfoReply) -> &VectorInfo {
    attribute(info, VECTOR_FIELD_NAME).vector.as_ref().unwrap()
}

fn assert_no_index_and_index_missing_exclusivity_for_field(
    result: redis::RedisResult<String>,
    field_name: &str,
) {
    let server_error = redis::ServerError::try_from(result.unwrap_err()).unwrap();
    assert!(server_error.details().is_some_and(|details| {
        details.contains(
            format!("cannot be defined with both `NOINDEX` and `INDEXMISSING` `{field_name}`")
                .as_str(),
        )
    }));
}

fn assert_index_already_exists_error(result: redis::RedisResult<String>) {
    let server_error = redis::ServerError::try_from(result.unwrap_err()).unwrap();
    assert!(
        server_error
            .details()
            .is_some_and(|details| details.contains("already exists"))
    );
}

/// Build a single-field index whose field carries both `NOINDEX` and `INDEXMISSING`,
/// then assert the server rejects it as a conflict.
fn assert_no_index_and_index_missing_conflict<C, T>(con: &mut C, field_name: &str, field: T)
where
    C: redis::ConnectionLike,
    T: Into<FieldDefinition>,
{
    let result = con.ft_create::<_, String>(
        "invalid_index",
        &CreateOptions::new(),
        &SearchSchema::new(field_name, field),
    );
    assert_no_index_and_index_missing_exclusivity_for_field(result, field_name);
}

/// Drive the FT.CREATE modifier matrix shared by the create-options test and every field type.
///
/// It runs these blocks in order:
///   1. each portable modifier on its own,
///   2. the portable modifiers combined cumulatively,
///   3. (Redis only) each Redis-only and mutually-exclusive modifier on its own,
///   4. (Redis only) the Redis-only modifiers added onto the combined base cumulatively,
///   5. (Redis only) each mutually-exclusive modifier added onto the fully combined base.
///
/// valkey-search rejects everything past block 2, so the run stops there when `is_valkey`.
/// `base` builds a fresh value, `create` runs FT.CREATE for one accumulated value, and
/// `on_created` receives every created index name (the clustered tests use it to check
/// propagation). After each FT.CREATE, FT.INFO must pass `base_check` and the check of every
/// modifier in the value, where the check is `Some`.
#[allow(clippy::too_many_arguments)]
fn run_modifier_matrix<C, T>(
    con: &mut C,
    index_prefix: &str,
    base: impl Fn() -> T,
    base_check: Option<Check>,
    portable: &[Entry<T>],
    redis_only: &[Entry<T>],
    mutually_exclusive: &[Entry<T>],
    is_valkey: bool,
    mut on_created: impl FnMut(&str),
    create: impl Fn(&mut C, &str, &T) -> redis::RedisResult<String>,
) where
    C: redis::ConnectionLike,
    T: Clone,
{
    let mut create_and_check =
        |con: &mut C, index_name: &str, value: &T, checks: &[(&str, Option<Check>)]| {
            assert_eq!(create(con, index_name, value), Ok("OK".to_string()));
            on_created(index_name);
            assert_info_shows(con, index_name, &[checks, &[("base", base_check)]].concat());
        };

    // 1. Each portable modifier on a fresh base.
    for (suffix, modifier, check) in portable {
        let index_name = format!("index_for_{index_prefix}_with_{suffix}");
        create_and_check(con, &index_name, &modifier(base()), &[(*suffix, *check)]);
    }

    // 2. Portable modifiers combined cumulatively.
    let mut combined = base();
    let mut combined_checks = Vec::new();
    for (suffix, modifier, check) in portable {
        let index_name = format!("index_for_{index_prefix}_combined_until_{suffix}");
        combined = modifier(combined);
        combined_checks.push((*suffix, *check));
        create_and_check(con, &index_name, &combined, &combined_checks);
    }

    // valkey-search rejects everything below, so stop here for it.
    if is_valkey {
        return;
    }

    // 3. Each Redis-only and mutually-exclusive modifier on a fresh base.
    for (suffix, modifier, check) in redis_only.iter().chain(mutually_exclusive) {
        let index_name = format!("index_for_{index_prefix}_with_{suffix}");
        create_and_check(con, &index_name, &modifier(base()), &[(*suffix, *check)]);
    }

    // 4. Redis-only modifiers added onto the combined base cumulatively.
    for (suffix, modifier, check) in redis_only {
        let index_name = format!("index_for_{index_prefix}_combined_until_{suffix}");
        combined = modifier(combined);
        combined_checks.push((*suffix, *check));
        create_and_check(con, &index_name, &combined, &combined_checks);
    }

    // 5. Each mutually-exclusive modifier added onto the fully combined base.
    for (suffix, modifier, check) in mutually_exclusive {
        let index_name = format!("index_for_{index_prefix}_all_combined_with_{suffix}");
        let mut checks = combined_checks.clone();
        checks.push((*suffix, *check));
        create_and_check(con, &index_name, &modifier(combined.clone()), &checks);
    }
}

// Basic create — Redis and Valkey.

#[test]
fn test_module_search_ft_create_with_an_empty_index_name() {
    let ctx = run_test_if_version_supported!(
        &[REDIS_SEARCH_8_0, VALKEY_SEARCH_ANY][..],
        &[Module::Search]
    );
    let mut con = ctx.connection();
    let empty_index_name = "";
    let options = CreateOptions::new();
    let schema = schema! {
        TEXT_FIELD_NAME => SchemaTextField::new()
    };
    // Check that the first call succeeds but the second one fails because the index already exists
    assert_eq!(
        con.ft_create(empty_index_name, &options, &schema),
        Ok("OK".to_string())
    );
    assert_index_already_exists_error(con.ft_create::<_, String>(
        empty_index_name,
        &options,
        &schema,
    ));
}

fn run_simple_ft_create<C, F>(con: &mut C, index_name: &str, mut on_created: F)
where
    C: redis::ConnectionLike,
    F: FnMut(&str),
{
    let options = CreateOptions::new();
    let schema = schema! {
        TEXT_FIELD_NAME => SchemaTextField::new()
    };
    // Check that the first call succeeds but the second one fails because the index already exists
    assert_eq!(
        con.ft_create(index_name, &options, &schema),
        Ok("OK".to_string())
    );
    on_created(index_name);
    assert_index_already_exists_error(con.ft_create::<_, String>(index_name, &options, &schema));
}

#[test]
fn test_module_search_simple_ft_create() {
    let ctx = run_test_if_version_supported!(
        &[REDIS_SEARCH_8_0, VALKEY_SEARCH_ANY][..],
        &[Module::Search]
    );
    run_simple_ft_create(&mut ctx.connection(), "index", |_| {});
}

// FT.CREATE create options and per-field-type schema coverage.

#[test]
fn test_module_search_ft_create_create_options() {
    // Portable options on both servers; the full option matrix (e.g. FILTER,
    // TEMPORARY, MAXTEXTFIELDS) on Redis only, as valkey-search rejects it.
    let ctx = run_test_if_version_supported!(
        &[REDIS_SEARCH_8_0, VALKEY_SEARCH_ANY][..],
        &[Module::Search]
    );
    let is_valkey = ctx.supports(VALKEY_SEARCH_ANY);
    let mut con = ctx.connection();
    let schema = schema! {
        TEXT_FIELD_NAME => SchemaTextField::new()
    };

    // Portable options — accepted by both Redis and valkey-search.
    let portable: Vec<Entry<CreateOptions>> = vec![
        // HASH is the default.
        ("on_hash", |opts| opts.on(IndexDataType::Hash), None),
        (
            "single_prefix",
            |opts| opts.prefix("pref1"),
            Some(|info| info.index_definition.prefixes.iter().any(|p| p == "pref1")),
        ),
        (
            "multiple_prefixes",
            |opts| opts.prefix("pref2").prefix("pref3"),
            Some(|info| {
                let prefixes = &info.index_definition.prefixes;
                prefixes.iter().any(|p| p == "pref2") && prefixes.iter().any(|p| p == "pref3")
            }),
        ),
        // valkey-search accepts only these values, which are also the server defaults, so the
        // Redis-only list repeats both options with other values.
        (
            "language",
            |opts| opts.language(SearchLanguage::English),
            None,
        ),
        ("score", |opts| opts.score(1.0), None),
        (
            "no_offsets",
            |opts| opts.no_offsets(),
            Some(|info| has_index_option(info, "NOOFFSETS")),
        ),
        (
            "single_stopword",
            |opts| opts.stopword("stopword1"),
            Some(|info| has_stopwords(info, &["stopword1"])),
        ),
        (
            "multiple_stopwords",
            |opts| opts.stopword("stopword2").stopword("stopword3"),
            Some(|info| has_stopwords(info, &["stopword2", "stopword3"])),
        ),
        // FT.INFO doesn't report SKIPINITIALSCAN.
        ("skip_initial_scan", |opts| opts.skip_initial_scan(), None),
    ];

    // Redis-only options.
    let redis_only: Vec<Entry<CreateOptions>> = vec![
        (
            "non_default_language",
            |opts| opts.language(SearchLanguage::German),
            Some(|info| info.index_definition.default_language.as_deref() == Some("german")),
        ),
        (
            "non_default_score",
            |opts| opts.score(0.5),
            Some(|info| info.index_definition.default_score == Some(0.5)),
        ),
        (
            "filter",
            |opts| opts.filter("@field == \"value\""),
            Some(|info| info.index_definition.filter.as_deref() == Some("@field == \"value\"")),
        ),
        (
            "language_field",
            |opts| opts.language_field("language_field"),
            Some(|info| info.index_definition.language_field.as_deref() == Some("language_field")),
        ),
        (
            "score_field",
            |opts| opts.score_field("score_field"),
            Some(|info| info.index_definition.score_field.as_deref() == Some("score_field")),
        ),
        // FT.INFO doesn't report TEMPORARY. The value is long enough that the index can't
        // expire before the test reads it back.
        ("temporary", |opts| opts.temporary(300), None),
        (
            "no_highlight",
            |opts| opts.no_highlight(),
            Some(|info| has_index_option(info, "NOHL")),
        ),
        (
            "no_freqs",
            |opts| opts.no_freqs(),
            Some(|info| has_index_option(info, "NOFREQS")),
        ),
    ];

    // `max_text_fields` (MAXTEXTFIELDS) and `no_fields` (NOFIELDS) are mutually exclusive on
    // newer versions of RediSearch, so they shouldn't be combined with each other.
    let mutually_exclusive: Vec<Entry<CreateOptions>> = vec![
        (
            "max_text_fields",
            |opts| opts.max_text_fields(),
            Some(|info| has_index_option(info, "MAXTEXTFIELDS")),
        ),
        (
            "no_fields",
            |opts| opts.no_fields(),
            Some(|info| has_index_option(info, "NOFIELDS")),
        ),
    ];

    run_modifier_matrix(
        &mut con,
        "options",
        CreateOptions::new,
        None,
        &portable,
        &redis_only,
        &mutually_exclusive,
        is_valkey,
        |_| {},
        |con, index_name, options: &CreateOptions| con.ft_create(index_name, options, &schema),
    );
}

/// Returns the ids of the documents `FT.SEARCH <index> *` finds, under RESP2 or RESP3.
fn search_all_ids(con: &mut redis::Connection, index_name: &str) -> Vec<String> {
    let reply: redis::Value = redis::cmd("FT.SEARCH")
        .arg(index_name)
        .arg("*")
        .arg("NOCONTENT")
        .query(con)
        .unwrap();
    let mut ids: Vec<String> = match reply {
        // RESP2: [total, id, id, ...]
        redis::Value::Array(items) => items
            .into_iter()
            .skip(1)
            .map(|id| redis::from_redis_value(id).unwrap())
            .collect(),
        // RESP3: {total_results, results: [{id, ...}, ...], ...}
        reply @ redis::Value::Map(_) => {
            let mut reply: HashMap<String, redis::Value> = redis::from_redis_value(reply).unwrap();
            let results: Vec<HashMap<String, redis::Value>> =
                redis::from_redis_value(reply.remove("results").unwrap()).unwrap();
            results
                .into_iter()
                .map(|mut result| redis::from_redis_value(result.remove("id").unwrap()).unwrap())
                .collect()
        }
        other => panic!("unexpected FT.SEARCH reply: {other:?}"),
    };
    ids.sort();
    ids
}

#[test]
fn test_module_search_ft_create_filter_excludes_documents() {
    // valkey-search rejects FILTER, so this runs on Redis only.
    let ctx = run_test_if_version_supported!(REDIS_SEARCH_8_0, &[Module::Search]);
    let mut con = ctx.connection();
    let options = CreateOptions::new()
        .on(IndexDataType::Hash)
        .prefix("filtered:")
        .filter("@tenant == \"a\"");
    let schema = schema! {
        TEXT_FIELD_NAME => SchemaTextField::new()
    };
    assert_eq!(
        con.ft_create("filtered_index", &options, &schema),
        Ok("OK".to_string())
    );

    assert_eq!(
        con.hset_multiple("filtered:1", &[("tenant", "a"), (TEXT_FIELD_NAME, "one")]),
        Ok(())
    );
    assert_eq!(
        con.hset_multiple("filtered:2", &[("tenant", "b"), (TEXT_FIELD_NAME, "two")]),
        Ok(())
    );

    // Only the document matching the filter is indexed.
    assert_eq!(
        search_all_ids(&mut con, "filtered_index"),
        vec!["filtered:1".to_string()]
    );
}

fn run_ft_create_schema_text_field<C, F>(con: &mut C, is_valkey: bool, on_created: F)
where
    C: redis::ConnectionLike,
    F: FnMut(&str),
{
    // valkey-search before 1.3 doesn't report SORTABLE.
    let sortable_check: Option<Check> = if is_valkey {
        None
    } else {
        Some(|info| has_flag(info, TEXT_FIELD_NAME, "SORTABLE"))
    };

    // Portable modifiers — accepted by both Redis and valkey-search.
    let portable: Vec<Entry<SchemaTextField>> = vec![
        (
            "alias",
            |field| field.alias("text_alias"),
            Some(|info| attribute(info, TEXT_FIELD_NAME).attribute == "text_alias"),
        ),
        (
            "sortable",
            |field| field.sortable(Sortable::Yes),
            sortable_check,
        ),
        (
            "no_stem",
            |field| field.no_stem(true),
            Some(|info| has_flag(info, TEXT_FIELD_NAME, "NOSTEM")),
        ),
        // valkey-search accepts only the default weight, so the Redis-only list repeats it
        // with another value.
        ("weight", |field| field.weight(1.0), None),
        (
            "with_suffix_trie",
            |field| field.with_suffix_trie(true),
            Some(|info| has_flag(info, TEXT_FIELD_NAME, "WITHSUFFIXTRIE")),
        ),
    ];

    // Redis-only modifiers.
    let redis_only: Vec<Entry<SchemaTextField>> = vec![
        (
            "non_default_weight",
            |field| field.weight(2.0),
            Some(|info| attribute(info, TEXT_FIELD_NAME).weight == Some(2.0)),
        ),
        (
            "sortable_unf",
            |field| field.sortable(Sortable::Unf),
            Some(|info| has_flag(info, TEXT_FIELD_NAME, "UNF")),
        ),
        // FT.INFO doesn't report PHONETIC.
        (
            "phonetic",
            |field| field.phonetic(Phonetic::DmEnglish),
            None,
        ),
        (
            "index_empty",
            |field| field.index_empty(true),
            Some(|info| has_flag(info, TEXT_FIELD_NAME, "INDEXEMPTY")),
        ),
    ];

    // Redis-only modifiers that are mutually exclusive.
    let mutually_exclusive: Vec<Entry<SchemaTextField>> = vec![
        (
            "index_missing",
            |field| field.index_missing(true),
            Some(|info| has_flag(info, TEXT_FIELD_NAME, "INDEXMISSING")),
        ),
        (
            "no_index",
            |field| field.no_index(true),
            Some(|info| has_flag(info, TEXT_FIELD_NAME, "NOINDEX")),
        ),
    ];

    run_modifier_matrix(
        con,
        "text_field",
        SchemaTextField::new,
        None,
        &portable,
        &redis_only,
        &mutually_exclusive,
        is_valkey,
        on_created,
        |con, index_name, field: &SchemaTextField| {
            con.ft_create(
                index_name,
                &CreateOptions::new(),
                &SearchSchema::new(TEXT_FIELD_NAME, field.clone()),
            )
        },
    );

    // valkey-search never reaches the Redis-only modifiers, so only check the conflict on Redis.
    if !is_valkey {
        assert_no_index_and_index_missing_conflict(
            con,
            TEXT_FIELD_NAME,
            SchemaTextField::new().no_index(true).index_missing(true),
        );
    }
}

#[test]
fn test_module_search_ft_create_schema_text_field() {
    // Portable subset on both servers; the full matrix (e.g. SORTABLE UNF,
    // PHONETIC, INDEXMISSING) on Redis only, as valkey-search rejects it.
    let ctx = run_test_if_version_supported!(
        &[REDIS_SEARCH_8_0, VALKEY_SEARCH_ANY][..],
        &[Module::Search]
    );
    let is_valkey = ctx.supports(VALKEY_SEARCH_ANY);
    run_ft_create_schema_text_field(&mut ctx.connection(), is_valkey, |_| {});
}

fn run_ft_create_schema_tag_field<C, F>(con: &mut C, is_valkey: bool, on_created: F)
where
    C: redis::ConnectionLike,
    F: FnMut(&str),
{
    // valkey-search before 1.3 doesn't report SORTABLE.
    let sortable_check: Option<Check> = if is_valkey {
        None
    } else {
        Some(|info| has_flag(info, TAG_FIELD_NAME, "SORTABLE"))
    };

    // Portable modifiers — accepted by both Redis and valkey-search.
    let portable: Vec<Entry<SchemaTagField>> = vec![
        (
            "alias",
            |field| field.alias("tag_alias"),
            Some(|info| attribute(info, TAG_FIELD_NAME).attribute == "tag_alias"),
        ),
        (
            "sortable",
            |field| field.sortable(Sortable::Yes),
            sortable_check,
        ),
        (
            "separator",
            |field| field.separator(';'),
            Some(|info| attribute(info, TAG_FIELD_NAME).separator.as_deref() == Some(";")),
        ),
        (
            "case_sensitive",
            |field| field.case_sensitive(true),
            Some(|info| has_flag(info, TAG_FIELD_NAME, "CASESENSITIVE")),
        ),
    ];

    // Redis-only modifiers.
    let redis_only: Vec<Entry<SchemaTagField>> = vec![
        (
            "sortable_unf",
            |field| field.sortable(Sortable::Unf),
            Some(|info| has_flag(info, TAG_FIELD_NAME, "UNF")),
        ),
        (
            "with_suffix_trie",
            |field| field.with_suffix_trie(true),
            Some(|info| has_flag(info, TAG_FIELD_NAME, "WITHSUFFIXTRIE")),
        ),
        (
            "index_empty",
            |field| field.index_empty(true),
            Some(|info| has_flag(info, TAG_FIELD_NAME, "INDEXEMPTY")),
        ),
    ];

    // Redis-only modifiers that are mutually exclusive.
    let mutually_exclusive: Vec<Entry<SchemaTagField>> = vec![
        (
            "index_missing",
            |field| field.index_missing(true),
            Some(|info| has_flag(info, TAG_FIELD_NAME, "INDEXMISSING")),
        ),
        (
            "no_index",
            |field| field.no_index(true),
            Some(|info| has_flag(info, TAG_FIELD_NAME, "NOINDEX")),
        ),
    ];

    run_modifier_matrix(
        con,
        "tag_field",
        SchemaTagField::new,
        None,
        &portable,
        &redis_only,
        &mutually_exclusive,
        is_valkey,
        on_created,
        |con, index_name, field: &SchemaTagField| {
            con.ft_create(
                index_name,
                &CreateOptions::new(),
                &SearchSchema::new(TAG_FIELD_NAME, field.clone()),
            )
        },
    );

    // valkey-search never reaches the Redis-only modifiers, so only check the conflict on Redis.
    if !is_valkey {
        assert_no_index_and_index_missing_conflict(
            con,
            TAG_FIELD_NAME,
            SchemaTagField::new().no_index(true).index_missing(true),
        );
    }
}

#[test]
fn test_module_search_ft_create_schema_tag_field() {
    // Portable subset on both servers; the full matrix (e.g. SORTABLE UNF,
    // WITHSUFFIXTRIE, INDEXMISSING) on Redis only, as valkey-search rejects it.
    let ctx = run_test_if_version_supported!(
        &[REDIS_SEARCH_8_0, VALKEY_SEARCH_ANY][..],
        &[Module::Search]
    );
    let is_valkey = ctx.supports(VALKEY_SEARCH_ANY);
    run_ft_create_schema_tag_field(&mut ctx.connection(), is_valkey, |_| {});
}

fn run_ft_create_schema_numeric_field<C, F>(con: &mut C, is_valkey: bool, on_created: F)
where
    C: redis::ConnectionLike,
    F: FnMut(&str),
{
    // valkey-search before 1.3 doesn't report SORTABLE.
    let sortable_check: Option<Check> = if is_valkey {
        None
    } else {
        Some(|info| has_flag(info, NUMERIC_FIELD_NAME, "SORTABLE"))
    };

    // Portable modifiers — accepted by both Redis and valkey-search.
    let portable: Vec<Entry<SchemaNumericField>> = vec![
        (
            "alias",
            |field| field.alias("numeric_alias"),
            Some(|info| attribute(info, NUMERIC_FIELD_NAME).attribute == "numeric_alias"),
        ),
        (
            "sortable",
            |field| field.sortable(Sortable::Yes),
            sortable_check,
        ),
    ];

    // Redis-only modifiers.
    let redis_only: Vec<Entry<SchemaNumericField>> = vec![
        // Redis reports UNF for every sortable numeric field, so only SORTABLE can be checked.
        (
            "sortable_unf",
            |field| field.sortable(Sortable::Unf),
            Some(|info| has_flag(info, NUMERIC_FIELD_NAME, "SORTABLE")),
        ),
    ];

    // Redis-only modifiers that are mutually exclusive.
    let mutually_exclusive: Vec<Entry<SchemaNumericField>> = vec![
        (
            "index_missing",
            |field| field.index_missing(true),
            Some(|info| has_flag(info, NUMERIC_FIELD_NAME, "INDEXMISSING")),
        ),
        (
            "no_index",
            |field| field.no_index(true),
            Some(|info| has_flag(info, NUMERIC_FIELD_NAME, "NOINDEX")),
        ),
    ];

    run_modifier_matrix(
        con,
        "numeric_field",
        SchemaNumericField::new,
        None,
        &portable,
        &redis_only,
        &mutually_exclusive,
        is_valkey,
        on_created,
        |con, index_name, field: &SchemaNumericField| {
            con.ft_create(
                index_name,
                &CreateOptions::new(),
                &SearchSchema::new(NUMERIC_FIELD_NAME, field.clone()),
            )
        },
    );

    // valkey-search never reaches the Redis-only modifiers, so only check the conflict on Redis.
    if !is_valkey {
        assert_no_index_and_index_missing_conflict(
            con,
            NUMERIC_FIELD_NAME,
            SchemaNumericField::new().no_index(true).index_missing(true),
        );
    }
}

#[test]
fn test_module_search_ft_create_schema_numeric_field() {
    // Portable subset on both servers; the full matrix (e.g. SORTABLE UNF,
    // INDEXMISSING) on Redis only, as valkey-search rejects it.
    let ctx = run_test_if_version_supported!(
        &[REDIS_SEARCH_8_0, VALKEY_SEARCH_ANY][..],
        &[Module::Search]
    );
    let is_valkey = ctx.supports(VALKEY_SEARCH_ANY);
    run_ft_create_schema_numeric_field(&mut ctx.connection(), is_valkey, |_| {});
}

fn run_ft_create_schema_geo_field<C, F>(con: &mut C, on_created: F)
where
    C: redis::ConnectionLike,
    F: FnMut(&str),
{
    // GEO is Redis-only, so every modifier runs on Redis (`is_valkey` is always false here).
    let field_modifiers: Vec<Entry<SchemaGeoField>> = vec![
        (
            "alias",
            |field| field.alias("geo_alias"),
            Some(|info| attribute(info, GEO_FIELD_NAME).attribute == "geo_alias"),
        ),
        (
            "sortable",
            |field| field.sortable(Sortable::Yes),
            Some(|info| has_flag(info, GEO_FIELD_NAME, "SORTABLE")),
        ),
        (
            "sortable_unf",
            |field| field.sortable(Sortable::Unf),
            Some(|info| has_flag(info, GEO_FIELD_NAME, "UNF")),
        ),
    ];

    // Modifiers that are mutually exclusive.
    let mutually_exclusive: Vec<Entry<SchemaGeoField>> = vec![
        (
            "index_missing",
            |field| field.index_missing(true),
            Some(|info| has_flag(info, GEO_FIELD_NAME, "INDEXMISSING")),
        ),
        (
            "no_index",
            |field| field.no_index(true),
            Some(|info| has_flag(info, GEO_FIELD_NAME, "NOINDEX")),
        ),
    ];

    run_modifier_matrix(
        con,
        "geo_field",
        SchemaGeoField::new,
        None,
        &field_modifiers,
        &[],
        &mutually_exclusive,
        false,
        on_created,
        |con, index_name, field: &SchemaGeoField| {
            con.ft_create(
                index_name,
                &CreateOptions::new(),
                &SearchSchema::new(GEO_FIELD_NAME, field.clone()),
            )
        },
    );

    assert_no_index_and_index_missing_conflict(
        con,
        GEO_FIELD_NAME,
        SchemaGeoField::new().no_index(true).index_missing(true),
    );
}

#[test]
fn test_module_search_ft_create_schema_geo_field() {
    // Redis-only: valkey-search has no GEO field type.
    let ctx = run_test_if_version_supported!(REDIS_SEARCH_8_0, &[Module::Search]);
    run_ft_create_schema_geo_field(&mut ctx.connection(), |_| {});
}

const VECTOR_DIM: u32 = 128;

/// A named vector builder modifier applied before `.build()`, with its check.
type BuilderEntry<B> = (&'static str, Box<dyn Fn(B) -> B>, Option<Check>);

fn vector_field_modifiers(is_valkey: bool) -> Vec<Entry<VectorField>> {
    let mut modifiers: Vec<Entry<VectorField>> = vec![(
        "alias",
        |field| field.alias("vector_alias"),
        Some(|info| attribute(info, VECTOR_FIELD_NAME).attribute == "vector_alias"),
    )];
    // INDEXMISSING is Redis-only.
    if !is_valkey {
        modifiers.push((
            "index_missing",
            |field| field.index_missing(true),
            Some(|info| has_flag(info, VECTOR_FIELD_NAME, "INDEXMISSING")),
        ));
    }
    modifiers
}

/// What FT.INFO must report for every vector field of one algorithm, type and metric.
struct ExpectedVector {
    algorithm: &'static str,
    data_type: &'static str,
    distance_metric: &'static str,
}

/// Run FT.CREATE for one vector field, then assert that FT.INFO shows the expected vector
/// settings and passes every check.
fn create_vector_index<C>(
    con: &mut C,
    index_name: &str,
    field: VectorField,
    expected: &ExpectedVector,
    checks: &[(&str, Option<Check>)],
    on_created: &mut impl FnMut(&str),
) where
    C: redis::ConnectionLike,
{
    assert_eq!(
        con.ft_create(
            index_name,
            &CreateOptions::new(),
            &schema! { VECTOR_FIELD_NAME => field },
        ),
        Ok("OK".to_string())
    );
    on_created(index_name);
    let info = assert_info_shows(con, index_name, checks);
    let vector = vector(&info);
    assert_eq!(
        (
            vector.algorithm.as_deref(),
            vector.data_type.as_deref(),
            vector.dim,
            vector.distance_metric.as_deref(),
        ),
        (
            Some(expected.algorithm),
            Some(expected.data_type),
            Some(i64::from(VECTOR_DIM)),
            Some(expected.distance_metric),
        ),
        "{index_name}"
    );
}

/// Drive the vector field matrix shared by every algorithm. It runs these blocks in order:
///   1. each builder modifier on its own,
///   2. each field modifier on its own,
///   3. the builder modifiers combined cumulatively,
///   4. all builder modifiers plus each field modifier,
///   5. all builder modifiers plus the field modifiers combined cumulatively.
///
/// `new_builder` starts a fresh builder and `build` turns a builder into a field.
#[allow(clippy::too_many_arguments)]
fn run_vector_matrix<C, B>(
    con: &mut C,
    base_name: &str,
    expected: &ExpectedVector,
    new_builder: impl Fn() -> B,
    build: impl Fn(B) -> VectorField,
    builder_modifiers: &[BuilderEntry<B>],
    field_modifiers: &[Entry<VectorField>],
    on_created: &mut impl FnMut(&str),
) where
    C: redis::ConnectionLike,
    B: Clone,
{
    // 1. Each builder modifier on its own.
    for (suffix, modifier, check) in builder_modifiers {
        create_vector_index(
            con,
            &format!("{base_name}_builder_{suffix}"),
            build(modifier(new_builder())),
            expected,
            &[(*suffix, *check)],
            on_created,
        );
    }

    // 2. Each field modifier on its own.
    for (suffix, modifier, check) in field_modifiers {
        create_vector_index(
            con,
            &format!("{base_name}_field_{suffix}"),
            modifier(build(new_builder())),
            expected,
            &[(*suffix, *check)],
            on_created,
        );
    }

    // 3. Builder modifiers combined cumulatively.
    let mut combined_builder = new_builder();
    let mut combined_checks = Vec::new();
    for (suffix, modifier, check) in builder_modifiers {
        combined_builder = modifier(combined_builder);
        combined_checks.push((*suffix, *check));
        create_vector_index(
            con,
            &format!("{base_name}_builders_until_{suffix}"),
            build(combined_builder.clone()),
            expected,
            &combined_checks,
            on_created,
        );
    }

    // 4. All builder modifiers plus each field modifier.
    for (suffix, modifier, check) in field_modifiers {
        let mut checks = combined_checks.clone();
        checks.push((*suffix, *check));
        create_vector_index(
            con,
            &format!("{base_name}_all_builders_with_{suffix}"),
            modifier(build(combined_builder.clone())),
            expected,
            &checks,
            on_created,
        );
    }

    // 5. All builder modifiers plus the field modifiers combined cumulatively.
    let mut combined_field = build(combined_builder);
    for (suffix, modifier, check) in field_modifiers {
        combined_field = modifier(combined_field);
        combined_checks.push((*suffix, *check));
        create_vector_index(
            con,
            &format!("{base_name}_all_builders_fields_until_{suffix}"),
            combined_field.clone(),
            expected,
            &combined_checks,
            on_created,
        );
    }
}

/// Vector types with their names in index names and in FT.INFO.
fn vector_types(is_valkey: bool) -> Vec<(&'static str, VectorType)> {
    // Valkey Search supports FLOAT32 only.
    let mut types = vec![("FLOAT32", VectorType::Float32)];
    if !is_valkey {
        types.extend([
            ("FLOAT64", VectorType::Float64),
            ("BFLOAT16", VectorType::BFloat16),
            ("FLOAT16", VectorType::Float16),
            ("INT8", VectorType::Int8),
            ("UINT8", VectorType::UInt8),
        ]);
    }
    types
}

/// Distance metrics with their names in index names and in FT.INFO.
const DISTANCE_METRICS: [(&str, DistanceMetric); 3] = [
    ("L2", DistanceMetric::L2),
    ("IP", DistanceMetric::IP),
    ("COSINE", DistanceMetric::Cosine),
];

fn run_ft_create_schema_flat_vector_field<C, F>(con: &mut C, is_valkey: bool, mut on_created: F)
where
    C: redis::ConnectionLike,
    F: FnMut(&str),
{
    // valkey-search reports BLOCK_SIZE; Redis doesn't.
    let builder_modifiers: Vec<BuilderEntry<FlatVectorFieldBuilder>> = vec![(
        "block_size",
        Box::new(|builder| builder.block_size(1000)),
        Some(|info| vector(info).block_size.is_none_or(|size| size == 1000)),
    )];
    let field_modifiers = vector_field_modifiers(is_valkey);

    for (data_type, vector_type) in vector_types(is_valkey) {
        for (distance_metric, metric) in DISTANCE_METRICS {
            run_vector_matrix(
                con,
                &format!("idx_flat_{data_type}_{distance_metric}").to_lowercase(),
                &ExpectedVector {
                    algorithm: "FLAT",
                    data_type,
                    distance_metric,
                },
                || VectorField::flat(vector_type, VECTOR_DIM, metric),
                |builder| builder.build(),
                &builder_modifiers,
                &field_modifiers,
                &mut on_created,
            );
        }
    }
}

#[test]
fn test_module_search_ft_create_schema_flat_vector_field() {
    let ctx = run_test_if_version_supported!(
        &[REDIS_SEARCH_8_0, VALKEY_SEARCH_ANY][..],
        &[Module::Search]
    );
    let is_valkey = ctx.supports(VALKEY_SEARCH_ANY);
    run_ft_create_schema_flat_vector_field(&mut ctx.connection(), is_valkey, |_| {});
}

fn run_ft_create_schema_hnsw_vector_field<C, F>(con: &mut C, is_valkey: bool, mut on_created: F)
where
    C: redis::ConnectionLike,
    F: FnMut(&str),
{
    // EPSILON is Redis-only. The other options work on both servers.
    let mut builder_modifiers: Vec<BuilderEntry<HnswVectorFieldBuilder>> = vec![
        (
            "m",
            Box::new(|builder| builder.m(24)),
            Some(|info| vector(info).m == Some(24)),
        ),
        (
            "ef_construction",
            Box::new(|builder| builder.ef_construction(300)),
            Some(|info| vector(info).ef_construction == Some(300)),
        ),
        // Redis 8.2 and older versions don't report EF_RUNTIME.
        (
            "ef_runtime",
            Box::new(|builder| builder.ef_runtime(20)),
            Some(|info| vector(info).ef_runtime.is_none_or(|ef| ef == 20)),
        ),
    ];
    if !is_valkey {
        // FT.INFO doesn't report EPSILON.
        builder_modifiers.push(("epsilon", Box::new(|builder| builder.epsilon(0.05)), None));
    }
    let field_modifiers = vector_field_modifiers(is_valkey);

    for (data_type, vector_type) in vector_types(is_valkey) {
        for (distance_metric, metric) in DISTANCE_METRICS {
            run_vector_matrix(
                con,
                &format!("idx_hnsw_{data_type}_{distance_metric}").to_lowercase(),
                &ExpectedVector {
                    algorithm: "HNSW",
                    data_type,
                    distance_metric,
                },
                || VectorField::hnsw(vector_type, VECTOR_DIM, metric),
                |builder| builder.build(),
                &builder_modifiers,
                &field_modifiers,
                &mut on_created,
            );
        }
    }
}

#[test]
fn test_module_search_ft_create_schema_hnsw_vector_field() {
    let ctx = run_test_if_version_supported!(
        &[REDIS_SEARCH_8_0, VALKEY_SEARCH_ANY][..],
        &[Module::Search]
    );
    let is_valkey = ctx.supports(VALKEY_SEARCH_ANY);
    run_ft_create_schema_hnsw_vector_field(&mut ctx.connection(), is_valkey, |_| {});
}

fn run_ft_create_schema_vamana_vector_field<C, F>(con: &mut C, mut on_created: F)
where
    C: redis::ConnectionLike,
    F: FnMut(&str),
{
    let field_modifiers = vector_field_modifiers(false);

    let compression_types: Vec<(&'static str, CompressionType)> = vec![
        ("lvq4", CompressionType::LVQ4),
        ("lvq8", CompressionType::LVQ8),
        ("lvq4x4", CompressionType::LVQ4x4),
        ("lvq4x8", CompressionType::LVQ4x8),
        ("leanvec4x8", CompressionType::LeanVec4x8),
        ("leanvec8x8", CompressionType::LeanVec8x8),
    ];

    // VAMANA supports only FLOAT16 and FLOAT32.
    for (data_type, vector_type) in [
        ("FLOAT16", VamanaVectorType::Float16),
        ("FLOAT32", VamanaVectorType::Float32),
    ] {
        for (distance_metric, metric) in DISTANCE_METRICS {
            for (compression_name, compression_type) in &compression_types {
                // training_threshold needs a compression type and reduce needs LeanVec4x8 or
                // LeanVec8x8, so their modifiers set compression too.
                let is_leanvec = matches!(
                    compression_type,
                    CompressionType::LeanVec4x8 | CompressionType::LeanVec8x8
                );
                let compression = *compression_type;
                let set_compression =
                    move |builder: VamanaVectorFieldBuilder| builder.compression(compression);
                let set_training_threshold = move |builder: VamanaVectorFieldBuilder| {
                    builder.compression(compression).training_threshold(2048)
                };
                let set_reduce = move |builder: VamanaVectorFieldBuilder| {
                    builder.compression(compression).reduce(32)
                };

                let mut builder_modifiers: Vec<BuilderEntry<VamanaVectorFieldBuilder>> = vec![
                    // Without Intel hardware support, the server stores another compression
                    // type than the one requested, so only check that compression is on.
                    (
                        "compression",
                        Box::new(set_compression),
                        Some(|info| {
                            vector(info)
                                .compression
                                .as_deref()
                                .is_some_and(|compression| compression != "NO_COMPRESSION")
                        }),
                    ),
                    (
                        "construction_window_size",
                        Box::new(|builder| builder.construction_window_size(300)),
                        Some(|info| vector(info).construction_window_size == Some(300)),
                    ),
                    (
                        "graph_max_degree",
                        Box::new(|builder| builder.graph_max_degree(128)),
                        Some(|info| vector(info).graph_max_degree == Some(128)),
                    ),
                    // FT.INFO doesn't report SEARCH_WINDOW_SIZE or EPSILON.
                    (
                        "search_window_size",
                        Box::new(|builder| builder.search_window_size(20)),
                        None,
                    ),
                    ("epsilon", Box::new(|builder| builder.epsilon(0.02)), None),
                    (
                        "training_threshold",
                        Box::new(set_training_threshold),
                        Some(|info| vector(info).training_threshold == Some(2048)),
                    ),
                ];
                if is_leanvec {
                    // FT.INFO doesn't report REDUCE.
                    builder_modifiers.push(("reduce", Box::new(set_reduce), None));
                }

                run_vector_matrix(
                    con,
                    &format!("idx_vamana_{data_type}_{distance_metric}_{compression_name}")
                        .to_lowercase(),
                    &ExpectedVector {
                        algorithm: "SVS-VAMANA",
                        data_type,
                        distance_metric,
                    },
                    || VectorField::vamana(vector_type, VECTOR_DIM, metric),
                    |builder| builder.build(),
                    &builder_modifiers,
                    &field_modifiers,
                    &mut on_created,
                );
            }
        }
    }

    // The builder sends the conditional parameters as given, so the server rejects them
    // when their compression type is missing.
    for (name, builder) in [
        (
            "training_threshold_without_compression",
            VectorField::vamana(VamanaVectorType::Float32, VECTOR_DIM, DistanceMetric::L2)
                .training_threshold(2048),
        ),
        (
            "reduce_without_leanvec",
            VectorField::vamana(VamanaVectorType::Float32, VECTOR_DIM, DistanceMetric::L2)
                .compression(CompressionType::LVQ8)
                .reduce(64),
        ),
    ] {
        let result = con.ft_create::<_, String>(
            format!("idx_vamana_invalid_{name}"),
            &CreateOptions::new(),
            &schema! { VECTOR_FIELD_NAME => builder.build() },
        );
        let server_error = redis::ServerError::try_from(result.unwrap_err()).unwrap();
        assert!(
            server_error
                .details()
                .is_some_and(|details| details.contains("irrelevant")),
            "{name}: {server_error:?}"
        );
    }
}

#[test]
fn test_module_search_ft_create_schema_vamana_vector_field() {
    // Redis-only: valkey-search has no SVS-VAMANA algorithm. The algorithm was introduced in Redis 8.2.
    let ctx = run_test_if_version_supported!(REDIS_SEARCH_8_2, &[Module::Search]);
    run_ft_create_schema_vamana_vector_field(&mut ctx.connection(), |_| {});
}

fn run_ft_create_schema_geoshape_field<C, F>(con: &mut C, mut on_created: F)
where
    C: redis::ConnectionLike,
    F: FnMut(&str),
{
    // GEOSHAPE is Redis-only, so every modifier runs on Redis (`is_valkey` is always false here).
    let field_modifiers: Vec<Entry<SchemaGeoShapeField>> = vec![(
        "alias",
        |field| field.alias("geo_shape_alias"),
        Some(|info| attribute(info, GEOSHAPE_FIELD_NAME).attribute == "geo_shape_alias"),
    )];

    // Modifiers that are mutually exclusive.
    let mutually_exclusive: Vec<Entry<SchemaGeoShapeField>> = vec![
        (
            "index_missing",
            |field| field.index_missing(true),
            Some(|info| has_flag(info, GEOSHAPE_FIELD_NAME, "INDEXMISSING")),
        ),
        (
            "no_index",
            |field| field.no_index(true),
            Some(|info| has_flag(info, GEOSHAPE_FIELD_NAME, "NOINDEX")),
        ),
    ];

    // Every index needs a coordinate system, so run the whole matrix once per system. SPHERICAL
    // is the default, so only FLAT can be checked.
    let flat_check: Check =
        |info| attribute(info, GEOSHAPE_FIELD_NAME).coord_system.as_deref() == Some("FLAT");
    for (coord_system, base_check) in [
        (CoordSystem::Spherical, None),
        (CoordSystem::Flat, Some(flat_check)),
    ] {
        let index_prefix = format!("geoshape_{coord_system:?}_field");
        run_modifier_matrix(
            con,
            &index_prefix,
            || SchemaGeoShapeField::new().coord_system(coord_system.clone()),
            base_check,
            &field_modifiers,
            &[],
            &mutually_exclusive,
            false,
            &mut on_created,
            |con, index_name, field: &SchemaGeoShapeField| {
                con.ft_create(
                    index_name,
                    &CreateOptions::new(),
                    &SearchSchema::new(GEOSHAPE_FIELD_NAME, field.clone()),
                )
            },
        );

        assert_no_index_and_index_missing_conflict(
            con,
            GEOSHAPE_FIELD_NAME,
            SchemaGeoShapeField::new()
                .coord_system(coord_system.clone())
                .no_index(true)
                .index_missing(true),
        );
    }
}

#[test]
fn test_module_search_ft_create_schema_geoshape_field() {
    // Redis-only: valkey-search has no GEOSHAPE field type.
    let ctx = run_test_if_version_supported!(REDIS_SEARCH_8_0, &[Module::Search]);
    run_ft_create_schema_geoshape_field(&mut ctx.connection(), |_| {});
}

// FT.INFO

fn run_ft_info<C, F>(con: &mut C, is_valkey: bool, mut on_created: F)
where
    C: redis::ConnectionLike,
    F: FnMut(&str),
{
    let index_name = "info_index";
    let options = CreateOptions::new()
        .on(IndexDataType::Hash)
        .prefix("info:")
        .no_offsets()
        .stopword("foo")
        .stopword("bar");
    let schema = schema! {
        TEXT_FIELD_NAME => SchemaTextField::new().sortable(Sortable::Yes),
        TAG_FIELD_NAME => SchemaTagField::new().separator(';').case_sensitive(true),
        NUMERIC_FIELD_NAME => SchemaNumericField::new(),
        VECTOR_FIELD_NAME => VectorField::hnsw(VectorType::Float32, 4, DistanceMetric::Cosine).m(8).build(),
    };
    assert_eq!(
        con.ft_create(index_name, &options, &schema),
        Ok("OK".to_string())
    );
    on_created(index_name);

    let info: InfoReply = con.ft_info(index_name).unwrap();
    assert_eq!(info.index_name, index_name);
    assert_eq!(info.index_definition.key_type, "HASH");
    assert_eq!(info.index_definition.prefixes, vec!["info:"]);
    assert_eq!(info.num_docs, 0);
    assert!(
        info.index_options
            .iter()
            .any(|option| option == "NOOFFSETS")
    );
    let mut stopwords = info.stopwords_list.unwrap();
    stopwords.sort();
    assert_eq!(stopwords, vec!["bar", "foo"]);

    let mut attributes: Vec<(&str, &str, &str)> = info
        .attributes
        .iter()
        .map(|attribute| {
            (
                attribute.identifier.as_str(),
                attribute.attribute.as_str(),
                attribute.field_type.as_str(),
            )
        })
        .collect();
    attributes.sort();
    assert_eq!(
        attributes,
        vec![
            (TAG_FIELD_NAME, TAG_FIELD_NAME, "TAG"),
            (VECTOR_FIELD_NAME, VECTOR_FIELD_NAME, "VECTOR"),
            (NUMERIC_FIELD_NAME, NUMERIC_FIELD_NAME, "NUMERIC"),
            (TEXT_FIELD_NAME, TEXT_FIELD_NAME, "TEXT"),
        ]
    );

    let vector = info
        .attributes
        .iter()
        .find(|attribute| attribute.attribute == VECTOR_FIELD_NAME)
        .and_then(|attribute| attribute.vector.as_ref())
        .unwrap();
    assert_eq!(vector.algorithm.as_deref(), Some("HNSW"));
    assert_eq!(vector.data_type.as_deref(), Some("FLOAT32"));
    assert_eq!(vector.dim, Some(4));
    assert_eq!(vector.distance_metric.as_deref(), Some("COSINE"));
    assert_eq!(vector.m, Some(8));

    let tag = info
        .attributes
        .iter()
        .find(|attribute| attribute.attribute == TAG_FIELD_NAME)
        .unwrap();
    assert_eq!(tag.separator.as_deref(), Some(";"));
    assert!(tag.flags.iter().any(|flag| flag == "CASESENSITIVE"));

    // valkey-search before 1.3 does not report SORTABLE.
    if !is_valkey {
        let text = info
            .attributes
            .iter()
            .find(|attribute| attribute.attribute == TEXT_FIELD_NAME)
            .unwrap();
        assert_eq!(text.flags, vec!["SORTABLE"]);
    }
}

#[test]
fn test_module_search_ft_info() {
    let ctx = run_test_if_version_supported!(
        &[REDIS_SEARCH_8_0, VALKEY_SEARCH_ANY][..],
        &[Module::Search]
    );
    let is_valkey = ctx.supports(VALKEY_SEARCH_ANY);
    run_ft_info(&mut ctx.connection(), is_valkey, |_| {});
}

fn run_ft_info_of_a_missing_index<C: redis::ConnectionLike>(con: &mut C) {
    let error = con.ft_info::<_, InfoReply>("missing_index").unwrap_err();
    let server_error = redis::ServerError::try_from(error).unwrap();
    let message = format!(
        "{} {}",
        server_error.code(),
        server_error.details().unwrap_or_default()
    );
    // Each server, and older Redis versions, word the error differently.
    assert!(
        [
            "missing_index: no such index",
            "SEARCH_INDEX_NOT_FOUND Index not found: missing_index",
            "Index with name 'missing_index' not found in database 0",
        ]
        .contains(&message.as_str()),
        "unexpected error: {message}"
    );
}

#[test]
fn test_module_search_ft_info_of_a_missing_index() {
    let ctx = run_test_if_version_supported!(
        &[REDIS_SEARCH_8_0, VALKEY_SEARCH_ANY][..],
        &[Module::Search]
    );
    run_ft_info_of_a_missing_index(&mut ctx.connection());
}

#[cfg(feature = "cluster")]
mod cluster {
    use super::*;

    #[test]
    fn test_module_search_simple_ft_create() {
        let ctx = setup_cluster_with_search_module();
        skip_if_context_does_not_support!(ctx, &[REDIS_SEARCH_8_0, VALKEY_SEARCH_ANY][..]);
        let mut primaries = PrimaryConnections::from_cluster(&ctx);
        run_simple_ft_create(&mut ctx.connection(), "index", |name| {
            primaries.assert_index_propagated(name);
        });
    }

    #[test]
    fn test_module_search_ft_create_schema_text_field() {
        let ctx = setup_cluster_with_search_module();
        skip_if_context_does_not_support!(ctx, &[REDIS_SEARCH_8_0, VALKEY_SEARCH_ANY][..]);
        let is_valkey = ctx.supports(VALKEY_SEARCH_ANY);
        let mut primaries = PrimaryConnections::from_cluster(&ctx);
        run_ft_create_schema_text_field(&mut ctx.connection(), is_valkey, |name| {
            primaries.assert_index_propagated(name);
        });
    }

    #[test]
    fn test_module_search_ft_create_schema_tag_field() {
        let ctx = setup_cluster_with_search_module();
        skip_if_context_does_not_support!(ctx, &[REDIS_SEARCH_8_0, VALKEY_SEARCH_ANY][..]);
        let is_valkey = ctx.supports(VALKEY_SEARCH_ANY);
        let mut primaries = PrimaryConnections::from_cluster(&ctx);
        run_ft_create_schema_tag_field(&mut ctx.connection(), is_valkey, |name| {
            primaries.assert_index_propagated(name);
        });
    }

    #[test]
    fn test_module_search_ft_create_schema_numeric_field() {
        let ctx = setup_cluster_with_search_module();
        skip_if_context_does_not_support!(ctx, &[REDIS_SEARCH_8_0, VALKEY_SEARCH_ANY][..]);
        let is_valkey = ctx.supports(VALKEY_SEARCH_ANY);
        let mut primaries = PrimaryConnections::from_cluster(&ctx);
        run_ft_create_schema_numeric_field(&mut ctx.connection(), is_valkey, |name| {
            primaries.assert_index_propagated(name);
        });
    }

    #[test]
    fn test_module_search_ft_create_schema_geo_field() {
        // Redis-only: valkey-search has no GEO field type.
        let ctx = setup_cluster_with_search_module();
        skip_if_context_does_not_support!(ctx, REDIS_SEARCH_8_0);
        let mut primaries = PrimaryConnections::from_cluster(&ctx);
        run_ft_create_schema_geo_field(&mut ctx.connection(), |name| {
            primaries.assert_index_propagated(name);
        });
    }

    #[test]
    fn test_module_search_ft_create_schema_geoshape_field() {
        // Redis-only: valkey-search has no GEOSHAPE field type.
        let ctx = setup_cluster_with_search_module();
        skip_if_context_does_not_support!(ctx, REDIS_SEARCH_8_0);
        let mut primaries = PrimaryConnections::from_cluster(&ctx);
        run_ft_create_schema_geoshape_field(&mut ctx.connection(), |name| {
            primaries.assert_index_propagated(name);
        });
    }

    #[test]
    fn test_module_search_ft_create_schema_flat_vector_field() {
        let ctx = setup_cluster_with_search_module();
        skip_if_context_does_not_support!(ctx, &[REDIS_SEARCH_8_0, VALKEY_SEARCH_ANY][..]);
        let is_valkey = ctx.supports(VALKEY_SEARCH_ANY);
        let mut primaries = PrimaryConnections::from_cluster(&ctx);
        run_ft_create_schema_flat_vector_field(&mut ctx.connection(), is_valkey, |name| {
            primaries.assert_index_propagated(name);
        });
    }

    #[test]
    fn test_module_search_ft_create_schema_hnsw_vector_field() {
        let ctx = setup_cluster_with_search_module();
        skip_if_context_does_not_support!(ctx, &[REDIS_SEARCH_8_0, VALKEY_SEARCH_ANY][..]);
        let is_valkey = ctx.supports(VALKEY_SEARCH_ANY);
        let mut primaries = PrimaryConnections::from_cluster(&ctx);
        run_ft_create_schema_hnsw_vector_field(&mut ctx.connection(), is_valkey, |name| {
            primaries.assert_index_propagated(name);
        });
    }

    #[test]
    fn test_module_search_ft_create_schema_vamana_vector_field() {
        // Redis-only: valkey-search has no SVS-VAMANA algorithm. The algorithm was introduced in Redis 8.2.
        let ctx = setup_cluster_with_search_module();
        skip_if_context_does_not_support!(ctx, REDIS_SEARCH_8_2);
        let mut primaries = PrimaryConnections::from_cluster(&ctx);
        run_ft_create_schema_vamana_vector_field(&mut ctx.connection(), |name| {
            primaries.assert_index_propagated(name);
        });
    }

    #[test]
    fn test_module_search_ft_create_in_sync_cluster_pipeline() {
        let ctx = setup_cluster_with_search_module();
        skip_if_context_does_not_support!(ctx, &[REDIS_SEARCH_8_0, VALKEY_SEARCH_ANY][..]);
        let mut primaries = PrimaryConnections::from_cluster(&ctx);

        redis::cluster::cluster_pipe()
            .cmd("FT.CREATE")
            .arg("pipeline_index")
            .arg("ON")
            .arg("HASH")
            .arg("SCHEMA")
            .arg("title")
            .arg("TEXT")
            .exec(&mut ctx.connection())
            .unwrap();

        primaries.assert_index_propagated("pipeline_index");
    }

    /// Count matches instead of comparing the whole list, because on Valkey the readiness check
    /// creates and drops indexes of its own.
    fn assert_listed_once(indexes: &[String], index_name: &str) {
        let count = indexes.iter().filter(|name| *name == index_name).count();
        assert_eq!(count, 1, "{indexes:?}");
    }

    #[test]
    fn test_module_search_list_has_no_duplicates_in_sync_cluster() {
        let ctx = setup_cluster_with_search_module();
        skip_if_context_does_not_support!(ctx, &[REDIS_SEARCH_8_0, VALKEY_SEARCH_ANY][..]);
        let mut primaries = PrimaryConnections::from_cluster(&ctx);
        let mut con = ctx.connection();
        ft_create("index").exec(&mut con).unwrap();
        primaries.assert_index_propagated("index");

        let indexes: Vec<String> = redis::cmd("FT._LIST").query(&mut con).unwrap();
        assert_listed_once(&indexes, "index");
    }

    #[cfg(feature = "cluster-async")]
    #[test_macros::async_test]
    async fn test_module_search_list_has_no_duplicates_in_async_cluster() {
        let ctx = setup_cluster_with_search_module();
        skip_if_context_does_not_support!(ctx, &[REDIS_SEARCH_8_0, VALKEY_SEARCH_ANY][..]);
        let mut primaries = PrimaryConnections::from_cluster(&ctx);
        let mut con = ctx.async_connection().await;
        ft_create("index").exec_async(&mut con).await.unwrap();
        primaries.assert_index_propagated("index");

        let indexes: Vec<String> = redis::cmd("FT._LIST").query_async(&mut con).await.unwrap();
        assert_listed_once(&indexes, "index");
    }

    // Half the nodes are replicas, so the chance of a false negative is (1/2)^10, about 0.1%.
    const SINGLE_WRITES: usize = 10;

    fn ft_create(index_name: &str) -> redis::Cmd {
        let mut cmd = redis::cmd("FT.CREATE");
        cmd.arg(index_name)
            .arg("ON")
            .arg("HASH")
            .arg("SCHEMA")
            .arg("title")
            .arg("TEXT");
        cmd
    }

    #[test]
    fn test_module_search_writes_skip_replicas_in_sync_cluster() {
        let ctx = setup_cluster_with_replicas_and_search_module();
        skip_if_context_does_not_support!(ctx, &[REDIS_SEARCH_8_0, VALKEY_SEARCH_ANY][..]);
        wait_for_search_ready(&ctx);
        let mut con = ctx.connection();

        for i in 0..SINGLE_WRITES {
            ft_create(&format!("index_{i}")).exec(&mut con).unwrap();
        }

        redis::cluster::cluster_pipe()
            .add_command(ft_create("pipeline_index"))
            .get("key")
            .exec(&mut con)
            .unwrap();
    }

    #[cfg(feature = "cluster-async")]
    #[test_macros::async_test]
    async fn test_module_search_writes_skip_replicas_in_async_cluster() {
        let ctx = setup_cluster_with_replicas_and_search_module();
        skip_if_context_does_not_support!(ctx, &[REDIS_SEARCH_8_0, VALKEY_SEARCH_ANY][..]);
        wait_for_search_ready(&ctx);
        let mut con = ctx.async_connection().await;

        for i in 0..SINGLE_WRITES {
            ft_create(&format!("index_{i}"))
                .exec_async(&mut con)
                .await
                .unwrap();
        }

        // This `GET` reads from a replica, but `FT.CREATE` in the same pipeline must still reach a
        // primary.
        redis::pipe()
            .add_command(ft_create("pipeline_index"))
            .get("key")
            .exec_async(&mut con)
            .await
            .unwrap();
    }

    #[test]
    fn test_module_search_ft_info() {
        let ctx = setup_cluster_with_search_module();
        skip_if_context_does_not_support!(ctx, &[REDIS_SEARCH_8_0, VALKEY_SEARCH_ANY][..]);
        let is_valkey = ctx.supports(VALKEY_SEARCH_ANY);
        let mut primaries = PrimaryConnections::from_cluster(&ctx);
        run_ft_info(&mut ctx.connection(), is_valkey, |name| {
            primaries.assert_index_propagated(name);
        });
    }

    #[test]
    fn test_module_search_ft_info_of_a_missing_index() {
        let ctx = setup_cluster_with_search_module();
        skip_if_context_does_not_support!(ctx, &[REDIS_SEARCH_8_0, VALKEY_SEARCH_ANY][..]);
        // Wait until Search is ready on every primary, so the error comes from a ready node.
        PrimaryConnections::from_cluster(&ctx);
        run_ft_info_of_a_missing_index(&mut ctx.connection());
    }
}
