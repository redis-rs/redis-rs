//! Types for the [FT.INFO](https://redis.io/docs/latest/commands/ft.info/) command.
//!
//! [`InfoReply`] parses the `FT.INFO` reply of both RESP2 and RESP3 into the same values.

use crate::errors::ParsingError;
use crate::types::{FromRedisValue, Value, from_redis_value};
use std::collections::HashMap;

/// The reply to `FT.INFO`.
///
/// A field is `None` when the reply does not contain its entry, or holds a null value. A
/// list field is empty in that case.
///
/// The exact meaning of each field depends on the server and its version.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct InfoReply {
    /// The index name.
    pub index_name: String,
    /// The index options set at creation, such as `NOOFFSETS`.
    pub index_options: Vec<String>,
    /// How the index selects and scores documents.
    pub index_definition: IndexDefinition,
    /// One entry for each attribute of the schema.
    pub attributes: Vec<AttributeInfo>,
    /// The number of documents in the index.
    pub num_docs: i64,
    /// The largest document ID that the index has assigned.
    pub max_doc_id: Option<i64>,
    /// The number of distinct terms.
    pub num_terms: Option<i64>,
    /// The number of records in the inverted indexes.
    pub num_records: Option<i64>,
    /// The memory that the inverted indexes use, in megabytes.
    pub inverted_sz_mb: Option<f64>,
    /// The memory that the vector indexes use, in megabytes.
    pub vector_index_sz_mb: Option<f64>,
    /// The number of blocks in the inverted indexes.
    pub total_inverted_index_blocks: Option<i64>,
    /// The memory that the term offsets use, in megabytes.
    pub offset_vectors_sz_mb: Option<f64>,
    /// The memory that the document table uses, in megabytes.
    pub doc_table_size_mb: Option<f64>,
    /// The memory that the sortable values use, in megabytes.
    pub sortable_values_size_mb: Option<f64>,
    /// The memory that the key table uses, in megabytes.
    pub key_table_size_mb: Option<f64>,
    /// The memory that the tag fields use beyond their inverted indexes, in megabytes.
    pub tag_overhead_sz_mb: Option<f64>,
    /// The memory that the text fields use beyond their inverted indexes, in megabytes.
    pub text_overhead_sz_mb: Option<f64>,
    /// The memory that the whole index uses, in megabytes.
    pub total_index_memory_sz_mb: Option<f64>,
    /// The memory that the geoshape fields use, in megabytes.
    pub geoshapes_sz_mb: Option<f64>,
    /// The average number of records for each document.
    pub records_per_doc_avg: Option<f64>,
    /// The average size of a record, in bytes.
    pub bytes_per_record_avg: Option<f64>,
    /// The average number of offsets for each term.
    pub offsets_per_term_avg: Option<f64>,
    /// The average number of offset bits for each record.
    pub offset_bits_per_record_avg: Option<f64>,
    /// The number of documents that the index could not index.
    pub hash_indexing_failures: Option<i64>,
    /// The total time spent indexing, in milliseconds.
    pub total_indexing_time: Option<f64>,
    /// Non-zero while the index scans existing keys in the background.
    pub indexing: Option<i64>,
    /// The part of the existing keys that the index has scanned, from 0 to 1.
    pub percent_indexed: Option<f64>,
    /// The number of times the index was used.
    pub number_of_uses: Option<i64>,
    /// The number of admin commands, such as `FT.INFO` or `FT.EXPLAIN`, that ran on the index.
    pub number_of_admin_ops: Option<i64>,
    /// Non-zero while the index deletes its data in the background.
    pub cleaning: Option<i64>,
    /// Statistics of the garbage collector.
    pub gc_stats: Option<GcStats>,
    /// Statistics of the cursors.
    pub cursor_stats: Option<CursorStats>,
    /// The stop words of the index.
    pub stopwords_list: Option<Vec<String>>,
    /// Whether any query used each query dialect, keyed by names such as `dialect_2`.
    pub dialect_stats: Option<HashMap<String, bool>>,
    /// The indexing errors of the whole index.
    pub index_errors: Option<IndexErrors>,
    /// The statistics of each attribute.
    pub field_statistics: Option<Vec<FieldStatistics>>,
    /// The number of term occurrences in the text attributes.
    pub total_term_occurrences: Option<i64>,
    /// Whether the index still scans existing keys in the background.
    pub backfill_in_progress: Option<bool>,
    /// The part of the existing keys that the index has scanned, from 0 to 1.
    pub backfill_complete_percent: Option<f64>,
    /// The number of key changes that wait to be indexed.
    pub mutation_queue_size: Option<i64>,
    /// How long recent key changes waited to be indexed, such as `0 sec`.
    pub recent_mutations_queue_delay: Option<String>,
    /// The state of the index, such as `ready` or `backfill_in_progress`.
    pub state: Option<String>,
    /// The default language of the index.
    pub language: Option<String>,
    /// The characters that split text into terms.
    pub punctuation: Option<String>,
    /// The minimum length of a word that the index stems.
    pub min_stem_size: Option<i64>,
    /// The number of times a key did not match the index filter. A key counts again each time
    /// it is checked.
    pub filter_rejected_keys: Option<i64>,
}

/// How an index selects and scores documents, from [`InfoReply::index_definition`].
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct IndexDefinition {
    /// The type of the indexed keys, such as `HASH` or `JSON`.
    pub key_type: String,
    /// The key prefixes that the index selects.
    pub prefixes: Vec<String>,
    /// The filter expression that the index applies to documents.
    pub filter: Option<String>,
    /// The default language of the documents.
    pub default_language: Option<String>,
    /// The document field that holds the language of the document.
    pub language_field: Option<String>,
    /// The default score of the documents.
    pub default_score: Option<f64>,
    /// The document field that holds the score of the document.
    pub score_field: Option<String>,
    /// The document field that holds the payload of the document.
    pub payload_field: Option<String>,
    /// Whether the index selects all keys.
    pub indexes_all: Option<bool>,
}

/// One attribute of the schema, from [`InfoReply::attributes`].
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct AttributeInfo {
    /// The document field or JSON path that the attribute indexes.
    pub identifier: String,
    /// The name that queries use for the attribute.
    pub attribute: String,
    /// The field type, such as `TEXT`, `TAG` or `VECTOR`.
    pub field_type: String,
    /// The weight of a text attribute.
    pub weight: Option<f64>,
    /// The separator of a tag attribute.
    pub separator: Option<String>,
    /// The coordinate system of a geoshape attribute, `FLAT` or `SPHERICAL`.
    pub coord_system: Option<String>,
    /// The flags of the attribute, such as `SORTABLE` or `NOSTEM`.
    pub flags: Vec<String>,
    /// The number of keys that hold the attribute.
    pub size: Option<i64>,
    /// The memory that the attribute values use, in bytes.
    pub user_indexed_memory: Option<i64>,
    /// The settings of a vector attribute.
    pub vector: Option<VectorInfo>,
}

/// The settings of a vector attribute, from [`AttributeInfo::vector`].
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct VectorInfo {
    /// The index algorithm, such as `FLAT`, `HNSW` or `SVS-VAMANA`.
    pub algorithm: Option<String>,
    /// The type of the vector elements, such as `FLOAT32`.
    pub data_type: Option<String>,
    /// The number of vector dimensions.
    pub dim: Option<i64>,
    /// The distance metric, such as `L2`, `IP` or `COSINE`.
    pub distance_metric: Option<String>,
    /// The maximum number of outgoing edges of each node in an `HNSW` graph.
    pub m: Option<i64>,
    /// The number of candidates that an `HNSW` index keeps while it builds the graph.
    pub ef_construction: Option<i64>,
    /// The number of candidates that an `HNSW` index keeps while it searches.
    pub ef_runtime: Option<i64>,
    /// The number of vectors in each block of a `FLAT` index.
    pub block_size: Option<i64>,
    /// The number of vectors that the index has room for.
    pub capacity: Option<i64>,
    /// The number of vectors in the index.
    pub size: Option<i64>,
    /// The maximum number of edges of each node in an `SVS-VAMANA` graph.
    pub graph_max_degree: Option<i64>,
    /// The number of candidates that an `SVS-VAMANA` index keeps while it builds the graph.
    pub construction_window_size: Option<i64>,
    /// The vector compression of an `SVS-VAMANA` index, such as `NO_COMPRESSION`.
    pub compression: Option<String>,
    /// The number of vectors that a compressed `SVS-VAMANA` index collects before it trains
    /// the compression.
    pub training_threshold: Option<i64>,
}

/// Statistics of the garbage collector, from [`InfoReply::gc_stats`].
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct GcStats {
    /// The memory that the garbage collector has freed, in bytes.
    pub bytes_collected: Option<i64>,
    /// The total run time of the garbage collector, in milliseconds.
    pub total_ms_run: Option<f64>,
    /// The number of garbage collector cycles.
    pub total_cycles: Option<i64>,
    /// The average length of a cycle, in milliseconds.
    pub average_cycle_time_ms: Option<f64>,
    /// The length of the last cycle, in milliseconds.
    pub last_run_time_ms: Option<f64>,
    /// The number of numeric tree nodes that the garbage collector skipped.
    pub gc_numeric_trees_missed: Option<i64>,
    /// The number of blocks that the garbage collector could not clean.
    pub gc_blocks_denied: Option<i64>,
}

/// Statistics of the cursors, from [`InfoReply::cursor_stats`].
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct CursorStats {
    /// The number of idle cursors of all indexes.
    pub global_idle: Option<i64>,
    /// The number of cursors of all indexes.
    pub global_total: Option<i64>,
    /// The maximum number of cursors of this index.
    pub index_capacity: Option<i64>,
    /// The number of cursors of this index.
    pub index_total: Option<i64>,
    /// The number of cursors of this index that the cluster coordinator opened.
    pub index_total_internal: Option<i64>,
}

/// Indexing errors, from [`InfoReply::index_errors`] and [`FieldStatistics::index_errors`].
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct IndexErrors {
    /// The number of documents that could not be indexed.
    pub indexing_failures: Option<i64>,
    /// The last indexing error.
    pub last_indexing_error: Option<String>,
    /// The key of the document that caused the last indexing error.
    pub last_indexing_error_key: Option<Vec<u8>>,
    /// The status of the background scan of existing keys.
    pub background_indexing_status: Option<String>,
}

/// The statistics of one attribute, from [`InfoReply::field_statistics`].
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct FieldStatistics {
    /// The document field or JSON path that the attribute indexes.
    pub identifier: String,
    /// The name that queries use for the attribute.
    pub attribute: String,
    /// The indexing errors of the attribute.
    pub index_errors: Option<IndexErrors>,
}

/// The entries of a reply, keyed by name, from a RESP3 map or a RESP2 flat array.
struct Entries {
    context: &'static str,
    entries: HashMap<String, Value>,
}

impl Entries {
    fn new(context: &'static str, value: Value) -> Result<Self, ParsingError> {
        Ok(Self {
            context,
            entries: from_redis_value(value)?,
        })
    }

    fn optional<T: FromRedisValue>(&mut self, name: &str) -> Result<Option<T>, ParsingError> {
        self.entries
            .remove(name)
            .filter(|value| *value != Value::Nil)
            .map(from_redis_value)
            .transpose()
    }

    fn nested(&mut self, context: &'static str, name: &str) -> Result<Option<Self>, ParsingError> {
        self.optional(name)?
            .map(|value| Self::new(context, value))
            .transpose()
    }

    fn required<T: FromRedisValue>(&mut self, name: &str) -> Result<T, ParsingError> {
        self.optional(name)?
            .ok_or_else(|| ParsingError::from(format!("{} has no `{name}` entry", self.context)))
    }
}

impl FromRedisValue for InfoReply {
    fn from_redis_value(v: Value) -> Result<Self, ParsingError> {
        let mut entries = Entries::new("FT.INFO reply", v)?;
        let mut index_options: Vec<String> = entries.optional("index_options")?.unwrap_or_default();
        // valkey-search reports some index options and the stop words under other keys.
        if entries.optional::<bool>("with_offsets")? == Some(false) {
            index_options.push("NOOFFSETS".to_string());
        }
        Ok(Self {
            index_name: entries.required("index_name")?,
            index_options,
            index_definition: entries.required("index_definition")?,
            attributes: entries.required("attributes")?,
            num_docs: entries.required("num_docs")?,
            max_doc_id: entries.optional("max_doc_id")?,
            num_terms: entries.optional("num_terms")?,
            num_records: entries.optional("num_records")?,
            inverted_sz_mb: entries.optional("inverted_sz_mb")?,
            vector_index_sz_mb: entries.optional("vector_index_sz_mb")?,
            total_inverted_index_blocks: entries.optional("total_inverted_index_blocks")?,
            offset_vectors_sz_mb: entries.optional("offset_vectors_sz_mb")?,
            doc_table_size_mb: entries.optional("doc_table_size_mb")?,
            sortable_values_size_mb: entries.optional("sortable_values_size_mb")?,
            key_table_size_mb: entries.optional("key_table_size_mb")?,
            tag_overhead_sz_mb: entries.optional("tag_overhead_sz_mb")?,
            text_overhead_sz_mb: entries.optional("text_overhead_sz_mb")?,
            total_index_memory_sz_mb: entries.optional("total_index_memory_sz_mb")?,
            geoshapes_sz_mb: entries.optional("geoshapes_sz_mb")?,
            records_per_doc_avg: entries.optional("records_per_doc_avg")?,
            bytes_per_record_avg: entries.optional("bytes_per_record_avg")?,
            offsets_per_term_avg: entries.optional("offsets_per_term_avg")?,
            offset_bits_per_record_avg: entries.optional("offset_bits_per_record_avg")?,
            hash_indexing_failures: entries.optional("hash_indexing_failures")?,
            total_indexing_time: entries.optional("total_indexing_time")?,
            indexing: entries.optional("indexing")?,
            percent_indexed: entries.optional("percent_indexed")?,
            number_of_uses: entries.optional("number_of_uses")?,
            number_of_admin_ops: entries.optional("number_of_admin_ops")?,
            cleaning: entries.optional("cleaning")?,
            gc_stats: entries.optional("gc_stats")?,
            cursor_stats: entries.optional("cursor_stats")?,
            stopwords_list: match entries.optional("stopwords_list")? {
                Some(words) => Some(words),
                None => entries.optional("stop_words")?,
            },
            dialect_stats: entries.optional("dialect_stats")?,
            index_errors: entries.optional("Index Errors")?,
            field_statistics: entries.optional("field statistics")?,
            total_term_occurrences: entries.optional("total_term_occurrences")?,
            backfill_in_progress: entries.optional("backfill_in_progress")?,
            backfill_complete_percent: entries.optional("backfill_complete_percent")?,
            mutation_queue_size: entries.optional("mutation_queue_size")?,
            recent_mutations_queue_delay: entries.optional("recent_mutations_queue_delay")?,
            state: entries.optional("state")?,
            language: entries.optional("language")?,
            punctuation: entries.optional("punctuation")?,
            min_stem_size: entries.optional("min_stem_size")?,
            filter_rejected_keys: entries.optional("filter_rejected_keys")?,
        })
    }
}

impl FromRedisValue for IndexDefinition {
    fn from_redis_value(v: Value) -> Result<Self, ParsingError> {
        let mut entries = Entries::new("FT.INFO index definition", v)?;
        Ok(Self {
            key_type: entries.required("key_type")?,
            prefixes: entries.optional("prefixes")?.unwrap_or_default(),
            filter: entries.optional("filter")?,
            default_language: entries.optional("default_language")?,
            language_field: entries.optional("language_field")?,
            default_score: entries.optional("default_score")?,
            score_field: entries.optional("score_field")?,
            payload_field: entries.optional("payload_field")?,
            indexes_all: entries.optional("indexes_all")?,
        })
    }
}

impl FromRedisValue for AttributeInfo {
    fn from_redis_value(v: Value) -> Result<Self, ParsingError> {
        let (value, mut flags) = match v {
            Value::Array(items) => split_flags(items)?,
            other => (other, Vec::new()),
        };
        let mut entries = Entries::new("FT.INFO attribute", value)?;
        if let Some(listed) = entries.optional::<Vec<String>>("flags")? {
            flags.extend(listed);
        }
        // valkey-search sends each flag as a key with a 0 or 1 value, and spells some of them
        // differently: https://github.com/valkey-io/valkey-search/blob/main/docs/commands/ft.info.md
        for (key, flag) in [
            ("SORTABLE", "SORTABLE"),
            ("UNF", "UNF"),
            ("CASESENSITIVE", "CASESENSITIVE"),
            ("NO_STEM", "NOSTEM"),
            ("WITH_SUFFIX_TRIE", "WITHSUFFIXTRIE"),
        ] {
            if entries.optional::<bool>(key)? == Some(true) {
                flags.push(flag.to_string());
            }
        }
        let identifier = entries.required("identifier")?;
        let attribute = entries.required("attribute")?;
        let field_type: String = entries.required("type")?;
        let vector = if field_type == "VECTOR" {
            Some(VectorInfo::from_entries(&mut entries)?)
        } else {
            None
        };
        Ok(Self {
            identifier,
            attribute,
            field_type,
            weight: entries.optional("WEIGHT")?,
            separator: entries.optional("SEPARATOR")?,
            coord_system: entries.optional("coord_system")?,
            flags,
            size: entries.optional("size")?,
            user_indexed_memory: entries.optional("user_indexed_memory")?,
            vector,
        })
    }
}

impl VectorInfo {
    /// Redis sends the settings as entries of the attribute. valkey-search nests them in an
    /// `index` entry, and the algorithm settings in an `algorithm` entry inside it.
    fn from_entries(attribute: &mut Entries) -> Result<Self, ParsingError> {
        let Some(mut index) = attribute.nested("FT.INFO vector index", "index")? else {
            return Ok(Self {
                algorithm: attribute.optional("algorithm")?,
                data_type: attribute.optional("data_type")?,
                dim: attribute.optional("dim")?,
                distance_metric: attribute.optional("distance_metric")?,
                m: attribute.optional("M")?,
                ef_construction: attribute.optional("ef_construction")?,
                ef_runtime: attribute.optional("ef_runtime")?,
                block_size: None,
                capacity: None,
                size: None,
                graph_max_degree: attribute.optional("graph_max_degree")?,
                construction_window_size: attribute.optional("construction_window_size")?,
                compression: attribute.optional("compression")?,
                training_threshold: attribute.optional("training_threshold")?,
            });
        };
        let mut algorithm = index
            .nested("FT.INFO vector algorithm", "algorithm")?
            .unwrap_or_else(|| Entries {
                context: "FT.INFO vector algorithm",
                entries: HashMap::new(),
            });
        Ok(Self {
            algorithm: algorithm.optional("name")?,
            data_type: index.optional("data_type")?,
            dim: index.optional("dimensions")?,
            distance_metric: index.optional("distance_metric")?,
            m: algorithm.optional("m")?,
            ef_construction: algorithm.optional("ef_construction")?,
            ef_runtime: algorithm.optional("ef_runtime")?,
            block_size: algorithm.optional("block_size")?,
            capacity: index.optional("capacity")?,
            size: index.optional("size")?,
            graph_max_degree: None,
            construction_window_size: None,
            compression: None,
            training_threshold: None,
        })
    }
}

/// Splits the single-word flags out of a flat attribute array, so that the rest pairs up.
///
/// Only key positions are checked, because a value can be a field name that the user chose,
/// such as `SORTABLE`.
fn split_flags(mut items: Vec<Value>) -> Result<(Value, Vec<String>), ParsingError> {
    let start = (0..items.len())
        .step_by(2)
        .find(|&index| starts_flags(&items[index..]))
        .unwrap_or(items.len());
    let flags = items
        .split_off(start)
        .into_iter()
        .map(from_redis_value)
        .collect::<Result<_, _>>()?;
    Ok((Value::Array(items), flags))
}

/// Single-word flags follow all the pairs. The list of flag names falls behind the server,
/// so a key with no value is a flag, and so is an unknown key followed by a known flag.
/// The user picks the names in `identifier` and `attribute`, so their values can look like
/// flags.
fn starts_flags(rest: &[Value]) -> bool {
    match rest {
        [] => false,
        [_] => true,
        [key, value, after @ ..] => {
            is_known_flag(key, Some(value))
                || (!is_name_key(key) && is_known_flag(value, after.first()))
        }
    }
}

fn is_name_key(key: &Value) -> bool {
    match key {
        Value::SimpleString(text) => text == "identifier" || text == "attribute",
        Value::BulkString(bytes) => bytes == b"identifier" || bytes == b"attribute",
        _ => false,
    }
}

/// Some servers send a flag name as a key with a 0 or 1 value, so a flag name followed by
/// 0 or 1 is a pair.
fn is_known_flag(item: &Value, next: Option<&Value>) -> bool {
    let name = match item {
        Value::SimpleString(text) => text.as_bytes(),
        Value::BulkString(bytes) => bytes,
        _ => return false,
    };
    // RESP2 sends these attribute flags as single words, with no value after them.
    let known = matches!(
        name,
        b"SORTABLE"
            | b"UNF"
            | b"NOSTEM"
            | b"NOINDEX"
            | b"CASESENSITIVE"
            | b"WITHSUFFIXTRIE"
            | b"INDEXEMPTY"
            | b"INDEXMISSING"
    );
    known && !next.is_some_and(is_switch)
}

fn is_switch(value: &Value) -> bool {
    match value {
        Value::Int(number) => *number == 0 || *number == 1,
        Value::SimpleString(text) => text == "0" || text == "1",
        Value::BulkString(bytes) => bytes == b"0" || bytes == b"1",
        _ => false,
    }
}

impl FromRedisValue for GcStats {
    fn from_redis_value(v: Value) -> Result<Self, ParsingError> {
        let mut entries = Entries::new("FT.INFO gc_stats", v)?;
        Ok(Self {
            bytes_collected: entries.optional("bytes_collected")?,
            total_ms_run: entries.optional("total_ms_run")?,
            total_cycles: entries.optional("total_cycles")?,
            average_cycle_time_ms: entries.optional("average_cycle_time_ms")?,
            last_run_time_ms: entries.optional("last_run_time_ms")?,
            gc_numeric_trees_missed: entries.optional("gc_numeric_trees_missed")?,
            gc_blocks_denied: entries.optional("gc_blocks_denied")?,
        })
    }
}

impl FromRedisValue for CursorStats {
    fn from_redis_value(v: Value) -> Result<Self, ParsingError> {
        let mut entries = Entries::new("FT.INFO cursor_stats", v)?;
        Ok(Self {
            global_idle: entries.optional("global_idle")?,
            global_total: entries.optional("global_total")?,
            index_capacity: entries.optional("index_capacity")?,
            index_total: entries.optional("index_total")?,
            index_total_internal: entries.optional("index_total_internal")?,
        })
    }
}

impl FromRedisValue for IndexErrors {
    fn from_redis_value(v: Value) -> Result<Self, ParsingError> {
        let mut entries = Entries::new("FT.INFO Index Errors", v)?;
        Ok(Self {
            indexing_failures: entries.optional("indexing failures")?,
            last_indexing_error: entries.optional("last indexing error")?,
            last_indexing_error_key: entries.optional("last indexing error key")?,
            background_indexing_status: entries.optional("background indexing status")?,
        })
    }
}

impl FromRedisValue for FieldStatistics {
    fn from_redis_value(v: Value) -> Result<Self, ParsingError> {
        let mut entries = Entries::new("FT.INFO field statistics", v)?;
        Ok(Self {
            identifier: entries.required("identifier")?,
            attribute: entries.required("attribute")?,
            index_errors: entries.optional("Index Errors")?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn simple(text: &str) -> Value {
        Value::SimpleString(text.to_string())
    }

    fn bulk(text: &str) -> Value {
        Value::BulkString(text.as_bytes().to_vec())
    }

    fn list(items: &[&str]) -> Value {
        Value::Array(items.iter().map(|item| simple(item)).collect())
    }

    /// A RESP3 map, or the flat key/value array that RESP2 sends instead.
    fn entries(resp3: bool, pairs: Vec<(&str, Value)>) -> Value {
        if resp3 {
            Value::Map(pairs.into_iter().map(|(k, v)| (simple(k), v)).collect())
        } else {
            Value::Array(
                pairs
                    .into_iter()
                    .flat_map(|(k, v)| [simple(k), v])
                    .collect(),
            )
        }
    }

    /// A RESP3 double, or the bulk string that RESP2 sends instead.
    fn double(resp3: bool, text: &str) -> Value {
        if resp3 {
            Value::Double(text.parse().unwrap())
        } else {
            bulk(text)
        }
    }

    fn redis_attribute(resp3: bool, head: Vec<(&str, Value)>, flags: &[&str]) -> Value {
        if resp3 {
            let mut pairs = head;
            pairs.push(("flags", list(flags)));
            return entries(true, pairs);
        }
        let pairs = head.into_iter().flat_map(|(k, v)| [simple(k), v]);
        Value::Array(pairs.chain(flags.iter().map(|flag| simple(flag))).collect())
    }

    fn index_errors(resp3: bool) -> Value {
        entries(
            resp3,
            vec![
                ("indexing failures", Value::Int(0)),
                ("last indexing error", bulk("N/A")),
                ("last indexing error key", bulk("N/A")),
                ("background indexing status", simple("OK")),
            ],
        )
    }

    fn redis_reply(resp3: bool) -> InfoReply {
        let reply = entries(
            resp3,
            vec![
                ("index_name", simple("products")),
                ("index_options", Value::Array(vec![])),
                (
                    "index_definition",
                    entries(
                        resp3,
                        vec![
                            ("key_type", simple("HASH")),
                            ("prefixes", list(&["product:"])),
                            ("default_score", double(resp3, "1")),
                            ("indexes_all", simple("false")),
                        ],
                    ),
                ),
                (
                    "attributes",
                    Value::Array(vec![
                        redis_attribute(
                            resp3,
                            vec![
                                ("identifier", simple("title")),
                                ("attribute", simple("name")),
                                ("type", simple("TEXT")),
                                ("WEIGHT", double(resp3, "2")),
                            ],
                            &["SORTABLE", "NOSTEM"],
                        ),
                        redis_attribute(
                            resp3,
                            vec![
                                ("identifier", simple("tags")),
                                ("attribute", simple("tags")),
                                ("type", simple("TAG")),
                                ("SEPARATOR", simple(";")),
                            ],
                            &["CASESENSITIVE"],
                        ),
                        redis_attribute(
                            resp3,
                            vec![
                                ("identifier", simple("embedding")),
                                ("attribute", simple("embedding")),
                                ("type", simple("VECTOR")),
                                ("algorithm", simple("HNSW")),
                                ("dim", Value::Int(4)),
                            ],
                            &[],
                        ),
                    ]),
                ),
                ("num_docs", Value::Int(2)),
                ("num_records", Value::Int(9)),
                ("inverted_sz_mb", double(resp3, "7.123947143554688e-4")),
                ("percent_indexed", double(resp3, "1")),
                (
                    "gc_stats",
                    entries(
                        resp3,
                        vec![
                            ("bytes_collected", double(resp3, "0")),
                            ("total_cycles", double(resp3, "0")),
                            ("average_cycle_time_ms", double(resp3, "nan")),
                        ],
                    ),
                ),
                (
                    "cursor_stats",
                    entries(
                        resp3,
                        vec![
                            ("index_capacity", Value::Int(128)),
                            ("index_total_internal", Value::Int(0)),
                        ],
                    ),
                ),
                ("number_of_admin_ops", Value::Int(1)),
                ("stopwords_list", list(&["bar", "foo"])),
                (
                    "dialect_stats",
                    entries(
                        resp3,
                        vec![("dialect_1", Value::Int(0)), ("dialect_2", Value::Int(1))],
                    ),
                ),
                ("Index Errors", index_errors(resp3)),
                (
                    "field statistics",
                    Value::Array(vec![entries(
                        resp3,
                        vec![
                            ("identifier", simple("title")),
                            ("attribute", simple("name")),
                            ("Index Errors", index_errors(resp3)),
                        ],
                    )]),
                ),
            ],
        );
        InfoReply::from_redis_value(reply).unwrap()
    }

    fn attribute<'a>(reply: &'a InfoReply, name: &str) -> &'a AttributeInfo {
        reply
            .attributes
            .iter()
            .find(|attribute| attribute.attribute == name)
            .unwrap()
    }

    #[test]
    fn test_redis_reply() {
        for resp3 in [false, true] {
            let reply = redis_reply(resp3);

            assert_eq!(reply.index_name, "products");
            assert!(reply.index_options.is_empty());
            assert_eq!(reply.index_definition.key_type, "HASH");
            assert_eq!(reply.index_definition.prefixes, vec!["product:"]);
            assert_eq!(reply.index_definition.default_score, Some(1.0));
            assert_eq!(reply.index_definition.indexes_all, Some(false));
            assert_eq!(reply.index_definition.filter, None);

            assert_eq!(reply.num_docs, 2);
            assert_eq!(reply.num_records, Some(9));
            assert_eq!(reply.max_doc_id, None);
            assert_eq!(reply.inverted_sz_mb, Some(7.123947143554688e-4));
            assert_eq!(reply.percent_indexed, Some(1.0));
            assert_eq!(
                reply.stopwords_list,
                Some(vec!["bar".to_string(), "foo".to_string()])
            );
            let dialect_stats = reply.dialect_stats.unwrap();
            assert!(!dialect_stats["dialect_1"]);
            assert!(dialect_stats["dialect_2"]);

            let gc_stats = reply.gc_stats.unwrap();
            assert_eq!(gc_stats.bytes_collected, Some(0));
            assert_eq!(gc_stats.total_cycles, Some(0));
            assert!(gc_stats.average_cycle_time_ms.unwrap().is_nan());
            let cursor_stats = reply.cursor_stats.unwrap();
            assert_eq!(cursor_stats.index_capacity, Some(128));
            assert_eq!(cursor_stats.index_total_internal, Some(0));
            assert_eq!(reply.number_of_admin_ops, Some(1));

            let index_errors = reply.index_errors.unwrap();
            assert_eq!(index_errors.indexing_failures, Some(0));
            assert_eq!(index_errors.last_indexing_error.as_deref(), Some("N/A"));
            assert_eq!(
                index_errors.last_indexing_error_key.as_deref(),
                Some(&b"N/A"[..])
            );
            assert_eq!(
                index_errors.background_indexing_status.as_deref(),
                Some("OK")
            );

            let field_statistics = reply.field_statistics.unwrap();
            assert_eq!(field_statistics.len(), 1);
            assert_eq!(field_statistics[0].attribute, "name");
            assert_eq!(
                field_statistics[0]
                    .index_errors
                    .as_ref()
                    .unwrap()
                    .indexing_failures,
                Some(0)
            );
        }
    }

    #[test]
    fn test_redis_reply_attributes() {
        for resp3 in [false, true] {
            let reply = redis_reply(resp3);
            assert_eq!(reply.attributes.len(), 3);

            let title = attribute(&reply, "name");
            assert_eq!(title.identifier, "title");
            assert_eq!(title.field_type, "TEXT");
            assert_eq!(title.weight, Some(2.0));
            assert_eq!(title.flags, vec!["SORTABLE", "NOSTEM"]);

            let tags = attribute(&reply, "tags");
            assert_eq!(tags.field_type, "TAG");
            assert_eq!(tags.separator.as_deref(), Some(";"));
            assert_eq!(tags.flags, vec!["CASESENSITIVE"]);

            let embedding = attribute(&reply, "embedding");
            assert_eq!(embedding.field_type, "VECTOR");
            assert!(embedding.flags.is_empty());
        }
    }

    #[test]
    fn test_redis_resp2_and_resp3_replies_are_equal() {
        let mut resp2 = redis_reply(false);
        let mut resp3 = redis_reply(true);
        // NaN is not equal to itself, so compare it apart from the rest.
        for reply in [&mut resp2, &mut resp3] {
            let gc_stats = reply.gc_stats.as_mut().unwrap();
            assert!(gc_stats.average_cycle_time_ms.take().unwrap().is_nan());
        }
        assert_eq!(resp2, resp3);
    }

    #[test]
    fn test_valkey_reply() {
        let attribute_of = |name: &str, tail: Vec<Value>| {
            let mut items = vec![
                simple("identifier"),
                simple(name),
                simple("attribute"),
                simple(name),
                simple("user_indexed_memory"),
                Value::Int(0),
            ];
            items.extend(tail);
            Value::Array(items)
        };
        let reply = Value::Array(vec![
            simple("index_name"),
            simple("products"),
            simple("index_definition"),
            Value::Array(vec![
                simple("key_type"),
                simple("HASH"),
                simple("prefixes"),
                list(&["product:"]),
                simple("default_score"),
                simple("1"),
            ]),
            simple("attributes"),
            Value::Array(vec![
                attribute_of(
                    "title",
                    vec![
                        simple("type"),
                        simple("TEXT"),
                        simple("WITH_SUFFIX_TRIE"),
                        simple("0"),
                        simple("NO_STEM"),
                        simple("1"),
                        simple("WEIGHT"),
                        simple("1"),
                    ],
                ),
                attribute_of(
                    "tags",
                    vec![
                        simple("type"),
                        simple("TAG"),
                        simple("SEPARATOR"),
                        simple(";"),
                        simple("CASESENSITIVE"),
                        simple("1"),
                        simple("size"),
                        bulk("2"),
                    ],
                ),
            ]),
            simple("num_docs"),
            bulk("2"),
            simple("backfill_in_progress"),
            bulk("0"),
            simple("backfill_complete_percent"),
            bulk("1.000000"),
            simple("state"),
            simple("ready"),
            simple("filter_rejected_keys"),
            bulk("3"),
            simple("punctuation"),
            bulk(",."),
            simple("stop_words"),
            list(&["foo", "bar"]),
            simple("with_offsets"),
            bulk("0"),
            simple("min_stem_size"),
            Value::Int(4),
        ]);
        let reply = InfoReply::from_redis_value(reply).unwrap();

        assert_eq!(reply.index_name, "products");
        assert_eq!(reply.index_definition.prefixes, vec!["product:"]);
        assert_eq!(reply.index_definition.default_score, Some(1.0));
        assert_eq!(reply.num_docs, 2);
        assert_eq!(reply.gc_stats, None);
        assert_eq!(reply.backfill_in_progress, Some(false));
        assert_eq!(reply.backfill_complete_percent, Some(1.0));
        assert_eq!(reply.state.as_deref(), Some("ready"));
        assert_eq!(reply.filter_rejected_keys, Some(3));
        assert_eq!(reply.punctuation.as_deref(), Some(",."));
        assert_eq!(
            reply.stopwords_list,
            Some(vec!["foo".to_string(), "bar".to_string()])
        );
        assert_eq!(reply.index_options, vec!["NOOFFSETS"]);
        assert_eq!(reply.min_stem_size, Some(4));

        let title = attribute(&reply, "title");
        assert_eq!(title.field_type, "TEXT");
        assert_eq!(title.weight, Some(1.0));
        assert_eq!(title.flags, vec!["NOSTEM"]);

        let tags = attribute(&reply, "tags");
        assert_eq!(tags.separator.as_deref(), Some(";"));
        assert_eq!(tags.flags, vec!["CASESENSITIVE"]);
    }

    #[test]
    fn test_reply_without_index_name_is_an_error() {
        for resp3 in [false, true] {
            let reply = entries(resp3, vec![("num_docs", Value::Int(0))]);
            assert_eq!(
                InfoReply::from_redis_value(reply).unwrap_err().to_string(),
                "Incompatible type - FT.INFO reply has no `index_name` entry"
            );
        }
    }

    fn parse_redis_attribute(
        resp3: bool,
        head: Vec<(&str, Value)>,
        flags: &[&str],
    ) -> AttributeInfo {
        AttributeInfo::from_redis_value(redis_attribute(resp3, head, flags)).unwrap()
    }

    fn text_attribute(resp3: bool, flags: &[&str]) -> AttributeInfo {
        let head = vec![
            ("identifier", simple("title")),
            ("attribute", simple("title")),
            ("type", simple("TEXT")),
            ("WEIGHT", double(resp3, "1")),
        ];
        parse_redis_attribute(resp3, head, flags)
    }

    #[test]
    fn test_unknown_flag_alone_is_a_flag() {
        for resp3 in [false, true] {
            let attribute = text_attribute(resp3, &["NEWFLAG"]);
            assert_eq!(attribute.flags, vec!["NEWFLAG"]);
            assert_eq!(attribute.weight, Some(1.0));
        }
    }

    #[test]
    fn test_unknown_flag_before_a_known_flag_is_a_flag() {
        for resp3 in [false, true] {
            let attribute = text_attribute(resp3, &["NEWFLAG", "SORTABLE"]);
            assert_eq!(attribute.flags, vec!["NEWFLAG", "SORTABLE"]);
        }
    }

    #[test]
    fn test_unknown_flags_around_a_known_flag_are_flags() {
        for resp3 in [false, true] {
            let attribute = text_attribute(resp3, &["NEWFLAG", "SORTABLE", "OTHERFLAG"]);
            assert_eq!(attribute.flags, vec!["NEWFLAG", "SORTABLE", "OTHERFLAG"]);
        }
    }

    #[test]
    fn test_unknown_flags_after_a_known_flag_are_flags() {
        for resp3 in [false, true] {
            let attribute = text_attribute(resp3, &["SORTABLE", "NEWFLAG", "OTHERFLAG"]);
            assert_eq!(attribute.flags, vec!["SORTABLE", "NEWFLAG", "OTHERFLAG"]);
        }
    }

    #[test]
    fn test_redis_field_named_like_a_flag() {
        for resp3 in [false, true] {
            let attribute = parse_redis_attribute(
                resp3,
                vec![
                    ("identifier", simple("SORTABLE")),
                    ("attribute", simple("SORTABLE")),
                    ("type", simple("TAG")),
                    ("SEPARATOR", simple(",")),
                ],
                &["SORTABLE"],
            );
            assert_eq!(attribute.identifier, "SORTABLE");
            assert_eq!(attribute.attribute, "SORTABLE");
            assert_eq!(attribute.field_type, "TAG");
            assert_eq!(attribute.flags, vec!["SORTABLE"]);
        }
    }

    // valkey-search sends the same reply in RESP2 and RESP3, so its tests need only one form.
    #[test]
    fn test_valkey_field_named_like_a_flag() {
        let reply = Value::Array(vec![
            simple("identifier"),
            simple("NOSTEM"),
            simple("attribute"),
            simple("NOSTEM"),
            simple("user_indexed_memory"),
            Value::Int(0),
            simple("type"),
            simple("NUMERIC"),
            simple("size"),
            bulk("0"),
        ]);
        let attribute = AttributeInfo::from_redis_value(reply).unwrap();
        assert_eq!(attribute.identifier, "NOSTEM");
        assert_eq!(attribute.attribute, "NOSTEM");
        assert_eq!(attribute.field_type, "NUMERIC");
        assert!(attribute.flags.is_empty());
    }

    #[test]
    fn test_redis_vector_attribute() {
        for resp3 in [false, true] {
            let attribute = parse_redis_attribute(
                resp3,
                vec![
                    ("identifier", simple("embedding")),
                    ("attribute", simple("embedding")),
                    ("type", simple("VECTOR")),
                    ("algorithm", simple("HNSW")),
                    ("data_type", simple("FLOAT32")),
                    ("dim", Value::Int(4)),
                    ("distance_metric", simple("COSINE")),
                    ("M", Value::Int(8)),
                    ("ef_construction", Value::Int(100)),
                    ("ef_runtime", Value::Int(10)),
                ],
                &[],
            );
            let vector = attribute.vector.unwrap();
            assert_eq!(vector.algorithm.as_deref(), Some("HNSW"));
            assert_eq!(vector.data_type.as_deref(), Some("FLOAT32"));
            assert_eq!(vector.dim, Some(4));
            assert_eq!(vector.distance_metric.as_deref(), Some("COSINE"));
            assert_eq!(vector.m, Some(8));
            assert_eq!(vector.ef_construction, Some(100));
            assert_eq!(vector.ef_runtime, Some(10));
            assert!(attribute.flags.is_empty());
        }
    }

    #[test]
    fn test_redis_svs_vamana_vector_attribute() {
        for resp3 in [false, true] {
            let attribute = parse_redis_attribute(
                resp3,
                vec![
                    ("identifier", simple("embedding")),
                    ("attribute", simple("embedding")),
                    ("type", simple("VECTOR")),
                    ("algorithm", simple("SVS-VAMANA")),
                    ("data_type", simple("FLOAT16")),
                    ("dim", Value::Int(4)),
                    ("distance_metric", simple("L2")),
                    ("graph_max_degree", Value::Int(128)),
                    ("construction_window_size", Value::Int(300)),
                    ("compression", simple("GlobalSQ8")),
                    ("training_threshold", Value::Int(2048)),
                ],
                &[],
            );
            let vector = attribute.vector.unwrap();
            assert_eq!(vector.algorithm.as_deref(), Some("SVS-VAMANA"));
            assert_eq!(vector.graph_max_degree, Some(128));
            assert_eq!(vector.construction_window_size, Some(300));
            assert_eq!(vector.compression.as_deref(), Some("GlobalSQ8"));
            assert_eq!(vector.training_threshold, Some(2048));
        }
    }

    #[test]
    fn test_redis_geoshape_attribute() {
        for resp3 in [false, true] {
            let attribute = parse_redis_attribute(
                resp3,
                vec![
                    ("identifier", simple("area")),
                    ("attribute", simple("area")),
                    ("type", simple("GEOSHAPE")),
                    ("coord_system", simple("FLAT")),
                ],
                &["INDEXMISSING"],
            );
            assert_eq!(attribute.coord_system.as_deref(), Some("FLAT"));
            assert_eq!(attribute.flags, vec!["INDEXMISSING"]);
        }
    }

    #[test]
    fn test_valkey_vector_attribute() {
        let reply = Value::Array(vec![
            simple("identifier"),
            simple("embedding"),
            simple("attribute"),
            simple("embedding"),
            simple("user_indexed_memory"),
            Value::Int(0),
            simple("type"),
            simple("VECTOR"),
            simple("index"),
            Value::Array(vec![
                simple("capacity"),
                Value::Int(10240),
                simple("dimensions"),
                Value::Int(4),
                simple("distance_metric"),
                simple("COSINE"),
                simple("size"),
                bulk("0"),
                simple("data_type"),
                simple("FLOAT32"),
                simple("algorithm"),
                Value::Array(vec![
                    simple("name"),
                    simple("HNSW"),
                    simple("m"),
                    Value::Int(8),
                    simple("ef_construction"),
                    Value::Int(100),
                    simple("ef_runtime"),
                    Value::Int(10),
                ]),
            ]),
        ]);
        let attribute = AttributeInfo::from_redis_value(reply).unwrap();
        assert_eq!(attribute.user_indexed_memory, Some(0));
        let vector = attribute.vector.unwrap();
        assert_eq!(vector.algorithm.as_deref(), Some("HNSW"));
        assert_eq!(vector.data_type.as_deref(), Some("FLOAT32"));
        assert_eq!(vector.dim, Some(4));
        assert_eq!(vector.distance_metric.as_deref(), Some("COSINE"));
        assert_eq!(vector.m, Some(8));
        assert_eq!(vector.ef_construction, Some(100));
        assert_eq!(vector.ef_runtime, Some(10));
        assert_eq!(vector.capacity, Some(10240));
        assert_eq!(vector.size, Some(0));
    }

    #[test]
    fn test_negative_bytes_collected() {
        for resp3 in [false, true] {
            let reply = entries(resp3, vec![("bytes_collected", double(resp3, "-512"))]);
            let stats = GcStats::from_redis_value(reply).unwrap();
            assert_eq!(stats.bytes_collected, Some(-512));
        }
    }

    #[test]
    fn test_null_entry_is_none() {
        for resp3 in [false, true] {
            let reply = entries(
                resp3,
                vec![("key_type", simple("HASH")), ("filter", Value::Nil)],
            );
            let definition = IndexDefinition::from_redis_value(reply).unwrap();
            assert_eq!(definition.filter, None);
        }
    }

    #[test]
    fn test_attribute_without_name_is_an_error() {
        for resp3 in [false, true] {
            let reply = entries(
                resp3,
                vec![
                    ("index_name", simple("products")),
                    (
                        "index_definition",
                        entries(resp3, vec![("key_type", simple("HASH"))]),
                    ),
                    ("num_docs", Value::Int(0)),
                    (
                        "attributes",
                        Value::Array(vec![redis_attribute(
                            resp3,
                            vec![("identifier", simple("title"))],
                            &[],
                        )]),
                    ),
                ],
            );
            assert_eq!(
                InfoReply::from_redis_value(reply).unwrap_err().to_string(),
                "Incompatible type - FT.INFO attribute has no `attribute` entry"
            );
        }
    }
}
