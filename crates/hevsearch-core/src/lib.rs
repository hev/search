//! hevsearch-core — tiered storage primitives for hevsearch.
//!
//! This crate hosts the foyer-backed cache layer, the namespace
//! manager, and the LanceDB wrapper. It is consumed by
//! `hevsearch-api` and `hevsearch-bench`.

#![warn(missing_docs)]

pub mod aggregate;
pub mod analyzer;
pub mod cache;
pub mod error;
pub mod hydration;
pub mod manager;
pub mod metrics;
pub mod namespace;
pub mod object_cache;
pub mod phrase;
pub mod query;
pub mod result;
pub mod scalar_query;
pub mod service;
pub mod storage_root;
pub mod vector;

pub use error::HevSearchError;
pub use hydration::{
    HydrationManifest, HydrationRange, HydrationReport, HYDRATION_MANIFEST_SCHEMA_VERSION,
};
pub use manager::{
    decode_list_cursor, encode_list_cursor, validate_arrow_import_schema,
    validate_scalar_index_column, CompactResult, NamespaceManager, UpsertRow, LIST_MAX_LIMIT,
};
pub use metrics::CoreMetrics;
pub use namespace::{NamespaceId, MAX_NAMESPACE_LEN};
pub use query::{
    validate_ivf_pq_options, FacetRequest, FuzzyMaxEditDistance, FuzzyRequest, IndexRequest,
    QueryRequest,
};
pub use result::{
    DistanceMetric, FacetBucket, FacetField, FacetResultSet, ListOrder, ListPage, ListRow,
    NamespaceInfo, QueryResult, QueryResultSet, RowId, RowIdType,
};
pub use service::{NamespaceService, QueryCacheSource, QueryOutcome};
pub use storage_root::{resolve_s3_region, Scheme, StorageRoot};
pub use vector::VectorKind;
