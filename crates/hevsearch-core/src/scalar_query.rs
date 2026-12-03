//! Structured scalar queries over a single Lance snapshot.

use std::sync::Arc;

use arrow_schema::DataType;
use datafusion::{
    common::Column,
    functions::core::expr_fn::named_struct,
    functions_aggregate::count::count_all,
    logical_expr::Expr,
    prelude::{lit, DataFrame},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::{aggregate, HevSearchError};

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
/// Direction for the primary scalar sort key.
pub enum Direction {
    /// Smallest values first.
    #[default]
    Asc,
    /// Largest values first.
    Desc,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(tag = "operation", rename_all = "snake_case", deny_unknown_fields)]
/// Read-only scalar operations scoped to a single namespace.
pub enum ScalarQuery {
    /// Return a bounded prefix of the scalar ordering.
    OrderBy {
        /// Literal name of the scalar sort column.
        field: String,
        /// Primary sort direction. Nulls always come last.
        #[serde(default)]
        direction: Direction,
        /// Maximum returned rows, between 1 and 10,000.
        #[serde(default = "default_limit")]
        limit: usize,
        /// Additional columns to return with the ID.
        #[serde(default)]
        attributes: Vec<String>,
        /// Optional DataFusion SQL boolean expression.
        filter: Option<String>,
    },
    /// Count every matching row by its tuple of scalar keys.
    GroupedCount {
        /// Distinct literal scalar column names in key order.
        group_by: Vec<String>,
        /// Optional DataFusion SQL boolean expression.
        filter: Option<String>,
    },
}

fn default_limit() -> usize {
    100
}

#[derive(Debug, Default, Serialize)]
/// Rows produced by a scalar operation.
pub struct ScalarQueryResult {
    /// Projected objects for order-by, or objects with keys and count for grouping.
    pub rows: Vec<Value>,
}

fn column(name: &str) -> Expr {
    Expr::Column(Column::from_name(name))
}

impl ScalarQuery {
    fn filter(&self) -> Option<&str> {
        match self {
            Self::OrderBy { filter, .. } | Self::GroupedCount { filter, .. } => filter.as_deref(),
        }
    }

    pub(crate) fn validate(&self) -> Result<(), HevSearchError> {
        match self {
            Self::OrderBy { limit, .. } if !(1..=aggregate::MAX_ROWS).contains(limit) => {
                return Err(aggregate::invalid("limit must be between 1 and 10000"));
            }
            Self::GroupedCount { group_by, .. } if group_by.is_empty() => {
                return Err(aggregate::invalid(
                    "group_by must contain at least one field",
                ));
            }
            _ => {}
        }
        let fields = match self {
            Self::OrderBy { attributes, .. } => attributes,
            Self::GroupedCount { group_by, .. } => group_by,
        };
        let unique: std::collections::HashSet<_> = fields.iter().collect();
        if unique.len() != fields.len() {
            return Err(aggregate::invalid("duplicate field"));
        }
        if self
            .filter()
            .is_some_and(|filter| filter.trim().is_empty() || filter.len() > 64 * 1024)
        {
            return Err(aggregate::invalid("filter must contain 1..=65536 bytes"));
        }
        Ok(())
    }
}

fn scalar_column(df: &DataFrame, name: &str) -> Result<Expr, HevSearchError> {
    let field = df
        .schema()
        .field_with_unqualified_name(name)
        .map_err(aggregate::invalid)?;
    if matches!(
        field.data_type(),
        DataType::Int64 | DataType::UInt64 | DataType::Float64 | DataType::Boolean | DataType::Utf8
    ) {
        Ok(column(name))
    } else {
        Err(aggregate::invalid(format!("field {name:?} must be scalar")))
    }
}

pub(crate) async fn execute(
    dataset: Arc<lance::Dataset>,
    request: &ScalarQuery,
) -> Result<ScalarQueryResult, HevSearchError> {
    use aggregate::{invalid, MAX_BYTES, MAX_ROWS};
    let ctx = aggregate::context()?;
    let mut df = ctx
        .read_table(Arc::new(
            lance::datafusion::LanceTableProvider::new_with_ordering(dataset, false, false, false),
        ))
        .map_err(invalid)?;
    if let Some(filter) = request.filter() {
        let expr = df.parse_sql_expr(filter).map_err(invalid)?;
        df = df.filter(expr).map_err(invalid)?;
    }
    let df = match request {
        ScalarQuery::OrderBy {
            field,
            direction,
            limit,
            attributes,
            ..
        } => {
            let sort = scalar_column(&df, field)?;
            let projection: Vec<_> = std::iter::once(column("id"))
                .chain(
                    attributes
                        .iter()
                        .filter(|name| *name != "id")
                        .map(|name| column(name)),
                )
                .collect();
            df.sort(vec![
                sort.sort(matches!(direction, Direction::Asc), false),
                column("id").sort(true, false),
            ])
            .and_then(|df| df.limit(0, Some(*limit)))
            .and_then(|df| df.select(projection))
            .map_err(invalid)?
        }
        ScalarQuery::GroupedCount { group_by, .. } => {
            let keys = group_by
                .iter()
                .map(|name| scalar_column(&df, name))
                .collect::<Result<Vec<_>, _>>()?;
            // Attribute names cannot start with an underscore. Use a reserved
            // intermediate name so grouping by an attribute named "count" works.
            const COUNT: &str = "_count";
            let ordering = keys
                .iter()
                .cloned()
                .map(|key| key.sort(true, false))
                .collect();
            let key_fields = group_by
                .iter()
                .flat_map(|name| [lit(name.as_str()), column(name)])
                .collect();
            df.aggregate(keys, vec![count_all().alias(COUNT)])
                .and_then(|df| df.sort(ordering))
                .and_then(|df| df.limit(0, Some(MAX_ROWS + 1)))
                .and_then(|df| {
                    df.select(vec![
                        named_struct(key_fields).alias("keys"),
                        column(COUNT).alias("count"),
                    ])
                })
                .map_err(invalid)?
        }
    };
    let plan = df.create_physical_plan().await.map_err(invalid)?;
    let (rows, _) = aggregate::collect_rows(&ctx, plan, MAX_ROWS, MAX_BYTES).await?;
    Ok(ScalarQueryResult { rows })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn request_rejects_invalid_bounds_and_repeated_fields() {
        for invalid in [
            json!({"operation":"order_by", "field":"score", "limit":0}),
            json!({"operation":"order_by", "field":"score", "limit":10001}),
            json!({"operation":"order_by", "field":"score", "attributes":["a","a"]}),
            json!({"operation":"grouped_count", "group_by":[]}),
            json!({"operation":"grouped_count", "group_by":["a","a"]}),
            json!({"operation":"grouped_count", "group_by":["a"], "filter":" "}),
        ] {
            let request: ScalarQuery = serde_json::from_value(invalid).unwrap();
            assert!(request.validate().is_err());
        }
    }
}
