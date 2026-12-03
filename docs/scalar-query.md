# Scalar namespace queries

`POST /ns/{namespace}/scalar-query` accepts an `operation` of `order_by` or
`grouped_count`. Both operations accept an optional `filter`, a DataFusion SQL
boolean expression evaluated against the namespace schema. A null predicate
does not match. Field names in `field`, `attributes`, and `group_by` are literal
and case-sensitive. Quote mixed-case identifiers in the SQL predicate.

## Ordered top-k

```json
{
  "operation": "order_by",
  "field": "price",
  "direction": "desc",
  "limit": 2,
  "attributes": ["price", "category"],
  "filter": "in_stock = true"
}
```

```json
{"rows":[{"id":4,"price":200,"category":"books"},{"id":7,"price":120,"category":"tools"}]}
```

Order on a numeric, string, or boolean scalar field. Direction defaults to
`asc`. Null values, including unset attributes in an existing column, sort
last in both directions. Ties sort by ascending ID, using the namespace's ID
type. Each result includes its ID and the requested attributes. Omit
`attributes` to return IDs alone. `limit` defaults to 100 and accepts 1–10,000.

## Grouped count

```json
{
  "operation": "grouped_count",
  "group_by": ["category", "in_stock"],
  "filter": "price >= 100"
}
```

```json
{"rows":[{"keys":{"category":"books","in_stock":true},"count":24}]}
```

Use one or more distinct scalar fields. Counts include every matching row,
including rows with null keys, which form their own group for each distinct
combination. Groups sort by the requested keys in order, ascending with nulls
last. No matches or a missing namespace produce an empty rows array. Unknown
fields on an existing namespace return an error.

Both operations execute against one Lance snapshot. DataFusion pushes down
filters and column projection, applies the top-k bound, or aggregates counts
across the filtered scan. Requests time out after 60 seconds. Outputs that
exceed the row or byte budget fail as a whole. The existing list cursor and SQL
aggregate contracts are available independently.

Run `python3 bench/scalar-query-loopback.py --port 3000` against a loopback
engine using disposable local storage to measure both operations against the
same paginated list traversal and independently generated results.
