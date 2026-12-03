use axum::{
    body::{to_bytes, Body},
    http::{Request, StatusCode},
    Router,
};
use serde_json::{json, Value};
use tower::ServiceExt;

mod common;

async fn post(app: &Router, endpoint: &str, payload: Value) -> (StatusCode, Value) {
    let response = app
        .clone()
        .oneshot(
            Request::post(endpoint)
                .header("content-type", "application/json")
                .body(Body::from(payload.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    (
        status,
        if body.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&body).unwrap()
        },
    )
}

async fn scalar_query(app: &Router, ns: &str, payload: Value) -> Value {
    let (status, body) = post(app, &format!("/ns/{ns}/scalar-query"), payload).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    body["rows"].clone()
}

#[tokio::test]
#[ignore]
async fn scalar_query_order_and_group_match_full_scan() {
    let (state, _tmp) = common::test_state().await;
    let app = hevsearch_api::router(state);
    let ns = common::unique_namespace("scalar-query");
    let scores = [Some(2), Some(1), Some(2), None, Some(1)];
    let labels = [Some("b"), Some("a"), Some("a"), None, Some("a")];
    let flags = [Some(true), Some(false), Some(false), None, Some(false)];
    let rows: Vec<_> = (0..scores.len())
        .map(|id| {
            let attributes = if id == 3 {
                json!({})
            } else {
                json!({"Score":scores[id], "label":labels[id], "flag":flags[id]})
            };
            json!({"id": id, "vector": [1., 0.], "attributes": attributes})
        })
        .collect();
    let (status, body) = post(&app, &format!("/ns/{ns}/upsert"), json!({"rows":rows})).await;
    assert_eq!(status, StatusCode::OK, "{body}");

    for (field, direction, expected) in [
        ("Score", "asc", [1, 4, 0, 2, 3]),
        ("Score", "desc", [0, 2, 1, 4, 3]),
        ("label", "asc", [1, 2, 4, 0, 3]),
        ("label", "desc", [0, 1, 2, 4, 3]),
        ("flag", "asc", [1, 2, 4, 0, 3]),
        ("flag", "desc", [0, 1, 2, 4, 3]),
    ] {
        let actual = scalar_query(
            &app,
            &ns,
            json!({"operation":"order_by", "field":field, "direction":direction, "attributes":["label"]}),
        )
        .await;
        let projected: Vec<_> = expected
            .into_iter()
            .map(|id| json!({"id":id, "label":labels[id]}))
            .collect();
        assert_eq!(actual, json!(projected), "{field} {direction}");
    }
    let filtered = scalar_query(
        &app,
        &ns,
        json!({"operation":"order_by", "field":"Score", "direction":"desc", "limit":1, "filter":"flag = false"}),
    )
    .await;
    assert_eq!(filtered, json!([{"id":2}]));

    for (group_by, filter) in [
        (vec!["label"], None),
        (vec!["label", "Score"], None),
        (vec!["label", "Score"], Some("flag = false")),
        (vec!["label"], Some("id > 100")),
    ] {
        let mut expected = std::collections::BTreeMap::new();
        for id in 0..scores.len() {
            if filter == Some("id > 100") || (filter.is_some() && flags[id] != Some(false)) {
                continue;
            }
            let mut keys = json!({"label":labels[id]});
            if group_by.len() == 2 {
                keys["Score"] = json!(scores[id]);
            }
            *expected.entry(keys.to_string()).or_insert(0) += 1;
        }
        let rows = scalar_query(
            &app,
            &ns,
            json!({"operation":"grouped_count", "group_by":group_by, "filter":filter}),
        )
        .await;
        let actual: std::collections::BTreeMap<_, _> = rows
            .as_array()
            .unwrap()
            .iter()
            .map(|row| (row["keys"].to_string(), row["count"].as_u64().unwrap()))
            .collect();
        assert_eq!(rows.as_array().unwrap().len(), expected.len());
        assert_eq!(actual, expected);
    }

    for request in [
        json!({"operation":"order_by", "field":"absent"}),
        json!({"operation":"order_by", "field":"vector"}),
        json!({"operation":"grouped_count", "group_by":["vector"]}),
        json!({"operation":"grouped_count", "group_by":["label"], "filter":"true ORDER BY id"}),
    ] {
        let (status, body) = post(&app, &format!("/ns/{ns}/scalar-query"), request).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    }
}

#[tokio::test]
#[ignore]
async fn scalar_query_empty_namespace() {
    let (state, _tmp) = common::test_state().await;
    let app = hevsearch_api::router(state);
    let ns = common::unique_namespace("scalar-empty");
    let requests = [
        json!({"operation":"order_by", "field":"Score"}),
        json!({"operation":"grouped_count", "group_by":["label", "Score"]}),
    ];
    for request in &requests {
        assert_eq!(scalar_query(&app, &ns, request.clone()).await, json!([]));
    }
    let (status, body) = post(
        &app,
        &format!("/ns/{ns}/schema"),
        json!({"dim":2,"kind":"single","id_type":"string","distance_metric":"cosine","attributes":{"Score":"float64","label":"utf8"}}),
    ).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    for request in requests {
        assert_eq!(scalar_query(&app, &ns, request).await, json!([]));
    }
}
