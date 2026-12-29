WITH latest_products AS (
    SELECT product_id, category, price.amount AS amount
    FROM (
        SELECT *, row_number() OVER (
            PARTITION BY product_id ORDER BY partition DESC, offset DESC
        ) AS version
        FROM products
    )
    WHERE version = 1
),
latest_searches AS (
    SELECT client_id, get(matched_product_ids, 0) AS source_id
    FROM (
        SELECT *, row_number() OVER (
            PARTITION BY client_id ORDER BY occurred_at DESC, event_id DESC
        ) AS recency
        FROM events
        WHERE event_type = 'product_search'
    )
    WHERE recency = 1
),
candidates AS (
    SELECT s.client_id, p.amount, p.product_id
    FROM latest_searches s
    LEFT JOIN latest_products src ON src.product_id = s.source_id
    LEFT JOIN latest_products p ON p.category = src.category AND p.product_id <> src.product_id
)
SELECT client_id,
       transform(
           slice(sort_array(collect_list(struct(amount, product_id))
                 FILTER (WHERE product_id IS NOT NULL)), 1, 3),
           item -> item.product_id
       ) AS product_ids
FROM candidates
GROUP BY client_id
