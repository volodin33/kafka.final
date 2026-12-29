package marketplace.analytics;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Map;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.current_timestamp;
import static org.apache.spark.sql.functions.expr;
import static org.apache.spark.sql.functions.lit;

public final class AnalyticsBatch {
    private static final String PRODUCTS = "primary.products.filtered";
    private static final String EVENTS = "primary.client.events";

    public static void main(String[] args) throws IOException {
        AnalyticsConfig config = AnalyticsConfig.parse(args, System.getenv());
        Map<String, String> kafka = config.kafkaOptions();
        try (SparkSession spark = SparkSession.builder().appName("marketplace-analytics").getOrCreate()) {
            spark.sparkContext().setLogLevel("WARN");
            spark.read().format("kafka").options(kafka)
                    .option("subscribe", PRODUCTS + "," + EVENTS)
                    .option("groupIdPrefix", "marketplace-spark-" + config.batchId)
                    .option("startingOffsets", "earliest").option("endingOffsets", "latest")
                    .load().select("topic", "partition", "offset", "timestamp", "key", "value")
                    .write().mode("overwrite").parquet(config.inputPath());

            Dataset<Row> snapshot = spark.read().parquet(config.inputPath());
            recommendations(snapshot, config.batchId)
                    .selectExpr("client_id AS key", "to_json(struct(*)) AS value")
                    .write().format("kafka").options(kafka)
                    .option("topic", "recommendations").option("kafka.acks", "all")
                    .option("kafka.enable.idempotence", "true").save();
            System.out.println("Published recommendations for " + config.batchId);
        }
    }

    static Dataset<Row> recommendations(Dataset<Row> snapshot, String batchId) throws IOException {
        Dataset<Row> products = parse(snapshot, PRODUCTS,
                "product_id STRING, category STRING, price STRUCT<amount:DECIMAL(14,2)>",
                "key = product_id AND trim(category) <> '' AND price.amount IS NOT NULL");
        Dataset<Row> events = parse(snapshot, EVENTS,
                "client_id STRING, event_type STRING, event_id STRING, occurred_at TIMESTAMP, matched_product_ids ARRAY<STRING>",
                "key = client_id AND trim(event_id) <> '' AND occurred_at IS NOT NULL "
                + "AND event_type IN ('product_search', 'recommendations_requested') "
                + "AND forall(matched_product_ids, id -> id IS NOT NULL AND trim(id) <> '')");
        products.createOrReplaceTempView("products");
        events.createOrReplaceTempView("events");
        try (var sql = AnalyticsBatch.class.getResourceAsStream("/recommendations.sql")) {
            if (sql == null) throw new IOException("Missing recommendations.sql");
            return snapshot.sparkSession().sql(new String(sql.readAllBytes(), StandardCharsets.UTF_8))
                    .withColumn("batch_id", lit(batchId)).withColumn("generated_at", current_timestamp());
        }
    }

    private static Dataset<Row> parse(Dataset<Row> snapshot, String topic, String schema, String required) {
        var rows = snapshot.filter(col("topic").equalTo(topic))
                .selectExpr("partition", "offset", "CAST(key AS STRING) AS key",
                        "from_json(CAST(value AS STRING), '" + schema + ", _corrupt_record STRING') AS data")
                .selectExpr("partition", "offset", "key", "data.*")
                .withColumn("valid", expr("coalesce(_corrupt_record IS NULL AND trim(key) <> '' AND " + required + ", false)"));
        System.out.println(topic + " invalid=" + rows.filter("NOT valid").count());
        return rows.filter("valid");
    }
}
