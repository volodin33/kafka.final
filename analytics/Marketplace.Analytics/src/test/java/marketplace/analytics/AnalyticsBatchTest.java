package marketplace.analytics;

import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class AnalyticsBatchTest {
    @Test
    void requiresSafeBatchPath() {
        assertThrows(IllegalArgumentException.class, () -> AnalyticsConfig.parse(new String[0], Map.of()));
        assertThrows(IllegalArgumentException.class, () -> AnalyticsConfig.parse(new String[]{"--batch-id", "../x"}, Map.of()));
        var config = AnalyticsConfig.parse(new String[]{"--batch-id", "run-1"}, Map.of());
        assertEquals("hdfs://namenode:9000/fsp-final/input/parquet/batch_id=run-1", config.inputPath());
    }

    @Test
    void runsProductionSqlOnLatestProductsAndSearches() throws IOException {
        try (var spark = SparkSession.builder().master("local[2]").appName("recommendations-test")
                .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2")
                .config("spark.sql.session.timeZone", "UTC").getOrCreate()) {
            spark.sparkContext().setLogLevel("ERROR");
            List<Row> messages = List.of(
                    product("src", 1, 1), product("a", 1, 2), product("a", 2, 99),
                    product("b", 1, 20), product("c", 1, 20), product("d", 1, 40),
                    product("e", 1, 50),
                    RowFactory.create("primary.products.filtered", 0, 3L, "bad", "{"),
                    RowFactory.create("primary.client.events", 0, 4L, "ignored", "bad event"),
                    search("Иван", "a", "[\"missing\"]"),
                    search("Елена", "a", "[]"), search("Елена", "b", "[\"src\"]"),
                    search("Анна", "a", "[\"src\"]"), search("Анна", "b", "[]"));
            var input = spark.createDataFrame(messages, org.apache.spark.sql.types.StructType.fromDDL(
                    "topic STRING, partition INT, offset LONG, key STRING, value STRING"));
            var output = AnalyticsBatch.recommendations(input, "demo").orderBy("client_id").collectAsList();
            assertEquals(3, output.size());
            assertEquals("Анна", output.get(0).getString(0));
            assertTrue(output.get(0).getList(1).isEmpty());
            assertEquals("Елена", output.get(1).getString(0));
            assertEquals(List.of("b", "c", "d"), output.get(1).getList(1));
            assertTrue(output.get(2).getList(1).isEmpty());
        }
    }

    private Row product(String id, long offset, int price) {
        return RowFactory.create("primary.products.filtered", 0, offset, id,
                String.format("{\"product_id\":\"%s\",\"category\":\"bike\",\"price\":{\"amount\":%d}}", id, price));
    }

    private Row search(String client, String event, String matches) {
        return RowFactory.create("primary.client.events", 0, 1L, client,
                String.format("{\"client_id\":\"%s\",\"event_id\":\"%s\",\"event_type\":\"product_search\","
                        + "\"occurred_at\":\"2026-12-28T08:00:00Z\",\"matched_product_ids\":%s}", client, event, matches));
    }
}
