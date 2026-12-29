package marketplace.analytics;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;

final class AnalyticsConfig {
    final String batchId;
    private final String bootstrap;
    private final String propertiesFile;
    private final String hdfs;

    private AnalyticsConfig(String batchId, Map<String, String> env) {
        this.batchId = batchId;
        bootstrap = env.getOrDefault("KAFKA_SECONDARY_BOOTSTRAP", "kafka-secondary:9092");
        propertiesFile = env.getOrDefault("KAFKA_PROPERTIES_FILE", "/run/client-configs/spark.properties");
        hdfs = env.getOrDefault("HDFS_URI", "hdfs://namenode:9000").replaceAll("/+$", "");
        if (bootstrap.isBlank() || propertiesFile.isBlank() || !hdfs.matches("hdfs://[^/]+.*")) {
            throw new IllegalArgumentException("Invalid Kafka or HDFS connection settings");
        }
    }

    static AnalyticsConfig parse(String[] args, Map<String, String> env) {
        if (args.length != 2 || !"--batch-id".equals(args[0]) || !args[1].matches("[A-Za-z0-9][A-Za-z0-9._-]{0,127}")) {
            throw new IllegalArgumentException("Expected --batch-id <id>");
        }
        return new AnalyticsConfig(args[1], env);
    }

    String inputPath() {
        return hdfs + "/fsp-final/input/parquet/batch_id=" + batchId;
    }

    Map<String, String> kafkaOptions() throws IOException {
        var properties = new Properties();
        try (var reader = Files.newBufferedReader(Path.of(propertiesFile))) {
            properties.load(reader);
        }
        Map<String, String> options = new HashMap<>();
        options.put("kafka.bootstrap.servers", bootstrap);
        for (String key : new String[]{"security.protocol", "sasl.mechanism", "sasl.jaas.config",
                "ssl.truststore.location", "ssl.truststore.type", "ssl.endpoint.identification.algorithm"}) {
            String value = properties.getProperty(key);
            if (value == null || value.isBlank()) throw new IllegalArgumentException("Missing Kafka property " + key);
            options.put("kafka." + key, value);
        }
        return options;
    }
}
