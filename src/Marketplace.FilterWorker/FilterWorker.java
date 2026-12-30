package marketplace.filter;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.processor.api.ContextualFixedKeyProcessor;
import org.apache.kafka.streams.processor.api.FixedKeyRecord;
import org.apache.kafka.streams.state.ReadOnlyKeyValueStore;
import org.apache.kafka.streams.state.Stores;
import org.apache.kafka.streams.state.ValueAndTimestamp;

public final class FilterWorker extends ContextualFixedKeyProcessor<byte[], byte[], byte[]> {
    public static void main(String[] args) throws IOException, InterruptedException {
        var config = new Properties();
        try (var input = Files.newInputStream(Path.of("/run/filter.properties"))) {
            config.load(input);
        }
        config.put("application.id", "marketplace-filter-v1");
        config.put("bootstrap.servers", "kafka-main-1:9092,kafka-main-2:9092,kafka-main-3:9092");
        config.put("commit.interval.ms", 1000);
        config.put("producer.enable.idempotence", true);

        var builder = new StreamsBuilder();
        var bytes = Serdes.ByteArray();
        builder.globalTable("products.banned", Consumed.with(Serdes.String(), bytes),
                Materialized.as(Stores.inMemoryKeyValueStore("ban-catalog")));
        builder.stream("products.raw", Consumed.with(bytes, bytes))
                .processValues(FilterWorker::new)
                .to("products.filtered", Produced.with(bytes, bytes));

        var streams = new KafkaStreams(builder.build(), config);
        var failed = new CountDownLatch(1);
        streams.setStateListener((state, previous) -> {
            System.out.println("Filter stream state " + state);
            if (state == KafkaStreams.State.ERROR) {
                failed.countDown();
            }
        });
        Runtime.getRuntime().addShutdownHook(new Thread(() -> streams.close()));
        streams.start();
        failed.await();
        throw new IllegalStateException("Filter stream entered ERROR");
    }

    @Override
    public void process(FixedKeyRecord<byte[], byte[]> record) {
        var metadata = context().recordMetadata().orElseThrow();
        var position = " at " + metadata.partition() + ":" + metadata.offset();
        ReadOnlyKeyValueStore<String, ValueAndTimestamp<byte[]>> catalog = context().getStateStore("ban-catalog");
        var snapshot = ValueAndTimestamp.getValueOrNull(catalog.get("catalog"));
        if (FilterJson.allowed(record.key(), record.value(), snapshot, position)) {
            context().forward(record);
        }
    }
}
