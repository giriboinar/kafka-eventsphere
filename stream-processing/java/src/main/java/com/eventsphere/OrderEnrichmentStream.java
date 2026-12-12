package com.eventsphere;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.kstream.Windowed;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Properties;

/**
 * Kafka Streams topology (durable state stores, exactly-once processing):
 *
 * <ol>
 *   <li>orders -&gt; filter total_amount &gt; threshold -&gt; add high_value flag
 *       -&gt; orders-enriched (key preserved: order_id).</li>
 *   <li>payments -&gt; group by key (customer_id) -&gt; 60s tumbling window
 *       aggregate (sum + count) -&gt; payments-aggregated.</li>
 * </ol>
 *
 * Run: mvn -q package &amp;&amp; java -jar target/kafka-streams-app-1.0.0.jar
 *      [bootstrap-servers] [threshold]
 * Defaults: localhost:9092, threshold 1000.0. Processing guarantee:
 * exactly_once_v2 (requires the broker's transaction support; default
 * KRaft config is fine).
 */
public class OrderEnrichmentStream {

    private static final Logger log = LoggerFactory.getLogger(OrderEnrichmentStream.class);
    private static final ObjectMapper MAPPER = new ObjectMapper();

    public static void main(String[] args) {
        String bootstrap = args.length > 0 ? args[0] : "localhost:9092";
        double threshold = args.length > 1 ? Double.parseDouble(args[1]) : 1000.0;

        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "eventsphere-streams-java");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);
        props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 1000);

        StreamsBuilder builder = new StreamsBuilder();

        // --- Branch 1: high-value order enrichment -------------------------
        KStream<String, String> orders = builder.stream(
                "orders", Consumed.with(Serdes.String(), Serdes.String()));
        orders
                .filter((key, value) -> totalAmount(value) > threshold)
                .mapValues(value -> enrich(value, threshold))
                .peek((key, value) -> log.info("enriched order key={} value={}", key, value))
                .to("orders-enriched", Produced.with(Serdes.String(), Serdes.String()));

        // --- Branch 2: per-customer payment totals, 60s tumbling windows ---
        KStream<String, String> payments = builder.stream(
                "payments", Consumed.with(Serdes.String(), Serdes.String()));
        KTable<Windowed<String>, String> aggregated = payments
                .groupByKey(Grouped.with(Serdes.String(), Serdes.String()))
                .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofSeconds(60)))
                .aggregate(
                        () -> "{\"total_amount\":0.0,\"payment_count\":0}",
                        (customerId, value, aggregate) -> sumPayments(aggregate, value),
                        Materialized.with(Serdes.String(), Serdes.String()));
        aggregated
                .toStream()
                .map((windowedKey, value) -> org.apache.kafka.streams.KeyValue.pair(
                        windowedKey.key(), withWindow(value, windowedKey.window().start(), windowedKey.window().end())))
                .peek((key, value) -> log.info("aggregated customer={} value={}", key, value))
                .to("payments-aggregated", Produced.with(Serdes.String(), Serdes.String()));

        KafkaStreams streams = new KafkaStreams(builder.build(), props);
        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
        streams.start();
        log.info("Kafka Streams app started: bootstrap={} threshold={}", bootstrap, threshold);
    }

    /** Parse total_amount from an order JSON string; 0.0 when absent/invalid. */
    static double totalAmount(String json) {
        try {
            JsonNode node = MAPPER.readTree(json);
            return node.path("total_amount").asDouble(0.0);
        } catch (Exception e) {
            return 0.0;
        }
    }

    /** Add high_value/enrichment fields to an order JSON string. */
    static String enrich(String json, double threshold) {
        try {
            ObjectNode node = (ObjectNode) MAPPER.readTree(json);
            node.put("high_value", true);
            node.put("enrichment", "total_amount > " + threshold);
            return MAPPER.writeValueAsString(node);
        } catch (Exception e) {
            return json;
        }
    }

    /** Add one payment amount into a running aggregate JSON string. */
    static String sumPayments(String aggregateJson, String paymentJson) {
        try {
            ObjectNode agg = (ObjectNode) MAPPER.readTree(aggregateJson);
            double amount = MAPPER.readTree(paymentJson).path("amount").asDouble(0.0);
            agg.put("total_amount", round2(agg.path("total_amount").asDouble(0.0) + amount));
            agg.put("payment_count", agg.path("payment_count").asInt(0) + 1);
            return MAPPER.writeValueAsString(agg);
        } catch (Exception e) {
            return aggregateJson;
        }
    }

    /** Attach window start/end (epoch millis) to an aggregate JSON string. */
    static String withWindow(String aggregateJson, long startMs, long endMs) {
        try {
            ObjectNode node = (ObjectNode) MAPPER.readTree(aggregateJson);
            node.put("window_start_ms", startMs);
            node.put("window_end_ms", endMs);
            return MAPPER.writeValueAsString(node);
        } catch (Exception e) {
            return aggregateJson;
        }
    }

    private static double round2(double value) {
        return Math.round(value * 100.0) / 100.0;
    }
}
