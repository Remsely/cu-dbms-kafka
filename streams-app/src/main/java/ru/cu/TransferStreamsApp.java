package ru.cu;

import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.Topology;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.processor.StateRestoreListener;
import org.apache.kafka.streams.state.Stores;

import java.time.Duration;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;

/**
 * Сервис переводов между счетами на Kafka Streams – заготовка домашней работы по неделям 13–14.
 * <p/>
 * Параметры передаются переменными окружения (их задаёт сервис streams в compose.yaml):
 *   BOOTSTRAP      адреса брокеров
 *   INPUT_TOPIC    входной топик, по умолчанию transfers
 *   OUTPUT_PREFIX  префикс выходных топиков: <префикс>.ledger, <префикс>.balances, <префикс>.duplicates
 *   GUARANTEE      at_least_once или exactly_once
 * <p/>
 * Сборка: mvn package, результат – target/transfers-streams.jar.
 */
public class TransferStreamsApp {

    record Config(String bootstrap, String inputTopic, String outputPrefix, String guarantee) {

        private static final int MAX_PREFIX_LENGTH = 214;

        Config {
            if (outputPrefix.length() > MAX_PREFIX_LENGTH) {
                throw new IllegalArgumentException("OUTPUT_PREFIX must not exceed " + MAX_PREFIX_LENGTH + " characters");
            }
        }

        static Config fromEnv() {
            return new Config(
                env("BOOTSTRAP", "kafka-1:9092,kafka-2:9092,kafka-3:9092"),
                env("INPUT_TOPIC", "transfers"),
                env("OUTPUT_PREFIX", null),
                env("GUARANTEE", "exactly_once")
            );
        }

        String ledgerTopic() { return outputPrefix + ".ledger"; }
        String balancesTopic() { return outputPrefix + ".balances"; }
        String duplicatesTopic() { return outputPrefix + ".duplicates"; }

        private static String env(String name, String defaultValue) {
            String value = System.getenv(name);
            if (value == null || value.isBlank()) {
                if (defaultValue == null) {
                    throw new IllegalArgumentException("Не задана переменная окружения " + name);
                }
                return defaultValue;
            }
            return value;
        }
    }

    public static void main(String[] args) throws InterruptedException {
        Config config = Config.fromEnv();
        if (args.length == 1 && args[0].equals("--describe")) {
            System.out.println(buildTopology(config).describe());
            return;
        }

        System.out.println("Запуск: " + config);

        KafkaStreams streams = new KafkaStreams(buildTopology(config), streamsProperties(config));
        streams.setStateListener((newState, oldState) ->
                System.out.println("Состояние приложения: " + oldState + " -> " + newState));
        streams.setGlobalStateRestoreListener(new StateRestoreListener() {
            @Override
            public void onRestoreStart(TopicPartition partition, String store, long startOffset, long endOffset) {
                System.out.printf("Восстановление %s из %s: оффсеты %d..%d%n", store, partition, startOffset, endOffset);
            }

            @Override
            public void onBatchRestored(TopicPartition partition, String store, long batchEndOffset, long numRestored) {
            }

            @Override
            public void onRestoreEnd(TopicPartition partition, String store, long totalRestored) {
                System.out.printf("Восстановление %s из %s завершено: %d записей%n", store, partition, totalRestored);
            }
        });

        CountDownLatch stopped = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            streams.close(Duration.ofSeconds(30));
            stopped.countDown();
        }));
        streams.start();
        stopped.await();
    }

    static Properties streamsProperties(Config config) {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "transfers-" + config.outputPrefix());
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrap());
        // Остальные настройки приложения – раздел 5 задания.
        String guarantee = switch (config.guarantee()) {
            case "at_least_once" -> StreamsConfig.AT_LEAST_ONCE;
            case "exactly_once" -> StreamsConfig.EXACTLY_ONCE_V2;
            default -> throw new IllegalArgumentException("Неизвестный режим обработки: " + config.guarantee());
        };
        props.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, guarantee);
        props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 1_000L);
        props.put(StreamsConfig.REPLICATION_FACTOR_CONFIG, 3);
        props.put(StreamsConfig.topicPrefix(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG), "2");
        return props;
    }

    static Topology buildTopology(Config config) {
        StreamsBuilder builder = new StreamsBuilder();
        // Топология сервиса – раздел 4 задания.
        KStream<String, Posting> postings = uniqueTransfers(builder, config)
                .flatMap(TransferStreamsApp::postings);

        postings.mapValues(Posting::format)
                .to(config.ledgerTopic(), Produced.with(Serdes.String(), Serdes.String()));

        postings.mapValues(Posting::amount)
                .groupByKey(Grouped.with("by-account", Serdes.String(), Serdes.Long()))
                .reduce(Long::sum, Materialized.<String, Long>as(Stores.persistentKeyValueStore("balances"))
                        .withCachingDisabled())
                .toStream()
                .mapValues(balance -> Long.toString(balance))
                .to(config.balancesTopic(), Produced.with(Serdes.String(), Serdes.String()));

        return builder.build();
    }

    static KStream<String, String> uniqueTransfers(StreamsBuilder builder, Config config) {
        builder.addStateStore(TransferDeduplicator.store());
        KStream<String, TransferDeduplicator.Result> transfers = builder
                .stream(config.inputTopic(), Consumed.with(Serdes.String(), Serdes.String()))
                .processValues(TransferDeduplicator::new, TransferDeduplicator.STORE_NAME);

        transfers.filter((id, transfer) -> transfer.duplicate())
                .mapValues(TransferDeduplicator.Result::value)
                .to(config.duplicatesTopic(), Produced.with(Serdes.String(), Serdes.String()));

        return transfers.filterNot((id, transfer) -> transfer.duplicate())
                .mapValues(TransferDeduplicator.Result::value);
    }

    private record Posting(String transferId, long amount) {
        String format() {
            return transferId + " " + (amount > 0 ? "+" : "") + amount;
        }
    }

    private static List<KeyValue<String, Posting>> postings(String id, String transfer) {
        String[] fields = transfer.split(" ");
        long amount = Long.parseLong(fields[2]);
        return List.of(
            KeyValue.pair(fields[0], new Posting(id, -amount)),
            KeyValue.pair(fields[1], new Posting(id, amount))
        );
    }
}
