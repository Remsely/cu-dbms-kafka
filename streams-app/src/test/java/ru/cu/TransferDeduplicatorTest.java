package ru.cu;

import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.apache.kafka.streams.kstream.Produced;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import ru.cu.TransferStreamsApp.Config;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;

class TransferDeduplicatorTest {
    private static final String VALUE = "a084 a117 21";

    private TopologyTestDriver driver;
    private TestInputTopic<String, String> input;
    private TestOutputTopic<String, String> unique;
    private TestOutputTopic<String, String> duplicates;

    @BeforeEach
    void setUp(@TempDir Path stateDir) {
        Config config = new Config("localhost:9092", "transfers", "test", "exactly_once");
        StreamsBuilder builder = new StreamsBuilder();
        Serde<String> strings = Serdes.String();

        TransferStreamsApp.uniqueTransfers(builder, config).to("unique", Produced.with(strings, strings));

        Properties props = TransferStreamsApp.streamsProperties(config);
        props.put(StreamsConfig.STATE_DIR_CONFIG, stateDir.toString());

        driver = new TopologyTestDriver(builder.build(), props);

        input = driver.createInputTopic(config.inputTopic(), strings.serializer(), strings.serializer());
        unique = driver.createOutputTopic("unique", strings.deserializer(), strings.deserializer());
        duplicates = driver.createOutputTopic(config.duplicatesTopic(), strings.deserializer(), strings.deserializer());
    }

    @AfterEach
    void close() {
        driver.close();
    }

    @Test
    void keepsDifferentIdsAndReturnsEveryCopy() {
        input.pipeInput("tx-00201", VALUE, 0L);
        input.pipeInput("tx-00202", VALUE, 0L);
        input.pipeInput("tx-00201", VALUE, 0L);

        driver.advanceWallClockTime(Duration.ofMinutes(5));

        input.pipeInput("tx-00201", VALUE, 30_000L);

        KeyValue<String, String> first = KeyValue.pair("tx-00201", VALUE);
        KeyValue<String, String> second = KeyValue.pair("tx-00202", VALUE);
        assertEquals(List.of(first, second), unique.readKeyValuesToList());
        assertEquals(List.of(first, first), duplicates.readKeyValuesToList());
    }

    @Test
    void expiresOneMinuteAfterTheOriginal() {
        input.pipeInput("tx-00201", VALUE, 0L);
        input.pipeInput("tx-00201", VALUE, 59_999L);

        assertEquals(1, unique.getQueueSize());
        assertEquals(1, duplicates.getQueueSize());

        input.pipeInput("tx-00201", VALUE, 60_000L);

        assertEquals(2, unique.getQueueSize());
        assertEquals(1, duplicates.getQueueSize());
    }
}
