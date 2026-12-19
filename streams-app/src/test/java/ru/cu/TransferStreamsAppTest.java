package ru.cu;

import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.TestInputTopic;
import org.apache.kafka.streams.TestOutputTopic;
import org.apache.kafka.streams.TopologyTestDriver;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import ru.cu.TransferStreamsApp.Config;

import java.nio.file.Path;
import java.util.List;
import java.util.Properties;

import static org.junit.jupiter.api.Assertions.assertEquals;

class TransferStreamsAppTest {

    @Test
    void postsEachTransferOnceAndPublishesEveryBalanceChange(@TempDir Path stateDir) {
        Config config = new Config("localhost:9092", "transfers", "test", "at_least_once");
        Properties props = TransferStreamsApp.streamsProperties(config);
        props.put(StreamsConfig.STATE_DIR_CONFIG, stateDir.toString());

        try (TopologyTestDriver driver = new TopologyTestDriver(TransferStreamsApp.buildTopology(config), props)) {
            Serde<String> strings = Serdes.String();
            TestInputTopic<String, String> input = driver.createInputTopic(
                config.inputTopic(), strings.serializer(), strings.serializer()
            );
            TestOutputTopic<String, String> ledger = driver.createOutputTopic(
                config.ledgerTopic(), strings.deserializer(), strings.deserializer()
            );
            TestOutputTopic<String, String> balances = driver.createOutputTopic(
                config.balancesTopic(), strings.deserializer(), strings.deserializer()
            );

            input.pipeInput("tx-00001", "cash a001 100", 0L);
            input.pipeInput("tx-00201", "a001 a002 120", 1_000L);
            input.pipeInput("tx-00201", "a001 a002 120", 2_000L);
            input.pipeInput("tx-00202", "a002 a001 20", 3_000L);

            assertEquals(List.of(
                KeyValue.pair("cash", "tx-00001 -100"),
                KeyValue.pair("a001", "tx-00001 +100"),
                KeyValue.pair("a001", "tx-00201 -120"),
                KeyValue.pair("a002", "tx-00201 +120"),
                KeyValue.pair("a002", "tx-00202 -20"),
                KeyValue.pair("a001", "tx-00202 +20")
            ), ledger.readKeyValuesToList());

            assertEquals(List.of(
                KeyValue.pair("cash", "-100"),
                KeyValue.pair("a001", "100"),
                KeyValue.pair("a001", "-20"),
                KeyValue.pair("a002", "120"),
                KeyValue.pair("a002", "100"),
                KeyValue.pair("a001", "0")
            ), balances.readKeyValuesToList());
        }
    }
}
