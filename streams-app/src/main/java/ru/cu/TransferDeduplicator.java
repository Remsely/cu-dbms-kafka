package ru.cu;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.processor.api.ContextualFixedKeyProcessor;
import org.apache.kafka.streams.processor.api.FixedKeyProcessorContext;
import org.apache.kafka.streams.processor.api.FixedKeyRecord;
import org.apache.kafka.streams.state.StoreBuilder;
import org.apache.kafka.streams.state.Stores;
import org.apache.kafka.streams.state.WindowStore;
import org.apache.kafka.streams.state.WindowStoreIterator;

import java.time.Duration;

final class TransferDeduplicator extends ContextualFixedKeyProcessor<String, String, TransferDeduplicator.Result> {
    record Result(String value, boolean duplicate) {}

    static final String STORE_NAME = "seen-transfers";
    private static final Duration WINDOW = Duration.ofMinutes(1);

    private WindowStore<String, Boolean> seen;

    static StoreBuilder<WindowStore<String, Boolean>> store() {
        return Stores.windowStoreBuilder(
                Stores.persistentWindowStore(STORE_NAME, WINDOW, WINDOW, false),
                Serdes.String(), Serdes.Boolean());
    }

    @Override
    public void init(FixedKeyProcessorContext<String, Result> context) {
        super.init(context);
        seen = context.getStateStore(STORE_NAME);
    }

    @Override
    public void process(FixedKeyRecord<String, String> record) {
        long now = context().currentStreamTimeMs();
        long from = Math.max(0, now - WINDOW.toMillis() + 1);
        boolean duplicate;
        try (WindowStoreIterator<Boolean> matches = seen.fetch(record.key(), from, now)) {
            duplicate = matches.hasNext();
        }
        if (!duplicate) {
            seen.put(record.key(), true, now);
        }
        context().forward(record.withValue(new Result(record.value(), duplicate)));
    }
}
