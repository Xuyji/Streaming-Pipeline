package com.musicdata.flink;

import com.musicdata.common.ListeningEvent;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichFilterFunction;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import java.time.Duration;

/**
 * Drops client retries. Must run on a stream keyed by event id. Keyed state expires after an hour
 * (TTL), so state size stays bounded by the event rate rather than growing forever.
 */
public class DeduplicateByEventId extends RichFilterFunction<ListeningEvent> {

  private transient ValueState<Boolean> seen;

  @Override
  public void open(OpenContext openContext) {
    ValueStateDescriptor<Boolean> descriptor = new ValueStateDescriptor<>("seen", Boolean.class);
    descriptor.enableTimeToLive(
        StateTtlConfig.newBuilder(Duration.ofHours(1))
            .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
            .cleanupInRocksdbCompactFilter(1_000)
            .build());
    seen = getRuntimeContext().getState(descriptor);
  }

  @Override
  public boolean filter(ListeningEvent event) throws Exception {
    if (seen.value() != null) {
      return false;
    }
    seen.update(Boolean.TRUE);
    return true;
  }
}
