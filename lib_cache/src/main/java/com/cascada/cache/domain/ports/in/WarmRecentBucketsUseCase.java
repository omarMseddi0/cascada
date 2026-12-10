package com.cascada.cache.domain.ports.in;

import com.cascada.cache.domain.models.warming.WarmingReport;
import java.time.Duration;

@FunctionalInterface
public interface WarmRecentBucketsUseCase {
    WarmingReport warmLookbackWindow(long nowSeconds, Duration lookback);
}
