package com.cascada.cache.domain.ports.in;

import com.cascada.cache.domain.models.warming.WarmWindowRequest;
import com.cascada.cache.domain.models.warming.WarmingReport;

/** Warms complete cache buckets in an operator-selected window. */
public interface WarmCacheUseCase {
    WarmingReport warmRequestedWindow(WarmWindowRequest request);
}
