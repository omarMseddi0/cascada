package com.cascada.cache.domain.models.warming;

import lombok.Builder;

@Builder
public record WarmingReport(int patternsWarmed, int bucketsWarmed, int bucketsSkipped) {
}
