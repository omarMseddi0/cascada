package com.cascada.sql.infra.models.calcite.time;

import com.cascada.cache.domain.models.time.TimeRange;
import java.util.List;
import java.util.Optional;

public record CanonicalTimeRangeExtraction(Optional<TimeRange> timeRange, List<String> filters) {
}
