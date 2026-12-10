package com.cascada.sql.infra.models.calcite.time;

import java.util.Optional;

public record CanonicalTimeSeriesShape(boolean isTimeSeries, Optional<Integer> userStepSeconds,
                                boolean preserveRawTimeSeries) {
}
