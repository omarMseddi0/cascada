package com.cascada.cache.domain.models.merge;

import com.cascada.cache.domain.models.frame.ColumnType;
import lombok.Builder;

/** Where one AVG's ingredients sit in a merged frame, and its Spark input and result types. */
@Builder
public record AverageColumn(String alias, int sumColumn, int countColumn, String inputType, ColumnType resultType) {
}
