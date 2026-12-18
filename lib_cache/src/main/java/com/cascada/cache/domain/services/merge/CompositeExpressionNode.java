package com.cascada.cache.domain.services.merge;

import com.cascada.cache.domain.models.frame.ColumnType;
import com.cascada.cache.domain.models.frame.ResultFrame;

interface CompositeExpressionNode {
    ColumnType type();
    boolean int32();
    Number value(ResultFrame frame, int row);
}
