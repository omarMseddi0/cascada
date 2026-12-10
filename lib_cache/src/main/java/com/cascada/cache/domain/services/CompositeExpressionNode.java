package com.cascada.cache.domain.services;

import com.cascada.cache.domain.models.frame.ColumnType;
import com.cascada.cache.domain.models.frame.ResultFrame;

interface CompositeExpressionNode {
    ColumnType type();
    Number value(ResultFrame frame, int row);
}
