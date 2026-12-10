package com.cascada.cache.domain.services.merge;

import com.cascada.cache.domain.models.frame.ResultFrameBuilder;

@FunctionalInterface
interface GroupRowAppender {
    void append(ResultFrameBuilder output, TypedAggregationGroups groups, int group);
}
