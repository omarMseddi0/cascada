package com.cascada.cache.domain.ports.in;

import com.cascada.cache.domain.models.query.CanonicalQueryObject;
import com.cascada.cache.domain.models.query.QueryResult;

/** Answers a canonical query using eligible cached state. */
@FunctionalInterface
public interface ExecuteCachedQueryUseCase {
    QueryResult execute(CanonicalQueryObject query);
}
