package com.cascada.cache.domain.ports.in;

import com.cascada.cache.domain.models.query.CanonicalQueryObject;
import com.cascada.identity.domain.models.QueryHash;

/** Records a query observation for a later warming cycle. */
@FunctionalInterface
public interface RecordQueryDemandUseCase {
    void recordQuery(QueryHash hash, CanonicalQueryObject query);
}
