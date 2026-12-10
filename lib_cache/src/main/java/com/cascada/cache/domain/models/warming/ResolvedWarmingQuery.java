package com.cascada.cache.domain.models.warming;

import com.cascada.cache.domain.models.query.CanonicalQueryObject;
import com.cascada.identity.domain.models.QueryHash;

/** Current-process identity for a persisted popularity observation. */
public record ResolvedWarmingQuery(QueryHash queryHash, CanonicalQueryObject canonical) {}
