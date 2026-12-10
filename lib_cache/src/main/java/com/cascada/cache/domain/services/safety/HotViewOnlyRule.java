package com.cascada.cache.domain.services.safety;

import com.cascada.cache.domain.models.query.CanonicalQueryObject;
import com.cascada.cache.domain.models.safety.BypassReason;
import com.cascada.cache.domain.models.safety.CacheConfiguration;
import java.util.Optional;

/** Pre-aggregated view-only queries do not enter the raw-data bucket cache. */
public final class HotViewOnlyRule implements SafetyRule {
    @Override public Optional<BypassReason> evaluate(CanonicalQueryObject query, CacheConfiguration configuration) {
        return query.metadata().usesHotBatch() ? Optional.empty() : Optional.of(BypassReason.HOT_VIEW_ONLY);
    }
}
