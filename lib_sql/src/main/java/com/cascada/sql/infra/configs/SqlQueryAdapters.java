package com.cascada.sql.infra.configs;

import com.cascada.cache.domain.models.config.CacheExecutionConfiguration;
import com.cascada.cache.domain.ports.out.ExactCubeSqlPort;
import com.cascada.cache.domain.ports.out.GapQueryRewriterPort;
import com.cascada.cache.domain.ports.out.LogicalSqlTranslatorPort;
import com.cascada.cache.domain.ports.out.SqlCanonicalizerPort;
import com.cascada.sql.infra.calcite.CalciteCanonicalObjectFactory;
import com.cascada.sql.infra.calcite.ExactCubeSqlAdapter;
import com.cascada.sql.infra.calcite.GapQueryRewriterAdapter;
import com.cascada.sql.infra.calcite.LogicalToPhysicalSqlTranslator;
import com.cascada.sql.infra.configs.models.TimeDimensionMap;
import java.util.HashSet;
import java.util.Set;

/** Configures the SQL adapters for the same registered sources and cache grain. */
public final class SqlQueryAdapters {
    private final TableCatalog catalog;
    private final Set<String> batchPaths;
    private final TimeDimensionMap timeDimensions;
    private final CacheExecutionConfiguration cache;

    public SqlQueryAdapters(TableCatalog catalog, Set<String> batchPaths, CacheExecutionConfiguration cache) {
        this.catalog = catalog;
        this.batchPaths = Set.copyOf(batchPaths);
        this.cache = cache;
        Set<String> registeredTimeColumns = catalog.physicalTimeColumns();
        if (!registeredTimeColumns.stream().allMatch(cache.timeColumnName()::equalsIgnoreCase)) {
            throw new IllegalArgumentException("Table physical time columns must match the configured cache time column");
        }
        var columns = new HashSet<>(registeredTimeColumns);
        columns.add(cache.timeColumnName());
        this.timeDimensions = new TimeDimensionMap(columns);
    }

    public LogicalSqlTranslatorPort translator() {
        return new LogicalToPhysicalSqlTranslator(cache.fixedStepSeconds(), catalog);
    }

    public SqlCanonicalizerPort canonicalizer() {
        return new CalciteCanonicalObjectFactory(timeDimensions, batchPaths, cache.fixedStepSeconds());
    }

    public GapQueryRewriterPort gapRewriter() {
        return new GapQueryRewriterAdapter(timeDimensions, cache.timeColumnName(), cache.bucketSeconds());
    }

    public ExactCubeSqlPort exactCubeSql() {
        return new ExactCubeSqlAdapter(batchPaths, cache.timeColumnName());
    }
}
