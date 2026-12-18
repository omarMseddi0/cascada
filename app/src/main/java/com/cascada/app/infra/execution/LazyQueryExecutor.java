package com.cascada.app.infra.execution;

import com.cascada.cache.domain.models.cube.CubeColumnType;
import com.cascada.cache.domain.models.cube.CubeInterval;
import com.cascada.cache.domain.models.cube.ExactCubeSource;
import com.cascada.cache.domain.models.frame.ResultFrame;
import com.cascada.cache.domain.models.query.BucketSourceBinding;
import com.cascada.cache.domain.models.query.CompositeArithmetic;
import com.cascada.cache.domain.ports.out.LatestQueryExecutorPort;
import com.cascada.cache.domain.ports.out.QueryExecutorPort;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Function;
import java.util.function.Supplier;

/** Starts the execution tier only when a query or warming operation needs it. */
public final class LazyQueryExecutor implements LatestQueryExecutorPort, AutoCloseable {
    private final Supplier<? extends QueryExecutorPort> factory;
    private final ReentrantLock initialization = new ReentrantLock();
    private final ReentrantReadWriteLock lifecycle = new ReentrantReadWriteLock(true);
    private QueryExecutorPort delegate;
    private boolean closed;

    public LazyQueryExecutor(Supplier<? extends QueryExecutorPort> factory) {
        this.factory = Objects.requireNonNull(factory);
    }

    @Override
    public Optional<CompositeArithmetic> compositeArithmetic(String ingredientSql) {
        return withExecutor(executor -> executor.compositeArithmetic(ingredientSql));
    }

    @Override
    public ResultFrame execute(String physicalSql) {
        return withExecutor(executor -> executor.execute(physicalSql));
    }

    @Override
    public Optional<ExactCubeSource> currentSource(String path, String accessScope) {
        return withExecutor(executor -> executor instanceof LatestQueryExecutorPort latest
                ? latest.currentSource(path, accessScope) : Optional.empty());
    }

    @Override
    public Map<CubeInterval, String> certifyBuckets(ExactCubeSource source, String timeColumn,
                                                    List<CubeInterval> intervals) {
        return withExecutor(executor -> executor instanceof LatestQueryExecutorPort latest
                ? latest.certifyBuckets(source, timeColumn, intervals) : Map.of());
    }

    @Override
    public Optional<ResultFrame> executeBucket(String sql, BucketSourceBinding source, CubeInterval interval,
                                               String certificate) {
        return withExecutor(executor -> executor instanceof LatestQueryExecutorPort latest
                ? latest.executeBucket(sql, source, interval, certificate) : Optional.empty());
    }

    @Override
    public ResultFrame executeWithAggregate(String sql, String relation,
                                            ResultFrame frame, List<CubeColumnType> types) {
        return withExecutor(executor -> {
            if (executor instanceof LatestQueryExecutorPort latest) {
                return latest.executeWithAggregate(sql, relation, frame, types);
            }
            throw new IllegalStateException("executor does not support typed aggregate relations");
        });
    }

    private <T> T withExecutor(Function<QueryExecutorPort, T> operation) {
        var readLock = lifecycle.readLock();
        readLock.lock();
        try {
            return operation.apply(initializedExecutor());
        } finally {
            readLock.unlock();
        }
    }

    private QueryExecutorPort initializedExecutor() {
        initialization.lock();
        try {
            if (closed) {
                throw new IllegalStateException("Query executor is closed");
            }
            if (delegate == null) {
                delegate = Objects.requireNonNull(factory.get(), "executor factory result");
            }
            return delegate;
        } finally {
            initialization.unlock();
        }
    }

    @Override
    public void close() throws Exception {
        var writeLock = lifecycle.writeLock();
        if (!writeLock.tryLock(30, TimeUnit.SECONDS)) {
            throw new IllegalStateException("Active query execution did not finish within the shutdown timeout");
        }
        try {
            if (closed) {
                return;
            }
            closed = true;
            if (delegate instanceof AutoCloseable closeable) {
                closeable.close();
            }
        } finally {
            writeLock.unlock();
        }
    }
}
