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
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Supplier;

/** Starts the execution tier only when a query or warming operation needs it. */
public final class LazyQueryExecutor implements LatestQueryExecutorPort, AutoCloseable {
    private final Supplier<? extends QueryExecutorPort> factory;
    private QueryExecutorPort delegate;
    private final java.util.concurrent.locks.ReentrantLock initialization = new java.util.concurrent.locks.ReentrantLock();
    private boolean closed;
    private final ReentrantReadWriteLock lifecycle = new ReentrantReadWriteLock(true);

    public LazyQueryExecutor(Supplier<? extends QueryExecutorPort> factory) {
        this.factory = Objects.requireNonNull(factory);
    }

    @Override
    public Optional<CompositeArithmetic> compositeArithmetic(String ingredientSql) {
        lifecycle.readLock().lock();
        try {
            return initializedExecutor().compositeArithmetic(ingredientSql);
        } finally {
            lifecycle.readLock().unlock();
        }
    }

    @Override
    public ResultFrame execute(String physicalSql) {
        lifecycle.readLock().lock();
        try {
            return initializedExecutor().execute(physicalSql);
        } finally {
            lifecycle.readLock().unlock();
        }
    }

    @Override
    public Optional<ExactCubeSource> currentSource(String path, String accessScope) {
        lifecycle.readLock().lock();
        try {
            return initializedExecutor() instanceof LatestQueryExecutorPort latest
                    ? latest.currentSource(path, accessScope) : Optional.empty();
        } finally {
            lifecycle.readLock().unlock();
        }
    }

    @Override
    public Map<CubeInterval, String> certifyBuckets(ExactCubeSource source, String timeColumn,
                                                   List<CubeInterval> intervals) {
        lifecycle.readLock().lock();
        try {
            return initializedExecutor() instanceof LatestQueryExecutorPort latest
                    ? latest.certifyBuckets(source, timeColumn, intervals) : Map.of();
        } finally {
            lifecycle.readLock().unlock();
        }
    }

    @Override
    public Optional<ResultFrame> executeBucket(String sql, BucketSourceBinding source, CubeInterval interval,
                                              String certificate) {
        lifecycle.readLock().lock();
        try {
            return initializedExecutor() instanceof LatestQueryExecutorPort latest
                    ? latest.executeBucket(sql, source, interval, certificate) : Optional.empty();
        } finally {
            lifecycle.readLock().unlock();
        }
    }

    @Override
    public ResultFrame executeWithAggregate(String sql, String relation,
                                            ResultFrame frame, List<CubeColumnType> types) {
        lifecycle.readLock().lock();
        try {
            if (initializedExecutor() instanceof LatestQueryExecutorPort latest) {
                return latest.executeWithAggregate(sql, relation, frame, types);
            }
            throw new IllegalStateException("executor does not support typed aggregate relations");
        } finally {
            lifecycle.readLock().unlock();
        }
    }

    private QueryExecutorPort initializedExecutor() {
        initialization.lock();
        try {
            if (closed) throw new IllegalStateException("Query executor is closed");
            if (delegate == null) delegate = Objects.requireNonNull(factory.get(), "executor factory result");
            return delegate;
        } finally { initialization.unlock(); }
    }

    @Override
    public void close() throws Exception {
        if (!lifecycle.writeLock().tryLock(30, java.util.concurrent.TimeUnit.SECONDS))
            throw new IllegalStateException("Active query execution did not finish within the shutdown timeout");
        try {
            if (closed) return;
            closed = true;
            if (delegate instanceof AutoCloseable closeable) closeable.close();
        } finally {
            lifecycle.writeLock().unlock();
        }
    }
}
