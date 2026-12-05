package com.cascada.app.infra.execution;

import com.cascada.cache.domain.ports.out.QueryExecutorPort;
import com.cascada.cache.domain.models.frame.ResultFrame;
import java.util.concurrent.atomic.AtomicInteger;

record CloseTrackingQueryExecutor(AtomicInteger closeCount) implements QueryExecutorPort, AutoCloseable {
    @Override
    public ResultFrame execute(String physicalSql) {
        return ResultFrame.empty();
    }

    @Override
    public void close() {
        closeCount.incrementAndGet();
    }
}
