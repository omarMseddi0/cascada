package com.cascada.app.app.grpc;

import com.cascada.app.app.api.CacheAdministrationRequests;
import com.cascada.app.adapter.in.grpc.protocol.*;
import com.cascada.cache.domain.ports.in.FlushCacheUseCase;
import com.cascada.cache.domain.ports.in.MeasureCacheSizeUseCase;
import com.cascada.cache.domain.ports.in.WarmCacheUseCase;
import com.cascada.cache.domain.models.warming.WarmWindowRequest;
import io.grpc.stub.StreamObserver;
import lombok.RequiredArgsConstructor;

@RequiredArgsConstructor
public final class CacheGrpcService extends CacheServiceGrpc.CacheServiceImplBase {
    private final MeasureCacheSizeUseCase measure;
    private final FlushCacheUseCase flush;
    private final WarmCacheUseCase warm;
    @Override public void measureCache(EmptyRequest request, StreamObserver<CacheSizeResponse> response) {
        respond(response, () -> {
            var report = measure.measureCacheSize();
            return CacheSizeResponse.newBuilder().setTotalBytes(report.totalBytes()).setBucketCount(report.bucketCount())
                    .setTotalMegabytes(report.totalMegabytes()).build();
        });
    }
    @Override public void flushCache(FlushCacheRequest request, StreamObserver<FlushCacheResponse> response) {
        respond(response, () -> FlushCacheResponse.newBuilder().setBucketsPurged(CacheAdministrationRequests.flush(flush,
                request.hasPrefix() ? java.util.Optional.of(request.getPrefix()) : java.util.Optional.empty())).build());
    }
    @Override public void warmCache(WarmCacheRequest request, StreamObserver<WarmCacheResponse> response) {
        respond(response, () -> {
            var report = warm.warmRequestedWindow(new WarmWindowRequest(request.getStart(), request.getEnd(), request.getForceOverwrite()));
            return WarmCacheResponse.newBuilder().setPatternsWarmed(report.patternsWarmed())
                    .setBucketsWarmed(report.bucketsWarmed()).setBucketsSkipped(report.bucketsSkipped()).build();
        });
    }
    private static <T> void respond(StreamObserver<T> response, java.util.function.Supplier<T> operation) {
        try { response.onNext(operation.get()); response.onCompleted(); }
        catch (RuntimeException failure) { response.onError(GrpcFailures.exception(failure)); }
    }
}
