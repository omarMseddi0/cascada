package com.cascada.app.app.grpc;

import com.cascada.app.adapter.in.grpc.protocol.CacheServiceGrpc;
import com.cascada.app.adapter.in.grpc.protocol.CacheSizeResponse;
import com.cascada.app.adapter.in.grpc.protocol.EmptyRequest;
import com.cascada.app.adapter.in.grpc.protocol.FlushCacheRequest;
import com.cascada.app.adapter.in.grpc.protocol.FlushCacheResponse;
import com.cascada.app.adapter.in.grpc.protocol.WarmCacheRequest;
import com.cascada.app.adapter.in.grpc.protocol.WarmCacheResponse;
import com.cascada.app.app.api.CacheAdministrationRequests;
import com.cascada.cache.domain.models.warming.WarmWindowRequest;
import com.cascada.cache.domain.ports.in.FlushCacheUseCase;
import com.cascada.cache.domain.ports.in.MeasureCacheSizeUseCase;
import com.cascada.cache.domain.ports.in.WarmCacheUseCase;
import io.grpc.stub.StreamObserver;
import java.util.Optional;
import java.util.function.Supplier;
import lombok.RequiredArgsConstructor;

@RequiredArgsConstructor
public final class CacheGrpcService extends CacheServiceGrpc.CacheServiceImplBase {
    private final MeasureCacheSizeUseCase measureCacheSizeUseCase;
    private final FlushCacheUseCase flushCacheUseCase;
    private final WarmCacheUseCase warmCacheUseCase;
    @Override public void measureCache(EmptyRequest request, StreamObserver<CacheSizeResponse> response) {
        respond(response, () -> {
            var report = measureCacheSizeUseCase.measureCacheSize();
            return CacheSizeResponse.newBuilder().setTotalBytes(report.totalBytes()).setBucketCount(report.bucketCount())
                    .setTotalMegabytes(report.totalMegabytes()).build();
        });
    }
    @Override public void flushCache(FlushCacheRequest request, StreamObserver<FlushCacheResponse> response) {
        respond(response, () -> {
            Optional<String> prefix = request.hasPrefix() ? Optional.of(request.getPrefix()) : Optional.empty();
            long bucketsPurged = CacheAdministrationRequests.flush(flushCacheUseCase, prefix);
            return FlushCacheResponse.newBuilder().setBucketsPurged(bucketsPurged).build();
        });
    }
    @Override public void warmCache(WarmCacheRequest request, StreamObserver<WarmCacheResponse> response) {
        respond(response, () -> {
            var window = WarmWindowRequest.builder()
                    .startTimestampSeconds(request.getStart())
                    .endTimestampSeconds(request.getEnd())
                    .forceOverwrite(request.getForceOverwrite())
                    .build();
            var report = warmCacheUseCase.warmRequestedWindow(window);
            return WarmCacheResponse.newBuilder().setPatternsWarmed(report.patternsWarmed())
                    .setBucketsWarmed(report.bucketsWarmed()).setBucketsSkipped(report.bucketsSkipped()).build();
        });
    }
    private static <T> void respond(StreamObserver<T> response, Supplier<T> operation) {
        try {
            response.onNext(operation.get());
            response.onCompleted();
        } catch (RuntimeException failure) {
            response.onError(GrpcFailures.exception(failure));
        }
    }
}
