package com.cascada.app.app.grpc;

import com.cascada.app.adapter.in.grpc.protocol.ClusterRequest;
import com.cascada.app.adapter.in.grpc.protocol.ClusterResponse;
import com.cascada.app.adapter.in.grpc.protocol.ClusterServiceGrpc;
import com.cascada.app.app.exceptions.InvalidRequestException;
import com.cascada.fabric.domain.models.ClusterChange;
import com.cascada.fabric.domain.ports.in.ChangeClusterUseCase;
import io.grpc.stub.StreamObserver;
import lombok.RequiredArgsConstructor;

@RequiredArgsConstructor
public final class ClusterGrpcService extends ClusterServiceGrpc.ClusterServiceImplBase {
    private final ChangeClusterUseCase changeClusterUseCase;
    @Override public void changeCluster(ClusterRequest request, StreamObserver<ClusterResponse> response) {
        try {
            ClusterChange operation = switch (request.getOperation()) {
                case DEPLOY -> ClusterChange.DEPLOY;
                case STOP -> ClusterChange.STOP;
                case START -> ClusterChange.START;
                case RESTART -> ClusterChange.RESTART;
                case DELETE -> ClusterChange.DELETE;
                default -> throw new InvalidRequestException("A cluster operation is required");
            };
            var result = changeClusterUseCase.changeCluster(operation, request.getSettingsMap());
            response.onNext(ClusterResponse.newBuilder().setStatus(result.status())
                    .addAllResources(result.resources()).build());
            response.onCompleted();
        } catch (RuntimeException failure) {
            response.onError(GrpcFailures.exception(failure));
        }
    }
}
