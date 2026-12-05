package com.cascada.fabric.infra.kubernetes;

import com.cascada.fabric.domain.models.ClusterValues;
import com.cascada.fabric.domain.ports.out.ClusterDeploymentPort;
import com.cascada.fabric.infra.manifest.ClusterManifestRenderer;
import java.util.List;
import java.util.Objects;

/** Translates cluster operations into manifest and workload calls. */
public final class KubernetesClusterDeployment implements ClusterDeploymentPort {
    private final ClusterManifestRenderer manifests;
    private final KubernetesControlPlane controlPlane;

    public KubernetesClusterDeployment(ClusterManifestRenderer manifests, KubernetesControlPlane controlPlane) {
        this.manifests = Objects.requireNonNull(manifests, "manifests");
        this.controlPlane = Objects.requireNonNull(controlPlane, "controlPlane");
    }

    @Override
    public List<String> deploy(ClusterValues cluster) {
        return controlPlane.apply(manifests.render(cluster));
    }

    @Override
    public void remove(ClusterValues cluster) {
        controlPlane.delete(manifests.render(cluster));
    }

    @Override
    public void scaleDriver(ClusterValues cluster, int replicas) {
        controlPlane.scaleWorkload(cluster.identity().namespace(), cluster.identity().driverWorkloadName(), replicas);
    }

    @Override
    public void restartDriver(ClusterValues cluster) {
        controlPlane.restartWorkload(cluster.identity().namespace(), cluster.identity().driverWorkloadName());
    }
}
