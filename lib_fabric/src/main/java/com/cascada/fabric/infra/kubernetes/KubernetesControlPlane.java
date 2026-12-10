package com.cascada.fabric.infra.kubernetes;

import java.util.List;

/** Applies rendered manifests and changes workload state through the Kubernetes API. */
public interface KubernetesControlPlane {
    List<String> apply(List<String> manifests);

    void delete(List<String> manifests);

    void scaleWorkload(String namespace, String workloadName, int replicas);

    void restartWorkload(String namespace, String workloadName);
}
