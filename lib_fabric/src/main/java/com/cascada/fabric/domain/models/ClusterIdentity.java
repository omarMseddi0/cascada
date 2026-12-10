package com.cascada.fabric.domain.models;

public record ClusterIdentity(String releaseName, String copySuffix, String namespace, String containerImage,
                              String imagePullSecret, String placementLabel, String placementValue) {
    public String driverWorkloadName() {
        return releaseName + "-driver-" + copySuffix;
    }
}
