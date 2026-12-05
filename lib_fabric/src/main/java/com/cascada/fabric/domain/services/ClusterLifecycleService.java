package com.cascada.fabric.domain.services;

import com.cascada.fabric.domain.ports.in.ManageClusterLifecycleUseCase;
import com.cascada.fabric.domain.ports.out.ClusterDeploymentPort;
import com.cascada.fabric.domain.models.ClusterValues;
import java.util.List;
import java.util.Objects;

/** Applies lifecycle rules to the managed cluster. */
public final class ClusterLifecycleService implements ManageClusterLifecycleUseCase {

    private final ClusterDeploymentPort deployment;

    public ClusterLifecycleService(ClusterDeploymentPort deployment) {
        this.deployment = Objects.requireNonNull(deployment, "deployment");
    }

    @Override
    public List<String> deploy(ClusterValues values) {
        return deployment.deploy(values);
    }

    @Override
    public void stop(ClusterValues values) {
        deployment.scaleDriver(values, 0);
    }

    @Override
    public void start(ClusterValues values) {
        deployment.scaleDriver(values, 1);
    }

    @Override
    public void restart(ClusterValues values) {
        deployment.restartDriver(values);
    }

    @Override
    public void delete(ClusterValues values) {
        deployment.remove(values);
    }
}
