package com.cascada.fabric.domain.ports.out;

import com.cascada.fabric.domain.models.ClusterValues;
import java.util.List;

/** Operations on a managed cluster and its driver. */
public interface ClusterDeploymentPort {
    List<String> deploy(ClusterValues cluster);

    void remove(ClusterValues cluster);

    void scaleDriver(ClusterValues cluster, int replicas);

    void restartDriver(ClusterValues cluster);
}
