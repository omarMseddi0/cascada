package com.cascada.fabric.domain.ports.in;

import com.cascada.fabric.domain.models.ClusterChange;
import com.cascada.fabric.domain.models.ClusterChangeResult;
import java.util.Map;

public interface ChangeClusterUseCase {
    ClusterChangeResult changeCluster(ClusterChange operation, Map<String, String> settings);
}
