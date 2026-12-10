package com.cascada.fabric.domain.services;

import com.cascada.fabric.domain.exceptions.InvalidClusterSettingsException;
import com.cascada.fabric.domain.models.ClusterChange;
import com.cascada.fabric.domain.models.ClusterChangeResult;
import com.cascada.fabric.domain.models.ClusterValues;
import com.cascada.fabric.domain.ports.in.ChangeClusterUseCase;
import com.cascada.fabric.domain.ports.in.ManageClusterLifecycleUseCase;
import com.cascada.fabric.domain.ports.in.PrepareClusterSettingsUseCase;
import java.util.List;
import java.util.Map;
import java.util.Objects;

public final class ChangeClusterService implements ChangeClusterUseCase {
    private final PrepareClusterSettingsUseCase preparation;
    private final ManageClusterLifecycleUseCase lifecycle;

    public ChangeClusterService(PrepareClusterSettingsUseCase preparation, ManageClusterLifecycleUseCase lifecycle) {
        this.preparation = Objects.requireNonNull(preparation, "preparation");
        this.lifecycle = Objects.requireNonNull(lifecycle, "lifecycle");
    }

    @Override
    public ClusterChangeResult changeCluster(ClusterChange operation, Map<String, String> settings) {
        ClusterValues cluster = prepareSettings(settings);
        return switch (operation) {
            case DEPLOY -> new ClusterChangeResult("deployed", lifecycle.deploy(cluster));
            case STOP -> {
                lifecycle.stop(cluster);
                yield new ClusterChangeResult("stopped", List.of());
            }
            case START -> {
                lifecycle.start(cluster);
                yield new ClusterChangeResult("started", List.of());
            }
            case RESTART -> {
                lifecycle.restart(cluster);
                yield new ClusterChangeResult("restarted", List.of());
            }
            case DELETE -> {
                lifecycle.delete(cluster);
                yield new ClusterChangeResult("deleted", List.of());
            }
        };
    }

    private ClusterValues prepareSettings(Map<String, String> settings) {
        try {
            return preparation.prepareClusterSettings(settings);
        } catch (IllegalArgumentException invalid) {
            throw new InvalidClusterSettingsException(invalid);
        }
    }
}
