package com.cascada.fabric.domain.ports.in;

import com.cascada.fabric.domain.models.ClusterValues;
import java.util.Map;

public interface PrepareClusterSettingsUseCase {
    ClusterValues prepareClusterSettings(Map<String, String> settings);
}
