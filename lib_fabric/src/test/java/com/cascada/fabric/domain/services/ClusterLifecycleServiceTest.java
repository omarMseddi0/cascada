package com.cascada.fabric.domain.services;

import com.cascada.fabric.domain.models.ClusterValues;
import com.cascada.fabric.domain.ports.out.ClusterDeploymentPort;
import com.cascada.sparkconfig.domain.services.SparkConfigurationDeriver;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class ClusterLifecycleServiceTest {
    @Test
    void appliesLifecycleRulesToTheSelectedCluster() {
        List<String> operations = new ArrayList<>();
        var cluster = new ClusterSettingsService(new SparkConfigurationDeriver()::deriveMemorySplit).prepareClusterSettings(Map.of());
        var deployment = new ClusterDeploymentPort() {
            @Override public List<String> deploy(ClusterValues value) {
                assertThat(value).isSameAs(cluster);
                operations.add("deploy");
                return List.of("Deployment/cascada-driver-copy1");
            }
            @Override public void remove(ClusterValues value) {
                assertThat(value).isSameAs(cluster);
                operations.add("remove");
            }
            @Override public void scaleDriver(ClusterValues value, int replicas) {
                assertThat(value).isSameAs(cluster);
                operations.add("scale:" + replicas);
            }
            @Override public void restartDriver(ClusterValues value) {
                assertThat(value).isSameAs(cluster);
                operations.add("restart");
            }
        };
        var service = new ClusterLifecycleService(deployment);

        assertThat(service.deploy(cluster)).containsExactly("Deployment/cascada-driver-copy1");
        service.stop(cluster);
        service.start(cluster);
        service.restart(cluster);
        service.delete(cluster);
        assertThat(operations).containsExactly("deploy", "scale:0", "scale:1", "restart", "remove");
    }
}
