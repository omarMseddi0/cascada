package com.cascada.fabric.domain.ports.out;

import com.cascada.fabric.domain.models.ClusterValues;
import java.util.List;

/** Renders deployment values into apply-ready manifest documents. */
public interface ClusterManifestRenderingPort {

    List<String> render(ClusterValues values);
}
