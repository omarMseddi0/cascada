# Maintainability

**DOC-001.** CancellationInterceptor:17 says bounded execution. The actual RequestExecutor uses a virtual thread per submitted task. Only shutdown waiting is timed there. This comment can mislead incident responders about admission. Describe cancellation and ownership accurately without changing behavior. Verify against VirtualRequestConcurrencyTest.

**DOC-002.** FabricClusterDeployer:19 points to application.service.ClusterLifecycleService. The actual type is com.cascada.fabric.domain.services.ClusterLifecycleService. Use a resolvable class reference and retain the distinction between scaling and deletion. Verify with ClusterLifecycleServiceTest.

Additional design observations are not separate defect counts. WarmingOrchestrator carries several construction paths and both scheduling-window and invalidation responsibilities. Keep one explicit production assembly in CascadaEngineFactory and test behavior before changing constructors. Preserve typed primitive loops in SparkResultFrameMapper and ExactCubeState unless a measured alternative improves the same path. Distinguish exceptions for unsupported SQL from infrastructure failures and cancellation when changing route reporting. A cache-hit flag alone cannot distinguish complete same-query, cross-grain composition and mixed residual work.
