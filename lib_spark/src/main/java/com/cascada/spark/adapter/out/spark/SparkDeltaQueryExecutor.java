package com.cascada.spark.adapter.out.spark;

import com.cascada.spark.adapter.out.model.spark.SessionLease;
import com.cascada.cache.application.execution.QueryCancellation;
import com.cascada.cache.application.execution.QueryExecutionScope;
import com.cascada.cache.application.model.query.BucketSourceBinding;
import com.cascada.cache.application.port.out.LatestQueryExecutorPort;
import com.cascada.cache.domain.model.cube.CubeInterval;
import com.cascada.cache.domain.model.cube.ExactCubeSource;
import com.cascada.cache.domain.frame.ResultFrame;
import com.cascada.spark.domain.SparkSessionConfig;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.delta.DeltaLog;
import org.apache.spark.sql.delta.Snapshot;
import org.apache.spark.sql.delta.stats.PreparedDeltaFileIndex;
import org.apache.spark.sql.execution.datasources.HadoopFsRelation;
import org.apache.spark.sql.execution.datasources.LogicalRelation;
import org.apache.spark.sql.execution.QueryExecution;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.execution.SQLExecution;
import scala.Option;

/** Runs physical SQL on the shared Spark/Delta session and exposes the cache's primitive frame contract.
 * Spark 4.1.1 and its native runtime are supplied by the Java 21 driver/executor image.
 */
public final class SparkDeltaQueryExecutor implements LatestQueryExecutorPort, AutoCloseable {

    private static final Logger LOGGER = Logger.getLogger(SparkDeltaQueryExecutor.class.getName());
    private final Map<String, DeltaBucketCertificates> bucketCertificates = new ConcurrentHashMap<>();

    private static final SessionOwnershipCoordinator SESSION_OWNERSHIP = new SessionOwnershipCoordinator();

    private final SparkSession sparkSession;
    private final boolean ownsSession;
    private final SparkResultFrameMapper resultFrameMapper;

    /** Build (or get) a SparkSession from the resolved config — the single place a session is created. */
    public SparkDeltaQueryExecutor(SparkSessionConfig config) {
        GlutenRuntimeValidator.validate(config);
        this.resultFrameMapper = new SparkResultFrameMapper();
        // getOrCreate may reuse a session or create one over somebody else's SparkContext.
        // Serialize our own construction so concurrent executors cannot both claim a shared context.
        SparkSession.Builder builder = SparkSession.builder()
                .appName(config.appName())
                .master(config.master());
        for (Map.Entry<String, String> property : config.sparkProperties().entrySet()) {
            builder = builder.config(property.getKey(), property.getValue());
        }
        SessionLease<SparkSession> lease = SESSION_OWNERSHIP.acquire(
                () -> org.apache.spark.SparkContext$.MODULE$.getActive().isDefined(), builder::getOrCreate);
        this.sparkSession = lease.session();
        this.ownsSession = lease.ownsContext();
    }

    /**
     * For tests / advanced wiring: wrap an already-built session (e.g. a shared one). {@link #close()}
     * will NOT stop a session passed in this way — only the caller that created it should stop it.
     */
    public SparkDeltaQueryExecutor(SparkSession sparkSession) {
        this.sparkSession = Objects.requireNonNull(sparkSession, "sparkSession");
        this.ownsSession = false;
        this.resultFrameMapper = new SparkResultFrameMapper();
    }

    @Override
    public Optional<ExactCubeSource> currentSource(String registeredPath, String accessScope) {
        QueryCancellation.requireCurrentActive();
        var log = DeltaLog.forTable(sparkSession, registeredPath);
        var snapshot = log.update(false, Option.empty(), Option.empty());
        if (!log.tableExists()) return Optional.empty();
        log.protocolRead(snapshot.protocol());
        return source(registeredPath, accessScope, snapshot);
    }

    @Override
    public Map<CubeInterval, String> certifyBuckets(ExactCubeSource source, String timeColumn,
                                                     List<CubeInterval> intervals) {
        QueryCancellation.requireCurrentActive();
        if (intervals.isEmpty() || !"bigint".equals(source.types().get(timeColumn))) return Map.of();
        return withCancellation(() -> sparkSession.withActive(() -> {
            var log = DeltaLog.forTable(sparkSession, source.path());
            var snapshot = log.update(false, Option.empty(), Option.empty());
            if (!log.tableExists() || source(source.path(), source.accessScope(), snapshot)
                    .filter(source::equals).isEmpty()) return Map.of();
            log.protocolRead(snapshot.protocol());
            var certificates = certificates(source.path(), snapshot);
            var result = new HashMap<CubeInterval, String>();
            for (var interval : intervals) {
                result.put(interval, certificates.certificate(source, timeColumn, interval));
            }
            return Map.copyOf(result);
        }));
    }

    private DeltaBucketCertificates certificates(String path, Snapshot snapshot) {
        return bucketCertificates.compute(path, (key, previous) ->
                previous != null && previous.describes(snapshot) ? previous : new DeltaBucketCertificates(snapshot));
    }

    @Override
    public Optional<ResultFrame> executeBucket(String physicalSql, BucketSourceBinding binding,
                                              CubeInterval interval, String expected) {
        return withCancellation(() -> sparkSession.withActive(() -> {
            Dataset<Row> dataset = sparkSession.sql(physicalSql);
            QueryExecution execution = ((org.apache.spark.sql.classic.Dataset<Row>) dataset).queryExecution();
            var leaves = execution.optimizedPlan().collectLeaves();
            if (leaves.size() != 1 || !(leaves.head() instanceof LogicalRelation relation)
                    || !(relation.relation() instanceof HadoopFsRelation files)
                    || !(files.location() instanceof PreparedDeltaFileIndex index)) {
                return Optional.empty();
            }
            var source = binding.source();
            Snapshot observed = index.preparedScan().scannedSnapshot();
            if (source(source.path(), source.accessScope(), observed).filter(source::equals).isEmpty()
                    || !certificates(source.path(), observed).certificate(source, binding.timeColumn(), interval)
                        .equals(expected)) {
                return Optional.empty();
            }
            return Optional.of(toResultFrame(dataset));
        }));
    }

    private Optional<ExactCubeSource> source(String registeredPath, String accessScope, Snapshot snapshot) {
        Map<String, String> types = new HashMap<>();
        var foldedNames = new HashSet<String>();
        for (var field : snapshot.schema().fields()) {
            if (!foldedNames.add(field.name().toLowerCase(Locale.ROOT))) return Optional.empty();
            String type = field.dataType().catalogString();
            if (type.equals("string") && !field.dataType().equals(DataTypes.StringType)) {
                type = "collated string";
            }
            types.put(field.name(), type);
        }
        return Optional.of(new ExactCubeSource(registeredPath, snapshot.metadata().id(),
                snapshot.schema().json(), semantics(), accessScope, types,
                Boolean.parseBoolean(sparkSession.conf().get("spark.sql.groupByAliases"))));
    }

    private String semantics() {
        var conf = sparkSession.conf();
        return String.join("/", sparkSession.version(), conf.get("spark.sql.ansi.enabled"),
                conf.get("spark.sql.caseSensitive"), conf.get("spark.sql.session.timeZone"),
                conf.get("spark.sql.parser.escapedStringLiterals"),
                conf.get("spark.sql.groupByAliases"), conf.get("spark.sql.orderByOrdinal"),
                conf.get("spark.sql.legacy.ctePrecedencePolicy"));
    }

    @Override
    public ResultFrame executeWithAggregate(String sql, String relation,
                                            ResultFrame frame, List<String> types) {
        var fields = new ArrayList<StructField>(types.size());
        for (int column = 0; column < types.size(); column++) {
            fields.add(DataTypes.createStructField(frame.columnNames().get(column), switch (types.get(column)) {
                case "tinyint" -> DataTypes.ByteType;
                case "smallint" -> DataTypes.ShortType;
                case "int" -> DataTypes.IntegerType;
                case "bigint" -> DataTypes.LongType;
                case "double" -> DataTypes.DoubleType;
                case "string" -> DataTypes.StringType;
                default -> throw new IllegalArgumentException("unsupported local aggregate type");
            }, true));
        }
        var rows = new ArrayList<Row>(frame.rowCount());
        for (int row = 0; row < frame.rowCount(); row++) {
            QueryCancellation.requireCurrentActive();
            var cells = new Object[types.size()];
            for (int column = 0; column < types.size(); column++) {
                Object value = frame.valueAt(row, column);
                if (value instanceof Long number) {
                    value = switch (types.get(column)) {
                        case "tinyint" -> Byte.valueOf(number.byteValue());
                        case "smallint" -> Short.valueOf(number.shortValue());
                        case "int" -> Integer.valueOf(number.intValue());
                        default -> number;
                    };
                }
                cells[column] = value;
            }
            rows.add(RowFactory.create(cells));
        }
        String view = "cascada_aggregate_" + UUID.randomUUID().toString().replace("-", "");
        sparkSession.createDataFrame(rows, DataTypes.createStructType(fields)).createOrReplaceTempView(view);
        try {
            return execute(sql.replace(relation, view));
        } finally {
            sparkSession.catalog().dropTempView(view);
        }
    }

    @Override
    public ResultFrame execute(String physicalSql) {
        return withCancellation(() -> executeSql(physicalSql));
    }

    private <T> T withCancellation(Supplier<T> execute) {
        var scope = QueryExecutionScope.current();
        return scope.isPresent() ? executeCancellable(execute, scope.get()) : execute.get();
    }

    private <T> T executeCancellable(Supplier<T> execute, QueryCancellation cancellation) {
        cancellation.requireActive();
        var context = sparkSession.sparkContext();
        String previousGroup = context.getLocalProperty("spark.jobGroup.id");
        String previousDescription = context.getLocalProperty("spark.job.description");
        String previousInterruptPolicy = context.getLocalProperty("spark.job.interruptOnCancel");
        context.setJobGroup(cancellation.executionId(), "Cascada query", true);
        try (var registration = cancellation.onCancel(() -> context.cancelJobGroupAndFutureJobs(cancellation.executionId()))) {
            cancellation.requireActive();
            return execute.get();
        } finally {
            context.setLocalProperty("spark.jobGroup.id", previousGroup);
            context.setLocalProperty("spark.job.description", previousDescription);
            context.setLocalProperty("spark.job.interruptOnCancel", previousInterruptPolicy);
        }
    }

    private ResultFrame executeSql(String physicalSql) {
        boolean monitor = LOGGER.isLoggable(Level.FINE);
        long started = monitor ? System.nanoTime() : 0L;
        Dataset<Row> dataset = sparkSession.sql(physicalSql);
        long planned = monitor ? System.nanoTime() : 0L;
        ResultFrame result = toResultFrame(dataset);
        if (monitor) {
            long finished = System.nanoTime();
            LOGGER.fine(() -> "Spark query: setup_ms=" + (planned - started) / 1_000_000.0
                    + " execute_and_map_ms=" + (finished - planned) / 1_000_000.0
                    + " result_rows=" + result.rowCount() + " result_columns=" + result.columnNames().size());
        }
        return result;
    }

    /** Map a Spark result into a {@link ResultFrame}; visible for the cluster integration test. */
    ResultFrame toResultFrame(Dataset<Row> dataset) {
        // One job over every partition in parallel (toLocalIterator ran one job per partition in sequence),
        // collected as internal rows so no external Row object or boxed cell is built per value. The
        // execution id is what Dataset.collect() opens too: it keeps the query visible in the SQL UI/metrics.
        QueryExecution queryExecution = ((org.apache.spark.sql.classic.Dataset<Row>) dataset).queryExecution();
        InternalRow[] rows = SQLExecution.withNewExecutionId(queryExecution, Option.apply("cascada-collect"),
                () -> queryExecution.executedPlan().executeCollect());
        return resultFrameMapper.map(dataset.schema(), rows);
    }

    @Override
    public void close() {
        if (ownsSession) {
            sparkSession.stop();
        }
    }
}
