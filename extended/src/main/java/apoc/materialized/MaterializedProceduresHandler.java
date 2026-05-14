package apoc.materialized;

import apoc.ApocConfig;
import apoc.ExtendedSystemLabels;
import apoc.ExtendedSystemPropertyKeys;
import apoc.SystemPropertyKeys;
import apoc.custom.CypherProceduresHandler;
import apoc.custom.CypherProceduresUtil;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Expiry;
import com.github.benmanes.caffeine.cache.RemovalCause;
import org.neo4j.collection.ResourceRawIterator;
import org.neo4j.graphdb.Entity;
import org.neo4j.graphdb.Node;
import org.neo4j.graphdb.Path;
import org.neo4j.graphdb.QueryExecutionException;
import org.neo4j.graphdb.Result;
import org.neo4j.graphdb.Transaction;
import org.neo4j.internal.helpers.collection.Iterators;
import org.neo4j.internal.kernel.api.exceptions.ProcedureException;
import org.neo4j.internal.kernel.api.procs.FieldSignature;
import org.neo4j.internal.kernel.api.procs.ProcedureSignature;
import org.neo4j.internal.kernel.api.procs.QualifiedName;
import org.neo4j.kernel.api.QueryLanguage;
import org.neo4j.kernel.api.ResourceMonitor;
import org.neo4j.kernel.api.procedure.CallableProcedure;
import org.neo4j.kernel.api.procedure.Context;
import org.neo4j.kernel.api.procedure.GlobalProcedures;
import org.neo4j.kernel.availability.AvailabilityListener;
import org.neo4j.kernel.impl.util.ValueUtils;
import org.neo4j.kernel.internal.GraphDatabaseAPI;
import org.neo4j.kernel.lifecycle.LifecycleAdapter;
import org.neo4j.logging.Log;
import org.neo4j.procedure.impl.ProcedureHolderUtils;
import org.neo4j.scheduler.Group;
import org.neo4j.scheduler.JobHandle;
import org.neo4j.scheduler.JobScheduler;
import org.neo4j.values.AnyValue;
import org.neo4j.values.ValueMapper;
import org.neo4j.values.storable.Values;
import org.neo4j.values.virtual.MapValueBuilder;
import org.neo4j.values.virtual.VirtualValues;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static apoc.ApocConfig.apocConfig;
import static apoc.custom.CypherNewProcedures.ALL_DATABASES;
import static apoc.custom.CypherProceduresHandler.CUSTOM_PROCEDURES_REFRESH;

public class MaterializedProceduresHandler extends LifecycleAdapter implements AvailabilityListener {
    private static final Group REFRESH_GROUP = Group.STORAGE_MAINTENANCE;
    private static final long DEFAULT_CACHE_MAX_SIZE = 256L * 1024L * 1024L;

    private final GraphDatabaseAPI api;
    private final Log log;
    private final org.neo4j.graphdb.GraphDatabaseService systemDb;
    private final GlobalProcedures globalProceduresRegistry;
    private final JobScheduler jobScheduler;
    private final WeightedResultCache cache;
    private final Set<ProcedureSignature> registeredProcedureSignatures = Collections.synchronizedSet(new HashSet<>());
    private final Map<String, MaterializedProcedureDescriptor> registeredDescriptors = Collections.synchronizedMap(new HashMap<>());

    private long lastUpdate;
    private JobHandle restoreProceduresHandle;

    public MaterializedProceduresHandler(
            GraphDatabaseAPI db,
            JobScheduler jobScheduler,
            ApocConfig apocConfig,
            Log userLog,
            GlobalProcedures globalProceduresRegistry) {
        this.api = db;
        this.log = userLog;
        this.jobScheduler = jobScheduler;
        this.systemDb = apocConfig.getSystemDb();
        this.globalProceduresRegistry = globalProceduresRegistry;
        this.cache = new WeightedResultCache(cacheMaxSize(apocConfig));
    }

    @Override
    public void start() {
        scheduleRestoreJob();
    }

    @Override
    public void available() {
        restoreProcedures();
        scheduleRestoreJob();
    }

    @Override
    public void unavailable() {
        if (restoreProceduresHandle != null) {
            restoreProceduresHandle.cancel();
            restoreProceduresHandle = null;
        }
    }

    private void scheduleRestoreJob() {
        if (isEnabled() && restoreProceduresHandle == null) {
            long refreshInterval = apocConfig().getInt(CUSTOM_PROCEDURES_REFRESH, 60000);
            restoreProceduresHandle = jobScheduler.scheduleRecurring(
                    REFRESH_GROUP,
                    () -> {
                        if (getLastUpdate() > lastUpdate) {
                            restoreProcedures();
                        }
                    },
                    refreshInterval,
                    refreshInterval,
                    TimeUnit.MILLISECONDS);
        }
    }

    public CacheInfo refresh(String name, Map<String, Object> params) {
        MaterializedProcedureDescriptor descriptor = descriptor(name);
        CacheKey key = new CacheKey(api.databaseName(), descriptor.stringifiedName, canonicalize(params));
        MaterializedResult result;
        try (Transaction tx = api.beginTx()) {
            result = materialize(descriptor, params, tx);
            tx.commit();
        }
        cache.put(key, result, descriptor.config);
        return cache.info(api.databaseName(), descriptor.stringifiedName);
    }

    public CacheInfo clear(String name) {
        if (name == null || name.isBlank()) {
            cache.clearDatabase(api.databaseName());
            return cache.info(api.databaseName(), null);
        }
        String stringifiedName = MaterializedProceduresUtil.getStringifiedName(MaterializedProceduresUtil.qualifiedName(name));
        cache.clearProcedure(api.databaseName(), stringifiedName);
        return cache.info(api.databaseName(), stringifiedName);
    }

    public Stream<CacheInfo> stats(String name) {
        if (name == null || name.isBlank()) {
            Set<String> procedureNames;
            synchronized (registeredDescriptors) {
                procedureNames = new HashSet<>(registeredDescriptors.keySet());
            }
            return cache.infoByProcedure(api.databaseName(), procedureNames);
        }
        String stringifiedName = MaterializedProceduresUtil.getStringifiedName(MaterializedProceduresUtil.qualifiedName(name));
        return Stream.of(cache.info(api.databaseName(), stringifiedName));
    }

    public synchronized void restoreProcedures() {
        long restoredUpdate = getLastUpdate();
        Set<ProcedureSignature> currentProceduresToRemove = new HashSet<>(registeredProcedureSignatures);

        readDescriptors().forEach(descriptor -> {
            descriptor.register();
            currentProceduresToRemove.remove(descriptor.signature);
        });

        currentProceduresToRemove.forEach(signature -> registerProcedure(
                signature,
                null,
                null,
                MaterializedProcedureConfig.defaults()));

        lastUpdate = restoredUpdate;
        api.executeTransactionally("call db.clearQueryCaches()");
    }

    private Stream<MaterializedProcedureDescriptor> readDescriptors() {
        List<MaterializedProcedureDescriptor> descriptors;
        try (Transaction tx = systemDb.beginTx()) {
            descriptors = Stream.concat(
                            tx.findNodes(
                                            ExtendedSystemLabels.ApocMaterializedProcedures,
                                            SystemPropertyKeys.database.name(),
                                            ALL_DATABASES)
                                    .stream(),
                            tx.findNodes(
                                            ExtendedSystemLabels.ApocMaterializedProcedures,
                                            SystemPropertyKeys.database.name(),
                                            api.databaseName())
                                    .stream())
                    .filter(node -> node.hasLabel(ExtendedSystemLabels.Procedure))
                    .map(this::procedureDescriptor)
                    .collect(Collectors.toList());
            tx.commit();
        }
        return descriptors.stream();
    }

    private MaterializedProcedureDescriptor procedureDescriptor(Node node) {
        String statement = (String) node.getProperty(SystemPropertyKeys.statement.name());
        String databaseName = (String) node.getProperty(SystemPropertyKeys.database.name());
        ProcedureSignature signature = CypherProceduresUtil.getProcedureSignature(node);
        MaterializedProcedureConfig config = new MaterializedProcedureConfig((long) node.getProperty(
                ExtendedSystemPropertyKeys.ttlMillis.name(), MaterializedProcedureConfig.DEFAULT_TTL_MILLIS));
        return new MaterializedProcedureDescriptor(signature, statement, databaseName, config);
    }

    private boolean registerProcedure(
            ProcedureSignature signature,
            String statement,
            String databaseName,
            MaterializedProcedureConfig config) {
        QualifiedName name = signature.name();
        try {
            boolean exists = globalProceduresRegistry
                    .getCurrentView()
                    .getAllProcedures(QueryLanguage.CYPHER_5)
                    .anyMatch(s -> s.name().equals(name));
            if (exists) {
                ProcedureHolderUtils.unregisterProcedure(name, globalProceduresRegistry);
                registeredProcedureSignatures.removeIf(i -> i.name().equals(signature.name()));
            }

            boolean removed = statement == null;
            String stringifiedName = MaterializedProceduresUtil.getStringifiedName(signature.name());
            cache.clearProcedure(api.databaseName(), stringifiedName);
            globalProceduresRegistry.register(new CallableProcedure.BasicProcedure(signature) {
                @Override
                public ResourceRawIterator<AnyValue[], ProcedureException> apply(
                        Context ctx, AnyValue[] input, ResourceMonitor resourceMonitor) throws ProcedureException {
                    if (removed || isNotRegisteredInTheCorrectDb(ctx, databaseName)) {
                        String error = String.format(
                                "There is no procedure with the name `%s` registered for this database instance. "
                                        + "Please ensure you've spelled the procedure name correctly and that the procedure is properly deployed.",
                                name);
                        throw new QueryExecutionException(error, null, "Neo.ClientError.Statement.SyntaxError");
                    }
                    Map<String, Object> params = params(input, signature.inputSignature(), ctx.valueMapper());
                    MaterializedProcedureDescriptor descriptor =
                            new MaterializedProcedureDescriptor(signature, statement, databaseName, config);
                    MaterializedResult result = getOrMaterialize(descriptor, params, ctx.transaction());
                    return Iterators.asRawIterator(result.rows.stream().map(AnyValue[]::clone));
                }
            });

            if (removed) {
                registeredProcedureSignatures.remove(signature);
                registeredDescriptors.remove(stringifiedName);
            } else {
                registeredProcedureSignatures.add(signature);
                registeredDescriptors.put(
                        stringifiedName, new MaterializedProcedureDescriptor(signature, statement, databaseName, config));
            }
            return true;
        } catch (Exception e) {
            log.error(
                    "Could not register materialized procedure: "
                            + name
                            + " with "
                            + statement
                            + "\n accepting"
                            + signature.inputSignature()
                            + " resulting in "
                            + signature.outputSignature()
                            + " mode "
                            + signature.mode(),
                    e);
            return false;
        }
    }

    private MaterializedResult getOrMaterialize(
            MaterializedProcedureDescriptor descriptor, Map<String, Object> params, Transaction tx) {
        CacheKey key = new CacheKey(api.databaseName(), descriptor.stringifiedName, canonicalize(params));
        MaterializedResult cached = cache.get(key);
        if (cached != null) {
            return cached;
        }
        MaterializedResult result = materialize(descriptor, params, tx);
        cache.put(key, result, descriptor.config);
        return result;
    }

    private MaterializedResult materialize(
            MaterializedProcedureDescriptor descriptor, Map<String, Object> params, Transaction tx) {
        try (Result result = tx.execute(descriptor.statement, params)) {
            List<FieldSignature> outputs = descriptor.signature.outputSignature();
            String[] names = outputs == null ? null : outputs.stream().map(FieldSignature::name).toArray(String[]::new);
            boolean defaultOutputs = outputs == null || outputs.equals(CypherProceduresHandler.DEFAULT_MAP_OUTPUT);
            List<AnyValue[]> rows = result.stream().map(row -> toResult(row, names, defaultOutputs)).toList();
            return new MaterializedResult(rows, estimateRows(rows));
        }
    }

    private <T> T withSystemDb(Function<Transaction, T> action) {
        try (Transaction tx = systemDb.beginTx()) {
            T result = action.apply(tx);
            tx.commit();
            return result;
        }
    }

    private long getLastUpdate() {
        return withSystemDb(tx -> {
            Node node = tx.findNode(
                    ExtendedSystemLabels.ApocMaterializedProceduresMeta,
                    SystemPropertyKeys.database.name(),
                    api.databaseName());
            Node nodeAllDatabases = tx.findNode(
                    ExtendedSystemLabels.ApocMaterializedProceduresMeta,
                    SystemPropertyKeys.database.name(),
                    ALL_DATABASES);
            long lastUpdateLocalDb = node != null
                    ? (long) node.getProperty(SystemPropertyKeys.lastUpdated.name(), 0L)
                    : 0L;
            long lastUpdateGlobalDb = nodeAllDatabases != null
                    ? (long) nodeAllDatabases.getProperty(SystemPropertyKeys.lastUpdated.name(), 0L)
                    : 0L;
            return Math.max(lastUpdateLocalDb, lastUpdateGlobalDb);
        });
    }

    private boolean isNotRegisteredInTheCorrectDb(Context ctx, String databaseName) {
        if (ALL_DATABASES.equals(databaseName)) {
            return false;
        }
        return !ctx.graphDatabaseAPI().databaseName().equals(api.databaseName());
    }

    private MaterializedProcedureDescriptor descriptor(String name) {
        String stringifiedName = MaterializedProceduresUtil.getStringifiedName(MaterializedProceduresUtil.qualifiedName(name));
        MaterializedProcedureDescriptor descriptor = registeredDescriptors.get(stringifiedName);
        if (descriptor == null) {
            throw new RuntimeException("No materialized procedure with name `" + name + "` is registered for this database.");
        }
        return descriptor;
    }

    private Map<String, Object> params(AnyValue[] input, List<FieldSignature> fieldSignatures, ValueMapper valueMapper) {
        if (input == null || input.length == 0) {
            return Collections.emptyMap();
        }
        if (fieldSignatures == null
                || fieldSignatures.isEmpty()
                || fieldSignatures.equals(CypherProceduresHandler.DEFAULT_INPUTS)) {
            return (Map<String, Object>) input[0].map(valueMapper);
        }
        Map<String, Object> params = new HashMap<>(input.length);
        for (int i = 0; i < input.length; i++) {
            params.put(fieldSignatures.get(i).name(), input[i].map(valueMapper));
        }
        return params;
    }

    private AnyValue[] toResult(Map<String, Object> row, String[] names, boolean defaultOutputs) {
        if (defaultOutputs) {
            return new AnyValue[] {convertToValueRecursive(row)};
        }
        AnyValue[] result = new AnyValue[names.length];
        for (int i = 0; i < names.length; i++) {
            result[i] = convertToValueRecursive(row.get(names[i]));
        }
        return result;
    }

    private AnyValue convertToValueRecursive(Object... toConverts) {
        switch (toConverts.length) {
            case 0:
                return Values.NO_VALUE;
            case 1:
                Object toConvert = toConverts[0];
                if (toConvert instanceof List list) {
                    AnyValue[] objects =
                            ((Stream<AnyValue>) list.stream().map(x -> convertToValueRecursive(x))).toArray(AnyValue[]::new);
                    return VirtualValues.list(objects);
                } else if (toConvert instanceof Map map) {
                    MapValueBuilder builder = new MapValueBuilder();
                    ((Map<String, Object>) map).forEach((key, value) -> builder.add(key, convertToValueRecursive(value)));
                    return builder.build();
                } else if (toConvert instanceof Entity || toConvert instanceof Path) {
                    return ValueUtils.asAnyValue(toConvert);
                } else {
                    return Values.of(toConvert);
                }
            default:
                AnyValue[] values =
                        Arrays.stream(toConverts).map(c -> convertToValueRecursive(c)).toArray(AnyValue[]::new);
                return VirtualValues.list(values);
        }
    }

    private boolean isEnabled() {
        return apocConfig().getConfig().getBoolean(MaterializedProceduresUtil.MATERIALIZED_PROCEDURES_ENABLED, true);
    }

    private static Map<String, Object> canonicalize(Map<String, Object> params) {
        if (params == null || params.isEmpty()) {
            return Collections.emptyMap();
        }
        return params.entrySet().stream()
                .sorted(Map.Entry.comparingByKey())
                .collect(Collectors.toMap(
                        Map.Entry::getKey, Map.Entry::getValue, (a, b) -> a, LinkedHashMap::new));
    }

    private static long estimateRows(List<AnyValue[]> rows) {
        long size = 64L;
        for (AnyValue[] row : rows) {
            size += 16L + (long) row.length * 8L;
            for (AnyValue value : row) {
                size += estimateValue(value);
            }
        }
        return size;
    }

    private static long estimateValue(AnyValue value) {
        if (value == null) {
            return 8L;
        }
        return 32L + ((long) value.toString().length() * 2L);
    }

    private static long cacheMaxSize(ApocConfig apocConfig) {
        String value = apocConfig.getConfig().getString(MaterializedProceduresUtil.MATERIALIZED_CACHE_MAX_SIZE, "256m");
        return parseByteSize(value);
    }

    static long parseByteSize(String rawValue) {
        String value = rawValue.trim().toLowerCase(Locale.ROOT);
        long multiplier = 1L;
        if (value.endsWith("kb") || value.endsWith("k")) {
            multiplier = 1024L;
            value = value.replaceAll("kb?$", "");
        } else if (value.endsWith("mb") || value.endsWith("m")) {
            multiplier = 1024L * 1024L;
            value = value.replaceAll("mb?$", "");
        } else if (value.endsWith("gb") || value.endsWith("g")) {
            multiplier = 1024L * 1024L * 1024L;
            value = value.replaceAll("gb?$", "");
        } else if (value.endsWith("b")) {
            value = value.substring(0, value.length() - 1);
        }
        long bytes = Long.parseLong(value.trim()) * multiplier;
        if (bytes <= 0) {
            throw new IllegalArgumentException(
                    MaterializedProceduresUtil.MATERIALIZED_CACHE_MAX_SIZE + " must be greater than 0.");
        }
        return bytes;
    }

    private class MaterializedProcedureDescriptor {
        private final ProcedureSignature signature;
        private final String statement;
        private final String databaseName;
        private final MaterializedProcedureConfig config;
        private final String stringifiedName;

        private MaterializedProcedureDescriptor(
                ProcedureSignature signature, String statement, String databaseName, MaterializedProcedureConfig config) {
            this.signature = signature;
            this.statement = statement;
            this.databaseName = databaseName;
            this.config = config;
            this.stringifiedName = MaterializedProceduresUtil.getStringifiedName(signature.name());
        }

        private void register() {
            registerProcedure(signature, statement, databaseName, config);
        }
    }

    private record CacheKey(String databaseName, String procedureName, Map<String, Object> params) {}

    private record MaterializedResult(List<AnyValue[]> rows, long estimatedBytes) {}

    public static class CacheInfo {
        public final String name;
        public final long entries;
        public final long estimatedBytes;
        public final long maxBytes;
        public final long hitCount;
        public final long missCount;
        public final long evictionCount;
        public final ZonedDateTime lastMaterializedAt;
        public final Long ttlMillis;
        public final ZonedDateTime expiresAt;

        CacheInfo(
                String name,
                long entries,
                long estimatedBytes,
                long maxBytes,
                long hitCount,
                long missCount,
                long evictionCount,
                ZonedDateTime lastMaterializedAt,
                Long ttlMillis,
                ZonedDateTime expiresAt) {
            this.name = name;
            this.entries = entries;
            this.estimatedBytes = estimatedBytes;
            this.maxBytes = maxBytes;
            this.hitCount = hitCount;
            this.missCount = missCount;
            this.evictionCount = evictionCount;
            this.lastMaterializedAt = lastMaterializedAt;
            this.ttlMillis = ttlMillis;
            this.expiresAt = expiresAt;
        }
    }

    private static class CacheEntry {
        private final MaterializedResult result;
        private final long ttlMillis;
        private final long materializedAt;
        private final Long expiresAt;

        private CacheEntry(MaterializedResult result, long ttlMillis, long materializedAt) {
            this.result = result;
            this.ttlMillis = ttlMillis;
            this.materializedAt = materializedAt;
            this.expiresAt = ttlMillis > 0 ? materializedAt + ttlMillis : null;
        }
    }

    private static class WeightedResultCache {
        private static final long WEIGHT_UNIT_BYTES = 1024L;

        private final long maxBytes;
        private final Cache<CacheKey, CacheEntry> entries;
        private final Map<ProcedureStatsKey, ProcedureStats> stats = new ConcurrentHashMap<>();

        private WeightedResultCache(long maxBytes) {
            this.maxBytes = maxBytes == 0 ? DEFAULT_CACHE_MAX_SIZE : maxBytes;
            this.entries = Caffeine.newBuilder()
                    .maximumWeight(toWeightUnits(this.maxBytes))
                    .weigher((CacheKey key, CacheEntry entry) -> toWeightUnits(entry.result.estimatedBytes))
                    .removalListener((CacheKey key, CacheEntry entry, RemovalCause cause) -> {
                        if (key != null && cause.wasEvicted()) {
                            stats(key).evictionCount.incrementAndGet();
                        }
                    })
                    .expireAfter(new Expiry<CacheKey, CacheEntry>() {
                        @Override
                        public long expireAfterCreate(CacheKey key, CacheEntry entry, long currentTime) {
                            return ttlNanos(entry);
                        }

                        @Override
                        public long expireAfterUpdate(
                                CacheKey key, CacheEntry entry, long currentTime, long currentDuration) {
                            return ttlNanos(entry);
                        }

                        @Override
                        public long expireAfterRead(
                                CacheKey key, CacheEntry entry, long currentTime, long currentDuration) {
                            return currentDuration;
                        }
                    })
                    .build();
        }

        private MaterializedResult get(CacheKey key) {
            CacheEntry entry = entries.getIfPresent(key);
            ProcedureStats procedureStats = stats(key);
            if (entry == null) {
                procedureStats.missCount.incrementAndGet();
                return null;
            }
            procedureStats.hitCount.incrementAndGet();
            return entry.result;
        }

        private void put(CacheKey key, MaterializedResult result, MaterializedProcedureConfig config) {
            if (result.estimatedBytes > maxBytes) {
                throw new RuntimeException("Materialized result for `"
                        + key.procedureName
                        + "` is estimated at "
                        + result.estimatedBytes
                        + " bytes, which exceeds "
                        + MaterializedProceduresUtil.MATERIALIZED_CACHE_MAX_SIZE
                        + "="
                        + maxBytes
                        + " bytes.");
            }
            long now = System.currentTimeMillis();
            stats(key).lastMaterializedAt.set(now);
            entries.put(key, new CacheEntry(result, config.ttlMillis, now));
            entries.cleanUp();
        }

        private void clearDatabase(String databaseName) {
            entries.asMap().keySet().stream()
                    .filter(key -> key.databaseName.equals(databaseName))
                    .forEach(entries::invalidate);
            entries.cleanUp();
        }

        private void clearProcedure(String databaseName, String procedureName) {
            entries.asMap().keySet().stream()
                    .filter(key -> key.databaseName.equals(databaseName) && key.procedureName.equals(procedureName))
                    .forEach(entries::invalidate);
            entries.cleanUp();
        }

        private Stream<CacheInfo> infoByProcedure(String databaseName, Set<String> procedureNames) {
            entries.cleanUp();
            Set<String> names = new HashSet<>(procedureNames);
            entries.asMap().keySet().stream()
                    .filter(key -> key.databaseName.equals(databaseName))
                    .map(CacheKey::procedureName)
                    .forEach(names::add);
            stats.keySet().stream()
                    .filter(key -> key.databaseName.equals(databaseName))
                    .map(ProcedureStatsKey::procedureName)
                    .forEach(names::add);
            return names.stream().sorted().map(procedureName -> info(databaseName, procedureName));
        }

        private CacheInfo info(String databaseName, String procedureName) {
            entries.cleanUp();
            Stream<Map.Entry<CacheKey, CacheEntry>> stream = entries.asMap().entrySet().stream();
            stream = stream.filter(entry -> entry.getKey().databaseName.equals(databaseName));
            if (procedureName != null) {
                stream = stream.filter(entry -> entry.getKey().procedureName.equals(procedureName));
            }
            List<CacheEntry> selected = stream.map(Map.Entry::getValue).toList();
            long bytes = selected.stream().mapToLong(entry -> entry.result.estimatedBytes).sum();
            ProcedureStatsSnapshot statsSnapshot = statsSnapshot(databaseName, procedureName);
            long lastMaterializedAt = selected.stream()
                    .mapToLong(entry -> entry.materializedAt)
                    .max()
                    .orElse(statsSnapshot.lastMaterializedAt());
            lastMaterializedAt = Math.max(lastMaterializedAt, statsSnapshot.lastMaterializedAt());
            Long ttlMillis = selected.stream()
                    .map(entry -> entry.ttlMillis)
                    .max(Long::compareTo)
                    .orElse(null);
            Long expiresAt = selected.stream()
                    .map(entry -> entry.expiresAt)
                    .filter(Objects::nonNull)
                    .min(Long::compareTo)
                    .orElse(null);
            return new CacheInfo(
                    procedureName,
                    selected.size(),
                    bytes,
                    maxBytes,
                    statsSnapshot.hitCount(),
                    statsSnapshot.missCount(),
                    statsSnapshot.evictionCount(),
                    toDateTime(lastMaterializedAt),
                    ttlMillis,
                    toDateTime(expiresAt));
        }

        private ProcedureStatsSnapshot statsSnapshot(String databaseName, String procedureName) {
            if (procedureName != null) {
                ProcedureStats procedureStats = stats(new ProcedureStatsKey(databaseName, procedureName));
                return new ProcedureStatsSnapshot(
                        procedureStats.hitCount.get(),
                        procedureStats.missCount.get(),
                        procedureStats.evictionCount.get(),
                        procedureStats.lastMaterializedAt.get());
            }
            long hitCount = 0L;
            long missCount = 0L;
            long evictionCount = 0L;
            long lastMaterializedAt = 0L;
            for (Map.Entry<ProcedureStatsKey, ProcedureStats> entry : stats.entrySet()) {
                if (entry.getKey().databaseName.equals(databaseName)) {
                    ProcedureStats procedureStats = entry.getValue();
                    hitCount += procedureStats.hitCount.get();
                    missCount += procedureStats.missCount.get();
                    evictionCount += procedureStats.evictionCount.get();
                    lastMaterializedAt = Math.max(lastMaterializedAt, procedureStats.lastMaterializedAt.get());
                }
            }
            return new ProcedureStatsSnapshot(hitCount, missCount, evictionCount, lastMaterializedAt);
        }

        private ProcedureStats stats(CacheKey key) {
            return stats(new ProcedureStatsKey(key.databaseName, key.procedureName));
        }

        private ProcedureStats stats(ProcedureStatsKey key) {
            return stats.computeIfAbsent(key, ignored -> new ProcedureStats());
        }

        private static long ttlNanos(CacheEntry entry) {
            return entry.ttlMillis > 0 ? TimeUnit.MILLISECONDS.toNanos(entry.ttlMillis) : Long.MAX_VALUE;
        }

        private static int toWeightUnits(long bytes) {
            long units = Math.max(1L, (bytes + WEIGHT_UNIT_BYTES - 1L) / WEIGHT_UNIT_BYTES);
            return Math.toIntExact(Math.min(Integer.MAX_VALUE, units));
        }

        private static ZonedDateTime toDateTime(Long epochMillis) {
            return epochMillis == null ? null : toDateTime(epochMillis.longValue());
        }

        private static ZonedDateTime toDateTime(long epochMillis) {
            return epochMillis == 0L ? null : ZonedDateTime.ofInstant(Instant.ofEpochMilli(epochMillis), ZoneOffset.UTC);
        }

        private record ProcedureStatsKey(String databaseName, String procedureName) {}

        private record ProcedureStatsSnapshot(
                long hitCount, long missCount, long evictionCount, long lastMaterializedAt) {}

        private static class ProcedureStats {
            private final AtomicLong hitCount = new AtomicLong();
            private final AtomicLong missCount = new AtomicLong();
            private final AtomicLong evictionCount = new AtomicLong();
            private final AtomicLong lastMaterializedAt = new AtomicLong();
        }
    }
}
