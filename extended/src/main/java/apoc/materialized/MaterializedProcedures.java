package apoc.materialized;

import apoc.Extended;
import apoc.RegisterComponentFactory;
import apoc.custom.Signatures;
import apoc.util.SystemDbUtil;
import org.neo4j.graphdb.Transaction;
import org.neo4j.internal.kernel.api.procs.ProcedureSignature;
import org.neo4j.kernel.api.procedure.SystemProcedure;
import org.neo4j.kernel.internal.GraphDatabaseAPI;
import org.neo4j.logging.Log;
import org.neo4j.procedure.Admin;
import org.neo4j.procedure.Context;
import org.neo4j.procedure.Description;
import org.neo4j.procedure.Mode;
import org.neo4j.procedure.Name;
import org.neo4j.procedure.Procedure;

import java.util.Map;
import java.util.Objects;
import java.util.stream.Stream;

import static apoc.ApocConfig.apocConfig;
import static apoc.custom.CypherNewProcedures.ALL_DATABASES;
import static apoc.util.SystemDbUtil.checkInSystemDb;
import static apoc.util.SystemDbUtil.getDbFromDbNameOrAliasForReadProcedures;

@Extended
public class MaterializedProcedures {
    @Context
    public GraphDatabaseAPI db;

    @Context
    public Log log;

    @Context
    public Transaction tx;

    @Context
    public MaterializedProceduresHandler materializedProceduresHandler;

    private String checkIsValidDatabase(String databaseName) {
        if (databaseName == null) {
            return ALL_DATABASES;
        }
        SystemDbUtil.checkInSystemLeader(db);
        checkEnabled();
        return SystemDbUtil.checkTargetDatabase(tx, databaseName, "Materialized procedures");
    }

    @SystemProcedure
    @Admin
    @Procedure(value = "apoc.materialized.installProcedure", mode = Mode.WRITE)
    @Description("Eventually registers a materialized Cypher procedure")
    public void installProcedure(
            @Name("signature") String signature,
            @Name("statement") String statement,
            @Name(value = "databaseName", defaultValue = "neo4j") String databaseName,
            @Name(value = "config", defaultValue = "{}") Map<String, Object> config,
            @Name(value = "description", defaultValue = "") String description) {
        String dbName = checkIsValidDatabase(databaseName);
        ProcedureSignature procedureSignature =
                new Signatures(MaterializedProceduresUtil.PREFIX).asProcedureSignature(signature, description, Mode.READ);

        MaterializedHandlerNewProcedure.installProcedure(
                dbName, procedureSignature, statement, MaterializedProcedureConfig.from(config));
        restoreHandlers(dbName);
    }

    @SystemProcedure
    @Admin
    @Procedure(value = "apoc.materialized.dropProcedure", mode = Mode.WRITE)
    @Description("Eventually drops the targeted materialized procedure")
    public void dropProcedure(
            @Name("name") String name, @Name(value = "databaseName", defaultValue = "neo4j") String databaseName) {
        String dbName = checkIsValidDatabase(databaseName);
        MaterializedHandlerNewProcedure.dropProcedure(dbName, name);
        restoreHandlers(dbName);
    }

    @SystemProcedure
    @Admin
    @Procedure(value = "apoc.materialized.dropAll", mode = Mode.WRITE)
    @Description("Eventually drops all previously added materialized procedures and returns info")
    public Stream<MaterializedProcedureInfo> dropAll(
            @Name(value = "databaseName", defaultValue = "neo4j") String databaseName) {
        String dbName = checkIsValidDatabase(databaseName);
        var dropped = MaterializedHandlerNewProcedure.dropAll(dbName);
        restoreHandlers(dbName);
        return dropped.stream();
    }

    @SystemProcedure
    @Admin
    @Procedure(value = "apoc.materialized.show", mode = Mode.READ)
    @Description("Provides a list of registered materialized procedures")
    public Stream<MaterializedProcedureInfo> show(
            @Name(value = "databaseName", defaultValue = "neo4j") String databaseName) {
        checkInSystemDb(db);
        String dbName = databaseName == null ? ALL_DATABASES : getDbFromDbNameOrAliasForReadProcedures(tx, databaseName, db);
        return MaterializedHandlerNewProcedure.show(dbName, tx);
    }

    @Admin
    @Procedure(value = "apoc.materialized.refresh", mode = Mode.WRITE)
    @Description("Refreshes a materialized procedure cache entry for the current database")
    public Stream<MaterializedProceduresHandler.CacheInfo> refresh(
            @Name("name") String name, @Name(value = "params", defaultValue = "{}") Map<String, Object> params) {
        checkEnabled();
        return Stream.of(materializedProceduresHandler.refresh(name, params));
    }

    @Admin
    @Procedure(value = "apoc.materialized.clear", mode = Mode.WRITE)
    @Description("Clears materialized procedure cache entries for the current database")
    public Stream<MaterializedProceduresHandler.CacheInfo> clear(
            @Name(value = "name", defaultValue = "") String name) {
        checkEnabled();
        return Stream.of(materializedProceduresHandler.clear(name));
    }

    @Admin
    @Procedure(value = "apoc.materialized.stats", mode = Mode.READ)
    @Description("Returns materialized procedure cache statistics for the current database")
    public Stream<MaterializedProceduresHandler.CacheInfo> stats(
            @Name(value = "name", defaultValue = "") String name) {
        checkEnabled();
        return materializedProceduresHandler.stats(name);
    }

    private static void checkEnabled() {
        if (!apocConfig().getConfig().getBoolean(MaterializedProceduresUtil.MATERIALIZED_PROCEDURES_ENABLED, true)) {
            throw new RuntimeException(MaterializedProceduresUtil.PROCEDURES_NOT_ENABLED_ERROR);
        }
    }

    private void restoreHandlers(String databaseName) {
        RegisterComponentFactory.RegisterComponentLifecycle registerComponentLifecycle =
                db.getDependencyResolver().resolveDependency(RegisterComponentFactory.RegisterComponentLifecycle.class);
        Map<String, Object> handlers = registerComponentLifecycle.getResolvers().get(MaterializedProceduresHandler.class);
        if (handlers == null) {
            return;
        }
        Stream<Object> targetHandlers = ALL_DATABASES.equals(databaseName)
                ? handlers.values().stream()
                : Stream.of(handlers.get(databaseName));
        targetHandlers.filter(Objects::nonNull)
                .map(MaterializedProceduresHandler.class::cast)
                .forEach(MaterializedProceduresHandler::restoreProcedures);
    }
}
