package apoc.materialized;

import apoc.ExtendedSystemLabels;
import apoc.ExtendedSystemPropertyKeys;
import apoc.SystemPropertyKeys;
import apoc.util.SystemDbUtil;
import apoc.util.Util;
import org.apache.commons.lang3.tuple.Pair;
import org.neo4j.graphdb.Node;
import org.neo4j.graphdb.ResourceIterator;
import org.neo4j.graphdb.Transaction;
import org.neo4j.internal.kernel.api.procs.ProcedureSignature;
import org.neo4j.internal.kernel.api.procs.QualifiedName;

import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static apoc.ExtendedSystemLabels.ApocMaterializedProcedures;
import static apoc.ExtendedSystemLabels.ApocMaterializedProceduresMeta;
import static apoc.ExtendedSystemLabels.Procedure;
import static apoc.ExtendedSystemPropertyKeys.description;
import static apoc.ExtendedSystemPropertyKeys.inputs;
import static apoc.ExtendedSystemPropertyKeys.mode;
import static apoc.ExtendedSystemPropertyKeys.outputs;
import static apoc.ExtendedSystemPropertyKeys.prefix;
import static apoc.ExtendedSystemPropertyKeys.ttlMillis;
import static apoc.SystemPropertyKeys.database;
import static apoc.SystemPropertyKeys.name;
import static apoc.custom.CypherHandlerNewProcedure.serializeSignatures;
import static apoc.custom.CypherNewProcedures.ALL_DATABASES;
import static apoc.util.SystemDbUtil.getSystemNodes;
import static apoc.util.SystemDbUtil.withSystemDb;

public class MaterializedHandlerNewProcedure {
    private static final String ERROR_DIFFERENT_DB =
            "%1$s `%2$s` is registered in another db (`%3$s`), it's not possible to register a %1$s with the same name in a different db.\n"
                    + "If you want to use the same name you have to remove it via `%4$s` or install it globally by putting null as the 3rd parameter, e.g. `%5$s`";
    private static final String ERROR_GLOBAL_DB =
            "%1$s `%2$s` is registered globally in all databases, it's not possible to register a %1$s with the same name in a specific database.\n"
                    + "If you want to use the same name you have to remove it via `%3$s`";

    public static void installProcedure(
            String databaseName, ProcedureSignature signature, String statement, MaterializedProcedureConfig config) {
        withSystemDb(tx -> {
            checkIfProcedureExistsInAnotherDbAndDbNameIsNotAll(tx, signature.name(), databaseName);

            Node node = Util.mergeNode(
                    tx,
                    ApocMaterializedProcedures,
                    Procedure,
                    Pair.of(database.name(), databaseName),
                    Pair.of(name.name(), signature.name().name()),
                    Pair.of(prefix.name(), signature.name().namespace()));
            node.setProperty(description.name(), signature.description().orElse(null));
            node.setProperty(SystemPropertyKeys.statement.name(), statement);
            node.setProperty(inputs.name(), serializeSignatures(signature.inputSignature()));
            node.setProperty(outputs.name(), serializeSignatures(signature.outputSignature()));
            node.setProperty(mode.name(), signature.mode().name());
            node.setProperty(ttlMillis.name(), config.ttlMillis);

            setLastUpdate(tx, databaseName);
        });
    }

    public static void dropProcedure(String databaseName, String procedureName) {
        withSystemDb(tx -> {
            QualifiedName qName = MaterializedProceduresUtil.qualifiedName(procedureName);
            getMaterializedNodes(
                            databaseName,
                            tx,
                            Map.of(
                                    SystemPropertyKeys.database.name(),
                                    databaseName,
                                    SystemPropertyKeys.name.name(),
                                    qName.name(),
                                    prefix.name(),
                                    qName.namespace()))
                    .stream()
                    .filter(n -> n.hasLabel(Procedure))
                    .forEach(node -> {
                        node.delete();
                        setLastUpdate(tx, databaseName);
                    });
        });
    }

    public static List<MaterializedProcedureInfo> dropAll(String databaseName) {
        return withSystemDb(tx -> {
            List<MaterializedProcedureInfo> previous = getMaterializedNodes(databaseName, tx).stream()
                    .map(node -> {
                        MaterializedProcedureInfo info = MaterializedProcedureInfo.fromNode(node);
                        node.delete();
                        return info;
                    })
                    .sorted(sortNodes())
                    .collect(Collectors.toList());

            setLastUpdate(tx, databaseName);
            return previous;
        });
    }

    public static Stream<MaterializedProcedureInfo> show(String databaseName, Transaction tx) {
        return getMaterializedNodes(databaseName, tx).stream()
                .map(MaterializedProcedureInfo::fromNode)
                .sorted(sortNodes());
    }

    public static ResourceIterator<Node> getMaterializedNodes(String databaseName, Transaction tx) {
        return getMaterializedNodes(databaseName, tx, null);
    }

    public static ResourceIterator<Node> getMaterializedNodes(
            String databaseName, Transaction tx, Map<String, Object> props) {
        return getSystemNodes(tx, databaseName, ApocMaterializedProcedures, props);
    }

    private static Comparator<MaterializedProcedureInfo> sortNodes() {
        return Comparator.comparing((MaterializedProcedureInfo i) -> i.name);
    }

    private static void setLastUpdate(Transaction tx, String databaseName) {
        SystemDbUtil.setLastUpdate(tx, databaseName, ApocMaterializedProceduresMeta);
    }

    private static void checkIfProcedureExistsInAnotherDbAndDbNameIsNotAll(
            Transaction tx, QualifiedName qualifiedName, String targetDatabaseName) {
        Node existingNode = tx.findNodes(
                        ApocMaterializedProcedures,
                        name.name(),
                        qualifiedName.name(),
                        prefix.name(),
                        qualifiedName.namespace())
                .stream()
                .filter(n -> n.hasLabel(Procedure))
                .findFirst()
                .orElse(null);

        if (existingNode == null) {
            return;
        }

        String existingDatabaseName = (String) existingNode.getProperty(SystemPropertyKeys.database.name());
        if (targetDatabaseName.equals(existingDatabaseName)) {
            return;
        }
        if (targetDatabaseName.equals(ALL_DATABASES)) {
            existingNode.delete();
            return;
        }

        String stringifiedName = MaterializedProceduresUtil.getStringifiedName(qualifiedName);
        if (existingDatabaseName.equals(ALL_DATABASES)) {
            String dropStatement = "CALL apoc.materialized.dropProcedure('" + stringifiedName + "', null)";
            throw new RuntimeException(String.format(ERROR_GLOBAL_DB, Procedure, stringifiedName, dropStatement));
        }

        String dropStatement =
                "CALL apoc.materialized.dropProcedure('" + stringifiedName + "', '" + existingDatabaseName + "')";
        String installStatement =
                "CALL apoc.materialized.installProcedure('<procedure signature>', '<procedure statement>', null)";
        throw new RuntimeException(String.format(
                ERROR_DIFFERENT_DB, Procedure, stringifiedName, existingDatabaseName, dropStatement, installStatement));
    }
}
