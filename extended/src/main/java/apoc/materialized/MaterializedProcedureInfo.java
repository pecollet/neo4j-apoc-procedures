package apoc.materialized;

import apoc.ExtendedSystemPropertyKeys;
import apoc.SystemPropertyKeys;
import apoc.custom.CypherProceduresUtil;
import org.neo4j.graphdb.Node;
import org.neo4j.internal.kernel.api.procs.ProcedureSignature;

import java.util.List;

import static apoc.custom.CustomProcedureInfo.convertInputSignature;
import static apoc.custom.CustomProcedureInfo.convertOutputSignature;

public class MaterializedProcedureInfo {
    public String name;
    public String description;
    public String mode;
    public String statement;
    public List<List<String>> inputs;
    public Object outputs;
    public Long ttlMillis;

    public MaterializedProcedureInfo(
            String name,
            String description,
            String mode,
            String statement,
            List<List<String>> inputs,
            Object outputs,
            Long ttlMillis) {
        this.name = name;
        this.description = description;
        this.mode = mode;
        this.statement = statement;
        this.inputs = inputs;
        this.outputs = outputs;
        this.ttlMillis = ttlMillis;
    }

    public static MaterializedProcedureInfo fromNode(Node node) {
        ProcedureSignature signature = CypherProceduresUtil.getProcedureSignature(node);
        return fromSignature(
                signature,
                (String) node.getProperty(SystemPropertyKeys.statement.name()),
                (long) node.getProperty(
                        ExtendedSystemPropertyKeys.ttlMillis.name(), MaterializedProcedureConfig.DEFAULT_TTL_MILLIS));
    }

    public static MaterializedProcedureInfo fromSignature(ProcedureSignature signature, String statement, long ttlMillis) {
        return new MaterializedProcedureInfo(
                MaterializedProceduresUtil.getStringifiedName(signature.name()),
                signature.description().orElse(null),
                signature.mode().toString().toLowerCase(),
                statement,
                convertInputSignature(signature.inputSignature()),
                convertOutputSignature(signature.outputSignature()),
                ttlMillis);
    }
}
