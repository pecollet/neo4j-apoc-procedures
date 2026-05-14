package apoc.materialized;

import org.neo4j.internal.kernel.api.procs.QualifiedName;
import org.neo4j.procedure.Name;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

public class MaterializedProceduresUtil {
    public static final String PREFIX = "materialized";
    public static final String MATERIALIZED_PROCEDURES_ENABLED = "apoc.materialized.procedures.enabled";
    public static final String MATERIALIZED_CACHE_MAX_SIZE = "apoc.materialized.cache.max_size";
    public static final String PROCEDURES_NOT_ENABLED_ERROR = "Materialized procedures have not been enabled."
            + " Set 'apoc.materialized.procedures.enabled=true' in your apoc.conf file located in the $NEO4J_HOME/conf/ directory.";

    public static String getStringifiedName(QualifiedName name) {
        return name.toString().substring(PREFIX.length() + 1);
    }

    public static QualifiedName qualifiedName(@Name("name") String name) {
        String[] names = name.split("\\.");
        List<String> namespaceList = new ArrayList<>(names.length);
        namespaceList.add(PREFIX);
        namespaceList.addAll(Arrays.asList(names));
        String[] namespace = namespaceList.subList(0, namespaceList.size() - 1).toArray(String[]::new);
        return new QualifiedName(namespace, names[names.length - 1]);
    }
}
