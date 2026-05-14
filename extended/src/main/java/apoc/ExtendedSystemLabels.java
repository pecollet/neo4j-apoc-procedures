package apoc;

import org.neo4j.graphdb.Label;

public enum ExtendedSystemLabels  implements Label
{
    ApocCypherProcedures,
    ApocCypherProceduresMeta,
    ApocMaterializedProcedures,
    ApocMaterializedProceduresMeta,
    Procedure,
    Function,
    ApocUuid,
    ApocUuidMeta,
    DataVirtualizationCatalog,
    VectorDb
}
