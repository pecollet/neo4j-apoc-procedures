package apoc.materialized;

import java.util.Map;

public class MaterializedProcedureConfig {
    public static final long DEFAULT_TTL_MILLIS = 0L;

    public final long ttlMillis;

    public MaterializedProcedureConfig(long ttlMillis) {
        this.ttlMillis = ttlMillis;
    }

    public static MaterializedProcedureConfig from(Map<String, Object> config) {
        if (config == null) {
            return defaults();
        }
        return new MaterializedProcedureConfig(toLong(config.get("ttlMillis"), DEFAULT_TTL_MILLIS));
    }

    public static MaterializedProcedureConfig defaults() {
        return new MaterializedProcedureConfig(DEFAULT_TTL_MILLIS);
    }

    private static long toLong(Object value, long defaultValue) {
        if (value == null) {
            return defaultValue;
        }
        if (value instanceof Number number) {
            return number.longValue();
        }
        return Long.parseLong(value.toString());
    }
}
