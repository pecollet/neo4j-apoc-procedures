package apoc.materialized;

import apoc.custom.CypherProceduresHandler;
import apoc.util.TestUtil;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.neo4j.configuration.GraphDatabaseSettings;
import org.neo4j.dbms.api.DatabaseManagementService;
import org.neo4j.graphdb.GraphDatabaseService;
import org.neo4j.graphdb.QueryExecutionException;

import java.io.IOException;
import java.time.ZonedDateTime;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static apoc.util.DbmsTestUtil.getDbBuilderWithApocConfigs;
import static apoc.util.SystemDbTestUtil.PROCEDURE_DEFAULT_REFRESH;
import static apoc.util.SystemDbTestUtil.TIMEOUT;
import static apoc.util.TestUtil.testCall;
import static apoc.util.TestUtil.testCallEmpty;
import static apoc.util.TestUtil.testCallEventually;
import static apoc.util.TestUtil.testResult;
import static apoc.util.TestUtil.waitDbsAvailable;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.neo4j.test.assertion.Assert.assertEventually;

public class MaterializedProceduresTest {
    private static final Map<String, Object> DEFAULT_CONFIG = Map.of(
            CypherProceduresHandler.CUSTOM_PROCEDURES_REFRESH,
            PROCEDURE_DEFAULT_REFRESH,
            MaterializedProceduresUtil.MATERIALIZED_CACHE_MAX_SIZE,
            "1m");

    @Rule
    public TemporaryFolder storeDir = new TemporaryFolder();

    private DatabaseManagementService dbms;
    private GraphDatabaseService db;
    private GraphDatabaseService sysDb;

    @Before
    public void setUp() throws Exception {
        startDb(DEFAULT_CONFIG);
    }

    @After
    public void tearDown() {
        if (dbms != null) {
            sysDb.executeTransactionally("CALL apoc.materialized.dropAll(null)");
            sysDb.executeTransactionally("CALL apoc.materialized.dropAll('neo4j')");
            dbms.shutdown();
        }
    }

    @Test
    public void shouldCacheProcedureResultsUntilRefresh() {
        db.executeTransactionally("CREATE (:Person {name: 'Alice'})");
        sysDb.executeTransactionally(
                "CALL apoc.materialized.installProcedure('people() :: (name::STRING)', 'MATCH (p:Person) RETURN p.name AS name')");

        testCallEventually(db, "CALL materialized.people()", row -> assertEquals("Alice", row.get("name")), TIMEOUT);
        db.executeTransactionally("CREATE (:Person {name: 'Bob'})");

        testCall(db, "CALL materialized.people() YIELD name RETURN collect(name) AS names", row -> assertEquals(1, ((java.util.List) row.get("names")).size()));

        testCall(db, "CALL apoc.materialized.refresh('people')", row -> assertEquals(1L, row.get("entries")));
        testCall(db, "CALL materialized.people() YIELD name RETURN collect(name) AS names", row -> assertEquals(2, ((java.util.List) row.get("names")).size()));
    }

    @Test
    public void shouldCacheResultsByParameters() {
        db.executeTransactionally("CREATE (:Person {name: 'Alice'}), (:Person {name: 'Bob'})");
        sysDb.executeTransactionally(
                "CALL apoc.materialized.installProcedure('peopleByPrefix(prefix::STRING) :: (name::STRING)', "
                        + "'MATCH (p:Person) WHERE p.name STARTS WITH $prefix RETURN p.name AS name')");

        testCallEventually(db, "CALL materialized.peopleByPrefix('A')", row -> assertEquals("Alice", row.get("name")), TIMEOUT);
        testCall(db, "CALL materialized.peopleByPrefix('B')", row -> assertEquals("Bob", row.get("name")));
        db.executeTransactionally("CREATE (:Person {name: 'Ann'})");

        testCall(db, "CALL materialized.peopleByPrefix('A') YIELD name RETURN collect(name) AS names", row -> assertEquals(1, ((java.util.List) row.get("names")).size()));
        testCall(db, "CALL apoc.materialized.clear('peopleByPrefix')", row -> assertEquals(0L, row.get("entries")));
        testCall(db, "CALL materialized.peopleByPrefix('A') YIELD name RETURN collect(name) AS names", row -> assertEquals(2, ((java.util.List) row.get("names")).size()));
    }

    @Test
    public void shouldExpireCacheEntriesAfterTtl() throws Exception {
        db.executeTransactionally("CREATE (:Person {name: 'Alice'})");
        sysDb.executeTransactionally(
                "CALL apoc.materialized.installProcedure('people() :: (name::STRING)', "
                        + "'MATCH (p:Person) RETURN p.name AS name ORDER BY name', "
                        + "'neo4j', {ttlMillis: 50})");

        testCallEventually(db, "CALL materialized.people()", row -> assertEquals("Alice", row.get("name")), TIMEOUT);
        db.executeTransactionally("CREATE (:Person {name: 'Bob'})");
        testCall(
                db,
                "CALL materialized.people() YIELD name RETURN collect(name) AS names",
                row -> assertEquals(List.of("Alice"), row.get("names")));

        Thread.sleep(100);
        testCall(
                db,
                "CALL materialized.people() YIELD name RETURN collect(name) AS names",
                row -> assertEquals(List.of("Alice", "Bob"), row.get("names")));
    }

    @Test
    public void shouldExposeMaterializedCacheStats() {
        db.executeTransactionally("CREATE (:Person {name: 'Alice'})");
        sysDb.executeTransactionally(
                "CALL apoc.materialized.installProcedure('people() :: (name::STRING)', "
                        + "'MATCH (p:Person) RETURN p.name AS name', "
                        + "'neo4j', {ttlMillis: 5000})");

        testCallEventually(db, "CALL materialized.people()", row -> assertEquals("Alice", row.get("name")), TIMEOUT);
        testCall(db, "CALL materialized.people()", row -> assertEquals("Alice", row.get("name")));

        testCall(db, "CALL apoc.materialized.stats('people')", row -> {
            assertEquals("people", row.get("name"));
            assertEquals(1L, row.get("entries"));
            assertTrue((Long) row.get("estimatedBytes") > 0L);
            assertTrue((Long) row.get("maxBytes") > 0L);
            assertEquals(1L, row.get("hitCount"));
            assertEquals(1L, row.get("missCount"));
            assertEquals(0L, row.get("evictionCount"));
            assertEquals(5000L, row.get("ttlMillis"));

            ZonedDateTime lastMaterializedAt = (ZonedDateTime) row.get("lastMaterializedAt");
            ZonedDateTime expiresAt = (ZonedDateTime) row.get("expiresAt");
            assertNotNull(lastMaterializedAt);
            assertNotNull(expiresAt);
            assertFalse(expiresAt.isBefore(lastMaterializedAt));
        });
    }

    @Test
    public void shouldClearAllMaterializedEntriesForCurrentDatabase() {
        db.executeTransactionally("CREATE (:Person {name: 'Alice'}), (:Person {name: 'Bob'})");
        sysDb.executeTransactionally(
                "CALL apoc.materialized.installProcedure('peopleByPrefix(prefix::STRING) :: (name::STRING)', "
                        + "'MATCH (p:Person) WHERE p.name STARTS WITH $prefix RETURN p.name AS name')");

        testCallEventually(db, "CALL materialized.peopleByPrefix('A')", row -> assertEquals("Alice", row.get("name")), TIMEOUT);
        testCall(db, "CALL materialized.peopleByPrefix('B')", row -> assertEquals("Bob", row.get("name")));

        testCall(db, "CALL apoc.materialized.clear()", row -> {
            assertNull(row.get("name"));
            assertEquals(0L, row.get("entries"));
            assertEquals(0L, row.get("estimatedBytes"));
        });
    }

    @Test
    public void shouldShowMaterializedProcedureMetadata() {
        sysDb.executeTransactionally(
                "CALL apoc.materialized.installProcedure('answer() :: (answer::LONG)', 'RETURN 42 AS answer', 'neo4j', {ttlMillis: 1000}, 'Cached answer')");

        testCallEventually(sysDb, "CALL apoc.materialized.show('neo4j')", row -> {
            assertEquals("answer", row.get("name"));
            assertEquals("Cached answer", row.get("description"));
            assertEquals(1000L, row.get("ttlMillis"));
        }, TIMEOUT);
    }

    @Test
    public void shouldShowEmptyMaterializedProcedureList() {
        testCallEmpty(sysDb, "CALL apoc.materialized.show('neo4j')", Map.of());
    }

    @Test
    public void shouldRegisterProcedureWithDotInNameAndRestoreAfterRestart() throws IOException {
        sysDb.executeTransactionally(
                "CALL apoc.materialized.installProcedure('foo.bar.baz() :: (answer::LONG)', 'RETURN 42 AS answer')");

        testCallEventually(db, "CALL materialized.foo.bar.baz()", row -> assertEquals(42L, row.get("answer")), TIMEOUT);
        testCallEventually(sysDb, "CALL apoc.materialized.show('neo4j')", row -> {
            assertEquals("foo.bar.baz", row.get("name"));
            assertEquals("read", row.get("mode"));
        }, TIMEOUT);

        restartDb();

        testCallEventually(db, "CALL materialized.foo.bar.baz()", row -> assertEquals(42L, row.get("answer")), TIMEOUT);
        testCallEventually(sysDb, "CALL apoc.materialized.show('neo4j')", row -> {
            assertEquals("foo.bar.baz", row.get("name"));
            assertEquals("read", row.get("mode"));
        }, TIMEOUT);
    }

    @Test
    public void shouldRegisterGlobalProcedureWhenDatabaseNameIsNull() {
        sysDb.executeTransactionally(
                "CALL apoc.materialized.installProcedure('globalAnswer() :: (answer::LONG)', 'RETURN 42 AS answer', null)");

        testCallEventually(db, "CALL materialized.globalAnswer()", row -> assertEquals(42L, row.get("answer")), TIMEOUT);
        testCallEventually(sysDb, "CALL apoc.materialized.show(null)", row -> {
            assertEquals("globalAnswer", row.get("name"));
            assertEquals("RETURN 42 AS answer", row.get("statement"));
        }, TIMEOUT);
    }

    @Test
    public void shouldRegisterProcedureWithDefaultParameter() {
        sysDb.executeTransactionally(
                "CALL apoc.materialized.installProcedure('answer(input = 42 :: LONG) :: (answer::LONG)', "
                        + "'RETURN $input AS answer')");

        testCallEventually(db, "CALL materialized.answer()", row -> assertEquals(42L, row.get("answer")), TIMEOUT);
        testCall(db, "CALL materialized.answer(43)", row -> assertEquals(43L, row.get("answer")));
    }

    @Test
    public void shouldRegisterProcedureWithSupportedParameterTypes() {
        sysDb.executeTransactionally(
                "CALL apoc.materialized.installProcedure("
                        + "'echo(int::INTEGER, float::FLOAT, string::STRING, map::MAP, listInt::LIST OF INTEGER, bool::BOOLEAN, date::DATE, datetime::DATETIME, point::POINT) :: (data::LIST OF ANY)', "
                        + "'RETURN [$int, $float, $string, $map, $listInt, $bool, $date, $datetime, $point] AS data')");

        testCallEventually(
                db,
                "CALL materialized.echo(42, 3.14, 'foo', {a: 1}, [1], true, date(), datetime(), point({x:1,y:2}))",
                row -> assertEquals(9, ((List) row.get("data")).size()),
                TIMEOUT);
    }

    @Test
    public void shouldReplaceProcedureDefinition() {
        sysDb.executeTransactionally(
                "CALL apoc.materialized.installProcedure('answer() :: (answer::LONG)', 'RETURN 42 AS answer')");
        testCallEventually(db, "CALL materialized.answer()", row -> assertEquals(42L, row.get("answer")), TIMEOUT);

        sysDb.executeTransactionally(
                "CALL apoc.materialized.installProcedure('answer() :: (answer::LONG)', 'RETURN 43 AS answer')");

        testCallEventually(db, "CALL materialized.answer()", row -> assertEquals(43L, row.get("answer")), TIMEOUT);
        testCallEventually(sysDb, "CALL apoc.materialized.show('neo4j')", row -> assertEquals("RETURN 43 AS answer", row.get("statement")), TIMEOUT);
    }

    @Test
    public void shouldDropMaterializedProcedure() {
        sysDb.executeTransactionally(
                "CALL apoc.materialized.installProcedure('answer() :: (answer::LONG)', 'RETURN 42 AS answer')");
        testCallEventually(db, "CALL materialized.answer()", row -> assertEquals(42L, row.get("answer")), TIMEOUT);

        sysDb.executeTransactionally("CALL apoc.materialized.dropProcedure('answer')");

        assertMaterializedProcedureNotFound("CALL materialized.answer()");
        testCallEmpty(sysDb, "CALL apoc.materialized.show('neo4j')", Map.of());
    }

    @Test
    public void shouldDropAllMaterializedProcedures() {
        sysDb.executeTransactionally(
                "CALL apoc.materialized.installProcedure('answer() :: (answer::LONG)', 'RETURN 42 AS answer')");
        sysDb.executeTransactionally(
                "CALL apoc.materialized.installProcedure('other() :: (answer::LONG)', 'RETURN 43 AS answer')");

        testResult(sysDb, "CALL apoc.materialized.dropAll('neo4j') YIELD name RETURN collect(name) AS names", result -> {
            assertTrue(result.hasNext());
            assertEquals(List.of("answer", "other"), result.next().get("names"));
            assertFalse(result.hasNext());
        });

        assertMaterializedProcedureNotFound("CALL materialized.answer()");
        assertMaterializedProcedureNotFound("CALL materialized.other()");
    }

    @Test
    public void shouldRejectSameProcedureNameAcrossDifferentScopes() {
        sysDb.executeTransactionally(
                "CALL apoc.materialized.installProcedure('answer() :: (answer::LONG)', 'RETURN 42 AS answer', null)");

        try {
            sysDb.executeTransactionally(
                    "CALL apoc.materialized.installProcedure('answer() :: (answer::LONG)', 'RETURN 43 AS answer', 'neo4j')");
            fail("Expected materialized procedure registration conflict");
        } catch (RuntimeException e) {
            assertTrue(e.getMessage().contains("registered globally in all databases"));
        }
    }

    @Test
    public void shouldFailWhenResultExceedsConfiguredCacheSize() throws IOException {
        dbms.shutdown();
        dbms = null;
        startDb(Map.of(
                CypherProceduresHandler.CUSTOM_PROCEDURES_REFRESH, PROCEDURE_DEFAULT_REFRESH,
                MaterializedProceduresUtil.MATERIALIZED_CACHE_MAX_SIZE, "32"));

        sysDb.executeTransactionally(
                "CALL apoc.materialized.installProcedure('tooLarge() :: (value::STRING)', 'RETURN \"this is too large to cache\" AS value')");

        try {
            testCallEventually(db, "CALL materialized.tooLarge()", row -> {}, TIMEOUT);
            fail("Expected materialized result to exceed the configured cache size");
        } catch (RuntimeException e) {
            assertTrue(e.getMessage().contains(MaterializedProceduresUtil.MATERIALIZED_CACHE_MAX_SIZE));
        }
    }

    private void assertMaterializedProcedureNotFound(String call) {
        assertEventually(
                () -> {
                    try {
                        db.executeTransactionally(call, Map.of(), result -> {
                            while (result.hasNext()) {
                                result.next();
                            }
                            return null;
                        });
                        return false;
                    } catch (QueryExecutionException e) {
                        return e.getMessage().contains("There is no procedure with the name");
                    }
                },
                unavailable -> unavailable,
                TIMEOUT,
                TimeUnit.SECONDS);
    }

    private void restartDb() throws IOException {
        dbms.shutdown();
        startDb(DEFAULT_CONFIG);
    }

    private void startDb(Map<String, Object> config) throws IOException {
        dbms = getDbBuilderWithApocConfigs(storeDir, config).build();
        db = dbms.database(GraphDatabaseSettings.DEFAULT_DATABASE_NAME);
        sysDb = dbms.database(GraphDatabaseSettings.SYSTEM_DATABASE_NAME);
        waitDbsAvailable(db, sysDb);
        TestUtil.registerProcedure(db, MaterializedProcedures.class);
    }

}
