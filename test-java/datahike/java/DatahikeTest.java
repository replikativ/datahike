package datahike.java;

import clojure.java.api.Clojure;
import clojure.lang.PersistentHashSet;
import clojure.lang.APersistentMap;
import clojure.lang.APersistentVector;
import clojure.lang.PersistentVector;
import org.junit.Test;

import java.util.*;
import java.util.stream.Stream;

import static datahike.java.Datahike.deref;
import static datahike.java.Util.*;
import static org.junit.Assert.*;

import org.junit.runner.JUnitCore;
import org.junit.runner.Result;
import org.junit.runner.notification.Failure;



public class DatahikeTest {

    private Object schema = Clojure.read(" [{:db/ident :name\n" +
            "                 :db/valueType :db.type/string\n" +
            "                 :db/unique :db.unique/identity\n" +
            "                 :db/index true\n" +
            "                 :db/cardinality :db.cardinality/one}\n" +
            "                {:db/ident :age\n" +
            "                 :db/valueType :db.type/long\n" +
            "                 :db/cardinality :db.cardinality/one}]");

    private APersistentMap config() {
        UUID connId = UUID.randomUUID();
        return map(kwd(":store"), map(kwd(":backend"), kwd(":memory"),
                                      kwd(":id"), connId),
                   kwd(":initial-tx"), this.schema);
    }

    private Date firstDate;
    private String query;

    private Object transactOnce() {
        APersistentMap config = config();
        Datahike.createDatabase(config);

        Object conn = Datahike.connect(config);
        query = "[:find ?n ?a :where [?e :name ?n] [?e :age ?a]]";

        Datahike.transact(conn, vec(
                map(kwd(":name"), "Alice", kwd(":age"), 25L),
                map(kwd(":name"), "Bob", kwd(":age"), 30L)));
        return conn;
    }

    @org.junit.Test
    public void databaseExists() {
        APersistentMap config = config();
        Datahike.createDatabase(config);
        assertTrue(Datahike.databaseExists(config));
        APersistentMap configNotExisting = (APersistentMap)ednFromString("{:store {:backend :memory :id #uuid \"00000000-0000-0000-0000-000000000000\"}}");
        assertFalse(Datahike.databaseExists(configNotExisting));
    }

    @org.junit.Test
    public void queryWithDBAndInput() {
        Object conn = transactOnce();
        query = "[:find ?n ?a :in $ [?n] :where [?e :name ?n] [?e :age ?a]]";
        Set<APersistentVector> res = (Set<APersistentVector>)Datahike.q(query, deref(conn), Clojure.read("[\"Alice\"]"));
        Object[] names = res.stream().map(vec -> vec.get(0)).toArray();
        assertTrue(names[0].equals("Alice"));
    }

    @org.junit.Test
    public void queryWithJavaArrayInput() {
        Object conn = transactOnce();
        query = "[:find ?n ?a :in $ [?n] :where [?e :name ?n] [?e :age ?a]]";
        Set<APersistentVector> res = (Set<APersistentVector>)Datahike.q(query, deref(conn), new String[] {"Alice"});
        Object[] names = res.stream().map(vec -> vec.get(0)).toArray();
        assertTrue(names[0].equals("Alice"));
    }

    @org.junit.Test
    public void queryWithLocalInputDB() {
        Object input = Clojure.read("[[1 :name 'Ivan'] [1 :age  19] [1 :aka  \"dragon_killer_94\"] [1 :aka  '-=autobot=-']]");
        Set res = (Set)Datahike.q("[:find  ?n ?a :where [?e :aka \"dragon_killer_94\"] [?e :name ?n] [?e :age  ?a]]", input);
        assertTrue(res.size() == 1);
    }

    @org.junit.Test
    public void queryWithDB() {
        APersistentMap config = config();
        Datahike.createDatabase(config);
        Object conn = Datahike.connect(config);

        // Transacting new schema
        Datahike.transact(conn, vec(map(kwd(":db/ident"), kwd(":name"),
                kwd(":db/valueType"), kwd(":db.type/string"),
                kwd(":db/cardinality"), kwd(":db.cardinality/one"))));

        // Transacting with schema presence
        Datahike.transact(conn, vec(map(kwd(":name"), "Alice")));

        Object deref = Datahike.deref(conn);

        Set res = (Set<APersistentVector>)Datahike.q("[:find ?e :where [?e :name]]", deref);
        assertTrue(res.size() == 1);

        res = (Set<APersistentVector>)Datahike.q("[:find ?v :where [_ :name ?v]]", deref);
        assertEquals(PersistentHashSet.create(Arrays.asList(PersistentVector.create("Alice"))), res);
    }

    @org.junit.Test
    public void history() {
        Object conn = transactOnce();

        Set<APersistentVector> res = (Set<APersistentVector>)Datahike.q((String) query, Datahike.history(deref(conn)));
        Object[] names = res.stream().map(pv -> pv.get(0)).toArray();
        assertArrayEquals(new String[] {"Alice", "Bob"}, names);
    }

    @Test
    public void asOfAndSince() {
        Object conn = transactOnce();

        // Make sure transaction has older timestamp than firstDate
        try {
            Thread.sleep(10);
        } catch (InterruptedException e) {
        }

        firstDate = new Date();
        Datahike.transact(conn, vec(map(
                kwd(":db/id"), vec(kwd(":name"), "Alice"),
                kwd(":age"), 30L)));

        Set res = (Set<APersistentVector>)Datahike.q(query, Datahike.asOf(deref(conn), firstDate));
        assertEquals(2, res.size());

        res = (Set<APersistentVector>)Datahike.q(query, Datahike.since(deref(conn), firstDate));
        // 0, because :name was transacted before the first date
        assertEquals(0, res.size());
    }

    @Test
    public void pullAndPullMany() {
        Object conn = transactOnce();

        Datahike.transact(conn, vec(map(kwd(":db/id"), 17592186045010L,
                                        kwd(":name"), "Joe",
                                        kwd(":age"), 50L)));
        Map res = Datahike.pull(deref(conn), "[*]", 17592186045010L);
        assertEquals("Joe", res.get(kwd(":name")));

        Datahike.transact(conn, vec(map(kwd(":db/id"), 17592186045020L,
                kwd(":name"), "Jane",
                kwd(":age"), 25L)));
        List list = Datahike.pullMany(deref(conn), "[*]", vec(17592186045010L, 17592186045020L));
        assertEquals(2, list.size());
    }

    @Test
    public void release() {
        APersistentMap config = config();
        Datahike.createDatabase(config);
        Object conn = Datahike.connect(config);
        Datahike.release(conn);
    }

    @Test
    public void seekDatoms() {
        APersistentMap config = config();
        Datahike.createDatabase(config);
        Object conn = Datahike.connect(config);

        Datahike.transact(conn, (APersistentVector)Clojure.read("[{:db/id 17592186045010 :name \"Petr\" :age 44} {:db/id 17592186045020 :name \"Ivan\" :age 25} {:db/id 17592186045030 :name \"Sergey\" :age 11}]"));

        // Test seekdatoms convenience method (component-based)
        Object db = deref(conn);
        Iterable<?> datomsResult = Datahike.seekdatoms(db, kwd(":eavt"), 17592186045010L);
        assertNotNull(datomsResult);

        // Just verify the API works - detailed datom testing is covered elsewhere
        boolean foundDatoms = false;
        for (Object item : datomsResult) {
            foundDatoms = true;
            break; // At least one datom found
        }
        assertTrue(foundDatoms);
    }

    @Test
    public void tempId() {
        Object id = Datahike.tempid(kwd(":db.part/user"));
        assertTrue(((Number)id).longValue() < 0);
        id = Datahike.tempid(kwd(":db.part/user"), -10000);
        assertEquals(-10000L, ((Number)id).longValue());
    }

    @Test
    public void entity() {
        Object conn = transactOnce();
        Datahike.transact(conn, vec(map(kwd(":db/id"), 17592186045010L,
                kwd(":name"), "Joe",
                kwd(":age"), 50L)));

        IEntity entity = (IEntity) Datahike.entity(deref(conn), 17592186045010L);
        Object res = entity.valAt(kwd(":name"));
        assertEquals("Joe", res);
    }

    @Test
    public void entityDb() {
        Object conn = transactOnce();
        Datahike.transact(conn, vec(map(kwd(":db/id"), 17592186045010L,
                kwd(":name"), "Joe",
                kwd(":age"), 50L)));
        IEntity entity = (IEntity) Datahike.entity(deref(conn), 17592186045010L);

        Object db = Datahike.entityDb(entity);
        assertNotNull(db);
    }

    @Test
    public void filterAndIsFiltered() {
        APersistentMap config = config();
        Datahike.createDatabase(config);
        Object conn = Datahike.connect(config);
        assertFalse(Datahike.isFiltered(deref(conn)));

        Datahike.transact(conn, (APersistentVector)Clojure.read("[{:db/id 17592186045010 :name \"Petr\" :age 44} {:db/id 17592186045020 :name \"Ivan\" :age 25} {:db/id 17592186045030 :name \"Sergey\" :age 11}]"));
        Object filteredDB = Datahike.filter(deref(conn), Clojure.read("(fn [_ datom] (not= :age (:a datom)))"));
        assertTrue(Datahike.isFiltered(filteredDB));
    }

    @Test
    public void dbWith() {
        APersistentMap config = config();
        Datahike.createDatabase(config);
        Object conn = Datahike.connect(config);
        APersistentVector txData = (APersistentVector)Clojure.read("[{:db/id 17592186045010 :name \"Petr\" :age 44} {:db/id 17592186045020 :name \"Ivan\" :age 25} {:db/id 17592186045030 :name \"Sergey\" :age 11}]");
        Object dbAfter = Datahike.dbWith(deref(conn), txData);
        query = "[:find ?a :in $ :where [?e :age ?a]]";
        Set res = (Set)Datahike.q(query, dbAfter);
        assertTrue(res.size() == 3);
    }

    /* TODO: This requires a durable backend */
    // @Test
    // public void gcStorage() {
    //     APersistentMap config = config();
    //     Datahike.createDatabase(config);
    //     Object conn = Datahike.connect(config);
    //     Set<UUID> res = (Set<UUID>)deref(Datahike.gcStorage(conn));
    //     assertTrue(res.size() == 0);
    // }

    @Test
    public void databaseBuilderMemoryWithUUID() {
        UUID id = UUID.randomUUID();
        Map<String, Object> config = Database.memory(id)
            .keepHistory(true)
            .build();

        assertNotNull(config);
        assertTrue(config.containsKey("store"));

        @SuppressWarnings("unchecked")
        Map<String, Object> store = (Map<String, Object>) config.get("store");
        assertEquals(":memory", store.get("backend"));
        assertEquals(id, store.get("id"));
        assertEquals(true, config.get("keep-history?"));
    }

    @Test
    public void databaseBuilderMemoryWithString() {
        UUID id = UUID.randomUUID();
        String idString = id.toString();

        Map<String, Object> config = Database.memory(idString)
            .schemaFlexibility(SchemaFlexibility.READ)
            .build();

        @SuppressWarnings("unchecked")
        Map<String, Object> store = (Map<String, Object>) config.get("store");
        assertEquals(id, store.get("id"));
        assertEquals(":read", config.get("schema-flexibility"));
    }

    @Test
    public void databaseBuilderFile() {
        Map<String, Object> config = Database.file("/tmp/test-db")
            .keepHistory(false)
            .name("test-database")
            .build();

        @SuppressWarnings("unchecked")
        Map<String, Object> store = (Map<String, Object>) config.get("store");
        assertEquals(":file", store.get("backend"));
        assertEquals("/tmp/test-db", store.get("path"));
        assertEquals(false, config.get("keep-history?"));
        assertEquals("test-database", config.get("name"));
    }

    @Test
    public void databaseBuilderWithInitialTx() {
        Object schema = vec(
            map(kwd(":db/ident"), kwd(":test/attr"),
                kwd(":db/valueType"), kwd(":db.type/string"),
                kwd(":db/cardinality"), kwd(":db.cardinality/one"))
        );

        Map<String, Object> config = Database.memory(UUID.randomUUID())
            .initialTx(schema)
            .build();

        assertNotNull(config.get("initial-tx"));
    }

    @Test
    public void databaseBuilderCustomOption() {
        Map<String, Object> config = Database.memory(UUID.randomUUID())
            .option("temporal-index", true)
            .option("search-cache-size", 1000)
            .build();

        assertEquals(true, config.get("temporal-index"));
        assertEquals(1000, config.get("search-cache-size"));
    }

    @Test
    public void databaseBuilderIntegration() {
        // Test that the builder output works with actual Datahike API
        Map<String, Object> config = Database.memory(UUID.randomUUID())
            .schemaFlexibility(SchemaFlexibility.READ)
            .keepHistory(true)
            .build();

        Datahike.createDatabase(config);
        assertTrue(Datahike.databaseExists(config));

        Object conn = Datahike.connect(config);
        assertNotNull(conn);

        // Transact and query to verify the database works
        Datahike.transact(conn, vec(map(kwd(":name"), "Test")));
        Object result = Datahike.q("[:find ?n :where [?e :name ?n]]", deref(conn));
        assertNotNull(result);

        Datahike.deleteDatabase(config);
        assertFalse(Datahike.databaseExists(config));
    }

    /**
     * The arg-map form, as a plain java.util.Map.
     *
     * `transact` accepts either a transaction vector or `{:tx-data ...}`. In
     * Java those are two overloads — `transact(Object, List)` and
     * `transact(Object, Object)` — generated from one `[:or ...]` parameter.
     *
     * The `List` one marshals through `Util.normalizeCollections` because of
     * its TYPE. The `Object` one has to be told to, and until it was, this
     * exact call compiled and then died with "Bad argument to transact,
     * expected map, vector or sequence" — because a java.util.HashMap is not a
     * Clojure map and its keys were Strings rather than keywords.
     *
     * A plain HashMap with String keys is deliberate: it is what a Java caller
     * writes, and it is the case that failed.
     */
    @org.junit.Test
    public void transactAcceptsAJavaArgMap() {
        Object conn = transactOnce();

        Map<String, Object> argMap = new HashMap<>();
        List<Object> txData = new ArrayList<>();
        Map<String, Object> entity = new HashMap<>();
        entity.put(":name", "Charlie");
        entity.put(":age", 35L);
        txData.add(entity);
        argMap.put("tx-data", txData);
        argMap.put("tx-meta", new HashMap<String, Object>());

        Datahike.transact(conn, argMap);

        Object res = Datahike.q(
            "[:find ?a :in $ ?n :where [?e :name ?n] [?e :age ?a]]",
            deref(conn), "Charlie");
        assertEquals(PersistentHashSet.create(
                         Arrays.asList(PersistentVector.create(35L))),
                     res);

        // dbWith is the same [:or ...] parameter on an immutable db value, so
        // it must marshal identically rather than by coincidence.
        Map<String, Object> argMap2 = new HashMap<>();
        List<Object> txData2 = new ArrayList<>();
        Map<String, Object> entity2 = new HashMap<>();
        entity2.put(":name", "Dana");
        entity2.put(":age", 40L);
        txData2.add(entity2);
        argMap2.put("tx-data", txData2);

        Object newDb = Datahike.dbWith(deref(conn), argMap2);
        Object res2 = Datahike.q(
            "[:find ?a :in $ ?n :where [?e :name ?n] [?e :age ?a]]",
            newDb, "Dana");
        assertEquals(PersistentHashSet.create(
                         Arrays.asList(PersistentVector.create(40L))),
                     res2);
    }

    /**
     * Called by Datahike's Clojure tests and runs the above Junit tests.
     */
    public static boolean run() {
        Result result = JUnitCore.runClasses(DatahikeTest.class);

        System.out.println("\n");
        List<Failure> failures = result.getFailures();
        for (Failure failure : failures) {
            System.out.println("Junit Failure: " + failure.toString());
        }
        System.out.println("Java Bindings test failure count: " + failures.size());

        return result.wasSuccessful();
    }
}
