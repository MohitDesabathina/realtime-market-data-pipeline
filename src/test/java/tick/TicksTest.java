package tick;

import java.util.*;
import java.util.concurrent.*;
import java.nio.file.*;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;
import org.junit.jupiter.api.*;
import static org.junit.jupiter.api.Assertions.*;

class TicksTest {
    static EmbeddedPostgres pg;
    static com.zaxxer.hikari.HikariDataSource pool;
    static Ticks app;
    @BeforeAll static void init()throws Exception {
        pg=Database.open(Files.createTempDirectory(Path.of("target"),"test"));
        pool=new com.zaxxer.hikari.HikariDataSource();
        pool.setDataSource(pg.getPostgresDatabase());
        pool.setMaximumPoolSize(8);
        app=new Ticks(pool);
    }
    @AfterAll static void end()throws Exception{
        if(pool!=null)pool.close();
        if(pg!=null)pg.close();
    }
    long count(String sql){return app.db.queryForObject(sql,Long.class);}
    @BeforeEach void reset(){
        app.db.execute("TRUNCATE spool,receipt,ticks RESTART IDENTITY;UPDATE feed SET next_seq=1");
    }
    void drain(){
        while(app.lag()>0)for(var p:app.pending())app.receive(p.id(),p.payload(),p.id());
    }
    @Test void routingBoundsAndDuplicateSequence(){
        assertThrows(IllegalArgumentException.class,()->new Pipe(0));
        assertThrows(IllegalArgumentException.class,()->new Pipe(17));
        assertEquals(0,Pipe.route(1,3));
        assertEquals(1,Pipe.route(11,3));
        assertEquals(0,Pipe.route(Long.MAX_VALUE,1));
    }

    @Test @org.junit.jupiter.api.condition.EnabledIfSystemProperty(named="full",matches="true")
    void threePartitionsPreserveSpoolOrderAcrossReplay()throws Exception{
        app.generate(150,22);
        drain();
        var reference=app.state();
        var audit=app.reconcile();
        app.replay();
        try(var pipe=new Pipe(3)){
            assertEquals(100,pipe.pump(app));
            assertTrue(pipe.pump(app)>0);
            assertEquals(0,pipe.pump(app));
            assertEquals(3,count("SELECT count(DISTINCT broker_partition) FROM receipt"));
            assertEquals(0,count("""
                SELECT count(*) FROM receipt JOIN spool USING(id)
                WHERE broker_partition <> (split_part(payload,',',2)::bigint-1)%3
                """));
            assertEquals(reference,app.state());
            assertEquals(audit,app.reconcile());
        }
    }

    @Test void schema(){
        assertEquals(1,Ticks.Tick.parse("1,1,22,94").size());
        assertEquals(3,Ticks.Tick.parse("2,1,22,94,3").size());
        for(String bad:List.of("3,1,1,1,1","2,7","1,1,2,3,4","1,0,1,1","2,1,2,3,0"))
            assertThrows(IllegalArgumentException.class,()->Ticks.Tick.parse(bad));
    }
    @Test void outOfOrder(){
        app.generate(34,8);drain();
        assertEquals(32,count("select count(*) from ticks"));
        assertEquals(2,count("select count(*) from ticks where late"));
        assertEquals(3,count("select count(*) from receipt")-32);
        assertEquals(count("select price from ticks where seq=13"),count("select opening from bars where minute=0"));
        var state=app.state();app.replay();drain();assertEquals(state,app.state());
    }
    @Test void pressure(){
        app.generate(2000,4);
        assertThrows(Ticks.Busy.class,()->app.generate(2000,1));
        assertEquals(2001,count("SELECT next_seq FROM feed"));
        assertThrows(Ticks.Busy.class,app::replay);
        assertThrows(IllegalArgumentException.class,()->app.receive(1,"1,1,0,4",0));
        assertEquals(0,count("select count(*) from ticks"));
    }
    @Test void conflictingSequence(){
        app.db.execute("INSERT INTO spool(payload) VALUES('1,1,1,1'),('1,1,1,2')");
        app.receive(1,"1,1,1,1",8);
        assertThrows(IllegalStateException.class,()->app.receive(2,"1,1,1,2",9));
        assertEquals(1,app.lag());
    }
    int worker(Pipe pipe,long offset,String phase)throws Exception{
        var child=new ProcessBuilder(Path.of(System.getProperty("java.home"),"bin","java").toString(),
            "-Djava.io.tmpdir="+Path.of(".runtime").toAbsolutePath(),"-cp",
            System.getProperty("surefire.test.class.path",System.getProperty("java.class.path")),
            Worker.class.getName(),String.valueOf(pg.getPort()),pipe.broker.getBrokersAsString(),
            String.valueOf(offset),phase).redirectErrorStream(true).redirectOutput(Path.of("target",phase+".log").toFile()).start();
        assertTrue(child.waitFor(75,TimeUnit.SECONDS));return child.exitValue();
    }
    @Test @org.junit.jupiter.api.condition.EnabledIfSystemProperty(named="full",matches="true")
    void crash()throws Exception{
        try(var pipe=new Pipe()){
            String msg="2,1,1000,123,11";
            app.db.update("insert into spool(payload) values(?)",msg);
            var record=new org.apache.kafka.clients.producer.ProducerRecord<String,String>(Pipe.TOPIC,0,"k",msg);
            long offset=pipe.producer.send(record).get().offset();
            assertEquals(71,worker(pipe,offset,"before"));assertEquals(1,app.lag());
            assertEquals(0,count("select count(*) from ticks"));
            assertEquals(72,worker(pipe,offset,"after"));assertEquals(0,app.lag());
            assertEquals(0,worker(pipe,offset,"redeliver"));
            assertEquals(1,count("select count(*) from receipt"));
            assertEquals(11,count("select volume from bars"));
        }
    }
    @Test @org.junit.jupiter.api.condition.EnabledIfSystemProperty(named="full",matches="true")
    void load()throws Exception{
        app.generate(1500,123);
        var rows=new ArrayList<String>();rows.add("elapsed_ns");
        while(app.lag()>0)for(var p:app.pending()){
            long t=System.nanoTime();app.receive(p.id(),p.payload(),p.id());
            if(p.id()>1000&&p.id()<=1500)rows.add(Long.toString(System.nanoTime()-t));
        }
        assertEquals(501,rows.size());
        assertEquals(1412,count("SELECT count(*) FROM ticks"));
        Files.write(Path.of("target","hot.csv"),rows);
    }

    @Test void trailingGapRequiresDrainAndSurvivesReplay() {
        app.generate(34, 8);
        assertEquals("PENDING", app.reconcile().status());
        assertEquals(0, ((Ticks.Quality)app.state().get("quality")).horizon());
        drain();
        var before = app.state();
        assertEquals(List.of(17L,34L), before.get("missing"));
        assertEquals(List.of(new Ticks.Gap(17,17), new Ticks.Gap(34,34)), before.get("ranges"));
        var q = (Ticks.Quality) before.get("quality");
        assertEquals(34, q.horizon());
        assertEquals(33, q.receivedThrough());
        assertEquals(3200.0/34, q.coveragePct(), 1e-9);
        assertEquals(6.25, q.latePct(), 1e-9);
        assertEquals(60_000, q.maxDelayMs());
        var first = app.reconcile();
        assertEquals("MATCH", first.status());
        assertEquals(32, first.ticks());
        assertEquals(3, first.bars());
        app.replay();
        drain();
        assertEquals(first, app.reconcile());
        assertEquals(before, app.state());
    }

    @Test void boundedSparseRangeAndWeightedPrice() {
        app.db.execute("INSERT INTO spool(payload) VALUES('1,1,200,100'),('2,1000000000000,200,200,3')");
        drain();
        var state = app.state();
        assertEquals(List.of(new Ticks.Gap(2,999999999999L)), state.get("ranges"));
        assertEquals(20, ((List<?>)state.get("missing")).size());
        var q = (Ticks.Quality) state.get("quality");
        assertEquals(175.0, q.vwapCents(), 1e-9);
        assertEquals(100, count("select opening from bars"));
        assertEquals(200, count("select closing from bars"));
        assertEquals("MATCH", app.reconcile().status());
        assertEquals(4, app.reconcile().volume());
    }

    @Test void detectsDriftAndRepairsViaReplay() {
        app.generate(50, 22);
        drain();
        var original = app.reconcile();
        app.db.execute("UPDATE ticks SET price=1,late=true WHERE seq=1; DELETE FROM receipt WHERE id=2");
        var audit = app.reconcile();
        assertEquals("MISMATCH", audit.status());
        assertTrue(audit.mismatches().contains("Missing or invalid receipt at spool 2"));
        assertTrue(audit.mismatches().contains("Tick mismatch at sequence 1"));
        assertTrue(audit.mismatches().contains("Bar mismatch at minute 0"));
        assertEquals(1, count("select price from ticks where seq=1"));
        app.replay();
        drain();
        assertEquals(original, app.reconcile());
    }

    @Test void cacheTracksArrivalsAndZeroEmissionBurst() {
        var empty = (Ticks.Quality) app.state().get("quality");
        assertNull(empty.vwapCents());
        assertNull(empty.coveragePct());
        app.generate(16, 42);
        drain();
        var original = app.state();
        assertSame(original, app.state());
        app.generate(1, 42);
        assertEquals(List.of(17L), app.state().get("missing"));
    }

    @Test void duplicateDeliveriesKeepSeparateReceiptsButOneTrade() {
        String tick = "2,1,1000,250,7";
        app.db.update("INSERT INTO spool(payload) VALUES (?), (?)", tick, tick);
        app.receive(1, tick, 80);
        app.receive(1, tick, 81);
        assertEquals(80, count("SELECT broker_pos FROM receipt WHERE id=1"));
        assertEquals(1, app.lag());
        app.receive(2, tick, 82);
        assertEquals(82, count("SELECT broker_pos FROM receipt WHERE id=2"));
        assertEquals(2, count("SELECT count(*) FROM receipt"));
        assertEquals(7, count("SELECT volume FROM bars WHERE minute=0"));

        app.replay();
        drain();
        assertEquals(2, count("SELECT count(*) FROM receipt"));
        assertEquals(1, count("SELECT trades FROM bars WHERE minute=0"));
        assertEquals(7, count("SELECT volume FROM bars WHERE minute=0"));
    }
}
