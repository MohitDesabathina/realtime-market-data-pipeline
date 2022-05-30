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
    
    

    

    

    

    
}
