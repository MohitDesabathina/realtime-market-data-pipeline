package tick;

import com.zaxxer.hikari.*;
import java.nio.file.*;
import java.util.*;
import javax.sql.DataSource;
import org.springframework.boot.*;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.http.*;
import org.springframework.scheduling.annotation.*;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;
import io.zonky.test.db.postgres.embedded.EmbeddedPostgres;

@EnableScheduling
@SpringBootApplication

public class Main {
    public static void main(String[] args) throws Exception { var context=SpringApplication.run(Main.class,args);
        if(Boolean.getBoolean("tick.probe")){
            try(context){
                var web=(org.springframework.boot.web.server.context.WebServerApplicationContext)context;
                Path signal=Path.of(".runtime","probe-"+testId()+"-"+ProcessHandle.current().pid());
                Files.writeString(signal,Integer.toString(web.getWebServer().getPort()),StandardOpenOption.CREATE_NEW);
                for(int i=0;i<1200 && !Files.exists(Path.of(signal+".stop"));i++) Thread.sleep(100);
            }
        } }

    static String testId(){
        var id=System.getProperty("tick.testId","");
        if(!id.matches("[0-9a-f]{32}")) throw new IllegalArgumentException();
        return id;
    }
    @Bean(destroyMethod="close") Database database() throws Exception {return new Database();}
    @Bean(destroyMethod="close") HikariDataSource dataSource(Database database) {
        var config=new HikariConfig();
        config.setDataSource(database.source);
        config.setMaximumPoolSize(8);
        config.setConnectionTimeout(3000);
        return new HikariDataSource(config);
    }
    @Bean Ticks ticks(DataSource ds){return new Ticks(ds);}
    @Bean Pipe pipe(){return new Pipe();}
}
@RestController
@RequestMapping("/api")
class Controller {
    final Ticks ticks;
    final Pipe pipe;
    volatile boolean online=true;
    Controller(Ticks ticks,Pipe pipe){this.ticks=ticks;this.pipe=pipe;}
    @Scheduled(fixedDelay=300) void ingest(){
        try{pipe.pump(ticks);online=true;}catch(Exception failure){online=false;}
    }
    record Burst(int count,long seed){}
    @PostMapping(value="/burst",headers="X-Lab=local")
    Object burst(@RequestBody Burst request){ticks.generate(request.count,request.seed);return ticks.state();}
    @PostMapping(value="/replay",headers="X-Lab=local")
    Object replay(){synchronized(pipe){ticks.replay();}return ticks.state();}
    @GetMapping("/reconcile") Object reconcile(){return ticks.reconcile();}
    @GetMapping("/state") Object state(){return Map.of("online",online,"feed",ticks.state());}
    @ExceptionHandler(Ticks.Busy.class) @ResponseStatus(HttpStatus.TOO_MANY_REQUESTS) void busy(){}
    @ExceptionHandler(IllegalArgumentException.class) @ResponseStatus(HttpStatus.BAD_REQUEST) void invalid(){}
}


