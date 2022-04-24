package tick;
import java.util.*;
import java.time.Duration;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;

public class Worker {
    public static void main(String[] args)throws Exception{
        var ds=new org.postgresql.ds.PGSimpleDataSource();
        ds.setServerNames(new String[]{"127.0.0.1"});
        ds.setPortNumbers(new int[]{Integer.parseInt(args[0])});
        ds.setDatabaseName("postgres");ds.setUser("postgres");
        var ticks=new Ticks(ds){
            @Override void beforeCommit(){if(args[3].equals("before"))Runtime.getRuntime().halt(71);}
        };
        try(var reader=new KafkaConsumer<String,String>(Map.of("bootstrap.servers",args[1],"enable.auto.commit",false),
                new StringDeserializer(),new StringDeserializer())){
            var tp=new TopicPartition(Pipe.TOPIC,0);
            reader.assign(List.of(tp));reader.seek(tp,Long.parseLong(args[2]));
            for(int n=0;n<20;n++)for(var record:reader.poll(Duration.ofSeconds(1))){
                if(record.offset()!=Long.parseLong(args[2]))continue;
                ticks.receive(1,record.value(),record.offset());
                if(args[3].equals("after"))Runtime.getRuntime().halt(72);
                return;
            }
            throw new AssertionError("No tick");
        }
    }
}
