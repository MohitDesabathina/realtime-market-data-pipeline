package tick;

import java.util.*;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.Future;
import java.util.concurrent.TimeoutException;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.*;

final class Pipe implements AutoCloseable {
    static final String TOPIC="ticks.v1";
    final EmbeddedKafkaKraftBroker broker;
    final KafkaProducer<String,String> producer;
    final KafkaConsumer<String,String> reader;
    final int partitions;
    static int route(long sequence,int partitions){
        return (int)((sequence-1)%partitions);
    }
    Pipe(){
        this(Integer.parseInt(System.getenv().getOrDefault("TICK_PARTITIONS","1")));
    }
    Pipe(int partitions){
        if(partitions<1||partitions>16)throw new IllegalArgumentException("TICK_PARTITIONS must be 1 to 16");
        this.partitions=partitions;
        String servers=System.getenv("TICK_KAFKA");
        if(servers==null||Boolean.getBoolean("tick.probe")){
            broker=new EmbeddedKafkaKraftBroker(1,partitions,TOPIC);
            broker.afterPropertiesSet();
            servers=broker.getBrokersAsString();
        }else{
            if(!servers.matches("127[.]0[.]0[.]1:[0-9]{1,5}"))throw new IllegalArgumentException();
            broker=null;
        }
        producer=new KafkaProducer<>(Map.of("bootstrap.servers",servers,"acks","all","max.block.ms",5000,"enable.idempotence",true),
            new StringSerializer(),new StringSerializer());
        reader=new KafkaConsumer<>(Map.of("bootstrap.servers",servers,"enable.auto.commit",false),
            new StringDeserializer(),new StringDeserializer());

    }
    // pending() returns the first 100 uncommitted spool rows in id order.
    // Failures may republish a suffix. Only receive() advances durable progress.
    synchronized int pump(Ticks store) throws Exception {
        var rows = store.pending();
        if (rows.isEmpty()) return 0;

        var sends = new ArrayList<Future<RecordMetadata>>(rows.size());
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        int[] lanes=new int[rows.size()];
        for (int i=0;i<rows.size();i++) {
            var item=rows.get(i);
            if (System.nanoTime() - deadline >= 0) throw new TimeoutException("Broker publish timeout");
            String raw = item.payload();
            lanes[i]=route(Ticks.Tick.parse(raw).seq(),partitions);
            sends.add(producer.send(new ProducerRecord<>(TOPIC, lanes[i], raw, raw)));
        }

        // Allow Kafka to coalesce writes. Fence the batch on all producer acknowledgements.
        long[] offsets = new long[rows.size()];
        var waiting=new LinkedHashMap<TopicPartition,ArrayDeque<Integer>>();
        long[] previous=new long[partitions];
        Arrays.fill(previous,-1);
        for (int i = 0; i < sends.size(); i++) {
            var ack = sends.get(i).get(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
            if (!TOPIC.equals(ack.topic()) || ack.partition() != lanes[i] || ack.offset() <= previous[lanes[i]])
                throw new IllegalStateException("Unexpected broker acknowledgement");
            offsets[i] = previous[lanes[i]] = ack.offset();
            var partition=new TopicPartition(TOPIC,lanes[i]);
            waiting.computeIfAbsent(partition,k->new ArrayDeque<>()).add(i);
        }

        reader.assign(waiting.keySet());
        waiting.forEach((partition,queue)->reader.seek(partition,offsets[queue.getFirst()]));
        // Kafka can return partitions in any order. Commit only a verified spool prefix.
        boolean[] verified=new boolean[rows.size()];
        int next = 0;
        long remaining = TimeUnit.SECONDS.toNanos(5);
        while (next < rows.size()) {
            if (remaining <= 0) throw new TimeoutException("Broker receipt timeout");
            long started = System.nanoTime();
            var batch = reader.poll(Duration.ofNanos(Math.min(remaining, TimeUnit.MILLISECONDS.toNanos(500))));
            remaining -= System.nanoTime() - started;
            for (var record : batch) {
                var queue=waiting.get(new TopicPartition(record.topic(),record.partition()));
                if(queue==null)throw new IllegalStateException("Unexpected broker partition");
                if(queue.isEmpty())continue;
                int index=queue.getFirst();
                if(record.offset()<offsets[index])continue;
                String expected=rows.get(index).payload();
                if(record.offset()!=offsets[index] || !expected.equals(record.key()) ||
                        !expected.equals(record.value()))
                    throw new IllegalStateException("Unexpected broker receipt");
                verified[index]=true;
                queue.removeFirst();
            }
            while(next<rows.size() && verified[next]){
                var item=rows.get(next);
                store.receive(item.id(),item.payload(),lanes[next],offsets[next]);
                next++;
            }
        }
        return next;
    }
    public synchronized void close(){
        try{reader.close();}finally{try{producer.close();}finally{if(broker!=null)broker.destroy();}}
    }
}
