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
    final TopicPartition partition=new TopicPartition(TOPIC,0);
    Pipe(){
        String servers=System.getenv("TICK_KAFKA");
        if(servers==null||Boolean.getBoolean("tick.probe")){
            broker=new EmbeddedKafkaKraftBroker(1,1,TOPIC);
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
        reader.assign(List.of(partition));
    }
    // pending() returns the first 100 uncommitted spool rows in id order.
    // Failures may republish a suffix. Only receive() advances durable progress.
    synchronized int pump(Ticks store) throws Exception {
        var rows = store.pending();
        if (rows.isEmpty()) return 0;

        var sends = new ArrayList<Future<RecordMetadata>>(rows.size());
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        for (var item : rows) {
            if (System.nanoTime() - deadline >= 0) throw new TimeoutException("Broker publish timeout");
            String raw = item.payload();
            sends.add(producer.send(new ProducerRecord<>(TOPIC, partition.partition(), raw, raw)));
        }

        // Allow Kafka to coalesce writes. Fence the batch on all producer acknowledgements.
        long[] offsets = new long[rows.size()];
        long previous = -1;
        for (int i = 0; i < sends.size(); i++) {
            var ack = sends.get(i).get(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
            if (!TOPIC.equals(ack.topic()) || ack.partition() != partition.partition() || ack.offset() <= previous)
                throw new IllegalStateException("Unexpected broker acknowledgement");
            offsets[i] = previous = ack.offset();
        }

        reader.seek(partition, offsets[0]);
        int next = 0;
        long remaining = TimeUnit.SECONDS.toNanos(5);
        while (next < rows.size()) {
            if (remaining <= 0) throw new TimeoutException("Broker receipt timeout");
            long started = System.nanoTime();
            var batch = reader.poll(Duration.ofNanos(Math.min(remaining, TimeUnit.MILLISECONDS.toNanos(500))));
            remaining -= System.nanoTime() - started;
            for (var record : batch.records(partition)) {
                // Other publishers can occupy offsets between our acknowledged writes.
                if (record.offset() < offsets[next]) continue;
                var item = rows.get(next);
                if (record.offset() != offsets[next] || !item.payload().equals(record.key())
                        || !item.payload().equals(record.value()))
                    throw new IllegalStateException("Unexpected broker receipt");
                store.receive(item.id(), record.value(), record.offset());
                if (++next == rows.size()) break;
            }
        }
        return next;
    }
    public synchronized void close(){
        try{reader.close();}finally{try{producer.close();}finally{if(broker!=null)broker.destroy();}}
    }
}
