package tick;

import java.util.*;
import javax.sql.DataSource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

class Ticks {
    record Tick(int schema,long seq,long ms,int price,int size){
        Tick{
            if(schema<1||schema>2||seq<1||ms<0||price<=0||size<1||schema==1&&size!=1)
                throw new IllegalArgumentException();
        }
        String wire(){return schema+","+seq+","+ms+","+price+(schema==2?","+size:"");}
        static Tick parse(String raw){
            String[] f=raw.split(",",-1);
            if(f.length<4||f.length>5||(!f[0].equals("1")&& !f[0].equals("2"))||
                f[0].equals("1")!=(f.length==4))throw new IllegalArgumentException();
            return new Tick(Integer.parseInt(f[0]),Long.parseLong(f[1]),Long.parseLong(f[2]),
                Integer.parseInt(f[3]),f.length==5?Integer.parseInt(f[4]):1);
        }
    }
    record Pending(long id,String payload){}
    final JdbcTemplate db;
    final TransactionTemplate tx;
    Ticks(DataSource ds){
        db=new JdbcTemplate(ds);
        tx=new TransactionTemplate(new DataSourceTransactionManager(ds));tx.setTimeout(15);
        db.execute("""
            CREATE TABLE IF NOT EXISTS feed(singleton boolean PRIMARY KEY CHECK(singleton),next_seq bigint NOT NULL);
            INSERT INTO feed VALUES(true,1) ON CONFLICT DO NOTHING;
            CREATE TABLE IF NOT EXISTS spool(id bigserial PRIMARY KEY,payload text NOT NULL,done boolean DEFAULT false);
            CREATE INDEX IF NOT EXISTS todo ON spool(id) WHERE NOT done;
            CREATE TABLE IF NOT EXISTS ticks(seq bigint PRIMARY KEY,ms bigint NOT NULL,price int NOT NULL,
                size int NOT NULL,late boolean NOT NULL,payload text NOT NULL);
            CREATE INDEX IF NOT EXISTS watermark ON ticks(ms);
            CREATE TABLE IF NOT EXISTS receipt(id bigint PRIMARY KEY REFERENCES spool,broker_pos bigint NOT NULL);
            ALTER TABLE receipt ADD COLUMN IF NOT EXISTS broker_partition integer NOT NULL DEFAULT 0;
            CREATE OR REPLACE VIEW bars AS
              SELECT ms/60000 AS minute,(array_agg(price ORDER BY ms,seq))[1] AS opening,
                max(price) AS high,min(price) AS low,(array_agg(price ORDER BY ms DESC,seq DESC))[1] AS closing,
                sum(size) AS volume,count(*) AS trades
              FROM ticks GROUP BY ms/60000;
            """);
    }
    static class Busy extends RuntimeException {}
    void generate(int count,long seed){
        if(count<1||count>2000)throw new IllegalArgumentException();
        tx.executeWithoutResult(s->{
            long start=db.queryForObject("SELECT next_seq FROM feed FOR UPDATE",Long.class);
            if(start > Long.MAX_VALUE / 5000 - count)throw new IllegalArgumentException("Sequence exhausted");
            var rnd=new Random(seed);
            var rows=new ArrayList<Object[]>();
            for(long seq=start;seq<start+count;seq++){
                if(seq%17==0)continue;
                var tick=new Tick(seq%2==0?2:1,seq,Math.max(0,seq*5000-(seq%13==0?65000:0)),
                    10000+rnd.nextInt(201)-100,seq%2==0?1+rnd.nextInt(50):1);
                rows.add(new Object[]{tick.wire()});
                if(seq%11==0)rows.add(new Object[]{tick.wire()});
            }
            if(lag()+rows.size()>4096)throw new Busy();
            db.batchUpdate("INSERT INTO spool(payload) VALUES(?)",rows);
            db.update("UPDATE feed SET next_seq=?",start+count);
        });
    }
    long lag(){return db.queryForObject("SELECT count(*) FROM spool WHERE NOT done",Long.class);}
    List<Pending> pending(){
        return db.query("SELECT id,payload FROM spool WHERE NOT done ORDER BY id LIMIT 100",
            (r,i)->new Pending(r.getLong(1),r.getString(2)));
    }
    void receive(long id,String raw,long offset){
        receive(id,raw,0,offset);
    }
    void receive(long id,String raw,int partition,long offset){
        if(partition<0||offset<0)throw new IllegalArgumentException("Invalid broker position");
        var t=Tick.parse(raw);
        tx.executeWithoutResult(s->{
            String expected=db.queryForObject("SELECT payload FROM spool WHERE id=? FOR UPDATE",String.class,id);
            if(!raw.equals(expected))throw new IllegalArgumentException("Transport mismatch");
            int n=db.update("""
              INSERT INTO ticks VALUES(?,?,?,?,? < coalesce((SELECT max(ms) FROM ticks),0),?)
              ON CONFLICT DO NOTHING
              """,t.seq,t.ms,t.price,t.size,t.ms,raw);
            if(n==0&&!raw.equals(db.queryForObject("SELECT payload FROM ticks WHERE seq=?",String.class,t.seq)))
                throw new IllegalStateException("Conflicting sequence");
            db.update("INSERT INTO receipt(id,broker_pos,broker_partition) VALUES(?,?,?) ON CONFLICT DO NOTHING",
                id,offset,partition);
            db.update("UPDATE spool SET done=true WHERE id=?",id);
            beforeCommit();
        });
    }
    void beforeCommit(){}
    synchronized void replay(){
        tx.executeWithoutResult(s->{
            db.queryForObject("SELECT next_seq FROM feed FOR UPDATE",Long.class);
            if(lag()>0)throw new Busy();
            db.update("UPDATE spool SET done=false");db.update("DELETE FROM receipt");db.update("DELETE FROM ticks");
            cached=null;
        });
    }

    private TransactionTemplate snapshot(){
        var read=new TransactionTemplate(tx.getTransactionManager());
        read.setIsolationLevel(java.sql.Connection.TRANSACTION_REPEATABLE_READ);
        read.setReadOnly(true);
        read.setTimeout(20);
        return read;
    }

    record Stamp(long generated, long acknowledged, long pending) {}
    record Gap(long first, long last) {}
    record Quality(long horizon, long receivedThrough, Double coveragePct, Double latePct,
                   long maxDelayMs, Double vwapCents, long receipts, int capacity) {}
    record Snapshot(Stamp stamp, Map<String,Object> value) {}
    private Snapshot cached;

    // Generated and acknowledged positions move monotonically until replay resets the cache.
    // Repeated UI polls of a quiet feed use indexed lookups rather than aggregating history.
    synchronized Map<String,Object> state(){
        return snapshot().execute(s -> {
            var stamp=db.queryForObject("""
                SELECT next_seq-1, coalesce((SELECT max(id) FROM receipt),0),
                       (SELECT count(*) FROM spool WHERE NOT done) FROM feed
                """, (r,i) -> new Stamp(r.getLong(1),r.getLong(2),r.getLong(3)));
            if(cached!=null && stamp.equals(cached.stamp()))return cached.value();

            var stats=db.queryForMap("""
                SELECT count(*) AS ticks, count(*) FILTER(WHERE late) AS late,
                       coalesce(max(seq),0) AS peak, (SELECT count(*) FROM receipt) AS receipts,
                       coalesce(sum(size),0) AS volume, coalesce(max(delay),0) AS delay,
                       sum(price::numeric*size)/nullif(sum(size),0) AS vwap
                FROM (SELECT seq,size,price,late,max(ms) OVER (ORDER BY seq)-ms AS delay FROM ticks) t
                """);
            long peak=number(stats,"peak"), ticks=number(stats,"ticks");
            long horizon=stamp.pending()==0 ? Math.max(peak,stamp.generated()) : peak;
            long receipts=number(stats,"receipts"), late=number(stats,"late");
            var quality=new Quality(horizon,peak,percent(ticks,horizon),percent(late,ticks),
                    number(stats,"delay"), ticks==0?null:((Number)stats.get("vwap")).doubleValue(),receipts,4096);
            var summary=Map.of("ticks",ticks,"late",late,"gaps",horizon-ticks,
                    "duplicates",receipts-ticks,"volume",number(stats,"volume"));
            var ranges=new ArrayList<Gap>();
            if(peak>ticks)ranges.addAll(db.query("""
                SELECT prev+1,seq-1 FROM (
                    SELECT seq,lag(seq,1,0::bigint) OVER (ORDER BY seq) AS prev FROM ticks
                ) a WHERE prev<seq-1 ORDER BY seq LIMIT 20
                """, (r,i) -> new Gap(r.getLong(1),r.getLong(2))));
            if(ranges.size()<20 && horizon>peak)ranges.add(new Gap(peak+1,horizon));
            var missing=new ArrayList<Long>();
            for(var gap:ranges)
                for(long n=gap.first();missing.size()<20 && n<=gap.last();n++) missing.add(n);
            var bars=db.queryForList("SELECT * FROM bars ORDER BY minute DESC LIMIT 30");
            var value=Map.<String,Object>of("pending",stamp.pending(),"bars",bars,"summary",summary,
                  "quality",quality,"ranges",ranges,"missing",missing);
            cached=new Snapshot(stamp,value);
            return value;
        });
    }
    private static long number(Map<String,Object> stats,String key){
        return ((Number)stats.get(key)).longValue();
    }
    private static Double percent(long numerator, long denominator){
        return denominator==0?null:100.0*numerator/denominator;
    }

    private final java.util.concurrent.atomic.AtomicBoolean checking=new java.util.concurrent.atomic.AtomicBoolean();
    Reconciliation.Result reconcile(){
        if(!checking.compareAndSet(false,true))throw new Busy();
        try{
            return snapshot().execute(s -> {
                long pending=lag();
                if(pending!=0)return new Reconciliation.Result("PENDING",pending,0,0,0,List.of());
                return new Reconciliation().run(db);
            });
        }finally{checking.set(false);}
    }
}
