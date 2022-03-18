package tick;

import java.util.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowCallbackHandler;

/** Independent replay of the durable wire log. No Kafka traffic or projection mutations. */
final class Reconciliation {
    record Result(String status, long pending, long ticks, long bars, long volume, List<String> mismatches) {}
    record Expected(Ticks.Tick tick, boolean late) {}
    private final Map<Long, Expected> expected = new LinkedHashMap<>();
    private final Map<Long, Bar> bars = new TreeMap<>();
    private final List<String> differences = new ArrayList<>();
    private long watermark;
    private long volume;

    private static final class Bar {
        private static final Comparator<Ticks.Tick> ORDER =
                Comparator.comparingLong(Ticks.Tick::ms).thenComparingLong(Ticks.Tick::seq);
        Ticks.Tick first, last;
        int high, low = Integer.MAX_VALUE;
        long volume, count;
        void add(Ticks.Tick t) {
            if (first == null || ORDER.compare(t, first) < 0) first = t;
            if (last == null || ORDER.compare(t, last) > 0) last = t;
            high = Math.max(high,t.price());
            low = Math.min(low,t.price());
            volume = Math.addExact(volume,t.size());
            count++;
        }
    }

    private void issue(String message) {
        if (differences.size() < 20) differences.add(message);
    }

    private void ingest(long id, String payload, Long offset) {
        if (offset == null || offset < 0) issue("Missing or invalid receipt at spool " + id);
        Ticks.Tick tick;
        try {
            tick = Ticks.Tick.parse(payload);
        } catch (IllegalArgumentException bad) {
            issue("Malformed source at spool " + id);
            return;
        }
        var previous = expected.putIfAbsent(tick.seq(), new Expected(tick,tick.ms() < watermark));
        if (previous != null) {
            if (!previous.tick().equals(tick)) issue("Conflicting source sequence " + tick.seq());
            return;
        }
        watermark = Math.max(watermark,tick.ms());
        bars.computeIfAbsent(tick.ms()/60_000, minute -> new Bar()).add(tick);
        volume = Math.addExact(volume,tick.size());
    }

    private static void stream(JdbcTemplate db, String sql, RowCallbackHandler consume) {
        db.query(sql, statement -> statement.setFetchSize(512), consume);
    }

    Result run(JdbcTemplate db) {
        stream(db, """
            SELECT s.id,s.payload,r.broker_pos FROM spool s
            LEFT JOIN receipt r ON r.id=s.id ORDER BY s.id
            """, r -> ingest(r.getLong(1), r.getString(2), r.getObject(3, Long.class)));
        long tickCount = expected.size();
        long barCount = bars.size();
        stream(db, "SELECT seq,ms,price,size,late,payload FROM ticks ORDER BY seq", r -> {
            long seq = r.getLong(1);
            Expected row = expected.remove(seq);
            if (row == null) {
                issue("Unexpected sequence " + seq);
                return;
            }
            var t = row.tick();
            if (r.getLong(2) != t.ms() || r.getInt(3) != t.price() || r.getInt(4) != t.size()
                    || r.getBoolean(5) != row.late() || !r.getString(6).equals(t.wire()))
                issue("Tick mismatch at sequence " + seq);
        });
        expected.keySet().stream().limit(20).forEach(seq -> issue("Missing sequence " + seq));
        stream(db, "SELECT minute,opening,high,low,closing,volume,trades FROM bars ORDER BY minute", r -> {
            long minute = r.getLong(1);
            Bar b = bars.remove(minute);
            if (b == null || b.first.price() != r.getInt(2) || b.high != r.getInt(3)
                    || b.low != r.getInt(4) || b.last.price() != r.getInt(5)
                    || b.volume != r.getLong(6) || b.count != r.getLong(7))
                issue("Bar mismatch at minute " + minute);
        });
        bars.keySet().stream().limit(20).forEach(minute -> issue("Missing minute " + minute));
        return new Result(differences.isEmpty() ? "MATCH" : "MISMATCH", 0, tickCount, barCount,
                volume, List.copyOf(differences));
    }
}
