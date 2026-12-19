import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.*;

// Same keys, record sizes, schedule and order checks as hermes-demo/examples/load.rs.
public class Load {
    static final int KEYS = Integer.parseInt(System.getenv().getOrDefault("KEYS", "300000"));
    static final int SIZE = Integer.parseInt(System.getenv().getOrDefault("SIZE", "3326"));
    static final int WRITERS = Integer.parseInt(System.getenv().getOrDefault("WRITERS", "1"));
    static final boolean HERMES = "hermes".equals(System.getenv("ENGINE"));
    static volatile boolean live;
    static final boolean TRACE = System.getenv("TRACE") != null;
    static final String BROKER = "127.0.0.1:19092", TOPIC = "hermes-bench";
    static final TopicPartition PART = new TopicPartition(TOPIC, 0);
    static final int SECONDS = Integer.parseInt(System.getenv().getOrDefault("STAGE_SECONDS", "5"));
    static final BlockingQueue<long[]> reports = new LinkedBlockingQueue<>();
    static final AtomicReference<Throwable> failure = new AtomicReference<>();

    static byte[] key(long index) {
        return ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putLong(index).array();
    }

    static void send(KafkaProducer<byte[], byte[]> producer, long k, byte[] value) {
        producer.send(new ProducerRecord<>(TOPIC, 0, key(k), value), (metadata, error) -> {
            if (error != null) failure.compareAndSet(null, error);
        });
    }

    static class Reader {
        final Trace.Progress progress;
        final int[] rates;
        final long[] next = new long[WRITERS];
        long offset;
        int stage, index;
        long[] samples;

        Reader(int[] rates, int client) {
            progress = TRACE ? Trace.clients[client] : null;
            this.rates = rates;
            samples = new long[rates[0]*SECONDS];
        }
        boolean done() { return stage == rates.length; }
        void ready() {
            if (offset != KEYS) throw new AssertionError("incomplete bootstrap");
            reports.add(new long[0]);
        }
        void accept(long seq, long key, byte[] value) {
            if (seq != offset++ || value.length != SIZE) throw new AssertionError("bad sequence or length");
            if (seq < KEYS) {
                if (key != seq) throw new AssertionError("bad bootstrap key");
                return;
            }
            var stamp = ByteBuffer.wrap(value).order(ByteOrder.LITTLE_ENDIAN);
            long due = stamp.getLong(), id = stamp.getLong();
            int writer = (int)(id % WRITERS);
            if (id != next[writer]++ * WRITERS + writer || key != id * 7919 % KEYS)
                throw new AssertionError("bad publisher order or key");
            samples[index++] = System.nanoTime() - due;
            if (TRACE) progress.record();
            if (index == samples.length) {
                if (Arrays.stream(next).anyMatch(n -> n != next[0])) throw new AssertionError("publisher imbalance");
                if (TRACE && progress.paced) progress.finish("caught");
                else reports.add(samples);
                index = 0;
                if (++stage < rates.length) samples = new long[rates[stage] * SECONDS];
            }
        }
    }

    static void read(int[] rates, int client) {
        Reader reader = new Reader(rates, client);
        try {
            if (HERMES) Hermes.read(reader);
            else kafkaRead(reader);
        } catch (Throwable e) {
            if (TRACE && reader.progress.paced && live && e instanceof java.io.IOException)
                reader.progress.finish(e.getClass().getSimpleName());
            else failure.compareAndSet(null, e);
        }
    }

    static void kafkaRead(Reader reader) {
        var config = new Properties();
        config.put("bootstrap.servers", BROKER);
        config.put("enable.auto.commit", "false");
        config.put("auto.offset.reset", "none");
        config.put("fetch.min.bytes", System.getenv().getOrDefault("FETCH_MIN", "32768"));
        config.put("fetch.max.wait.ms", "10");
        config.put("max.partition.fetch.bytes", "1048576");
        config.put("max.poll.records", "1024");
        config.put("receive.buffer.bytes", "1048576");
        config.put("enable.metrics.push", "false");
        try (var c = new KafkaConsumer<>(config, new ByteArrayDeserializer(), new ByteArrayDeserializer())) {
            c.assign(List.of(PART));
            c.seek(PART, 0);
            while (!reader.done()) {
                for (var record : c.poll(Duration.ofSeconds(1))) {
                    long key = ByteBuffer.wrap(record.key()).order(ByteOrder.LITTLE_ENDIAN).getLong();
                    reader.accept(record.offset(), key, record.value());
                    if (record.offset() == KEYS - 1) reader.ready();
                }
            }
        }
    }

    static long[] collect(int readers, int count) throws Exception {
        long[] all = new long[Math.multiplyExact(readers, count)];
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(count == 0 ? 240 : 30);
        for (int i = 0; i < readers;) {
            if (failure.get() != null) throw new RuntimeException(failure.get());
            var result = reports.poll(1, TimeUnit.SECONDS);
            if (System.nanoTime() > deadline) throw new TimeoutException(i + " readers finished");
            if (result == null) continue;
            if (result.length != count) throw new AssertionError("unexpected stage");
            System.arraycopy(result, 0, all, i++ * count, count);
        }
        return all;
    }

    public static void main(String[] args) throws Exception {
        int clients = args.length == 0 ? 300 : Integer.parseInt(args[0]);
        int[] rates = args.length < 2 ? new int[]{500} : Arrays.stream(args).skip(1).mapToInt(Integer::parseInt).toArray();
        if (SIZE < 16 || WRITERS < 1 || Arrays.stream(rates).anyMatch(r -> r * SECONDS % WRITERS != 0))
            throw new IllegalArgumentException("need equal writes per publisher and 16-byte stamps");
        if (!HERMES) createTopic();
        List<Writer> writers = new ArrayList<>();
        try {
            for (int i = 0; i < WRITERS; i++) writers.add(HERMES ? new Hermes() : kafkaWriter());
            byte[] value = new byte[SIZE];
            Arrays.fill(value, (byte)1);
            for (int i = 0; i < KEYS; i++) writers.get(0).put(i, value);
            writers.get(0).flush();
            if (failure.get() != null) throw new RuntimeException(failure.get());
            System.out.printf("%d keys, %d raw bytes, %d consumers, %d publishers, %ds stages%n", KEYS, KEYS*(SIZE+8), clients, WRITERS, SECONDS);
            long boot = System.nanoTime();
            if (TRACE) Trace.init(clients);
            for (int i = 0; i < clients; i++) {
                int client = i;
                Thread.ofPlatform().daemon().start(() -> read(rates, client));
            }
            collect(clients, 0);
            System.out.printf("all snapshots verified in %.3fs%n", (System.nanoTime()-boot)/1e9);
            live = true;
            long total = 0;
            for (int rate : rates) {
                int count = rate * SECONDS;
                long base = total;
                long start = System.nanoTime() + 100_000_000;
                Thread sampler = TRACE ? Trace.begin(start, rate, base) : null;
                var sends = new ArrayList<FutureTask<Long>>();
                for (int w = 0; w < WRITERS; w++) {
                    int id = w;
                    var job = new FutureTask<Long>(() -> {
                        var stamp = ByteBuffer.allocate(SIZE).order(ByteOrder.LITTLE_ENDIAN);
                        Arrays.fill(stamp.array(), (byte)2);
                        for (int i = id; i < count; i += WRITERS) {
                            long due = start + i * 1_000_000_000L / rate;
                            long wait;
                            while ((wait = due - System.nanoTime()) > 0) LockSupport.parkNanos(wait);
                            stamp.putLong(0, due).putLong(8, base+i);
                            writers.get(id).put((base+i)*7919 % KEYS, stamp.array());
                            if (TRACE) Trace.sent = i+1;
                        }
                        long sent = System.nanoTime();
                        writers.get(id).flush();
                        return sent;
                    });
                    sends.add(job);
                    Thread.ofPlatform().start(job);
                }
                long sent = start;
                for (var job : sends) sent = Math.max(sent, job.get(120, TimeUnit.SECONDS));
                long ack = System.nanoTime();
                total += count;
                long[] samples = collect(TRACE ? clients - Trace.slow : clients, count);
                long end = System.nanoTime();
                if (TRACE) {
                    sampler.join();
                    Trace.recovery();
                    if (failure.get() != null) throw new RuntimeException(failure.get());
                }
                Arrays.sort(samples);
                int n = samples.length;
                System.out.printf("%d/s: sent %.3fs, ack %.3fs, drained %.3fs; %d verified deliveries; scheduled-to-decode ms: p50 %.2f p99 %.2f max %.2f%n",
                    rate, (sent-start)/1e9, (ack-start)/1e9, (end-start)/1e9, n,
                    samples[n/2]/1e6, samples[(int)(n*0.99)]/1e6, samples[n-1]/1e6);
                if (TRACE && end-start > SECONDS * 1_050_000_000L) break;
                if (samples[n-1] >= 1_000_000_000L && System.getenv("ENVELOPE") == null)
                    throw new AssertionError("live latency exceeded one second");
            }
        } finally {
            for (var w : writers) w.close();
        }
    }

    interface Writer extends AutoCloseable {
        void put(long key, byte[] value) throws Exception;
        void flush() throws Exception;
    }

    static void createTopic() throws Exception {
        var topic = new NewTopic(TOPIC, 1, (short)1).configs(Map.of(
            "cleanup.policy", "compact", "segment.bytes", "33554432",
            "min.cleanable.dirty.ratio", System.getenv().getOrDefault("DIRTY_RATIO", "0.15"), "min.compaction.lag.ms", TRACE ? "60000" : "10000"));
        try (var admin = Admin.create(Map.of("bootstrap.servers", BROKER))) {
            admin.createTopics(List.of(topic)).all().get();
            System.out.println(topic);
        }
    }

    static Writer kafkaWriter() {
        var props = new Properties();
        props.put("bootstrap.servers", BROKER);
        props.put("acks", "1");
        props.put("enable.idempotence", "false");
        props.put("retries", "0");
        props.put("compression.type", "none");
        props.put("batch.size", "131072");
        props.put("linger.ms", System.getenv().getOrDefault("LINGER_MS", "5"));
        props.put("buffer.memory", "134217728");
        var producer = new KafkaProducer<>(props, new ByteArraySerializer(), new ByteArraySerializer());
        return new Writer() {
            public void put(long key, byte[] value) { send(producer, key, value); }
            public void flush() { producer.flush(); }
            public void close() { producer.close(); }
        };
    }
}
