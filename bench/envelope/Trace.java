import java.util.concurrent.*;
import java.util.concurrent.locks.LockSupport;

/** Optional v2 sampler. Per-reader counters avoid a contended atomic per delivery. */
final class Trace {
    static final int PACE = Integer.parseInt(System.getenv().getOrDefault("PACE", "0"));
    static final BlockingQueue<String> recovered = new LinkedBlockingQueue<>();
    static Progress[] clients;
    static volatile long start, sent;
    static int slow;
    static long base;

    static final class Progress {
        final boolean paced;
        volatile long decoded;
        Progress(boolean paced) { this.paced = paced; }

        void record() {
            // Count the just-decoded record, then delay the next application read.
            long count = ++decoded;
            if (paced) {
                long deadline = start + Math.min(Load.SECONDS * 1_000_000_000L, count * 1_000_000_000L / PACE);
                long wait;
                while ((wait = deadline - System.nanoTime()) > 0) LockSupport.parkNanos(wait);
            }
        }

        void finish(String status) {
            recovered.add(status + " " + decoded + " " + (System.nanoTime()-start)/1_000_000);
        }
    }

    static void init(int n) {
        clients = new Progress[n];
        slow = PACE == 0 ? 0 : n/10;
        for (int i=0; i<n; i++) clients[i] = new Progress(i < slow);
    }

    static Thread begin(long epoch, int rate, long prior) {
        start = epoch;
        sent = 0;
        base = prior;
        return Thread.ofPlatform().daemon().start(() -> {
            for (int t=1; t<=Load.SECONDS; t++) {
                long wait;
                while ((wait = epoch + t*1_000_000_000L - System.nanoTime()) > 0) LockSupport.parkNanos(wait);
                sample(rate, t);
            }
        });
    }

    static void sample(int rate, int tick) {
        long elapsed = System.nanoTime()-start;
        long due = Math.min(Load.SECONDS*(long)rate, 1 + elapsed*rate/1_000_000_000L);
        long submitted = sent, fast = 0, paced = 0, min = Long.MAX_VALUE;
        for (var c : clients) {
            long count = c.decoded - base;
            if (c.paced) paced += count;
            else { fast += count; min = Math.min(min, count); }
        }
        System.out.printf("tick %d %d %d %d %d %d %d %d%n",rate,tick,elapsed/1000000,due,submitted,fast,min,paced);
    }

    static void recovery() throws InterruptedException {
        long deadline = start + (Load.SECONDS+15L)*1_000_000_000L;
        for (int i=0; i<slow; i++) {
            String result = recovered.poll(Math.max(0, deadline-System.nanoTime()),TimeUnit.NANOSECONDS);
            System.out.println("slow " + (result == null ? "timeout 0 -1" : result));
        }
    }
}
