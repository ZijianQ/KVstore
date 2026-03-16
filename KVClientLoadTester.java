import java.rmi.Naming;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Concurrent load-testing client for the distributed key-value store.
 *
 * Spawns NUM_THREADS worker threads that each perform OPS_PER_THREAD random
 * PUT / GET / DELETE operations against randomly chosen replicas.  All writes
 * are routed through the 2PC coordinator; reads are served locally.
 *
 * After all threads finish, a metrics summary is printed:
 *   - total / successful / failed operations
 *   - throughput (ops/sec)
 *   - average, min, and max latency
 */
public class KVClientLoadTester {

    private static final int BASE_PORT      = 1098;
    private static final int NUM_SERVERS    = 5;
    private static final int NUM_THREADS    = 10;
    private static final int OPS_PER_THREAD = 100;   // 1 000 ops total

    // ── Atomic metrics collectors ─────────────────────────────────────────────
    private static final AtomicInteger totalOps      = new AtomicInteger(0);
    private static final AtomicInteger successfulOps = new AtomicInteger(0);
    private static final AtomicInteger failedOps     = new AtomicInteger(0);
    private static final AtomicLong    totalLatencyMs = new AtomicLong(0);
    private static final AtomicLong    minLatency     = new AtomicLong(Long.MAX_VALUE);
    private static final AtomicLong    maxLatency     = new AtomicLong(0);

    public static void main(String[] args) throws Exception {
        System.out.println("=== Distributed KV Store – Concurrent Load Test ===");
        System.out.printf("Threads: %d  |  Ops/thread: %d  |  Total ops: %d%n%n",
                NUM_THREADS, OPS_PER_THREAD, NUM_THREADS * OPS_PER_THREAD);

        // ── Connect to all available replicas ─────────────────────────────────
        List<KVStoreInterface> replicas = new ArrayList<>();
        for (int i = 1; i <= NUM_SERVERS; i++) {
            String url = "rmi://localhost:" + (BASE_PORT + i) + "/KVStore" + i;
            try {
                replicas.add((KVStoreInterface) Naming.lookup(url));
                System.out.println("Connected to Server " + i);
            } catch (Exception e) {
                System.out.println("Could not connect to Server " + i + ": " + e.getMessage());
            }
        }

        if (replicas.isEmpty()) {
            System.out.println("No servers available. Exiting.");
            return;
        }
        System.out.println("\nStarting load test against " + replicas.size() + " server(s)...\n");

        // ── Launch concurrent worker threads ──────────────────────────────────
        ExecutorService      executor = Executors.newFixedThreadPool(NUM_THREADS);
        List<Future<?>>      futures  = new ArrayList<>();
        long startTime = System.currentTimeMillis();

        for (int t = 0; t < NUM_THREADS; t++) {
            final int                    threadId   = t;
            final List<KVStoreInterface> serverList = replicas;

            futures.add(executor.submit(() -> {
                Random rand = new Random();
                for (int op = 0; op < OPS_PER_THREAD; op++) {
                    int    opType = rand.nextInt(3);          // 0=PUT 1=GET 2=DELETE
                    String key    = "key_" + (rand.nextInt(20) + 1);
                    KVStoreInterface server = serverList.get(rand.nextInt(serverList.size()));

                    long opStart = System.currentTimeMillis();
                    try {
                        switch (opType) {
                            case 0: {
                                String value  = "v_t" + threadId + "_op" + op;
                                String result = server.put(key, value);
                                System.out.printf("[T%02d] PUT    %-12s = %-20s -> %s%n",
                                        threadId, key, value, result);
                                break;
                            }
                            case 1: {
                                String result = server.get(key);
                                System.out.printf("[T%02d] GET    %-12s              -> %s%n",
                                        threadId, key, result);
                                break;
                            }
                            case 2: {
                                String result = server.delete(key);
                                System.out.printf("[T%02d] DELETE %-12s              -> %s%n",
                                        threadId, key, result);
                                break;
                            }
                        }
                        recordMetrics(System.currentTimeMillis() - opStart, true);
                    } catch (Exception e) {
                        System.err.printf("[T%02d] ERROR opType=%d key=%s : %s%n",
                                threadId, opType, key, e.getMessage());
                        recordMetrics(System.currentTimeMillis() - opStart, false);
                    }
                }
            }));
        }

        // ── Wait for all threads ───────────────────────────────────────────────
        for (Future<?> f : futures) {
            f.get();
        }
        executor.shutdown();

        long elapsedMs = System.currentTimeMillis() - startTime;

        // ── Print summary ──────────────────────────────────────────────────────
        System.out.println("\n=== Load Test Results ===");
        System.out.printf("Total time      : %.2f s%n",      elapsedMs / 1000.0);
        System.out.printf("Total ops       : %d%n",          totalOps.get());
        System.out.printf("Successful      : %d%n",          successfulOps.get());
        System.out.printf("Failed          : %d%n",          failedOps.get());
        System.out.printf("Throughput      : %.1f ops/sec%n", totalOps.get() * 1000.0 / elapsedMs);
        if (successfulOps.get() > 0) {
            System.out.printf("Avg latency     : %.1f ms%n", (double) totalLatencyMs.get() / successfulOps.get());
            System.out.printf("Min latency     : %d ms%n",   minLatency.get());
            System.out.printf("Max latency     : %d ms%n",   maxLatency.get());
        }
    }

    private static void recordMetrics(long latencyMs, boolean success) {
        totalOps.incrementAndGet();
        if (success) {
            successfulOps.incrementAndGet();
            totalLatencyMs.addAndGet(latencyMs);
            minLatency.updateAndGet(cur -> Math.min(cur, latencyMs));
            maxLatency.updateAndGet(cur -> Math.max(cur, latencyMs));
        } else {
            failedOps.incrementAndGet();
        }
    }
}
