import java.rmi.Naming;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

/**
 * Structured functional test using frog-themed keys.
 *
 * Sends writes to random replicas to verify that the 2PC+Paxos pipeline
 * correctly routes every mutation through the elected leader and replicates
 * it to all nodes:
 *
 *   Phase 1 – PUT   : insert 5 frog keys
 *   Phase 2 – GET   : read each key back from a random replica
 *   Phase 3 – DELETE: remove all frog keys via 2PC
 *   Phase 4 – GET   : confirm keys are gone
 */
public class KVClientFrogTest {

    private static final int BASE_PORT = 1098;

    public static void main(String[] args) {
        try {
            List<KVStoreInterface> replicas = new ArrayList<>();
            for (int i = 1; i <= 5; i++) {
                String url = "rmi://localhost:" + (BASE_PORT + i) + "/KVStore" + i;
                replicas.add((KVStoreInterface) Naming.lookup(url));
            }

            Random rand = new Random();

            // ── Phase 1: PUT ─────────────────────────────────────────────────
            System.out.println("==== PUT Phase (2PC) ====");
            for (int i = 1; i <= 5; i++) {
                String key    = i + "_frog";
                String value  = (i * 4) + " legs";
                KVStoreInterface server = replicas.get(rand.nextInt(replicas.size()));
                String result = server.put(key, value);
                System.out.println("PUT " + key + " -> " + value + "  =>  " + result);
            }

            // ── Phase 2: GET (verify replication) ────────────────────────────
            System.out.println("\n==== GET Phase (read from random replica) ====");
            for (int i = 1; i <= 5; i++) {
                String key    = i + "_frog";
                KVStoreInterface server = replicas.get(rand.nextInt(replicas.size()));
                String value  = server.get(key);
                System.out.println("GET " + key + "  =>  " + value);
            }

            // ── Phase 3: DELETE ───────────────────────────────────────────────
            System.out.println("\n==== DELETE Phase (2PC) ====");
            for (int i = 1; i <= 5; i++) {
                String key    = i + "_frog";
                KVStoreInterface server = replicas.get(rand.nextInt(replicas.size()));
                String result = server.delete(key);
                System.out.println("DELETE " + key + "  =>  " + result);
            }

            // ── Phase 4: GET after DELETE ─────────────────────────────────────
            System.out.println("\n==== GET Phase (after DELETE – expect 'null') ====");
            for (int i = 1; i <= 5; i++) {
                String key    = i + "_frog";
                KVStoreInterface server = replicas.get(rand.nextInt(replicas.size()));
                String value  = server.get(key);
                System.out.println("GET " + key + "  =>  " + value);
            }

        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}
