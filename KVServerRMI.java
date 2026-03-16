import java.rmi.Naming;
import java.rmi.registry.LocateRegistry;
import java.util.ArrayList;
import java.util.List;

/**
 * Entry point for a single KV-store replica node.
 *
 * Start all 5 nodes before clients send requests:
 *   java KVServerRMI 1 1099
 *   java KVServerRMI 2 1100
 *   java KVServerRMI 3 1101
 *   java KVServerRMI 4 1102
 *   java KVServerRMI 5 1103
 *
 * Startup sequence:
 *   1. Create RMI registry and bind this server's stub.
 *   2. Attempt to connect to all other replicas (retry up to ~10 s each).
 *   3. Run Paxos leader election; the winner becomes the 2PC coordinator.
 */
public class KVServerRMI {

    private static final int NUM_SERVERS  = 5;
    private static final int BASE_PORT    = 1098;   // server i listens on BASE_PORT+i
    private static final int MAX_RETRIES  = 50;     // × 200 ms = 10 s per peer
    private static final int RETRY_DELAY  = 200;    // ms between retries

    public static void main(String[] args) {
        if (args.length != 2) {
            System.out.println("Usage: java KVServerRMI <serverId> <port>");
            System.out.println("  serverId : 1–" + NUM_SERVERS);
            System.out.println("  port     : e.g. " + (BASE_PORT + 1) + " for server 1");
            return;
        }

        int serverId = Integer.parseInt(args[0]);
        int port     = Integer.parseInt(args[1]);

        try {
            // ── Step 1: bind this server ─────────────────────────────────────
            LocateRegistry.createRegistry(port);
            KeyValueStoreImpl store = new KeyValueStoreImpl(serverId);
            String myUrl = "rmi://localhost:" + port + "/KVStore" + serverId;
            Naming.rebind(myUrl, store);
            System.out.println("[Server " + serverId + "] Bound at " + myUrl);

            // ── Step 2: discover all replicas (including self) ────────────────
            System.out.println("[Server " + serverId + "] Connecting to replicas...");
            List<KVStoreInterface> replicas = connectToAllReplicas(serverId);
            store.setReplicas(replicas);
            System.out.println("[Server " + serverId + "] Connected to "
                    + replicas.size() + "/" + NUM_SERVERS + " replicas");

            // ── Step 3: Paxos leader election ─────────────────────────────────
            // Stagger start time so lower-ID servers propose first,
            // reducing first-round conflicts.
            Thread.sleep((serverId - 1) * 150L);
            boolean isLeader = store.runLeaderElection();

            if (isLeader) {
                System.out.println("[Server " + serverId + "] *** ELECTED LEADER – coordinating 2PC ***");
            } else {
                System.out.println("[Server " + serverId + "] Leader = Server "
                        + store.getCurrentLeader() + " (this node is a replica)");
            }

            System.out.println("[Server " + serverId + "] Ready.");

        } catch (Exception e) {
            System.err.println("[Server " + serverId + "] Fatal error: " + e.getMessage());
            e.printStackTrace();
        }
    }

    /**
     * Attempt to obtain RMI stubs for all NUM_SERVERS nodes, including this
     * server itself.  Each peer is retried up to MAX_RETRIES times before
     * being skipped.
     */
    private static List<KVStoreInterface> connectToAllReplicas(int myServerId)
            throws InterruptedException {
        List<KVStoreInterface> replicas = new ArrayList<>();

        for (int i = 1; i <= NUM_SERVERS; i++) {
            int    peerPort = BASE_PORT + i;
            String url      = "rmi://localhost:" + peerPort + "/KVStore" + i;

            for (int attempt = 1; attempt <= MAX_RETRIES; attempt++) {
                try {
                    KVStoreInterface stub = (KVStoreInterface) Naming.lookup(url);
                    replicas.add(stub);
                    System.out.println("[Server " + myServerId + "] Connected to Server " + i);
                    break;
                } catch (Exception e) {
                    if (attempt == MAX_RETRIES) {
                        System.out.println("[Server " + myServerId + "] Could not reach Server "
                                + i + " after " + MAX_RETRIES + " attempts – skipping");
                    } else {
                        Thread.sleep(RETRY_DELAY);
                    }
                }
            }
        }
        return replicas;
    }
}
