import java.rmi.RemoteException;
import java.rmi.server.UnicastRemoteObject;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Core implementation of the distributed key-value store node.
 *
 * Each of the 5 server nodes runs one instance of this class.  The node plays
 * three roles simultaneously:
 *
 *   1. KV store – maintains a local ConcurrentHashMap as its replica of the
 *      data.  Reads (GET) are served directly from this map.
 *
 *   2. Paxos acceptor – responds to leaderElect_Prepare / leaderElect_Accept
 *      RPCs from any server that wants to become the 2PC coordinator.
 *
 *   3. 2PC participant – responds to twoPC_Prepare / twoPC_Commit / twoPC_Abort
 *      from the elected coordinator, ensuring atomic writes across all replicas.
 *
 * If this node is the elected leader it also acts as the 2PC coordinator,
 * driving write operations through TwoPhaseCommitCoordinator.  Write requests
 * arriving at a non-leader node are forwarded to the current leader.
 */
public class KeyValueStoreImpl extends UnicastRemoteObject implements KVStoreInterface {

    private final int serverId;

    // ── Replicated data store ────────────────────────────────────────────────
    private final ConcurrentHashMap<String, String>             store       = new ConcurrentHashMap<>();

    // ── 2PC participant state ────────────────────────────────────────────────
    // Pending transactions awaiting commit/abort
    private final ConcurrentHashMap<String, PendingTransaction> pendingTxns = new ConcurrentHashMap<>();
    // Per-key pessimistic lock: key → txnId that holds it
    private final ConcurrentHashMap<String, String>             keyLocks    = new ConcurrentHashMap<>();

    // ── Leader election + coordination ───────────────────────────────────────
    private List<KVStoreInterface>         allReplicas;   // all 5 stubs (including self)
    private final PaxosLeaderElector       leaderElector;
    private volatile TwoPhaseCommitCoordinator coordinator;

    // ── Pending transaction record ───────────────────────────────────────────
    private static final class PendingTransaction {
        final String  key;
        final String  value;
        final boolean isDelete;

        PendingTransaction(String key, String value, boolean isDelete) {
            this.key      = key;
            this.value    = value;
            this.isDelete = isDelete;
        }
    }

    // ── Construction ─────────────────────────────────────────────────────────

    public KeyValueStoreImpl(int serverId) throws RemoteException {
        super();
        this.serverId      = serverId;
        this.leaderElector = new PaxosLeaderElector(serverId, null);
    }

    /**
     * Must be called after all servers are reachable so that the replica list
     * (including the RMI stub for this server itself) is available for both
     * leader election and 2PC coordination.
     */
    public void setReplicas(List<KVStoreInterface> replicas) {
        this.allReplicas = replicas;
        this.leaderElector.setReplicas(replicas);
    }

    /**
     * Run a Paxos leader-election round.  If this server wins, it initialises
     * a TwoPhaseCommitCoordinator over all replicas.
     *
     * @return true if this server became the leader
     */
    public boolean runLeaderElection() {
        System.out.println("[Server " + serverId + "] Running Paxos leader election...");
        boolean elected = leaderElector.proposeLeadership();
        if (elected) {
            coordinator = new TwoPhaseCommitCoordinator(serverId, allReplicas);
            System.out.println("[Server " + serverId + "] 2PC coordinator ready with "
                    + allReplicas.size() + " participants");
        }
        return elected;
    }

    /** Returns the server ID of the currently elected leader (-1 if unknown). */
    public int getCurrentLeader() {
        return leaderElector.getCurrentLeader();
    }

    // ── Client-facing operations ─────────────────────────────────────────────

    @Override
    public String get(String key) throws RemoteException {
        return store.getOrDefault(key, "null");
    }

    @Override
    public String put(String key, String value) throws RemoteException {
        return executeWrite(key, value, false, 0);
    }

    @Override
    public String delete(String key) throws RemoteException {
        return executeWrite(key, null, true, 0);
    }

    /**
     * Route a write to the current leader.  If this server IS the leader it
     * drives 2PC directly; otherwise it forwards the request via RMI.  A
     * single re-election is attempted if the leader appears unreachable.
     */
    private String executeWrite(String key, String value, boolean isDelete, int depth)
            throws RemoteException {
        if (depth > 2) {
            return "ERROR: Could not complete write after re-election attempts";
        }

        int leaderId = leaderElector.getCurrentLeader();

        if (leaderId == serverId) {
            // This node is the coordinator – run 2PC
            if (coordinator == null) {
                coordinator = new TwoPhaseCommitCoordinator(serverId, allReplicas);
            }
            return coordinator.coordinate(key, value, isDelete);
        }

        if (leaderId > 0 && allReplicas != null) {
            // Forward to the elected leader
            for (KVStoreInterface replica : allReplicas) {
                try {
                    if (replica.getServerId() == leaderId) {
                        return isDelete ? replica.delete(key) : replica.put(key, value);
                    }
                } catch (Exception e) {
                    System.out.println("[Server " + serverId + "] Leader " + leaderId
                            + " unreachable, triggering re-election: " + e.getMessage());
                    runLeaderElection();
                    return executeWrite(key, value, isDelete, depth + 1);
                }
            }
        }

        // No known leader – try to become one
        System.out.println("[Server " + serverId + "] No leader available, attempting election...");
        runLeaderElection();
        return executeWrite(key, value, isDelete, depth + 1);
    }

    // ── 2PC participant methods ───────────────────────────────────────────────

    @Override
    public synchronized boolean twoPC_Prepare(String txnId, String key,
                                               String value, boolean isDelete)
            throws RemoteException {
        // Vote NO if another transaction already holds this key's lock
        if (keyLocks.containsKey(key)) {
            System.out.println("[2PC][Server " + serverId + "] Key locked – voting NO  txnId=" + txnId);
            return false;
        }
        keyLocks.put(key, txnId);
        pendingTxns.put(txnId, new PendingTransaction(key, value, isDelete));
        System.out.println("[2PC][Server " + serverId + "] Voting YES  txnId=" + txnId + "  key=" + key);
        return true;
    }

    @Override
    public synchronized boolean twoPC_Commit(String txnId) throws RemoteException {
        PendingTransaction txn = pendingTxns.remove(txnId);
        if (txn == null) {
            System.out.println("[2PC][Server " + serverId + "] No pending txn to commit  txnId=" + txnId);
            return false;
        }
        keyLocks.remove(txn.key);
        if (txn.isDelete) {
            store.remove(txn.key);
            System.out.println("[2PC][Server " + serverId + "] Committed DELETE  key=" + txn.key
                    + "  txnId=" + txnId);
        } else {
            store.put(txn.key, txn.value);
            System.out.println("[2PC][Server " + serverId + "] Committed PUT  key=" + txn.key
                    + "=" + txn.value + "  txnId=" + txnId);
        }
        return true;
    }

    @Override
    public synchronized boolean twoPC_Abort(String txnId) throws RemoteException {
        PendingTransaction txn = pendingTxns.remove(txnId);
        if (txn != null) {
            keyLocks.remove(txn.key);
            System.out.println("[2PC][Server " + serverId + "] Aborted txn  txnId=" + txnId
                    + "  key=" + txn.key);
        }
        return true;
    }

    // ── Paxos leader-election participant methods ────────────────────────────

    @Override
    public boolean leaderElect_Prepare(int proposalId) throws RemoteException {
        return leaderElector.prepare(proposalId);
    }

    @Override
    public boolean leaderElect_Accept(int proposalId, int candidateId) throws RemoteException {
        boolean accepted = leaderElector.accept(proposalId, candidateId);
        // If we just accepted ourselves as leader, initialise the coordinator
        if (accepted && candidateId == serverId && coordinator == null) {
            coordinator = new TwoPhaseCommitCoordinator(serverId, allReplicas);
        }
        return accepted;
    }

    // ── Utility ─────────────────────────────────────────────────────────────

    @Override
    public int getServerId() throws RemoteException {
        return serverId;
    }
}
