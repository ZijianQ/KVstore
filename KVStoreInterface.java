import java.rmi.Remote;
import java.rmi.RemoteException;

/**
 * RMI remote interface for the distributed key-value store.
 *
 * Client-facing operations (put/get/delete) are routed through the elected
 * Paxos leader, which then drives a Two-Phase Commit across all replicas.
 */
public interface KVStoreInterface extends Remote {

    // ── Client-facing CRUD ──────────────────────────────────────────────────

    /** Read a value; returns "null" if the key does not exist. */
    String get(String key) throws RemoteException;

    /** Write a key-value pair via Two-Phase Commit coordinated by the leader. */
    String put(String key, String value) throws RemoteException;

    /** Delete a key via Two-Phase Commit coordinated by the leader. */
    String delete(String key) throws RemoteException;

    // ── Two-Phase Commit participant methods (called by the coordinator) ────

    /**
     * Phase 1 – Prepare: lock the key and record the pending transaction.
     * Returns true (YES vote) if the participant is ready to commit.
     */
    boolean twoPC_Prepare(String txnId, String key, String value, boolean isDelete) throws RemoteException;

    /**
     * Phase 2a – Commit: apply the previously prepared transaction.
     * Returns true on success.
     */
    boolean twoPC_Commit(String txnId) throws RemoteException;

    /**
     * Phase 2b – Abort: discard the previously prepared transaction and
     * release the key lock.
     */
    boolean twoPC_Abort(String txnId) throws RemoteException;

    // ── Paxos leader-election methods (called by PaxosLeaderElector) ────────

    /**
     * Paxos Phase 1 – Prepare: promise not to accept proposals with a lower ID.
     * Returns true if this server grants the promise.
     */
    boolean leaderElect_Prepare(int proposalId) throws RemoteException;

    /**
     * Paxos Phase 2 – Accept: accept {@code candidateId} as the new leader.
     * Returns true if the acceptance is granted.
     */
    boolean leaderElect_Accept(int proposalId, int candidateId) throws RemoteException;

    // ── Utility ─────────────────────────────────────────────────────────────

    /** Returns this server's numeric ID (1-5). */
    int getServerId() throws RemoteException;
}
