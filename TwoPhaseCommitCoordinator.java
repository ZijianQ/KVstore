import java.util.List;
import java.util.UUID;

/**
 * Two-Phase Commit coordinator.
 *
 * Runs on the Paxos-elected leader to atomically apply PUT / DELETE operations
 * across all replica participants:
 *
 *   Phase 1 – Prepare
 *     Send PREPARE(txnId, key, value, isDelete) to every participant.
 *     Each participant locks the key and tentatively records the write.
 *     A YES vote means the participant is ready; a NO vote (or timeout) means
 *     it cannot proceed.
 *
 *   Phase 2 – Commit / Abort
 *     If ALL participants voted YES → send COMMIT(txnId) to every participant,
 *       which applies the pending write and releases the lock.
 *     If ANY participant voted NO → send ABORT(txnId) to every participant,
 *       which discards the pending write and releases the lock.
 *
 * The coordinator sends 2PC messages to every replica in {@code participants},
 * including a stub for itself, so the coordinator's own data store is updated
 * through exactly the same code path as every other replica.
 */
public class TwoPhaseCommitCoordinator {

    private final int coordinatorId;
    private final List<KVStoreInterface> participants;

    public TwoPhaseCommitCoordinator(int coordinatorId, List<KVStoreInterface> participants) {
        this.coordinatorId = coordinatorId;
        this.participants  = participants;
    }

    /**
     * Coordinate a single write operation using 2PC.
     *
     * @param key      target key
     * @param value    new value (ignored when isDelete=true)
     * @param isDelete true for DELETE, false for PUT
     * @return human-readable result string
     */
    public String coordinate(String key, String value, boolean isDelete) {
        String txnId  = UUID.randomUUID().toString().substring(0, 8);
        String opType = isDelete ? "DELETE" : "PUT";

        System.out.println("[2PC][Coordinator " + coordinatorId + "] Starting " + opType
                + "  key=" + key + "  txnId=" + txnId);

        // ── Phase 1: Prepare ─────────────────────────────────────────────────
        boolean allReady = true;
        int     yesVotes = 0;

        for (KVStoreInterface p : participants) {
            try {
                boolean vote = p.twoPC_Prepare(txnId, key, value, isDelete);
                System.out.println("[2PC][Coordinator " + coordinatorId + "] Participant vote: "
                        + (vote ? "YES" : "NO") + "  txnId=" + txnId);
                if (vote) {
                    yesVotes++;
                } else {
                    allReady = false;
                }
            } catch (Exception e) {
                System.out.println("[2PC][Coordinator " + coordinatorId
                        + "] Participant unreachable during prepare: " + e.getMessage());
                allReady = false;
            }
        }

        // ── Phase 2: Commit or Abort ─────────────────────────────────────────
        if (allReady && yesVotes == participants.size()) {
            int committed = 0;
            for (KVStoreInterface p : participants) {
                try {
                    if (p.twoPC_Commit(txnId)) committed++;
                } catch (Exception e) {
                    System.out.println("[2PC][Coordinator " + coordinatorId
                            + "] Commit RPC failed: " + e.getMessage());
                }
            }
            System.out.println("[2PC][Coordinator " + coordinatorId + "] COMMITTED txnId=" + txnId
                    + "  (" + committed + "/" + participants.size() + " replicas)");
            return "OK: " + opType + " " + key + " committed on "
                    + committed + "/" + participants.size() + " replicas";
        } else {
            for (KVStoreInterface p : participants) {
                try {
                    p.twoPC_Abort(txnId);
                } catch (Exception ignored) {
                }
            }
            System.out.println("[2PC][Coordinator " + coordinatorId + "] ABORTED txnId=" + txnId
                    + "  (" + yesVotes + "/" + participants.size() + " voted YES)");
            return "ABORTED: " + opType + " " + key
                    + " – not all replicas ready (" + yesVotes + "/" + participants.size() + " YES votes)";
        }
    }
}
