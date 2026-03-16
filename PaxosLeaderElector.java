import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Implements Paxos consensus to elect a single leader among all replicas.
 *
 * Each server holds one PaxosLeaderElector instance that plays both roles:
 *   - Proposer: calls leaderElect_Prepare / leaderElect_Accept on every peer
 *     to nominate itself as leader.
 *   - Acceptor: responds to those calls from other servers via prepare() and
 *     accept(), enforcing the monotonic-proposal-ID invariant.
 *
 * The "value" being decided is a server ID (integer).  Once a majority of
 * acceptors acknowledge an accept() for candidateId, that server becomes the
 * authoritative 2PC coordinator.
 *
 * Proposal IDs are globally unique because they are constructed as:
 *   proposalId = round * 10 + myServerId   (servers numbered 1-5)
 * This guarantees no two servers generate the same ID in the same round.
 */
public class PaxosLeaderElector {

    private final int myServerId;
    private List<KVStoreInterface> allServers;

    // ── Acceptor state (guarded by this monitor) ────────────────────────────
    private int promisedProposalId = -1;   // highest prepare we have promised

    // ── Shared elected-leader view ───────────────────────────────────────────
    private volatile int currentLeaderId = -1;

    private static final AtomicInteger roundCounter = new AtomicInteger(0);

    public PaxosLeaderElector(int myServerId, List<KVStoreInterface> allServers) {
        this.myServerId = myServerId;
        this.allServers = allServers;
    }

    public void setReplicas(List<KVStoreInterface> replicas) {
        this.allServers = replicas;
    }

    // ── Proposer ─────────────────────────────────────────────────────────────

    /**
     * Attempt to get this server elected as leader via Paxos.
     * Returns true if this server won a majority of acceptances.
     */
    public boolean proposeLeadership() {
        if (allServers == null || allServers.isEmpty()) {
            currentLeaderId = myServerId;
            return true;
        }

        int n         = allServers.size();
        int majority  = (n / 2) + 1;
        int proposalId = roundCounter.incrementAndGet() * 10 + myServerId;

        System.out.println("[Paxos][Server " + myServerId + "] Phase 1 – Prepare  proposalId=" + proposalId);

        // ── Phase 1: Prepare ─────────────────────────────────────────────────
        int promises = 0;
        for (KVStoreInterface server : allServers) {
            try {
                if (server.leaderElect_Prepare(proposalId)) {
                    promises++;
                }
            } catch (Exception e) {
                System.out.println("[Paxos][Server " + myServerId + "] Prepare RPC failed: " + e.getMessage());
            }
        }

        System.out.println("[Paxos][Server " + myServerId + "] Got " + promises + "/" + n
                + " promises (need " + majority + ")");

        if (promises < majority) {
            System.out.println("[Paxos][Server " + myServerId + "] Phase 1 failed – not enough promises");
            return false;
        }

        // ── Phase 2: Accept ──────────────────────────────────────────────────
        System.out.println("[Paxos][Server " + myServerId + "] Phase 2 – Accept  candidateId=" + myServerId);

        int acceptances = 0;
        for (KVStoreInterface server : allServers) {
            try {
                if (server.leaderElect_Accept(proposalId, myServerId)) {
                    acceptances++;
                }
            } catch (Exception e) {
                System.out.println("[Paxos][Server " + myServerId + "] Accept RPC failed: " + e.getMessage());
            }
        }

        System.out.println("[Paxos][Server " + myServerId + "] Got " + acceptances + "/" + n
                + " acceptances (need " + majority + ")");

        if (acceptances >= majority) {
            currentLeaderId = myServerId;
            System.out.println("[Paxos][Server " + myServerId + "] *** Elected as leader! ***");
            return true;
        }

        System.out.println("[Paxos][Server " + myServerId + "] Phase 2 failed – not enough acceptances");
        return false;
    }

    // ── Acceptor ─────────────────────────────────────────────────────────────

    /**
     * Phase 1 response: grant a promise if proposalId > any previously seen ID.
     */
    public synchronized boolean prepare(int proposalId) {
        if (proposalId > promisedProposalId) {
            promisedProposalId = proposalId;
            System.out.println("[Paxos][Server " + myServerId + "] Promised proposalId=" + proposalId);
            return true;
        }
        System.out.println("[Paxos][Server " + myServerId + "] Rejected prepare " + proposalId
                + " (promised=" + promisedProposalId + ")");
        return false;
    }

    /**
     * Phase 2 response: accept the candidate if the proposal ID is still valid.
     */
    public synchronized boolean accept(int proposalId, int candidateId) {
        if (proposalId >= promisedProposalId) {
            promisedProposalId = proposalId;
            currentLeaderId    = candidateId;
            System.out.println("[Paxos][Server " + myServerId + "] Accepted leader=" + candidateId
                    + " proposalId=" + proposalId);
            return true;
        }
        System.out.println("[Paxos][Server " + myServerId + "] Rejected accept " + proposalId
                + " (promised=" + promisedProposalId + ")");
        return false;
    }

    // ── Accessors ─────────────────────────────────────────────────────────────

    public int getCurrentLeader() {
        return currentLeaderId;
    }

    public void setCurrentLeader(int leaderId) {
        this.currentLeaderId = leaderId;
    }
}
