import java.util.List;

/**
 * Legacy Paxos proposer – retained for reference only.
 *
 * In the current architecture, leader election is handled by
 * {@link PaxosLeaderElector}, which drives the leaderElect_Prepare /
 * leaderElect_Accept RPCs defined in {@link KVStoreInterface}.
 * Data writes go through {@link TwoPhaseCommitCoordinator}.
 *
 * This class is no longer called at runtime but is kept to illustrate the
 * classic Paxos proposer role (Phase 1 – Prepare, Phase 2 – Accept).
 */
public class PaxosProposer {
    private final List<KVStoreInterface> acceptors;
    private static int proposalCounter = 0;

    public PaxosProposer(List<KVStoreInterface> acceptors) {
        this.acceptors = acceptors;
    }

    /**
     * Run a single Paxos instance proposing {@code candidateId} as the leader.
     * Returns true if a majority of acceptors agreed.
     */
    public boolean propose(int candidateId) {
        int majority   = (acceptors.size() / 2) + 1;
        int proposalId = ++proposalCounter;
        int promised   = 0;

        // Phase 1 – Prepare
        for (KVStoreInterface acc : acceptors) {
            try {
                if (acc.leaderElect_Prepare(proposalId)) promised++;
            } catch (Exception ignored) {
            }
        }

        if (promised < majority) return false;

        // Phase 2 – Accept
        int accepted = 0;
        for (KVStoreInterface acc : acceptors) {
            try {
                if (acc.leaderElect_Accept(proposalId, candidateId)) accepted++;
            } catch (Exception ignored) {
            }
        }

        return accepted >= majority;
    }
}
