import java.util.concurrent.ConcurrentHashMap;
import java.util.Random;

public class PaxosAcceptor {
    private int promisedId = -1;
    private final ConcurrentHashMap<String, String> store = new ConcurrentHashMap<>();

    public synchronized boolean prepare(int proposalId) {
        simulateFailure();
        if (proposalId > promisedId) {
            promisedId = proposalId;
            return true;
        }
        return false;
    }

    public synchronized boolean accept(int proposalId, String key, String value, boolean isDelete) {
        simulateFailure();
        if (proposalId >= promisedId) {
            if (isDelete)
                store.remove(key);
            else
                store.put(key, value);
            return true;
        }
        return false;
    }

    public String learn(String key) {
        return store.getOrDefault(key, "null");
    }

    private void simulateFailure() {
        try {
            Random random = new Random();
            if (random.nextInt(100) < 10) {
                System.out.println("Acceptor temporarily unavailable...");
                Thread.sleep(random.nextInt(500));
            }
        } catch (InterruptedException ignored) {
        }
    }
}
