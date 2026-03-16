import java.util.concurrent.ConcurrentHashMap;
import java.util.Map;
import java.util.Random;

public class PaxosLearner {
    private final Map<String, String> store = new ConcurrentHashMap<>();

    public synchronized void learn(String key, String value, boolean isDelete) {
        simulateFailure();
        if (isDelete) {
            store.remove(key);
        } else {
            store.put(key, value);
        }
    }

    public synchronized String getValue(String key) {
        return store.getOrDefault(key, "null");
    }

    private void simulateFailure() {
        try {
            Random random = new Random();
            if (random.nextInt(100) < 10) {
                System.out.println("Learner temporarily unavailable...");
                Thread.sleep(random.nextInt(500));
            }
        } catch (InterruptedException ignored) {
        }
    }

    private static final PaxosLearner INSTANCE = new PaxosLearner();

    public static void learnStatic(String key, String value, boolean isDelete) {
        INSTANCE.learn(key, value, isDelete);
    }

    public static String getValueStatic(String key) {
        return INSTANCE.getValue(key);
    }
}
