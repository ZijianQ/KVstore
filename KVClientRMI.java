import java.rmi.Naming;
import java.util.Scanner;

/**
 * Interactive command-line client for the distributed key-value store.
 *
 * Usage:
 *   java KVClientRMI <serverId>
 *
 * Supported commands:
 *   PUT <key> <value>   – write via 2PC (forwarded to the leader if needed)
 *   GET <key>           – read from the connected replica
 *   DELETE <key>        – delete via 2PC (forwarded to the leader if needed)
 *   EXIT                – quit
 */
public class KVClientRMI {

    private static final int BASE_PORT = 1098;

    public static void main(String[] args) {
        if (args.length < 1) {
            System.out.println("Usage: java KVClientRMI <serverId>   (serverId: 1–5)");
            return;
        }

        int    serverId = Integer.parseInt(args[0]);
        int    port     = BASE_PORT + serverId;
        String url      = "rmi://localhost:" + port + "/KVStore" + serverId;

        KVStoreInterface store;
        try {
            store = (KVStoreInterface) Naming.lookup(url);
            System.out.println("Connected to KV Store server " + serverId + " at " + url);
            System.out.println("Commands: PUT <key> <value> | GET <key> | DELETE <key> | EXIT");
        } catch (Exception e) {
            System.err.println("Failed to connect to server " + serverId + ": " + e.getMessage());
            return;
        }

        Scanner scanner = new Scanner(System.in);
        while (true) {
            System.out.print("> ");
            String   line  = scanner.nextLine().trim();
            String[] parts = line.split("\\s+", 3);

            if (parts.length == 0 || parts[0].isEmpty()) continue;

            String cmd = parts[0].toUpperCase();
            try {
                switch (cmd) {
                    case "PUT":
                        if (parts.length < 3) { System.out.println("Usage: PUT <key> <value>"); break; }
                        System.out.println(store.put(parts[1], parts[2]));
                        break;
                    case "GET":
                        if (parts.length < 2) { System.out.println("Usage: GET <key>"); break; }
                        System.out.println(store.get(parts[1]));
                        break;
                    case "DELETE":
                        if (parts.length < 2) { System.out.println("Usage: DELETE <key>"); break; }
                        System.out.println(store.delete(parts[1]));
                        break;
                    case "EXIT":
                        System.out.println("Goodbye.");
                        return;
                    default:
                        System.out.println("Unknown command. Use PUT / GET / DELETE / EXIT");
                }
            } catch (Exception e) {
                System.out.println("Error: " + e.getMessage());
            }
        }
    }
}
