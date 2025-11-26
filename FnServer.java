import java.net.*;
import java.io.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * FnServer: simple socket server with support for REQUEST:<id>:<arg> and
 * CANCEL:<id>.
 *
 * Usage: java FnServer <port> <name>
 * Example: java FnServer 5001 fn1
 *
 * Behavior:
 * - Maintains map id -> Thread (current worker) so CANCEL can interrupt running
 * calculation.
 * - Demo behavior:
 * - arg "slow" -> sleeps 15s (interruptible)
 * - numeric arg:
 * x < 0 -> FAIL
 * x == 0 -> UNDEF
 * else -> RESULT: sqrt(x) (fn2 doubles result)
 */
public class FnServer {
    private static String name = "fn";
    private static final ConcurrentMap<String, Thread> running = new ConcurrentHashMap<>();

    public static void main(String[] args) throws Exception {
        if (args.length < 2) {
            System.out.println("Usage: java FnServer <port> <name>");
            return;
        }
        int port = Integer.parseInt(args[0]);
        name = args[1];
        ServerSocket server = new ServerSocket(port);
        System.out.println(name + " listening on port " + port);
        ExecutorService pool = Executors.newCachedThreadPool();

        while (true) {
            Socket client = server.accept();
            pool.submit(() -> handleClient(client));
        }
    }

    private static void handleClient(Socket s) {
        try (BufferedReader in = new BufferedReader(new InputStreamReader(s.getInputStream()));
                PrintWriter out = new PrintWriter(s.getOutputStream(), true)) {

            String line = in.readLine();
            if (line == null)
                return;
            line = line.trim();
            if (line.startsWith("REQUEST:")) {
                // REQUEST:<id>:<arg>
                String rest = line.substring("REQUEST:".length());
                int firstColon = rest.indexOf(':');
                if (firstColon < 0) {
                    out.println("FAIL:Bad request format");
                    return;
                }
                String id = rest.substring(0, firstColon);
                String arg = rest.substring(firstColon + 1);

                // spawn a worker (we'll block this handler on the computation, but we register
                // the thread)
                Thread worker = Thread.currentThread();
                running.put(id, worker);
                try {
                    // simulate work
                    if ("slow".equalsIgnoreCase(arg)) {
                        // sleep but be interruptible
                        try {
                            for (int i = 0; i < 15; i++) {
                                Thread.sleep(1000);
                                if (Thread.currentThread().isInterrupted())
                                    throw new InterruptedException();
                            }
                        } catch (InterruptedException ie) {
                            out.println("FAIL:Cancelled");
                            return;
                        }
                    }

                    Double x = null;
                    try {
                        x = Double.parseDouble(arg);
                    } catch (Exception e) {
                        out.println("UNDEF");
                        return;
                    }

                    if (x < 0) {
                        out.println("FAIL:x < 0 not allowed");
                    } else if (x == 0.0) {
                        out.println("UNDEF");
                    } else {
                        double res = Math.sqrt(x);
                        if ("fn2".equalsIgnoreCase(name))
                            res = res * 2.0; // different behavior
                        out.println("RESULT:" + Double.toString(res));
                    }
                } finally {
                    running.remove(id);
                }

            } else if (line.startsWith("CANCEL:")) {
                // CANCEL:<id>
                String id = line.substring("CANCEL:".length()).trim();
                Thread t = running.get(id);
                if (t != null) {
                    // interrupt the thread running the request
                    t.interrupt();
                    out.println("FAIL:Cancellation requested");
                } else {
                    out.println("FAIL:No running task with id " + id);
                }
            } else {
                out.println("FAIL:Unknown command");
            }
        } catch (IOException e) {
            System.err.println(name + " client handler error: " + e.getMessage());
        }
    }
}
