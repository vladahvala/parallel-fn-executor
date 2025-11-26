import java.io.*;
import java.net.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Mn — main coordinator.
 *
 * Protocol:
 * - REQUEST:<id>:<arg>
 * - CANCEL:<id>
 *
 * Input:
 * - Enter x (number / 'slow' / 'restart' / 'exit')
 * - Press Enter (empty line) anytime during a running call to open prompt:
 * (c)ontinue / (s)tatus / (x)cancel
 */
public class Mn {
    private static final String FN1_HOST = "localhost";
    private static final int FN1_PORT = 5001;
    private static final String FN2_HOST = "localhost";
    private static final int FN2_PORT = 5002;

    private static final long CALL_TIMEOUT_SECONDS = 10; // per whole cycle timeout

    // input queue: single reader thread pushes lines here
    private static final BlockingQueue<String> inputQueue = new LinkedBlockingQueue<>();

    // executor for calls
    private static final ExecutorService callExec = Executors.newCachedThreadPool();

    public static void main(String[] args) throws Exception {
        System.out.println("Mn started. fn1 -> " + FN1_HOST + ":" + FN1_PORT + ", fn2 -> " + FN2_HOST + ":" + FN2_PORT);
        // start input reader thread
        Thread inputReader = new Thread(() -> {
            try (BufferedReader br = new BufferedReader(new InputStreamReader(System.in))) {
                String line;
                while ((line = br.readLine()) != null) {
                    // push raw line (can be empty)
                    inputQueue.put(line);
                }
            } catch (IOException | InterruptedException e) {
                // exit
            }
        }, "InputReader");
        inputReader.setDaemon(true);
        inputReader.start();

        outer: while (true) {
            String x = null;
            // prompt for x (skip empty lines here)
            while (true) {
                System.out.print("\nEnter x (number / 'slow' / 'restart' / 'exit'): ");
                String line = takeInputBlocking();
                if (line == null) {
                    // EOF
                    break outer;
                }
                line = line.trim();
                if (line.isEmpty()) {
                    // ignore empty while waiting for x
                    continue;
                }
                x = line;
                break;
            }

            if (x.equalsIgnoreCase("exit")) {
                System.out.println("Exit requested.");
                shutdown();
                break;
            }
            if (x.equalsIgnoreCase("restart")) {
                System.out.println("Restarting cycle (no-op here). Continue by entering new x.");
                continue;
            }

            // після зчитування x
            final String arg1 = x; // final копія для fn1
            final String arg2 = x; // final копія для fn2

            // унікальні id для кожного виклику
            final String id1 = UUID.randomUUID().toString();
            final String id2 = UUID.randomUUID().toString();

            // створюємо futures
            CompletableFuture<ResponseRecord> cf1 = CompletableFuture
                    .supplyAsync(() -> callFn(FN1_HOST, FN1_PORT, id1, arg1), callExec);
            CompletableFuture<ResponseRecord> cf2 = CompletableFuture
                    .supplyAsync(() -> callFn(FN2_HOST, FN2_PORT, id2, arg2), callExec);

            long deadline = System.currentTimeMillis() + CALL_TIMEOUT_SECONDS * 1000L;
            AtomicBoolean cancelRequested = new AtomicBoolean(false);

            ResponseRecord r1 = null, r2 = null;

            // wait loop: check futures, timeouts, and inputQueue for prompt (empty line)
            while (System.currentTimeMillis() < deadline) {
                try {
                    // try to get results quickly if done
                    if (cf1.isDone() && r1 == null) {
                        r1 = cf1.getNow(null);
                    }
                    if (cf2.isDone() && r2 == null) {
                        r2 = cf2.getNow(null);
                    }
                } catch (CompletionException ce) {
                    // will be handled when get() later
                }

                // if both done - break
                if ((r1 != null || cf1.isDone()) && (r2 != null || cf2.isDone())) {
                    break;
                }

                // poll input queue with small timeout to be responsive
                String in = null;
                try {
                    long waitMs = Math.max(50, Math.min(500, deadline - System.currentTimeMillis()));
                    in = inputQueue.poll(waitMs, TimeUnit.MILLISECONDS);
                } catch (InterruptedException ie) {
                    // restore
                    Thread.currentThread().interrupt();
                    break;
                }
                if (in != null) {
                    // empty line => prompt request
                    if (in.trim().isEmpty()) {
                        // show prompt and read next command from queue
                        String opt = handlePromptBlocking();
                        if (opt == null) {
                            // no input -> continue waiting
                            continue;
                        }
                        opt = opt.trim().toLowerCase();
                        if ("x".equals(opt)) {
                            System.out.println("User chose CANCEL via prompt.");
                            cancelRequested.set(true);
                            break;
                        } else if ("s".equals(opt)) {
                            // print status
                            System.out.println("Status:");
                            printPartialSafe(cf1, r1, cf2, r2);
                            // continue waiting
                        } else {
                            System.out.println("Continuing as requested.");
                            // continue waiting
                        }
                    } else {
                        // non-empty line typed during waiting: interpret as other command
                        String cmd = in.trim().toLowerCase();
                        if (cmd.equals("exit")) {
                            System.out.println("Exit requested.");
                            cancelRequested.set(true);
                            shutdown();
                            break outer;
                        } else if (cmd.equals("restart")) {
                            System.out.println("Restart requested.");
                            cancelRequested.set(true);
                            break;
                        } else {
                            System.out.println("Ignored input during wait: " + in);
                        }
                    }
                }
            } // end wait-loop

            // deadline check: if time expired
            if (System.currentTimeMillis() >= deadline) {
                System.out.println("Overall timeout reached for this cycle.");
                cancelRequested.set(true);
            }

            // If cancel requested -> send cancels and cancel futures
            if (cancelRequested.get()) {
                // cancel futures
                cf1.cancel(true);
                cf2.cancel(true);
                // best-effort send cancel to servers
                sendCancel(FN1_HOST, FN1_PORT, id1);
                sendCancel(FN2_HOST, FN2_PORT, id2);

                // try to get partial results quickly (non-blocking)
                r1 = getIfCompleted(cf1, r1);
                r2 = getIfCompleted(cf2, r2);

                System.out.println("Cancelled by user/timeout. Partial results:");
                printPartial(r1, r2);
                continue; // start next cycle
            }

            // otherwise, attempt to obtain results (with small remaining time)
            long remaining = Math.max(0, deadline - System.currentTimeMillis());
            try {
                if (r1 == null) {
                    r1 = cf1.get(remaining, TimeUnit.MILLISECONDS);
                }
            } catch (CancellationException ce) {
                System.out.println("fn1 cancelled");
            } catch (TimeoutException te) {
                System.out.println("Timeout getting fn1 at final step");
                cf1.cancel(true);
            } catch (Exception e) {
                System.out.println("fn1 exception: " + e.getMessage());
            }

            try {
                if (r2 == null) {
                    long rem2 = Math.max(0, deadline - System.currentTimeMillis());
                    r2 = cf2.get(rem2, TimeUnit.MILLISECONDS);
                }
            } catch (CancellationException ce) {
                System.out.println("fn2 cancelled");
            } catch (TimeoutException te) {
                System.out.println("Timeout getting fn2 at final step");
                cf2.cancel(true);
            } catch (Exception e) {
                System.out.println("fn2 exception: " + e.getMessage());
            }

            // final combine / print
            if (r1 != null && r2 != null && "RESULT".equals(r1.type) && "RESULT".equals(r2.type)) {
                System.out.println("Both results received:");
                System.out.println("fn1 -> " + r1.value);
                System.out.println("fn2 -> " + r2.value);
                // try numeric combine
                try {
                    double v1 = Double.parseDouble(r1.value);
                    double v2 = Double.parseDouble(r2.value);
                    double combined = v1 + v2; // example operation
                    System.out.println("Combined (sum) = " + combined);
                } catch (Exception e) {
                    System.out.println("Cannot combine numerically; raw values shown.");
                }
            } else {
                System.out.println("Did not get both successful results. Details:");
                printPartial(r1, r2);
            }

        } // end outer

        System.out.println("Mn exiting.");
        shutdown();
    }

    // blocking take from input queue (handles interrupt)
    private static String takeInputBlocking() {
        try {
            return inputQueue.take();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        }
    }

    // When prompt requested (empty line), ask user options and read next non-empty
    // line (blocking)
    private static String handlePromptBlocking() {
        System.out.println("\nUser prompt: choose action: (c)ontinue / (s)tatus / (x)cancel");
        while (true) {
            String opt = takeInputBlocking();
            if (opt == null)
                return null;
            if (opt.trim().isEmpty()) {
                // ignore empty lines in prompt (user pressed enter again)
                continue;
            }
            return opt.trim();
        }
    }

    private static ResponseRecord getIfCompleted(CompletableFuture<ResponseRecord> cf, ResponseRecord existing) {
        if (existing != null)
            return existing;
        if (cf.isDone() && !cf.isCompletedExceptionally()) {
            try {
                return cf.getNow(null);
            } catch (CompletionException e) {
                return null;
            }
        }
        return null;
    }

    private static void printPartialSafe(CompletableFuture<ResponseRecord> cf1, ResponseRecord r1,
            CompletableFuture<ResponseRecord> cf2, ResponseRecord r2) {
        ResponseRecord a = getIfCompleted(cf1, r1);
        ResponseRecord b = getIfCompleted(cf2, r2);
        printPartial(a, b);
    }

    private static void printPartial(ResponseRecord r1, ResponseRecord r2) {
        System.out.println("fn1: " + (r1 == null ? "no response yet" : r1));
        System.out.println("fn2: " + (r2 == null ? "no response yet" : r2));
    }

    // call function server: connect, send REQUEST:<id>:<arg>, read single line
    // response
    private static ResponseRecord callFn(String host, int port, String id, String arg) {
        Socket socket = null;
        try {
            socket = new Socket();
            socket.connect(new InetSocketAddress(host, port), 3000); // connect timeout 3s
            socket.setSoTimeout(2000); // read timeout 2s (we will loop)
            PrintWriter out = new PrintWriter(socket.getOutputStream(), true);
            BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream()));

            out.println("REQUEST:" + id + ":" + arg);
            // read loop until EOF or line
            String resp = null;
            long start = System.currentTimeMillis();
            while (true) {
                try {
                    resp = in.readLine();
                    if (resp != null)
                        break;
                } catch (SocketTimeoutException ste) {
                    // try again; but check interrupt
                }
                // check interruption
                if (Thread.currentThread().isInterrupted()) {
                    try {
                        socket.close();
                    } catch (IOException ignore) {
                    }
                    return new ResponseRecord("FAIL", null, "cancelled");
                }
                // small heartbeat sleep to avoid busy loop
                if (System.currentTimeMillis() - start > CALL_TIMEOUT_SECONDS * 1000L) {
                    try {
                        socket.close();
                    } catch (IOException ignore) {
                    }
                    return new ResponseRecord("FAIL", null, "socket read timeout overall");
                }
            }

            if (resp == null)
                return new ResponseRecord("FAIL", null, "no response");

            if (resp.startsWith("RESULT:")) {
                String v = resp.substring("RESULT:".length()).trim();
                return new ResponseRecord("RESULT", v, null);
            } else if (resp.startsWith("FAIL:")) {
                String err = resp.substring("FAIL:".length()).trim();
                return new ResponseRecord("FAIL", null, err);
            } else if (resp.startsWith("UNDEF")) {
                return new ResponseRecord("UNDEF", null, null);
            } else {
                return new ResponseRecord("FAIL", null, "unknown response: " + resp);
            }
        } catch (IOException ioe) {
            if (Thread.currentThread().isInterrupted()) {
                return new ResponseRecord("FAIL", null, "cancelled");
            }
            return new ResponseRecord("FAIL", null, "io error: " + ioe.getMessage());
        } finally {
            if (socket != null) {
                try {
                    socket.close();
                } catch (IOException ignore) {
                }
            }
        }
    }

    // best-effort: connect and send CANCEL:<id>
    private static void sendCancel(String host, int port, String id) {
        try (Socket s = new Socket()) {
            s.connect(new InetSocketAddress(host, port), 2000);
            PrintWriter out = new PrintWriter(s.getOutputStream(), true);
            out.println("CANCEL:" + id);
            // don't bother reading reply
        } catch (IOException e) {
            // ignore
        }
    }

    private static void shutdown() {
        try {
            callExec.shutdownNow();
        } catch (Exception e) {
            // ignore
        }
    }

    // simple holder for response
    static class ResponseRecord {
        String type; // RESULT / FAIL / UNDEF
        String value;
        String error;

        ResponseRecord(String type, String value, String error) {
            this.type = type;
            this.value = value;
            this.error = error;
        }

        public String toString() {
            if ("RESULT".equals(type))
                return "RESULT: " + value;
            if ("FAIL".equals(type))
                return "FAIL: " + error;
            return "UNDEF";
        }
    }
}
