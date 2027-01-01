package dev.miniraft;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * A key-value store copied on every server of the cluster. Any server accepts PUT and GET on /kv/{key}, and
 * redirects to the leader when needed.
 */
public final class Server implements AutoCloseable {

    private static final int MAX_VALUE_BYTES = 10_000;
    private static final Duration ANSWER_LIMIT = Duration.ofSeconds(3);

    private interface Event {
        void run() throws IOException;
    }

    private record Request(String command, CompletableFuture<String> answer) {}

    private record Waiting(long term, CompletableFuture<String> answer) {}

    private final Journal journal;
    private final RaftNode node;
    private final HttpServer http;
    private final HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofMillis(300)).build();
    private final LinkedBlockingQueue<Event> events = new LinkedBlockingQueue<>();
    private final Thread thread = new Thread(this::run);
    private volatile boolean closed;

    // Only used by the server's own thread, so no locks are needed.
    private final Map<String, String> data = new HashMap<>();
    private final Map<Long, Waiting> waiting = new HashMap<>();
    private final List<Request> requests = new ArrayList<>();

    /** @param cluster every server's "host:port", including this one */
    public Server(String address, List<String> cluster, Path folder) throws IOException {
        if (!cluster.contains(address)) throw new IllegalArgumentException(address + " is not in the cluster");
        journal = new Journal(folder.resolve("raft.log"));
        List<String> others = cluster.stream().filter(other -> !other.equals(address)).toList();
        node = new RaftNode(address, others, journal, this::send, this::apply, new Random(), now());
        URI self = URI.create("http://" + address);
        http = HttpServer.create(new InetSocketAddress(self.getHost(), self.getPort()), 0);
        http.setExecutor(Executors.newVirtualThreadPerTaskExecutor());
        http.createContext("/raft", this::receive);
        http.createContext("/kv/", this::keyValue);
        http.createContext("/status", this::status);
    }

    public void start() {
        thread.start();
        http.start();
    }

    private void run() {
        try {
            while (!closed) {
                Event event = events.poll(10, TimeUnit.MILLISECONDS);
                node.tick(now());
                // Take everything that is waiting, so that many requests share a single write to disk.
                for (; event != null; event = events.poll()) event.run();
                proposeRequests();
            }
        } catch (IOException e) {
            // We no longer know what is on disk. Stopping is safe: the others carry on without us.
            e.printStackTrace();
            Runtime.getRuntime().halt(1);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void proposeRequests() throws IOException {
        if (requests.isEmpty()) return;
        List<Request> batch = List.copyOf(requests);
        requests.clear();
        // Registered before proposing, because a cluster of one commits at once.
        long first = node.lastIndex() + 1;
        for (int i = 0; i < batch.size(); i++) {
            if (node.role() == RaftNode.Role.LEADER) {
                waiting.put(first + i, new Waiting(node.term(), batch.get(i).answer()));
            } else {
                batch.get(i).answer().completeExceptionally(new NotLeader(node.leader()));
            }
        }
        node.propose(batch.stream().map(Request::command).toList());
    }

    /** The leader changed before the request entered the log, so nothing happened. */
    private static final class NotLeader extends Exception {
        final String leader;

        NotLeader(String leader) {
            this.leader = leader;
        }
    }

    private void apply(long index, Entry entry) {
        String result = "";
        if (!entry.command().equals(RaftNode.NOTHING)) {
            String[] parts = entry.command().split("\n", 3);
            if (parts[0].equals("PUT")) data.put(parts[1], parts[2]);
            result = data.get(parts[1]);
        }
        Waiting request = waiting.remove(index);
        if (request == null) return;
        if (request.term() == entry.term()) {
            request.answer().complete(result);
        } else {
            // Another leader put something else at this place: our entry was erased.
            request.answer().completeExceptionally(new NotLeader(node.leader()));
        }
    }

    private void send(String to, Message message) {
        try {
            HttpRequest request = HttpRequest.newBuilder(URI.create("http://" + to + "/raft"))
                    .timeout(Duration.ofSeconds(1))
                    .POST(HttpRequest.BodyPublishers.ofByteArray(message.toBytes())).build();
            // Lost messages are normal: Raft sends again.
            client.sendAsync(request, HttpResponse.BodyHandlers.discarding());
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }

    private void receive(HttpExchange exchange) throws IOException {
        Message message = Message.fromBytes(exchange.getRequestBody().readAllBytes());
        events.add(() -> node.receive(message));
        answer(exchange, 200, "");
    }

    private void keyValue(HttpExchange exchange) throws IOException {
        String key = exchange.getRequestURI().getPath().substring("/kv/".length());
        if (!key.matches("[A-Za-z0-9._-]{1,200}")) {
            answer(exchange, 400, "a key has 1 to 200 letters, digits, dots, dashes or underscores");
            return;
        }
        String command;
        switch (exchange.getRequestMethod()) {
            // Reads go through the log too. Otherwise a leader cut off from the others could answer with old data.
            case "GET" -> command = "GET\n" + key;
            case "PUT" -> {
                byte[] value = exchange.getRequestBody().readNBytes(MAX_VALUE_BYTES + 1);
                if (value.length > MAX_VALUE_BYTES) {
                    answer(exchange, 413, "a value has at most " + MAX_VALUE_BYTES + " bytes");
                    return;
                }
                command = "PUT\n" + key + "\n" + new String(value, StandardCharsets.UTF_8);
            }
            default -> {
                answer(exchange, 405, "use GET or PUT");
                return;
            }
        }
        CompletableFuture<String> answer = new CompletableFuture<>();
        events.add(() -> requests.add(new Request(command, answer)));
        try {
            String value = answer.get(ANSWER_LIMIT.toMillis(), TimeUnit.MILLISECONDS);
            if (value == null) answer(exchange, 404, "no such key");
            else answer(exchange, 200, value);
        } catch (ExecutionException e) {
            String leader = ((NotLeader) e.getCause()).leader;
            if (leader == null) {
                answer(exchange, 503, "no leader for now, try again");
            } else {
                exchange.getResponseHeaders().add("Location", "http://" + leader + exchange.getRequestURI());
                answer(exchange, 307, "the leader is " + leader);
            }
        } catch (TimeoutException e) {
            answer(exchange, 504, "no majority answered in time: the write may or may not happen");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void status(HttpExchange exchange) throws IOException {
        CompletableFuture<String> status = new CompletableFuture<>();
        events.add(() -> status.complete("%s term=%d leader=%s committed=%d keys=%d data=%08x".formatted(
                node.role(), node.term(), node.leader(), node.commitIndex(), data.size(), data.hashCode())));
        answer(exchange, 200, status.orTimeout(3, TimeUnit.SECONDS).exceptionally(e -> "STOPPED").join());
    }

    private static void answer(HttpExchange exchange, int code, String text) throws IOException {
        byte[] body = text.getBytes(StandardCharsets.UTF_8);
        try (exchange) {
            exchange.sendResponseHeaders(code, body.length == 0 ? -1 : body.length);
            if (body.length > 0) exchange.getResponseBody().write(body);
        }
    }

    private static long now() {
        return System.nanoTime() / 1_000_000;
    }

    @Override
    public void close() throws IOException {
        closed = true;
        http.stop(0);
        try {
            thread.join();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        client.shutdownNow();
        journal.close();
    }

    /** Arguments: this server's address, every address separated by commas, and the data folder. */
    public static void main(String[] args) throws IOException {
        new Server(args[0], List.of(args[1].split(",")), Path.of(args[2])).start();
    }
}
