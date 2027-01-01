package dev.miniraft;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

/** Three servers in three processes. A client writes without stopping while the leader is killed, 10 times. */
public final class Demo {

    private static final List<String> CLUSTER = List.of("127.0.0.1:7101", "127.0.0.1:7102", "127.0.0.1:7103");
    private static final int KILLS = 10;
    private static final int CALM_MS = 1_500;

    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofMillis(300)).build();
    private final Map<String, Process> processes = new HashMap<>();
    private final Path folder = Files.createTempDirectory("mini-raft");
    private int written;
    private String target = CLUSTER.get(0);

    private Demo() throws IOException {}

    public static void main(String[] args) throws Exception {
        Demo demo = new Demo();
        try {
            demo.run();
        } finally {
            demo.cleanUp();
        }
    }

    private void run() throws Exception {
        for (String address : CLUSTER) start(address);
        write();
        long[] outages = new long[KILLS];
        for (int kill = 0; kill < KILLS; kill++) {
            writeFor(CALM_MS);
            // The last write succeeded, so this is the current leader.
            String leader = target;
            long start = System.nanoTime();
            processes.remove(leader).destroyForcibly().waitFor();
            write();
            outages[kill] = (System.nanoTime() - start) / 1_000_000;
            writeFor(CALM_MS / 3);
            start(leader);
        }
        writeFor(CALM_MS);

        int lost = 0;
        for (int i = 0; i < written; i++) {
            if (!Integer.toString(i).equals(request("GET", "key-" + i, ""))) lost++;
        }
        Thread.sleep(500);
        long copies = CLUSTER.stream().map(this::data).distinct().count();
        System.out.println("Time without a leader after each kill, in ms: " + Arrays.toString(outages));
        Arrays.sort(outages);
        System.out.printf("Median %d ms, longest %d ms%n", outages[KILLS / 2], outages[KILLS - 1]);
        System.out.printf("%d confirmed writes, %d lost, %s%n", written, lost,
                copies == 1 ? "3 identical copies" : "THE COPIES DIFFER");
    }

    private void writeFor(int millis) throws InterruptedException {
        for (long end = System.currentTimeMillis() + millis; System.currentTimeMillis() < end; ) write();
    }

    private void write() throws InterruptedException {
        request("PUT", "key-" + written, Integer.toString(written));
        written++;
    }

    /** Tries until it works, following the servers' directions to the leader. */
    private String request(String method, String key, String body) throws InterruptedException {
        for (long end = System.currentTimeMillis() + 20_000; System.currentTimeMillis() < end; ) {
            try {
                HttpResponse<String> response = http.send(HttpRequest.newBuilder(
                        URI.create("http://" + target + "/kv/" + key)).timeout(Duration.ofSeconds(4))
                        .method(method, HttpRequest.BodyPublishers.ofString(body)).build(),
                        HttpResponse.BodyHandlers.ofString());
                if (response.statusCode() == 200) return response.body();
                if (response.statusCode() == 404) return null;
                if (response.statusCode() == 307) {
                    String leader = URI.create(response.headers().firstValue("Location").orElseThrow()).getAuthority();
                    if (processes.containsKey(leader)) {
                        target = leader;
                        continue;
                    }
                }
            } catch (IOException e) {
                target = CLUSTER.get((CLUSTER.indexOf(target) + 1) % CLUSTER.size());
            }
            Thread.sleep(10);
        }
        throw new IllegalStateException("the cluster did not answer for 20 s");
    }

    private String data(String address) {
        try {
            String status = http.send(HttpRequest.newBuilder(URI.create("http://" + address + "/status")).build(),
                    HttpResponse.BodyHandlers.ofString()).body();
            return status.substring(status.indexOf("keys="));
        } catch (IOException | InterruptedException e) {
            return address + " did not answer";
        }
    }

    private void start(String address) throws IOException {
        processes.put(address, new ProcessBuilder(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-cp", Path.of(URI.create(Demo.class.getProtectionDomain().getCodeSource().getLocation().toString()))
                        .toString(),
                Server.class.getName(), address, String.join(",", CLUSTER),
                folder.resolve(address.replace(':', '-')).toString()).inheritIO().start());
    }

    private void cleanUp() throws IOException, InterruptedException {
        for (Process process : processes.values()) process.destroyForcibly().waitFor();
        try (Stream<Path> paths = Files.walk(folder)) {
            for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) Files.delete(path);
        }
    }
}
