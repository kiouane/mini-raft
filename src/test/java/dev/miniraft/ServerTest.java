package dev.miniraft;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** Three real servers, talking over HTTP. */
@Timeout(60)
class ServerTest {

    @TempDir Path folder;
    private final HttpClient http = HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NORMAL).build();
    private final List<String> cluster = new ArrayList<>();
    private final Map<String, Server> running = new HashMap<>();

    @BeforeEach
    void startAll() throws IOException {
        List<ServerSocket> sockets = new ArrayList<>();
        for (int i = 0; i < 3; i++) sockets.add(new ServerSocket(0));
        for (ServerSocket socket : sockets) {
            cluster.add("127.0.0.1:" + socket.getLocalPort());
            socket.close();
        }
        for (String address : cluster) start(address);
    }

    @AfterEach
    void stopAll() throws IOException {
        for (Server server : running.values()) server.close();
    }

    @Test
    void survivesLosingItsLeaderThenCatchesUp() throws Exception {
        assertEquals(200, put(cluster.get(0), "ville", "Paris é\nligne 2"));
        // Every server gives the same answer, by sending us to the leader.
        for (String address : cluster) assertEquals("Paris é\nligne 2", get(address, "ville").body());

        String leader = leader();
        running.remove(leader).close();
        String survivor = running.keySet().iterator().next();
        assertEquals(200, put(survivor, "ville", "Créteil"));
        assertEquals("Créteil", get(survivor, "ville").body());

        start(leader);
        // Without the third server, the majority needs the one that just came back.
        running.remove(survivor).close();
        assertEquals("Créteil", get(leader, "ville").body());
    }

    @Test
    void refusesToAnswerWithoutAMajority() throws Exception {
        assertEquals(200, put(cluster.get(0), "a", "1"));
        for (String address : cluster.subList(1, 3)) running.remove(address).close();
        HttpClient noRedirect = HttpClient.newHttpClient();
        URI uri = URI.create("http://" + cluster.get(0) + "/kv/a");
        for (int i = 0; i < 5; i++) {
            int code = noRedirect.send(HttpRequest.newBuilder(uri).build(), HttpResponse.BodyHandlers.ofString())
                    .statusCode();
            assertTrue(code == 307 || code == 503 || code == 504, "got " + code);
        }
    }

    @Test
    void explainsBadRequests() throws Exception {
        assertEquals(200, put(cluster.get(0), "a", ""));
        assertEquals("", get(cluster.get(0), "a").body());
        assertEquals(404, get(cluster.get(0), "missing").statusCode());
        assertEquals(400, request(cluster.get(0), "a/b", "GET", "").statusCode());
        assertEquals(413, request(cluster.get(0), "a", "PUT", "x".repeat(10_001)).statusCode());
        assertEquals(405, request(cluster.get(0), "a", "DELETE", "").statusCode());
    }

    private void start(String address) throws IOException {
        Server server = new Server(address, cluster, folder.resolve(address.replace(':', '-')));
        server.start();
        running.put(address, server);
    }

    private String leader() throws Exception {
        for (String address : cluster) {
            HttpRequest status = HttpRequest.newBuilder(URI.create("http://" + address + "/status")).build();
            if (http.send(status, HttpResponse.BodyHandlers.ofString()).body().startsWith("LEADER")) return address;
        }
        throw new AssertionError("no leader");
    }

    private int put(String address, String key, String value) throws Exception {
        return retry(address, key, "PUT", value).statusCode();
    }

    private HttpResponse<String> get(String address, String key) throws Exception {
        return retry(address, key, "GET", "");
    }

    /** During an election, servers answer 503 or send us to a leader that is gone. Trying again is normal. */
    private HttpResponse<String> retry(String address, String key, String method, String body) throws Exception {
        for (int attempt = 0; ; attempt++) {
            try {
                HttpResponse<String> response = request(address, key, method, body);
                if (response.statusCode() < 500 && response.statusCode() != 307 || attempt == 50) return response;
            } catch (IOException e) {
                if (attempt == 50) throw e;
            }
            Thread.sleep(100);
        }
    }

    private HttpResponse<String> request(String address, String key, String method, String body) throws Exception {
        return http.send(HttpRequest.newBuilder(URI.create("http://" + address + "/kv/" + key))
                .method(method, HttpRequest.BodyPublishers.ofString(body)).build(),
                HttpResponse.BodyHandlers.ofString());
    }
}
