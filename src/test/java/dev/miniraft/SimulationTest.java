package dev.miniraft;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Random;
import org.junit.jupiter.api.Test;

/**
 * Runs whole clusters in simulated time, with lost, late and repeated messages, split networks and crashes.
 * The seed decides everything, so any failure can be replayed exactly.
 */
class SimulationTest {

    private static final int CLUSTERS = 400;
    private static final int TROUBLE_MS = 30_000;
    private static final int CALM_MS = 5_000;

    @Test
    void neverLosesOrContradictsACommittedEntry() throws IOException {
        long committed = 0;
        long elections = 0;
        for (int seed = 0; seed < CLUSTERS; seed++) {
            Simulation simulation = new Simulation(seed, seed % 2 == 0 ? 3 : 5);
            try {
                simulation.run();
            } catch (AssertionError | RuntimeException e) {
                throw new AssertionError("seed " + seed + ": " + e.getMessage(), e);
            }
            committed += simulation.truth.size();
            elections += simulation.leaders.size();
        }
        System.out.printf("SimulationTest: %d clusters, %d elections won, %d committed entries, 0 lost%n",
                CLUSTERS, elections, committed);
    }

    /** Keeps what was saved when its server crashes. */
    private static final class Memory implements Storage {
        private long term;
        private String votedFor;
        private final List<Entry> entries = new ArrayList<>();

        @Override
        public void saveVote(long newTerm, String candidate) {
            term = newTerm;
            votedFor = candidate;
        }

        @Override
        public void saveEntries(long firstIndex, List<Entry> added) {
            entries.subList((int) firstIndex - 1, entries.size()).clear();
            entries.addAll(added);
        }

        @Override
        public long term() {
            return term;
        }

        @Override
        public String votedFor() {
            return votedFor;
        }

        @Override
        public List<Entry> entries() {
            return List.copyOf(entries);
        }
    }

    private static final class Simulation {

        private record Delivery(long time, long order, String to, Message message) {}

        private final Random random;
        private final List<String> ids = new ArrayList<>();
        private final Map<String, Memory> disks = new HashMap<>();
        /** Crashed servers are absent. */
        private final Map<String, RaftNode> running = new HashMap<>();
        private final Map<String, Integer> side = new HashMap<>();
        private final Map<String, Long> applied = new HashMap<>();
        private final PriorityQueue<Delivery> network = new PriorityQueue<>(
                Comparator.comparingLong(Delivery::time).thenComparingLong(Delivery::order));
        private long now;
        private long sent;
        private int proposed;
        private boolean trouble = true;

        final Map<Long, String> leaders = new HashMap<>();
        /** Every entry ever committed by anyone, in order. */
        final List<Entry> truth = new ArrayList<>();

        Simulation(long seed, int size) {
            random = new Random(seed);
            for (int i = 0; i < size; i++) ids.add("server-" + i);
            for (String id : ids) {
                disks.put(id, new Memory());
                side.put(id, 0);
                start(id);
            }
        }

        void run() throws IOException {
            while (now < TROUBLE_MS) step();

            // Once the trouble ends, the cluster must recover by itself.
            trouble = false;
            for (String id : ids) {
                side.put(id, 0);
                if (!running.containsKey(id)) start(id);
            }
            int before = truth.size();
            while (now < TROUBLE_MS + CALM_MS) step();
            assertTrue(truth.size() > before, "no progress after the trouble ended");
            // Stop sending commands, to let every server catch up.
            for (long end = now + 1_000; now < end; ) advance();
            for (String id : ids) assertEquals(truth.size(), applied.get(id), id + " did not catch up");
        }

        private void step() throws IOException {
            if (trouble) causeTrouble();
            if (random.nextInt(20) == 0) {
                // Ask anyone who believes to be the leader, even wrongly.
                for (RaftNode node : List.copyOf(running.values())) {
                    if (node.role() == RaftNode.Role.LEADER) node.propose(List.of("command-" + proposed++));
                }
            }
            advance();
        }

        private void causeTrouble() {
            if (random.nextInt(1_000) == 0) {
                for (String id : ids) side.put(id, random.nextInt(2));
            }
            if (random.nextInt(1_000) == 0) ids.forEach(id -> side.put(id, 0));
            String victim = ids.get(random.nextInt(ids.size()));
            if (random.nextInt(800) == 0) running.remove(victim);
            if (random.nextInt(50) == 0 && !running.containsKey(victim)) start(victim);
        }

        private void advance() throws IOException {
            now++;
            while (!network.isEmpty() && network.peek().time() <= now) {
                Delivery delivery = network.poll();
                RaftNode node = running.get(delivery.to());
                if (node != null) node.receive(delivery.message());
            }
            for (RaftNode node : List.copyOf(running.values())) node.tick(now);
            for (var server : running.entrySet()) {
                if (server.getValue().role() != RaftNode.Role.LEADER) continue;
                String other = leaders.putIfAbsent(server.getValue().term(), server.getKey());
                assertTrue(other == null || other.equals(server.getKey()),
                        "two leaders in term " + server.getValue().term());
            }
        }

        private void start(String id) {
            applied.put(id, 0L);
            List<String> others = ids.stream().filter(other -> !other.equals(id)).toList();
            running.put(id, new RaftNode(id, others, disks.get(id), (to, message) -> send(id, to, message),
                    (index, entry) -> check(id, index, entry), random, now));
        }

        private void send(String from, String to, Message message) {
            if (!side.get(from).equals(side.get(to))) return;
            if (trouble && random.nextInt(10) == 0) return;
            int copies = trouble && random.nextInt(20) == 0 ? 2 : 1;
            for (int i = 0; i < copies; i++) {
                int delay = trouble && random.nextInt(20) == 0 ? random.nextInt(1_000) : random.nextInt(1, 15);
                network.add(new Delivery(now + delay, sent++, to, message));
            }
        }

        private void check(String id, long index, Entry entry) {
            assertEquals(applied.put(id, index) + 1, index, id + " skipped or repeated an entry");
            if (index > truth.size()) truth.add(entry);
            assertEquals(truth.get((int) index - 1), entry, id + " committed something else at " + index);
        }
    }
}
