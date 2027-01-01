package dev.miniraft;

import dev.miniraft.Message.AppendReply;
import dev.miniraft.Message.AppendRequest;
import dev.miniraft.Message.VoteReply;
import dev.miniraft.Message.VoteRequest;
import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.function.BiConsumer;

/**
 * The Raft algorithm for one server. It has no threads, clock or network of its own: it only reacts to tick,
 * receive and propose. That is what lets the tests replay thousands of crashes and network failures exactly.
 * Not thread-safe.
 */
public final class RaftNode {

    public enum Role { FOLLOWER, CANDIDATE, LEADER }

    /** Called once per entry, in order, when it is stored by a majority and can no longer be lost. */
    public interface Committed {
        void apply(long index, Entry entry);
    }

    static final int HEARTBEAT_MS = 50;
    static final int MIN_ELECTION_MS = 300;
    static final int MAX_ELECTION_MS = 600;
    private static final int MAX_ENTRIES_PER_MESSAGE = 500;
    /** A new leader starts with an entry that does nothing, so that it can commit what came before it. */
    static final String NOTHING = "";

    private final String id;
    private final List<String> others;
    private final Storage storage;
    private final BiConsumer<String, Message> network;
    private final Committed committed;
    private final Random random;

    private long term;
    private String votedFor;
    /** Index 0 is a placeholder, so that the first real entry has index 1. */
    private final List<Entry> log = new ArrayList<>();
    private long commitIndex;

    private Role role = Role.FOLLOWER;
    private String leader;
    private final Set<String> votes = new HashSet<>();
    private final Map<String, Long> nextIndex = new HashMap<>();
    private final Map<String, Long> matchIndex = new HashMap<>();
    private long now;
    private long electionAt;
    private long heartbeatAt;

    public RaftNode(String id, List<String> others, Storage storage, BiConsumer<String, Message> network,
                    Committed committed, Random random, long now) {
        this.id = id;
        this.others = List.copyOf(others);
        this.storage = storage;
        this.network = network;
        this.committed = committed;
        this.random = random;
        this.now = now;
        term = storage.term();
        votedFor = storage.votedFor();
        log.add(new Entry(0, NOTHING));
        log.addAll(storage.entries());
        postponeElection();
    }

    /** Call often, with the current time in milliseconds. */
    public void tick(long time) throws IOException {
        now = time;
        if (role == Role.LEADER) {
            if (now >= heartbeatAt) sendToAll();
        } else if (now >= electionAt) {
            startElection();
        }
    }

    /** Adds commands to the log. Returns the index of the first, or -1 if this server is not the leader. */
    public long propose(List<String> commands) throws IOException {
        if (role != Role.LEADER) return -1;
        long first = log.size();
        List<Entry> entries = commands.stream().map(command -> new Entry(term, command)).toList();
        storage.saveEntries(first, entries);
        log.addAll(entries);
        sendToAll();
        commitWhatAMajorityHas();
        return first;
    }

    public void receive(Message message) throws IOException {
        if (message.term() > term) {
            // Someone is ahead of us, so whatever we were doing is outdated.
            role = Role.FOLLOWER;
            leader = null;
            setVote(message.term(), null);
        }
        switch (message) {
            case VoteRequest request -> handle(request);
            case VoteReply reply -> handle(reply);
            case AppendRequest request -> handle(request);
            case AppendReply reply -> handle(reply);
        }
    }

    private void startElection() throws IOException {
        role = Role.CANDIDATE;
        leader = null;
        setVote(term + 1, id);
        votes.clear();
        votes.add(id);
        postponeElection();
        for (String other : others) network.accept(other, new VoteRequest(term, id, lastIndex(), termAt(lastIndex())));
        if (isMajority(votes.size())) becomeLeader();
    }

    private void handle(VoteRequest request) throws IOException {
        // Never elect a server whose log is behind ours: it could be missing committed entries.
        boolean recentEnough = request.lastTerm() > termAt(lastIndex())
                || request.lastTerm() == termAt(lastIndex()) && request.lastIndex() >= lastIndex();
        boolean granted = request.term() == term && recentEnough
                && (votedFor == null || votedFor.equals(request.from()));
        if (granted) {
            // Saved before answering: after a crash, we must not vote for someone else in the same term.
            setVote(term, request.from());
            postponeElection();
        }
        network.accept(request.from(), new VoteReply(term, id, granted));
    }

    private void handle(VoteReply reply) throws IOException {
        if (role != Role.CANDIDATE || reply.term() != term || !reply.granted()) return;
        votes.add(reply.from());
        if (isMajority(votes.size())) becomeLeader();
    }

    private void becomeLeader() throws IOException {
        role = Role.LEADER;
        leader = id;
        for (String other : others) {
            nextIndex.put(other, (long) log.size());
            matchIndex.put(other, 0L);
        }
        propose(List.of(NOTHING));
    }

    private void handle(AppendRequest request) throws IOException {
        if (request.term() < term) {
            network.accept(request.from(), new AppendReply(term, id, false, 0));
            return;
        }
        role = Role.FOLLOWER;
        leader = request.from();
        postponeElection();
        long previous = request.previousIndex();
        if (previous > lastIndex() || termAt(previous) != request.previousTerm()) {
            network.accept(leader, new AppendReply(term, id, false, lastPossibleMatch(previous)));
            return;
        }
        List<Entry> entries = request.entries();
        int known = 0;
        while (known < entries.size() && previous + 1 + known <= lastIndex()
                && termAt(previous + 1 + known) == entries.get(known).term()) {
            known++;
        }
        // Only erase on a real difference: this may be an old message, with fewer entries than we already have.
        if (known < entries.size()) {
            long first = previous + 1 + known;
            List<Entry> added = entries.subList(known, entries.size());
            storage.saveEntries(first, added);
            log.subList((int) first, log.size()).clear();
            log.addAll(added);
        }
        long same = previous + entries.size();
        commit(Math.min(request.commitIndex(), same));
        network.accept(leader, new AppendReply(term, id, true, same));
    }

    /** Skips a whole term at a time: going back one entry at a time can take longer than the time between failures. */
    private long lastPossibleMatch(long previous) {
        if (previous > lastIndex()) return lastIndex();
        long index = previous;
        while (index > commitIndex && termAt(index) == termAt(previous)) index--;
        return index;
    }

    private void handle(AppendReply reply) {
        if (role != Role.LEADER || reply.term() != term) return;
        String other = reply.from();
        long match = matchIndex.get(other);
        if (reply.success() && reply.index() > match) {
            matchIndex.put(other, reply.index());
            nextIndex.put(other, reply.index() + 1);
            commitWhatAMajorityHas();
            if (reply.index() < lastIndex()) sendTo(other);
        } else if (!reply.success() && reply.index() >= match && reply.index() + 1 < nextIndex.get(other)) {
            // Only when it takes us further back. Answering every refusal would start endless parallel searches.
            nextIndex.put(other, reply.index() + 1);
            sendTo(other);
        }
    }

    private void sendToAll() {
        heartbeatAt = now + HEARTBEAT_MS;
        for (String other : others) sendTo(other);
    }

    private void sendTo(String other) {
        long next = nextIndex.get(other);
        long end = Math.min(log.size(), next + MAX_ENTRIES_PER_MESSAGE);
        List<Entry> entries = List.copyOf(log.subList((int) next, (int) end));
        network.accept(other, new AppendRequest(term, id, next - 1, termAt(next - 1), entries, commitIndex));
    }

    private void commitWhatAMajorityHas() {
        for (long index = lastIndex(); index > commitIndex; index--) {
            // Entries from earlier terms are not safe yet, even on a majority (figure 8 of the Raft paper).
            if (termAt(index) != term) return;
            long candidate = index;
            long copies = 1 + matchIndex.values().stream().filter(match -> match >= candidate).count();
            if (isMajority(copies)) {
                commit(index);
                return;
            }
        }
    }

    private void commit(long index) {
        while (commitIndex < index) {
            commitIndex++;
            committed.apply(commitIndex, log.get((int) commitIndex));
        }
    }

    private void setVote(long newTerm, String candidate) throws IOException {
        storage.saveVote(newTerm, candidate);
        term = newTerm;
        votedFor = candidate;
    }

    /** Random, so that servers rarely start an election at the same time and split the votes. */
    private void postponeElection() {
        electionAt = now + random.nextInt(MIN_ELECTION_MS, MAX_ELECTION_MS);
    }

    private boolean isMajority(long count) {
        return count > (others.size() + 1) / 2;
    }

    public long lastIndex() {
        return log.size() - 1;
    }

    private long termAt(long index) {
        return log.get((int) index).term();
    }

    public Role role() {
        return role;
    }

    public long term() {
        return term;
    }

    /** The current leader's id, or null if unknown. */
    public String leader() {
        return leader;
    }

    public long commitIndex() {
        return commitIndex;
    }
}
