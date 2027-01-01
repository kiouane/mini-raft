package dev.miniraft;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Figure 8 of the Raft paper: too rare for the simulation to meet by chance, so it is set up by hand. */
class OldTermTest {

    @Test
    void anOldEntryOnAMajorityIsNotCommittedUntilANewOneIs(@TempDir Path folder) throws IOException {
        try (Journal journal = new Journal(folder.resolve("raft.log"))) {
            journal.saveVote(3, null);
            journal.saveEntries(1, List.of(new Entry(2, "old")));
        }
        try (Journal journal = new Journal(folder.resolve("raft.log"))) {
            List<String> committed = new ArrayList<>();
            RaftNode node = new RaftNode("a", List.of("b", "c", "d", "e"), journal, (to, message) -> { },
                    (index, entry) -> committed.add(entry.command()), new Random(1), 0);
            node.tick(RaftNode.MAX_ELECTION_MS);
            node.receive(new Message.VoteReply(4, "b", true));
            node.receive(new Message.VoteReply(4, "c", true));
            assertEquals(RaftNode.Role.LEADER, node.role());

            // "old" is now on a, b and c, but d could still be elected and erase it.
            node.receive(new Message.AppendReply(4, "b", true, 1));
            node.receive(new Message.AppendReply(4, "c", true, 1));
            assertEquals(List.of(), committed);

            // Once an entry from this term is on a majority, d can no longer win.
            node.receive(new Message.AppendReply(4, "b", true, 2));
            node.receive(new Message.AppendReply(4, "c", true, 2));
            assertEquals(List.of("old", RaftNode.NOTHING), committed);
        }
    }
}
