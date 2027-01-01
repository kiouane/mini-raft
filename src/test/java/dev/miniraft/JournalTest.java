package dev.miniraft;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class JournalTest {

    @TempDir Path folder;
    private Path path;

    @BeforeEach
    void write() throws IOException {
        path = folder.resolve("raft.log");
        try (Journal journal = new Journal(path)) {
            assertNull(journal.votedFor());
            journal.saveVote(1, "a");
            journal.saveEntries(1, List.of(new Entry(1, "one"), new Entry(1, "two"), new Entry(1, "three")));
            journal.saveVote(2, null);
            journal.saveEntries(2, List.of(new Entry(2, "deux é\n")));
        }
    }

    @Test
    void remembersVotesAndReplacedEntries() throws IOException {
        assertContent();
    }

    @Test
    void dropsARecordCutByACrash() throws IOException {
        Files.write(path, new byte[] {0, 0, 0, 30, 1, 2, 3, 4, 5}, StandardOpenOption.APPEND);
        assertContent();
        assertContent();
    }

    @Test
    void reportsRealCorruption() throws IOException {
        byte[] bytes = Files.readAllBytes(path);
        bytes[10] ^= 1;
        Files.write(path, bytes);
        assertThrows(IOException.class, () -> new Journal(path));
    }

    private void assertContent() throws IOException {
        try (Journal journal = new Journal(path)) {
            assertEquals(2, journal.term());
            assertNull(journal.votedFor());
            assertEquals(List.of(new Entry(1, "one"), new Entry(2, "deux é\n")), journal.entries());
        }
    }
}
