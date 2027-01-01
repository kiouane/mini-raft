package dev.miniraft;

import java.io.IOException;
import java.util.List;

/** What a server must never forget, even after a crash. Each method returns once the change is safely stored. */
public interface Storage {

    /** @param votedFor null if this server has not voted in this term */
    void saveVote(long term, String votedFor) throws IOException;

    /** Stores entries starting at this index, replacing everything that was there or after. */
    void saveEntries(long firstIndex, List<Entry> entries) throws IOException;

    long term();

    String votedFor();

    List<Entry> entries();
}
