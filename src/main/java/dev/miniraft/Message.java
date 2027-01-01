package dev.miniraft;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/** What the servers say to each other. Every message carries its sender's term, so outdated ones are ignored. */
public sealed interface Message {

    long term();

    String from();

    /** "Please elect me. Here is how recent my log is." */
    record VoteRequest(long term, String from, long lastIndex, long lastTerm) implements Message {}

    record VoteReply(long term, String from, boolean granted) implements Message {}

    /** "I am the leader. Add these entries after the one at previousIndex." With no entries, it just says so. */
    record AppendRequest(long term, String from, long previousIndex, long previousTerm, List<Entry> entries,
                         long commitIndex) implements Message {}

    /** On success, index is the last entry known to be identical. Otherwise, it is where to try again from. */
    record AppendReply(long term, String from, boolean success, long index) implements Message {}

    default byte[] toBytes() throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeByte(switch (this) {
            case VoteRequest m -> 0;
            case VoteReply m -> 1;
            case AppendRequest m -> 2;
            case AppendReply m -> 3;
        });
        out.writeLong(term());
        out.writeUTF(from());
        switch (this) {
            case VoteRequest m -> {
                out.writeLong(m.lastIndex());
                out.writeLong(m.lastTerm());
            }
            case VoteReply m -> out.writeBoolean(m.granted());
            case AppendRequest m -> {
                out.writeLong(m.previousIndex());
                out.writeLong(m.previousTerm());
                out.writeLong(m.commitIndex());
                writeEntries(out, m.entries());
            }
            case AppendReply m -> {
                out.writeBoolean(m.success());
                out.writeLong(m.index());
            }
        }
        return bytes.toByteArray();
    }

    static Message fromBytes(byte[] bytes) throws IOException {
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes));
        int type = in.readByte();
        long term = in.readLong();
        String from = in.readUTF();
        return switch (type) {
            case 0 -> new VoteRequest(term, from, in.readLong(), in.readLong());
            case 1 -> new VoteReply(term, from, in.readBoolean());
            case 2 -> {
                long previousIndex = in.readLong();
                long previousTerm = in.readLong();
                long commitIndex = in.readLong();
                yield new AppendRequest(term, from, previousIndex, previousTerm, readEntries(in), commitIndex);
            }
            case 3 -> new AppendReply(term, from, in.readBoolean(), in.readLong());
            default -> throw new IOException("unknown message type " + type);
        };
    }

    static void writeEntries(DataOutputStream out, List<Entry> entries) throws IOException {
        out.writeInt(entries.size());
        for (Entry entry : entries) {
            out.writeLong(entry.term());
            out.writeUTF(entry.command());
        }
    }

    static List<Entry> readEntries(DataInputStream in) throws IOException {
        int count = in.readInt();
        List<Entry> entries = new ArrayList<>();
        for (int i = 0; i < count; i++) entries.add(new Entry(in.readLong(), in.readUTF()));
        return entries;
    }
}
