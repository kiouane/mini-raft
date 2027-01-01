package dev.miniraft;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.zip.CRC32;

/**
 * Stores votes and entries in one append-only file.
 * Each record is: payload length (4 bytes), checksum (4 bytes), payload.
 */
public final class Journal implements Storage, AutoCloseable {

    private static final int HEADER_BYTES = 8;

    private final FileChannel file;
    private long size;
    private long term;
    private String votedFor;
    private final List<Entry> entries = new ArrayList<>();

    public Journal(Path path) throws IOException {
        Path folder = path.toAbsolutePath().getParent();
        Files.createDirectories(folder);
        file = FileChannel.open(path, StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE);
        try {
            if (file.tryLock() == null) throw new IOException(path + " is used by another server");
            // Makes the file itself survive a power cut. Windows cannot open folders.
            if (File.separatorChar == '/') {
                try (FileChannel channel = FileChannel.open(folder, StandardOpenOption.READ)) {
                    channel.force(true);
                }
            }
            recover(path);
        } catch (IOException | RuntimeException e) {
            file.close();
            throw e;
        }
    }

    private void recover(Path path) throws IOException {
        ByteBuffer buffer = ByteBuffer.allocate(Math.toIntExact(file.size()));
        while (buffer.hasRemaining() && file.read(buffer) >= 0) { }
        buffer.flip();
        while (buffer.remaining() >= HEADER_BYTES) {
            int length = buffer.getInt();
            int checksum = buffer.getInt();
            if (length <= 0 || length > buffer.remaining()) break;
            byte[] payload = new byte[length];
            buffer.get(payload);
            if (checksum(payload) != checksum) {
                // A crash can only damage the last record. Anything else is real corruption: do not hide it.
                if (buffer.hasRemaining()) throw new IOException(path + " is corrupted at byte " + size);
                break;
            }
            replay(payload);
            size = buffer.position();
        }
        file.truncate(size);
    }

    private void replay(byte[] payload) throws IOException {
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(payload));
        if (in.readBoolean()) {
            term = in.readLong();
            votedFor = in.readBoolean() ? in.readUTF() : null;
        } else {
            long firstIndex = in.readLong();
            entries.subList((int) firstIndex - 1, entries.size()).clear();
            entries.addAll(Message.readEntries(in));
        }
    }

    @Override
    public void saveVote(long newTerm, String candidate) throws IOException {
        ByteArrayOutputStream payload = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(payload);
        out.writeBoolean(true);
        out.writeLong(newTerm);
        out.writeBoolean(candidate != null);
        if (candidate != null) out.writeUTF(candidate);
        append(payload.toByteArray());
    }

    @Override
    public void saveEntries(long firstIndex, List<Entry> added) throws IOException {
        ByteArrayOutputStream payload = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(payload);
        out.writeBoolean(false);
        out.writeLong(firstIndex);
        Message.writeEntries(out, added);
        append(payload.toByteArray());
    }

    private void append(byte[] payload) throws IOException {
        ByteBuffer record = ByteBuffer.allocate(HEADER_BYTES + payload.length)
                .putInt(payload.length).putInt(checksum(payload)).put(payload).flip();
        while (record.hasRemaining()) file.write(record, size + record.position());
        file.force(false);
        size += record.limit();
    }

    private static int checksum(byte[] bytes) {
        CRC32 crc = new CRC32();
        crc.update(bytes);
        return (int) crc.getValue();
    }

    /** As found when the file was opened, like votedFor and entries. */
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

    @Override
    public void close() throws IOException {
        file.close();
    }
}
