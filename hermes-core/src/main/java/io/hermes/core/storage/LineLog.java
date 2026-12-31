package io.hermes.core.storage;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.function.Consumer;

/**
 * A small append-only text log for broker state, one entry per line, fsynced on every append.
 * Opening it replays the complete lines and cuts off a last line left incomplete by a crash,
 * so the next append cannot run into it.
 */
public final class LineLog implements Closeable {

    private final FileChannel channel;

    private LineLog(FileChannel channel) {
        this.channel = channel;
    }

    public static LineLog open(Path file, Consumer<String> replay) throws IOException {
        Path target = file.toAbsolutePath();
        Files.createDirectories(target.getParent());
        byte[] content = Files.exists(target) ? Files.readAllBytes(target) : new byte[0];
        int complete = content.length;
        while (complete > 0 && content[complete - 1] != '\n') {
            complete--;
        }
        new String(content, 0, complete, StandardCharsets.UTF_8).lines().forEach(replay);

        FileChannel channel = FileChannel.open(target,
                StandardOpenOption.CREATE, StandardOpenOption.WRITE, StandardOpenOption.APPEND);
        if (complete < content.length) {
            channel.truncate(complete);
            channel.force(true);
        }
        return new LineLog(channel);
    }

    /** Appends the lines with one fsync; they are durable when this returns. */
    public synchronized void append(List<String> lines) throws IOException {
        ByteBuffer buffer = StandardCharsets.UTF_8.encode(String.join("\n", lines) + "\n");
        while (buffer.hasRemaining()) {
            channel.write(buffer);
        }
        channel.force(false);
    }

    @Override
    public void close() throws IOException {
        channel.close();
    }
}
