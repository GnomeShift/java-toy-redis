import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

public class RdbLoader {
    public static void load(String dir, String dbFileName, Map<String, StoredValue> storage) {
        Path path = Path.of(dir, dbFileName);

        if (!Files.isRegularFile(path)) {
            return;
        }

        try (InputStream in = Files.newInputStream(path)) {
            for (int i = 0; i < 9; i++) {
                readByte(in);
            }

            long expiresAt = -1;

            while (true) {
                int opcode = readByte(in);

                if (opcode == 0xFF) {
                    break;
                }
                else if (opcode == 0xFA) {
                    readString(in);
                    readString(in);
                }
                else if (opcode == 0xFE) {
                    readLength(in);
                }
                else if (opcode == 0xFB) {
                    readLength(in);
                    readLength(in);
                }
                else {
                    if (opcode == 0xFC) {
                        expiresAt = readLittleEndian(in, 8);
                        readByte(in);
                    }
                    else if (opcode == 0xFD) {
                        expiresAt = readLittleEndian(in, 4) * 1000L;
                        readByte(in);
                    }

                    String key = readString(in);
                    String value = readString(in);
                    storage.put(key, new StoredValue(value, expiresAt));
                    expiresAt = -1;
                }
            }
        }
        catch (IOException e) {
            System.out.println("Failed to load RDB: " + e.getMessage());
        }
    }

    private static int readByte(InputStream in) throws IOException {
        int b = in.read();

        if (b == -1) {
            throw new IOException("Unexpected EOF");
        }
        return b;
    }

    private static long readLength(InputStream in) throws IOException {
        return readLength(in, readByte(in));
    }

    private static long readLength(InputStream in, int first) throws IOException {
        int type = (first & 0xC0) >>> 6;

        if (type == 0) {
            return first & 0x3F;
        }
        if (type == 1) {
            return ((first & 0x3F) << 8) | readByte(in);
        }
        if (type == 2) {
            long length = 0;

            for (int i = 0; i < 4; i++) {
                length = (length << 8) | readByte(in);
            }
            return length;
        }
        return first & 0x3F;
    }

    private static String readString(InputStream in) throws IOException {
        int first = readByte(in);
        int type = (first & 0xC0) >>> 6;

        if (type == 3) {
            int encoding = first & 0x3F;

            if (encoding == 0) {
                return Integer.toString((byte) readByte(in));
            }
            if (encoding == 1) {
                int v = readByte(in) | (readByte(in) << 8);
                return Integer.toString((short) v);
            }
            if (encoding == 2) {
                int v = 0;

                for (int i = 0; i < 4; i++) {
                    v |= readByte(in) << (8  * i);
                }
                return Integer.toString(v);
            }
            throw new EOFException("LZF compressed strings not supported");
        }

        long length = readLength(in, first);
        byte[] bytes = new byte[(int) length];
        int offset = 0;

        while (offset < bytes.length) {
            int n = in.read(bytes, offset, bytes.length - offset);

            if (n == -1) {
                break;
            }

            offset += n;
        }
        return new String(bytes, StandardCharsets.UTF_8);
    }

    private static long readLittleEndian(InputStream in, int num) throws IOException {
        long value = 0;

        for (int i = 0; i < num; i++) {
            value |= (long) readByte(in) << (8 * i);
        }
        return value;
    }
}
