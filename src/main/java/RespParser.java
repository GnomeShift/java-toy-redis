import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;

public class RespParser {
    private InputStream input;

    RespParser(InputStream input) {
        this.input = input;
    }

    String[] readCommand() throws IOException {
        String firstLine = readLine();

        if (firstLine == null) {
            return null;
        }
        if (!firstLine.startsWith("*")) {
            return null;
        }

        String[] parts = new String[Integer.parseInt(firstLine.substring(1))];

        for (int i = 0; i < parts.length; i++) {
            String header = readLine();

            if (header == null) {
                return null;
            }

            int length = Integer.parseInt(header.substring(1));
            parts[i] = readBulk(length);
        }
        return parts;
    }

    private String readLine() throws IOException {
        StringBuilder sb = new StringBuilder();
        int b;

        while((b = input.read()) != -1) {
            if (b == '\n') {
                break;
            }
            if (b != '\r') {
                sb.append((char) b);
            }
        }

        if (b == -1 && sb.isEmpty()) {
            return null;
        }
        return sb.toString();
    }

    private String readBulk(int length) throws IOException {
        byte[] data = new byte[length];

        for (int i = 0; i < length; i++) {
            int b = input.read();

            if (b == -1) {
                break;
            }

            data[i] = (byte) b;
        }

        readLine();
        return new String(data, StandardCharsets.UTF_8);
    }
}
