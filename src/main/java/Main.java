import java.io.IOException;
import java.io.InputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

class StoredValue {
    String value;
    long expiresAtMillis;

    StoredValue(String value, long expiresAtMillis) {
        this.value = value;
        this.expiresAtMillis = expiresAtMillis;
    }
}

class Stream {
    String id;
    List<String> values;

    Stream(String id, List<String> values) {
        this.id = id;
        this.values = values;
    }
}

class ConnectThread extends Thread {
    Socket clientSocket;
    public static final Map<String, StoredValue> storage = new ConcurrentHashMap<>();
    // The same key can't be both string and list, cuz it's in separate maps
    public static final Map<String, List<String>> lists = new ConcurrentHashMap<>();
    public static final Map<String, List<Stream>> streams = new ConcurrentHashMap<>();

    public ConnectThread(Socket clientSocket) {
        this.clientSocket = clientSocket;
    }

    public void run() {
        try {
            RespParser parser = new RespParser(clientSocket.getInputStream());
            String[] parts;

            while ((parts = parser.readCommand()) != null) {
                if (parts.length == 0) {
                    continue;
                }

                if (parts[0].equals("PING")) {
                    clientSocket.getOutputStream().write("+PONG\r\n".getBytes(StandardCharsets.UTF_8));
                }
                else if (parts[0].equals("ECHO")) {
                    String arg = "";

                    if (parts.length > 1) {
                        arg = parts[1];
                    }

                    String resp = "$" + arg.getBytes(StandardCharsets.UTF_8).length + "\r\n" + arg + "\r\n";
                    clientSocket.getOutputStream().write(resp.getBytes(StandardCharsets.UTF_8));
                }
                else if (parts[0].equals("SET")) {
                    long expiresAt = -1;

                    if (parts.length >= 5) {
                        long expiryTime = Long.parseLong(parts[4]);

                        if (parts[3].equalsIgnoreCase("EX")) {
                            expiresAt = System.currentTimeMillis() + expiryTime * 1000L;
                        }
                        else if (parts[3].equalsIgnoreCase("PX")) {
                            expiresAt = System.currentTimeMillis() + expiryTime;
                        }
                    }

                    storage.put(parts[1], new StoredValue(parts[2], expiresAt));
                    clientSocket.getOutputStream().write("+OK\r\n".getBytes(StandardCharsets.UTF_8));
                }
                else if (parts[0].equals("GET")) {
                    StoredValue sv = storage.get(parts[1]);
                    String resp;

                    if (sv == null) {
                        resp = "$-1\r\n";
                    }
                    else if (sv.expiresAtMillis != -1 && System.currentTimeMillis() >= sv.expiresAtMillis) {
                        storage.remove(parts[1], sv);
                        resp = "$-1\r\n";
                    }
                    else {
                        resp = "$" + sv.value.getBytes(StandardCharsets.UTF_8).length + "\r\n" + sv.value + "\r\n";
                    }

                    clientSocket.getOutputStream().write(resp.getBytes(StandardCharsets.UTF_8));
                }
                else if (parts[0].equals("RPUSH")) {
                    String key = parts[1];
                    List<String> list = lists.get(key);

                    if (list == null) {
                        list = new ArrayList<>();
                        lists.put(key, list);
                    }

                    list.addAll(Arrays.asList(parts).subList(2, parts.length));
                    clientSocket.getOutputStream().write((":" + list.size() + "\r\n").getBytes(StandardCharsets.UTF_8));
                }
                else if (parts[0].equals("LRANGE")) {
                    String key = parts[1];
                    List<String> list = lists.get(key);
                    List<String> selected;
                    int from = Integer.parseInt(parts[2]);
                    int to = Integer.parseInt(parts[3]);

                    if (list == null) {
                        selected = new ArrayList<>();
                    }
                    else {
                        int size = list.size();

                        if (from < 0) {
                            from += size;
                        }
                        if (from < 0) {
                            from = 0;
                        }
                        if (to < 0) {
                            to += size;
                        }
                        if (to >= size) {
                            to = size - 1;
                        }

                        if (from > to) {
                            selected = new ArrayList<>();
                        } else {
                            selected = list.subList(from, to + 1);
                        }
                    }

                    StringBuilder sb = new StringBuilder("*" + selected.size() + "\r\n");

                    for (String element : selected) {
                        sb.append("$").append(element.getBytes(StandardCharsets.UTF_8).length).append("\r\n").append(element).append("\r\n");
                    }

                    clientSocket.getOutputStream().write(sb.toString().getBytes(StandardCharsets.UTF_8));
                }
                else if (parts[0].equals("LPUSH")) {
                    String key = parts[1];
                    List<String> list = lists.get(key);

                    if (list == null) {
                        list = new ArrayList<>();
                        lists.put(key, list);
                    }

                    for (int i = 2; i < parts.length; i++) {
                        list.addFirst(parts[i]);
                    }

                    clientSocket.getOutputStream().write((":" + list.size() + "\r\n").getBytes(StandardCharsets.UTF_8));
                }
                else if (parts[0].equals("LLEN")) {
                    String key = parts[1];
                    List<String> list = lists.get(key);
                    int size;

                    if (list == null) {
                        size = 0;
                    }
                    else {
                        size = list.size();
                    }

                    clientSocket.getOutputStream().write((":" + size + "\r\n").getBytes(StandardCharsets.UTF_8));
                }
                else if (parts[0].equals("LPOP")) {
                    String key = parts[1];
                    List<String> list = lists.get(key);
                    String resp;

                    if (parts.length >= 3) {
                        int count = Integer.parseInt(parts[2]);

                        if (list == null || list.isEmpty()) {
                            resp = "*0\r\n";
                        }
                        else {
                            int num = Math.min(count, list.size());
                            StringBuilder sb = new StringBuilder("*" + num + "\r\n");

                            for (int i = 0; i < num; i++) {
                                String element = list.removeFirst();
                                sb.append("$").append(element.getBytes(StandardCharsets.UTF_8).length).append("\r\n").append(element).append("\r\n");
                            }

                            resp = sb.toString();
                        }
                    }
                    else {
                        if (list == null || list.isEmpty()) {
                            resp = "$-1\r\n";
                        }
                        else {
                            // In Redis, if the list becomes empty, the key is removed. But not now
                            String element = list.removeFirst();
                            resp = "$" + element.getBytes(StandardCharsets.UTF_8).length + "\r\n" + element + "\r\n";
                        }
                    }

                    clientSocket.getOutputStream().write(resp.getBytes(StandardCharsets.UTF_8));
                }
                else if (parts[0].equals("BLPOP")) {
                    String key = parts[1];
                    String element = null;
                    double timeoutSec = Double.parseDouble(parts[2]);
                    long expiryTime = Long.MAX_VALUE;

                    if (timeoutSec > 0) {
                        expiryTime = System.currentTimeMillis() + (long) (timeoutSec * 1000);
                    }

                    while (element == null) {
                        List<String> list = lists.get(key);

                        if (list != null && !list.isEmpty()) {
                            element = list.removeFirst();
                        }
                        else if (System.currentTimeMillis() >= expiryTime) {
                            break;
                        }
                        else {
                            try {
                                Thread.sleep(10);
                            }
                            catch (InterruptedException e) {
                                break;
                            }
                        }
                    }

                    StringBuilder sb = new StringBuilder();

                    if (element == null) {
                        sb.append("*-1\r\n");
                    }
                    else {
                        sb.append("*2\r\n");
                        sb.append("$").append(key.getBytes(StandardCharsets.UTF_8).length).append("\r\n").append(key).append("\r\n");
                        sb.append("$").append(element.getBytes(StandardCharsets.UTF_8).length).append("\r\n").append(element).append("\r\n");
                    }

                    clientSocket.getOutputStream().write(sb.toString().getBytes(StandardCharsets.UTF_8));
                }
                else if (parts[0].equals("TYPE")) {
                    String key = parts[1];
                    StoredValue sv = storage.get(key);
                    List<Stream> stream = streams.get(key);
                    String resp;

                    if (sv != null && sv.expiresAtMillis != -1 && System.currentTimeMillis() >= sv.expiresAtMillis) {
                        storage.remove(key, sv);
                        sv = null;
                    }
                    if (sv != null) {
                        resp = "+string\r\n";
                    }
                    else if (stream != null && !stream.isEmpty()) {
                        resp = "+stream\r\n";
                    }
                    else {
                        resp = "+none\r\n";
                    }

                    clientSocket.getOutputStream().write(resp.getBytes(StandardCharsets.UTF_8));
                }
                else if (parts[0].equals("XADD")) {
                    String key = parts[1];
                    String id = parts[2];
                    List<Stream> stream = streams.get(key);
                    List<String> values = new ArrayList<>();

                    if (stream == null) {
                        stream = new ArrayList<>();
                        streams.put(key, stream);
                    }

                    values.addAll(Arrays.asList(parts).subList(3, parts.length));

                    stream.add(new Stream(id, values));
                    String resp = "$" + id.getBytes(StandardCharsets.UTF_8).length + "\r\n" + id + "\r\n";
                    clientSocket.getOutputStream().write(resp.getBytes(StandardCharsets.UTF_8));
                }
            }
        }
        catch (IOException e) {
            System.out.println("IOException: " + e.getMessage());
        }
        finally {
            try {
                if (clientSocket != null) {
                    clientSocket.close();
                }
            } catch (IOException e) {
                System.out.println("IOException: " + e.getMessage());
            }
        }
    }
}

class RespParser {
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

public class Main {
    public static void main(String[] args) {
        ServerSocket serverSocket;
        Socket clientSocket;
        int port = 6379;

        try {
            serverSocket = new ServerSocket(port);
            // Since the tester restarts your program quite often, setting SO_REUSEADDR
            // ensures that we don't run into 'Address already in use' errors
            serverSocket.setReuseAddress(true);

            while (true) {
                // Wait for connection from client.
                // The returned socket is the client's TCP connection
                clientSocket = serverSocket.accept();
                new ConnectThread(clientSocket).start();
            }
        }
        catch (IOException e) {
            System.out.println("IOException: " + e.getMessage());
        }
    }
}
