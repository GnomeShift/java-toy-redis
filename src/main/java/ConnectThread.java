import java.io.IOException;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

public class ConnectThread extends Thread {
    Socket clientSocket;
    public static final Map<String, StoredValue> storage = new ConcurrentHashMap<>();
    // The same key can't be both string and list, cuz it's in separate maps
    public static final Map<String, List<String>> lists = new ConcurrentHashMap<>();
    public static final Map<String, List<Stream>> streams = new ConcurrentHashMap<>();
    public static final Set<ConnectThread> connections = ConcurrentHashMap.newKeySet();
    private boolean inTransaction = false;
    public final List<String[]> transactions = new ArrayList<>();
    // Write to a socket by default
    public StringBuilder buffer = null;
    public final Set<String> watchKeys = ConcurrentHashMap.newKeySet();
    private volatile boolean watchClean = true;
    // Anti-client race condition
    private static final Object listsLock = new Object();
    private  static final Object streamsLock = new Object();
    // Replication
    public static boolean isReplica = false;
    public static final List<Socket> replicas = Collections.synchronizedList(new ArrayList<>());
    public static final Map<Socket, Long> replicaOffsets = new ConcurrentHashMap<>();
    public static String masterHost;
    public static int masterPort;
    public static final String masterReplId = "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb";
    public static volatile long masterReplOffset = 0;
    // Persistence
    public static String dir = System.getProperty("user.dir");
    public static String dbFileName = "";
    public static String appendOnly = "no";
    public static String appendDirName = "appendonlydir";
    public static String appendFileName = "appendonly.aof";
    public static String appendFsync = "everysec";
    public static String aofFilePath;
    public static boolean replayingAof = false;
    // Pub/Sub
    public final Set<String> subscriptions = new HashSet<>();
    public static final Map<String, Set<ConnectThread>> subscribers = new ConcurrentHashMap<>();
    // Sorted sets
    public static final Map<String, Map<String, Double>> sortedSets = new ConcurrentHashMap<>();
    // Authentication
    public static volatile boolean defaultUserNopass = true;
    public static final Set<String> defaultUserPasswords = ConcurrentHashMap.newKeySet();
    public String currentUser;

    public ConnectThread(Socket clientSocket) {
        this.clientSocket = clientSocket;
        currentUser = defaultUserNopass ? "default" : null;
    }

    private void sendToClient(String response) throws IOException {
        if (buffer != null) {
            buffer.append(response);
            return;
        }

        clientSocket.getOutputStream().write(response.getBytes(StandardCharsets.UTF_8));
    }

    private String buildBulkString(String s) {
        return "$" + s.getBytes(StandardCharsets.UTF_8).length + "\r\n" + s + "\r\n";
    }

    private String buildBulkArray(List<String> items) {
        StringBuilder sb = new StringBuilder("*" + items.size() + "\r\n");
        items.forEach(item -> sb.append(buildBulkString(item)));
        return sb.toString();
    }

    private String buildStreamEntry(Stream entry) {
        StringBuilder sb = new StringBuilder();
        sb.append("*2\r\n");
        sb.append(buildBulkString(entry.id));
        sb.append("*").append(entry.values.size()).append("\r\n");

        for (String value : entry.values) {
            sb.append(buildBulkString(value));
        }
        return sb.toString();
    }

    private String buildXreadResponse(List<String> keys, List<StreamId> requestedIds) {
        int resultCount = 0;
        StringBuilder sb = new StringBuilder();

        for (int i = 0; i < keys.size(); i++) {
            String key = keys.get(i);
            StreamId id = requestedIds.get(i);
            List<Stream> stream = snapshotStream(key);
            List<Stream> selected = new ArrayList<>();

            for (Stream entry : stream) {
                StreamId entryId = StreamId.parse(entry.id);

                if (entryId != null && entryId.isGreater(id)) {
                    selected.add(entry);
                }
            }

            if (!selected.isEmpty()) {
                resultCount++;
                sb.append("*2\r\n");
                sb.append(buildBulkString(key));
                sb.append("*").append(selected.size()).append("\r\n");

                for (Stream entry : selected) {
                    sb.append(buildStreamEntry(entry));
                }
            }
        }

        if (resultCount == 0) {
            return null;
        }
        return "*" + resultCount + "\r\n" + sb;
    }

    private boolean isExpired(StoredValue sv) {
        return sv != null && sv.expiresAtMillis != -1 && System.currentTimeMillis() >= sv.expiresAtMillis;
    }

    private StoredValue getRealValue(String key) {
        StoredValue sv = storage.get(key);

        if (isExpired(sv)) {
            storage.remove(key, sv);
            sv = null;
        }
        return sv;
    }

    private byte[] getRealBytes(String key) {
        StoredValue sv = getRealValue(key);
        return sv == null ? null : sv.value.getBytes(StandardCharsets.ISO_8859_1);
    }

    private List<String> getOrCreateList(String key) {
        return lists.computeIfAbsent(key, _ -> new ArrayList<>());
    }

    private List<String> popLeft(String key, int count) {
        List<String> popped = new ArrayList<>();

        synchronized (listsLock) {
            List<String> list = lists.get(key);

            if (list != null) {
                for (int i = 0; i < count && !list.isEmpty(); i++) {
                    popped.add(list.removeFirst());
                }
            }
        }
        return popped;
    }

    private List<Stream> getOrCreateStream(String key) {
        return streams.computeIfAbsent(key, _ -> new ArrayList<>());
    }

    private List<Stream> snapshotStream(String key) {
        synchronized (streamsLock) {
            List<Stream> stream = streams.get(key);

            if (stream == null) {
                return new ArrayList<>();
            }
            return new ArrayList<>(stream);
        }
    }

    private List<String> snapshotList(String key) {
        synchronized (listsLock) {
            List<String> list = lists.get(key);
            return list == null ? new ArrayList<>() : new ArrayList<>(list);
        }
    }

    private static void markKeyModified(String key, ConnectThread source) {
        for (ConnectThread connection : connections) {
            if (connection != source && connection.watchKeys.contains(key)) {
                connection.watchClean = false;
            }
        }
    }

    private String encodeCmd(String[] parts) {
        StringBuilder sb = new StringBuilder("*" + parts.length + "\r\n");

        for (String part : parts) {
            sb.append(buildBulkString(part));
        }
        return sb.toString();
    }

    private void propagate(String[] parts) {
        String encoded = encodeCmd(parts);

        synchronized (replicas) {
            masterReplOffset += encoded.getBytes(StandardCharsets.UTF_8).length;

            for (Socket replica : replicas) {
                try {
                    replica.getOutputStream().write(encoded.getBytes(StandardCharsets.UTF_8));
                }
                catch (IOException ignored) {}
            }
        }
    }

    private void appendToAof(String[] parts) {
        if (!appendOnly.equalsIgnoreCase("yes") || aofFilePath == null || replayingAof) {
            return;
        }

        try {
            Files.writeString(Path.of(aofFilePath), encodeCmd(parts), StandardCharsets.UTF_8, StandardOpenOption.APPEND);
        }
        catch (IOException e) {
            System.out.println("Failed to write to AOF: " + e.getMessage());
        }
    }

    public void processMasterCmd(RespParser parser) throws IOException {
        String[] parts;
        int offset = 0;

        while ((parts = parser.readCommand()) != null) {
            int cmdLength = encodeCmd(parts).getBytes(StandardCharsets.UTF_8).length;

            if (parts[0].equals("REPLCONF") && parts.length >= 2 && parts[1].equals("GETACK")) {
                String resp = encodeCmd(new String[]{"REPLCONF", "ACK", Long.toString(offset)});
                clientSocket.getOutputStream().write(resp.getBytes(StandardCharsets.UTF_8));
            }
            else {
                buffer = new StringBuilder();
                exec(parts);
            }

            offset += cmdLength;
        }
    }

    private int[] normRange(int size, int start, int end) {
        if (start < 0) start += size;
        if (start < 0) start = 0;
        if (end < 0) end += size;
        if (end >= size) end = size - 1;
        return new int[]{start, end};
    }

    private List<Map.Entry<String, Double>> sortedEntries(Map<String, Double> zset) {
        List<Map.Entry<String, Double>> entries = new ArrayList<>(zset.entrySet());
        entries.sort(Comparator.comparingDouble((Map.Entry<String, Double> a) -> a.getValue()).thenComparing(Map.Entry::getKey));
        return entries;
    }

    private static String sha256Hex(String password) {
        try {
            byte[] hash = MessageDigest.getInstance("SHA-256").digest(password.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hash);
        }
        catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private void exec(String[] parts) throws IOException {
        if (parts[0].equals("PING")) {
            if (!subscriptions.isEmpty()) {
                sendToClient("*2\r\n" + buildBulkString("pong") + buildBulkString(""));
            }
            else {
                sendToClient("+PONG\r\n");
            }
        }
        else if (parts[0].equals("ECHO")) {
            String arg = "";

            if (parts.length > 1) {
                arg = parts[1];
            }

            sendToClient(buildBulkString(arg));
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
            markKeyModified(parts[1], this);
            propagate(parts);
            appendToAof(parts);
            sendToClient("+OK\r\n");
        }
        else if (parts[0].equals("GET")) {
            StoredValue sv = getRealValue(parts[1]);
            sendToClient(sv == null ? "$-1\r\n" : buildBulkString(sv.value));
        }
        else if (parts[0].equals("RPUSH")) {
            String key = parts[1];
            int size;

            synchronized (listsLock) {
                List<String> list = getOrCreateList(key);
                list.addAll(Arrays.asList(parts).subList(2, parts.length));
                size = list.size();
            }

            sendToClient(":" + size + "\r\n");
        }
        else if (parts[0].equals("LRANGE")) {
            String key = parts[1];
            int from = Integer.parseInt(parts[2]);
            int to = Integer.parseInt(parts[3]);
            List<String> list = snapshotList(key);
            int[] range = normRange(list.size(), from, to);
            List<String> selected = range[0] <= range[1] ? new ArrayList<>(list.subList(range[0], range[1] + 1)) : new ArrayList<>();
            sendToClient(buildBulkArray(selected));
        }
        else if (parts[0].equals("LPUSH")) {
            String key = parts[1];
            int size;

            synchronized (listsLock) {
                List<String> list = getOrCreateList(key);

                for (int i = 2; i < parts.length; i++) {
                    list.addFirst(parts[i]);
                }

                size = list.size();
            }

            sendToClient(":" + size + "\r\n");
        }
        else if (parts[0].equals("LLEN")) {
            String key = parts[1];
            int size = 0;

            synchronized (listsLock) {
                List<String> list = lists.get(key);

                if (list != null) {
                    size = list.size();
                }
            }

            sendToClient(":" + size + "\r\n");
        }
        else if (parts[0].equals("LPOP")) {
            String key = parts[1];

            if (parts.length >= 3) {
                sendToClient(buildBulkArray(popLeft(key, Integer.parseInt(parts[2]))));
            }
            else {
                List<String> popped = popLeft(key, 1);
                sendToClient(popped.isEmpty() ? "$-1\r\n" : buildBulkString(popped.getFirst()));
            }
        }
        else if (parts[0].equals("BLPOP")) {
            String key = parts[1];
            String element = null;
            double timeoutSec = Double.parseDouble(parts[2]);
            long expiryTime = Long.MAX_VALUE;

            if (timeoutSec > 0) {
                expiryTime = System.currentTimeMillis() + (long) (timeoutSec * 1000);
            }

            while (true) {
                List<String> popped = popLeft(key, 1);

                if (!popped.isEmpty()) {
                    element = popped.getFirst();
                    break;
                }

                if (System.currentTimeMillis() >= expiryTime) {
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
                sb.append(buildBulkString(key));
                sb.append(buildBulkString(element));
            }

            sendToClient(sb.toString());
        }
        else if (parts[0].equals("TYPE")) {
            String key = parts[1];
            StoredValue sv = getRealValue(key);
            List<Stream> stream = snapshotStream(key);
            String resp;

            if (sv != null) {
                resp = "+string\r\n";
            }
            else if (!stream.isEmpty()) {
                resp = "+stream\r\n";
            }
            else {
                resp = "+none\r\n";
            }

            sendToClient(resp);
        }
        else if (parts[0].equals("XADD")) {
            String key = parts[1];
            String id = parts[2];
            List<String> values = new ArrayList<>();
            StreamId parsedId = StreamId.parse(id);

            if (parsedId == null) {
                sendToClient("-ERR Invalid stream ID specified as stream command argument\r\n");
            }
            else if (parsedId.sequence == 0 && parsedId.millis == 0) {
                sendToClient("-ERR The ID specified in XADD must be greater than 0-0\r\n");
            }
            else {
                String resp;

                synchronized (streamsLock) {
                    List<Stream> realStream = streams.get(key);
                    boolean small = false;
                    StreamId lastId = new StreamId(0, 0);
                    StreamId resolvedId = null;

                    if (realStream != null && !realStream.isEmpty()) {
                        StreamId lastParsed = StreamId.parse(realStream.getLast().id);

                        if (lastParsed != null) {
                            lastId = lastParsed;
                        }
                    }

                    if (parsedId.sequence == -1) {
                        resolvedId = parsedId.withGeneratedSeq(lastId);

                        if (resolvedId == null) {
                            small = true;
                        }
                    }
                    else if (!parsedId.isGreater(lastId)) {
                        small = true;
                    }
                    else {
                        resolvedId = parsedId;
                    }

                    if (small) {
                        resp = "-ERR The ID specified in XADD is equal or smaller than the target stream top item\r\n";
                    }
                    else {
                        List<Stream> stream = getOrCreateStream(key);
                        values.addAll(Arrays.asList(parts).subList(3, parts.length));

                        stream.add(new Stream(resolvedId.toString(), values));
                        resp = buildBulkString(resolvedId.toString());
                    }
                }

                sendToClient(resp);
            }
        }
        else if (parts[0].equals("XRANGE")) {
            String key = parts[1];
            StreamId start = StreamId.parseRange(parts[2], false);
            StreamId end = StreamId.parseRange(parts[3], true);

            if (start == null || end == null) {
                sendToClient("-ERR Invalid stream ID specified as stream command argument\r\n");
            }
            else {
                List<Stream> stream = snapshotStream(key);
                List<Stream> selected = new ArrayList<>();

                for (Stream entry : stream) {
                    StreamId entryId = StreamId.parse(entry.id);

                    if (entryId != null && entryId.isGreaterOrEqual(start) && entryId.isSmallerOrEqual(end)) {
                        selected.add(entry);
                    }
                }

                StringBuilder sb = new StringBuilder("*" + selected.size() + "\r\n");

                for (Stream entry : selected) {
                    sb.append(buildStreamEntry(entry));
                }

                sendToClient(sb.toString());
            }
        }
        else if (parts[0].equals("XREAD")) {
            List<StreamId> requested = new ArrayList<>();
            List<String> keys = new ArrayList<>();
            boolean isValid = true;
            int streamIndex = 1;
            boolean blocking = false;
            long end = Long.MAX_VALUE;

            if (parts[1].equalsIgnoreCase("BLOCK")) {
                blocking = true;
                long timeout = Long.parseLong(parts[2]);

                if (timeout > 0) {
                    end = System.currentTimeMillis() + timeout;
                }

                streamIndex = 3;
            }

            int firstKeyIndex = streamIndex + 1;
            int count = (parts.length - firstKeyIndex) / 2;

            for (int i = 0; i < count; i++) {
                StreamId requestedId;
                String key = parts[firstKeyIndex + i];
                String id = parts[firstKeyIndex + count + i];
                keys.add(parts[firstKeyIndex + i]);

                if (id.equals("$")) {
                    List<Stream> stream = getOrCreateStream(key);

                    if (stream.isEmpty()) {
                        requestedId = new StreamId(0, 0);
                    }
                    else {
                        requestedId = StreamId.parse(stream.getLast().id);
                    }
                }
                else {
                    requestedId = StreamId.parseXreadId(id);
                }

                if (requestedId == null) {
                    isValid = false;
                }
                else {
                    requested.add(requestedId);
                }
            }

            if (!isValid) {
                sendToClient("-ERR Invalid stream ID specified as stream command argument\r\n");
            }
            else {
                String resp;

                while (true) {
                    resp = buildXreadResponse(keys, requested);

                    if (resp != null) {
                        break;
                    }
                    if (!blocking || System.currentTimeMillis() >= end) {
                        resp = "*-1\r\n";
                        break;
                    }

                    try {
                        Thread.sleep(10);
                    }
                    catch (InterruptedException e) {
                        resp = "*-1\r\n";
                        break;
                    }
                }

                sendToClient(resp);
            }
        }
        else if (parts[0].equals("INCR")) {
            String key = parts[1];
            StoredValue sv = storage.get(key);

            if (sv == null) {
                storage.put(key, new StoredValue("1", -1));
                sendToClient(":1\r\n");
            }
            else {
                try {
                    long value = Long.parseLong(sv.value) + 1;
                    sv.value = Long.toString(value);
                    sendToClient(":" + value + "\r\n");
                }
                catch (NumberFormatException e) {
                    sendToClient("-ERR value is not an integer or out of range\r\n");
                }
            }
        }
        else if (parts[0].equals("INFO")) {
            String role = isReplica ? "role:slave" : "role:master";
            String info = role + "\r\nmaster_replid:" + masterReplId + "\r\nmaster_repl_offset:" + masterReplOffset;
            sendToClient(buildBulkString(info));
        }
        else if (parts[0].equals("WAIT")) {
            int numReplicas = Integer.parseInt(parts[1]);
            int timeout = Integer.parseInt(parts[2]);
            long target = masterReplOffset;
            int count;

            if (target == 0) {
                count = replicas.size();
            }
            else {
                String getAck = encodeCmd(new String[]{"REPLCONF", "GETACK", "*"});

                synchronized (replicas) {
                    for (Socket replica : replicas) {
                        try {
                            replica.getOutputStream().write(getAck.getBytes(StandardCharsets.UTF_8));
                        }
                        catch (IOException ignored) {}
                    }
                }

                long expiryTime = System.currentTimeMillis() + timeout;

                while (true) {
                    count = 0;

                    synchronized (replicas) {
                        for (Socket replica : replicas) {
                            if (replicaOffsets.getOrDefault(replica, 0L) >= target) {
                                count++;
                            }
                        }
                    }

                    if (count >= numReplicas || System.currentTimeMillis() >= expiryTime) {
                        break;
                    }

                    try {
                        Thread.sleep(10);
                    }
                    catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }
            }

            sendToClient(":" + count + "\r\n");
        }
        else if (parts[0].equals("CONFIG")) {
            String value = "";

            if (parts[2].equals("dir")) {
                value = dir;
            }
            else if (parts[2].equals("dbfilename")) {
                value = dbFileName;
            }
            else if (parts[2].equals("appendonly")) {
                value = appendOnly;
            }
            else if (parts[2].equals("appenddirname")) {
                value = appendDirName;
            }
            else if (parts[2].equals("appendfilename")) {
                value = appendFileName;
            }
            else if (parts[2].equals("appendfsync")) {
                value = appendFsync;
            }

            sendToClient("*2\r\n" + buildBulkString(parts[2]) + buildBulkString(value));
        }
        else if (parts[0].equals("KEYS")) {
            StringBuilder sb = new StringBuilder("*" + storage.size() + "\r\n");

            for (String key : storage.keySet()) {
                sb.append(buildBulkString(key));
            }

            sendToClient(sb.toString());
        }
        else if (parts[0].equals("SUBSCRIBE")) {
            subscriptions.add(parts[1]);
            subscribers.computeIfAbsent(parts[1], _ -> ConcurrentHashMap.newKeySet()).add(this);
            sendToClient("*3\r\n" + buildBulkString("subscribe") + buildBulkString(parts[1]) + ":" + subscriptions.size() + "\r\n");
        }
        else if (parts[0].equals("PUBLISH")) {
            Set<ConnectThread> chSubscribers = subscribers.get(parts[1]);

            if (chSubscribers != null) {
                for (ConnectThread subscriber : chSubscribers) {
                    try {
                        subscriber.sendToClient("*3\r\n" + buildBulkString("message") + buildBulkString(parts[1]) + buildBulkString(parts[2]));
                    }
                    catch (IOException ignored) {}
                }
            }

            sendToClient(":" + (chSubscribers == null ? 0 : chSubscribers.size()) + "\r\n");
        }
        else if (parts[0].equals("UNSUBSCRIBE")) {
            subscriptions.remove(parts[1]);
            Set<ConnectThread> chSubscribers = subscribers.get(parts[1]);

            if (chSubscribers != null) {
                chSubscribers.remove(this);
            }

            sendToClient("*3\r\n" + buildBulkString("unsubscribe") + buildBulkString(parts[1]) + ":" + subscriptions.size() + "\r\n");
        }
        else if (parts[0].equals("ZADD")) {
            String key  = parts[1];
            double score = Double.parseDouble(parts[2]);
            String member = parts[3];
            Map<String, Double> zset = sortedSets.computeIfAbsent(key, _ -> new ConcurrentHashMap<>());
            Double prev = zset.put(member, score);

            sendToClient(":" + (prev == null ? 1 : 0) + "\r\n");
        }
        else if (parts[0].equals("ZRANK")) {
            String key = parts[1];
            String member = parts[2];
            Map<String, Double> zset = sortedSets.get(key);

            if (zset == null || !zset.containsKey(member)) {
                sendToClient("$-1\r\n");
            }
            else {
                List<Map.Entry<String, Double>> entries = sortedEntries(zset);
                int rank = -1;

                for (int i = 0; i < entries.size(); i++) {
                    if (entries.get(i).getKey().equals(member)) {
                        rank = i;
                        break;
                    }
                }

                sendToClient(":" + rank + "\r\n");
            }
        }
        else if (parts[0].equals("ZRANGE")) {
            String key = parts[1];
            int start = Integer.parseInt(parts[2]);
            int end = Integer.parseInt(parts[3]);
            Map<String, Double> zset = sortedSets.get(key);
            List<String> selected = new ArrayList<>();

            if (zset != null && !zset.isEmpty()) {
                List<Map.Entry<String, Double>> entries = sortedEntries(zset);
                int[] range = normRange(entries.size(), start, end);

                for (int i = range[0]; i <= range[1]; i++) {
                    selected.add(entries.get(i).getKey());
                }
            }

            sendToClient(buildBulkArray(selected));
        }
        else if (parts[0].equals("ZCARD")) {
            Map<String, Double> zset = sortedSets.get(parts[1]);
            sendToClient(":" + (zset == null ? 0 : zset.size()) + "\r\n");
        }
        else if (parts[0].equals("ZSCORE")) {
            Map<String, Double> zset = sortedSets.get(parts[1]);
            Double score = zset == null ? null : zset.get(parts[2]);

            if (score == null) {
                sendToClient("$-1\r\n");
            }
            else {
                sendToClient(buildBulkString(score == Math.rint(score) ? Long.toString(score.longValue()) : score.toString()));
            }
        }
        else if (parts[0].equals("ZREM")) {
            Map<String, Double> zset = sortedSets.get(parts[1]);
            int removed = 0;

            if (zset != null) {
                for (int i = 2; i < parts.length; i++) {
                    if (zset.remove(parts[i]) != null) {
                        removed++;
                    }
                }
            }

            sendToClient(":" + removed + "\r\n");
        }
        else if (parts[0].equals("SETBIT")) {
            String key = parts[1];
            int offset = Integer.parseInt(parts[2]);
            int bitValue = Integer.parseInt(parts[3]);
            int byteIndex = offset / 8;
            int bitIndex = 7 - (offset % 8);
            StoredValue sv = getRealValue(key);

            byte[] oldBytes = sv == null ? new byte[0] : sv.value.getBytes(StandardCharsets.ISO_8859_1);
            byte[] bytes = Arrays.copyOf(oldBytes, Math.max(oldBytes.length, byteIndex + 1));
            int original = (bytes[byteIndex] & (1 << bitIndex)) != 0 ? 1 : 0;

            if (bitValue == 1) {
                bytes[byteIndex] = (byte) (bytes[byteIndex] | (1 << bitIndex));
            }
            else {
                bytes[byteIndex] = (byte) (bytes[byteIndex] & ~(1 << bitIndex));
            }

            long expiresAt = sv == null ? -1 : sv.expiresAtMillis;
            storage.put(key, new StoredValue(new String(bytes, StandardCharsets.ISO_8859_1), expiresAt));
            sendToClient(":" + original + "\r\n");
        }
        else if (parts[0].equals("GETBIT")) {
            String key = parts[1];
            int offset = Integer.parseInt(parts[2]);
            int byteIndex = offset / 8;
            int bitIndex = 7 - (offset % 8);
            byte[] bytes = getRealBytes(key);
            int bit = bytes != null && byteIndex < bytes.length && (bytes[byteIndex] & (1 << bitIndex)) != 0 ? 1 : 0;
            sendToClient(":" + bit + "\r\n");
        }
        else if (parts[0].equals("STRLEN")) {
            String key = parts[1];
            byte[] bytes = getRealBytes(key);
            sendToClient(":" + (bytes == null ? 0 : bytes.length) + "\r\n");
        }
        else if (parts[0].equals("BITCOUNT")) {
            String key = parts[1];
            byte[] bytes = getRealBytes(key);
            int count = 0;

            if (bytes != null) {
                int start = 0;
                int end = bytes.length - 1;

                if (parts.length >= 4) {
                    start = Integer.parseInt(parts[2]);
                    end = Integer.parseInt(parts[3]);
                }
                if (end >= bytes.length) {
                    end = bytes.length - 1;
                }

                for (int i = start; i <= end; i++) {
                    count += Integer.bitCount(bytes[i] & 0xFF);
                }
            }

            sendToClient(":" + count + "\r\n");
        }
        else if (parts[0].equals("BITOP")) {
            String dest = parts[2];
            String operation = parts[1];
            boolean isAnd = operation.equalsIgnoreCase("AND");
            List<byte[]> source = new ArrayList<>();
            int maxLen = 0;

            for (int i = 3; i < parts.length; i++) {
                byte[] bytes = getRealBytes(parts[i]);

                if (bytes == null) {
                    bytes = new byte[0];
                }

                source.add(bytes);
                maxLen = Math.max(maxLen, bytes.length);
            }

            byte[] result = new byte[maxLen];

            for (int i = 0; i < maxLen; i++) {
                int value = isAnd ? 0xFF : 0;

                for (byte[] bytes : source) {
                    int b = i < bytes.length ? bytes[i] & 0xFF : 0;
                    value = isAnd ? (value & b) : (value | b);
                }

                result[i] = (byte) value;
            }

            if (maxLen == 0) {
                storage.remove(dest);
            }
            else {
                storage.put(dest, new StoredValue(new String(result, StandardCharsets.ISO_8859_1), -1));
            }

            sendToClient(":" + maxLen + "\r\n");
        }
        else if (parts[0].equals("GEOADD")) {
            String key = parts[1];
            List<String> members = new ArrayList<>();
            List<Double> scores = new ArrayList<>();
            boolean valid = true;

            for (int i = 2; i + 2 < parts.length; i += 3) {
                double longitude = Double.parseDouble(parts[i]);
                double latitude = Double.parseDouble(parts[i + 1]);

                if (!(longitude >= -180 && longitude <= 180) || !(latitude >= -85.05112878 && latitude <= 85.05112878)) {
                    sendToClient("-ERR invalid longitude,latitude pair " + parts[i] + "," + parts[i + 1] + "\r\n");
                    valid = false;
                    break;
                }

                members.add(parts[i + 2]);
                scores.add(GeoScore.encode(longitude, latitude));
            }

            if (valid) {
                Map<String, Double> zset = sortedSets.computeIfAbsent(key, _ -> new ConcurrentHashMap<>());
                int added = 0;

                for (int i  = 0; i < members.size(); i++) {
                    if (zset.put(members.get(i), scores.get(i)) == null) {
                        added++;
                    }
                }

                sendToClient(":" + added + "\r\n");
            }
        }
        else if (parts[0].equals("GEOPOS")) {
            Map<String, Double> zset = sortedSets.get(parts[1]);
            StringBuilder sb = new StringBuilder("*" + (parts.length - 2) + "\r\n");

            for (int i = 2; i < parts.length; i++) {
                Double score = zset == null ? null : zset.get(parts[i]);

                if (score == null) {
                    sb.append("*-1\r\n");
                }
                else {
                    double[] coords = GeoScore.decode(score);
                    sb.append("*2\r\n");
                    sb.append(buildBulkString(Double.toString(coords[0])));
                    sb.append(buildBulkString(Double.toString(coords[1])));
                }
            }

            sendToClient(sb.toString());
        }
        else if (parts[0].equals("GEODIST")) {
            Map<String, Double> zset = sortedSets.get(parts[1]);
            Double score = zset == null ? null : zset.get(parts[2]);
            Double score2 = zset == null ? null : zset.get(parts[3]);

            if (score == null || score2 == null) {
                sendToClient("$-1\r\n");
            }
            else {
                double[] coords = GeoScore.decode(score);
                double[] coords2 = GeoScore.decode(score2);
                double distance = GeoScore.distanceMeters(coords[0], coords[1], coords2[0], coords2[1]);

                if (parts.length >= 5) {
                    switch (parts[4]) {
                        case "km" -> distance /= 1000;
                        case "mi" -> distance /= 1609.34;
                        case "ft" -> distance /= 0.3048;
                    }
                }
                sendToClient(buildBulkString(String.format(Locale.ROOT, "%.4f", distance)));
            }
        }
        else if (parts[0].equals("GEOSEARCH")) {
            String key = parts[1];
            double longitude = Double.parseDouble(parts[3]);
            double latitude = Double.parseDouble(parts[4]);
            double radius =  Double.parseDouble(parts[6]);
            String unit = parts[7];

            double radiusMeters = switch (unit.toLowerCase()) {
                case "km" -> radius * 1000;
                case "mi" -> radius * 1609.34;
                case "ft" -> radius * 0.3048;
                default -> radius;
            };

            Map<String, Double> zset = sortedSets.get(key);
            List<String> result = new ArrayList<>();

            if (zset != null) {
                for (Map.Entry<String, Double> entry : zset.entrySet()) {
                    double[] coords = GeoScore.decode(entry.getValue());
                    double distance = GeoScore.distanceMeters(longitude, latitude, coords[0], coords[1]);

                    if (distance <= radiusMeters) {
                        result.add(entry.getKey());
                    }
                }
            }
            sendToClient(buildBulkArray(result));
        }
        else if (parts[0].equals("ACL")) {
            if (parts[1].equals("WHOAMI")) {
                sendToClient(buildBulkString(currentUser == null ? "default" : currentUser));
            }
            else if (parts[1].equals("GETUSER")) {
                if (!parts[2].equals("default")) {
                    sendToClient("*-1\r\n");
                }
                else {
                    StringBuilder sb = new StringBuilder("*4\r\n");
                    sb.append(buildBulkString("flags"));
                    sb.append(defaultUserNopass ? "*1\r\n" + buildBulkString("nopass") : "*0\r\n");
                    sb.append(buildBulkString("passwords"));
                    sb.append("*").append(defaultUserPasswords.size()).append("\r\n");

                    for (String hash : defaultUserPasswords) {
                        sb.append(buildBulkString(hash));
                    }
                    sendToClient(sb.toString());
                }
            }
            else if (parts[1].equals("SETUSER")) {
                if (parts[2].equals("default")) {
                    for (int i = 3; i < parts.length; i++) {
                        if (parts[i].startsWith(">")) {
                            defaultUserPasswords.add(sha256Hex(parts[i].substring(1)));
                            defaultUserNopass = false;
                        }
                        else if (parts[i].equals("nopass")) {
                            defaultUserNopass = true;
                            defaultUserPasswords.clear();
                        }
                    }
                }
                sendToClient("+OK\r\n");
            }
        }
        else if (parts[0].equals("AUTH")) {
            String username = parts.length >= 3 ? parts[1] : "default";
            String password = parts.length >= 3 ? parts[2] : parts[1];
            boolean ok = username.equals("default") && (defaultUserNopass || defaultUserPasswords.contains(sha256Hex(password)));

            if (ok) {
                currentUser = username;
                sendToClient("+OK\r\n");
            }
            else {
                sendToClient("-WRONGPASS invalid username-password pair or user is disabled.\r\n");
            }
        }
    }

    public void run() {
        try {
            RespParser parser = new RespParser(clientSocket.getInputStream());
            String[] parts;
            connections.add(this);

            while ((parts = parser.readCommand()) != null) {
                if (parts.length == 0) {
                    continue;
                }
                if (currentUser == null && !parts[0].equals("AUTH")) {
                    sendToClient("-NOAUTH Authentication required.\r\n");
                    continue;
                }
                if (inTransaction && !parts[0].equals("EXEC") && !parts[0].equals("DISCARD") && !parts[0].equals("WATCH")) {
                    transactions.add(parts);
                    sendToClient("+QUEUED\r\n");
                    continue;
                }
                if (!subscriptions.isEmpty()) {
                    String command = parts[0];

                    boolean allow = command.equals("SUBSCRIBE") || command.equals("UNSUBSCRIBE") || command.equals("PSUBSCRIBE") ||
                            command.equals("PUNSUBSCRIBE") || command.equals("PING") || command.equals("QUIT");

                    if (!allow) {
                        sendToClient("-ERR Can't execute '" + command.toLowerCase() +
                                "': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context\r\n");
                        continue;
                    }
                }
                if (parts[0].equals("MULTI")) {
                    inTransaction = true;
                    transactions.clear();
                    sendToClient("+OK\r\n");
                }
                else if (parts[0].equals("EXEC")) {
                    if (!inTransaction) {
                        sendToClient("-ERR EXEC without MULTI\r\n");
                    }
                    else {
                        boolean abort = !watchClean;
                        watchKeys.clear();
                        watchClean = true;

                        if (abort) {
                            transactions.clear();
                            inTransaction = false;
                            sendToClient("*-1\r\n");
                        }
                        else {
                            buffer = new StringBuilder();

                            for (String[] command : transactions) {
                                exec(command);
                            }

                            String resp = "*" + transactions.size() + "\r\n" + buffer;
                            buffer = null;
                            transactions.clear();
                            inTransaction = false;
                            sendToClient(resp);
                        }
                    }
                }
                else if (parts[0].equals("DISCARD")) {
                    if (!inTransaction) {
                        sendToClient("-ERR DISCARD without MULTI\r\n");
                    }
                    else {
                        transactions.clear();
                        watchKeys.clear();
                        watchClean = true;
                        inTransaction = false;
                        sendToClient("+OK\r\n");
                    }
                }
                else if (parts[0].equals("WATCH")) {
                    if (inTransaction) {
                        sendToClient("-ERR WATCH inside MULTI is not allowed\r\n");
                    }
                    else {
                        watchKeys.addAll(Arrays.asList(parts).subList(1, parts.length));
                        sendToClient("+OK\r\n");
                    }
                }
                else if (parts[0].equals("UNWATCH")) {
                    watchKeys.clear();
                    watchClean = true;
                    sendToClient("+OK\r\n");
                }
                else if (parts[0].equals("REPLCONF")) {
                    if (parts.length >= 3 && parts[1].equals("ACK")) {
                        replicaOffsets.put(clientSocket, Long.parseLong(parts[2]));
                    }
                    else {
                        sendToClient("+OK\r\n");
                    }
                }
                else if (parts[0].equals("PSYNC")) {
                    sendToClient("+FULLRESYNC " + masterReplId + " " + masterReplOffset + "\r\n");
                    byte[] rdb = Base64.getDecoder().decode("UkVESVMwMDEx+glyZWRpcy12ZXIFNy4yLjD6CnJlZGlzLWJpdHPAQPoFY3RpbWXCbQi8ZfoIdXNlZC1tZW3CsMQQAPoIYW9mLWJhc2XAAP/wbjv+wP9aog==");
                    clientSocket.getOutputStream().write(("$" + rdb.length + "\r\n").getBytes(StandardCharsets.UTF_8));
                    clientSocket.getOutputStream().write(rdb);
                    replicas.add(clientSocket);
                    replicaOffsets.put(clientSocket, 0L);
                }
                else {
                    exec(parts);
                }
            }
        }
        catch (IOException e) {
            System.out.println("IOException: " + e.getMessage());
        }
        finally {
            try {
                connections.remove(this);
                replicas.remove(clientSocket);
                replicaOffsets.remove(clientSocket);

                for (Set<ConnectThread> chSubscribers : subscribers.values()) {
                    chSubscribers.remove(this);
                }

                if (clientSocket != null) {
                    clientSocket.close();
                }
            } catch (IOException e) {
                System.out.println("IOException: " + e.getMessage());
            }
        }
    }
}
