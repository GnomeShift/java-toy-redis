import java.io.IOException;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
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

    public ConnectThread(Socket clientSocket) {
        this.clientSocket = clientSocket;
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

    private List<String> getOrCreateList(String key) {
        List<String> list = lists.get(key);

        if (list == null) {
            list = new ArrayList<>();
            lists.put(key, list);
        }
        return list;
    }

    private List<Stream> getOrCreateStream(String key) {
        List<Stream> stream = streams.get(key);

        if (stream == null) {
            stream = new ArrayList<>();
            streams.put(key, stream);
        }
        return stream;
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

    private static long spreadBits(long v) {
        v &= 0xFFFFFFFFL;
        v = (v | (v << 16)) & 0x0000FFFF0000FFFFL;
        v = (v | (v << 8)) & 0x00FF00FF00FF00FFL;
        v = (v | (v << 4)) & 0x0F0F0F0F0F0F0F0FL;
        v = (v | (v << 2)) & 0x3333333333333333L;
        v = (v | (v << 1)) & 0x5555555555555555L;
        return v;
    }

    private static long compactBits(long v) {
        v &= 0x5555555555555555L;
        v = (v | (v >> 1)) & 0x3333333333333333L;
        v = (v | (v >> 2)) & 0x0F0F0F0F0F0F0F0FL;
        v = (v | (v >> 4)) & 0x00FF00FF00FF00FFL;
        v = (v | (v >> 8)) & 0x0000FFFF0000FFFFL;
        v = (v | (v >> 16)) & 0x00000000FFFFFFFFL;
        return v;
    }

    private static double calcGeoScore(double longitude, double latitude) {
        double normLatitude = (1 << 26) * (latitude + 85.05112878) / (2 * 85.05112878);
        double normLongitude = (1 << 26) * (longitude + 180.0) / 360.0;
        long lat = (long) normLatitude;
        long lon = (long) normLongitude;
        long score = spreadBits(lat) | (spreadBits(lon) << 1);
        return (double) score;
    }

    private static double[] decodeGeoScore(double scoreValue) {
        long score = (long) scoreValue;
        long lat = compactBits(score);
        long lon = compactBits(score >> 1);
        double latitude = -85.05112878 + (2 * 85.05112878) * ((lat + 0.5) / (1 << 26));
        double longitude = -180.0 + 360.0 * ((lon + 0.5) / (1 << 26));
        return new double[]{longitude, latitude};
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
            StoredValue sv = storage.get(parts[1]);

            if (sv == null || isExpired(sv)) {
                if (sv != null) {
                    storage.remove(parts[1], sv);
                }

                sendToClient("$-1\r\n");
            }
            else {
                sendToClient(buildBulkString(sv.value));
            }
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
            List<String> selected;
            int from = Integer.parseInt(parts[2]);
            int to = Integer.parseInt(parts[3]);

            synchronized (listsLock) {
                List<String> list = lists.get(key);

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
                    }
                    else {
                        selected = new ArrayList<>(list.subList(from, to + 1));
                    }
                }
            }

            StringBuilder sb = new StringBuilder("*" + selected.size() + "\r\n");

            for (String element : selected) {
                sb.append(buildBulkString(element));
            }

            sendToClient(sb.toString());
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
            String resp;

            synchronized (listsLock) {
                List<String> list = lists.get(key);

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
                            sb.append(buildBulkString(element));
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
                        resp = buildBulkString(element);
                    }
                }
            }

            sendToClient(resp);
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
                synchronized (listsLock) {
                    List<String> list = lists.get(key);

                    if (list != null && !list.isEmpty()) {
                        element = list.removeFirst();
                    }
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
            StoredValue sv = storage.get(key);
            List<Stream> stream = snapshotStream(key);
            String resp;

            if (isExpired(sv)) {
                storage.remove(key, sv);
                sv = null;
            }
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
                List<Map.Entry<String, Double>> entries = new ArrayList<>(zset.entrySet());
                entries.sort(Comparator.comparingDouble((Map.Entry<String, Double> a) -> a.getValue()).thenComparing(Map.Entry::getKey));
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
                List<Map.Entry<String, Double>> entries = new ArrayList<>(zset.entrySet());
                entries.sort(Comparator.comparingDouble((Map.Entry<String, Double> a) -> a.getValue()).thenComparing(Map.Entry::getKey));
                int size = entries.size();

                if (start < 0) {
                    start += size;
                }
                if (start < 0) {
                    start = 0;
                }
                if (end < 0) {
                    end += size;
                }
                if (end >= size) {
                    end = size - 1;
                }

                for (int i = start; i <= end; i++) {
                    selected.add(entries.get(i).getKey());
                }
            }

            StringBuilder sb = new StringBuilder("*" + selected.size() + "\r\n");

            for (String member : selected) {
                sb.append(buildBulkString(member));
            }

            sendToClient(sb.toString());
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
            StoredValue sv = storage.get(key);

            if (isExpired(sv)) {
                storage.remove(key, sv);
                sv = null;
            }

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
            StoredValue sv = storage.get(key);

            if (isExpired(sv)) {
                storage.remove(key, sv);
                sv = null;
            }

            int bit = 0;

            if (sv != null) {
                byte[] bytes = sv.value.getBytes(StandardCharsets.ISO_8859_1);

                if (byteIndex < bytes.length) {
                    bit = (bytes[byteIndex] & (1 << bitIndex)) != 0 ? 1 : 0;
                }
            }

            sendToClient(":" + bit + "\r\n");
        }
        else if (parts[0].equals("STRLEN")) {
            String key = parts[1];
            StoredValue sv = storage.get(key);

            if (isExpired(sv)) {
                storage.remove(key, sv);
                sv = null;
            }

            sendToClient(":" + (sv == null ? 0 : sv.value.getBytes(StandardCharsets.ISO_8859_1).length) + "\r\n");
        }
        else if (parts[0].equals("BITCOUNT")) {
            String key = parts[1];
            StoredValue sv = storage.get(key);

            if (isExpired(sv)) {
                storage.remove(key, sv);
                sv = null;
            }

            int count = 0;

            if (sv != null) {
                byte[] bytes = sv.value.getBytes(StandardCharsets.ISO_8859_1);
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
                StoredValue sv = storage.get(parts[i]);

                if (isExpired(sv)) {
                    storage.remove(parts[i], sv);
                    sv = null;
                }

                byte[] bytes = sv == null ? new byte[0] : sv.value.getBytes(StandardCharsets.ISO_8859_1);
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
                scores.add(calcGeoScore(longitude, latitude));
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
                    double[] coords = decodeGeoScore(score);
                    sb.append("*2\r\n");
                    sb.append(buildBulkString(Double.toString(coords[0])));
                    sb.append(buildBulkString(Double.toString(coords[1])));
                }
            }

            sendToClient(sb.toString());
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
