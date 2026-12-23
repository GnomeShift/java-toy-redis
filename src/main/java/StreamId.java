public class StreamId {
    long millis;
    long sequence;

    StreamId(long millis, long sequence) {
        this.millis = millis;
        this.sequence = sequence;
    }

    public static long[] parse(String id) {
        String[] parts = id.split("-", -1);

        if (parts.length != 2) {
            return null;
        }

        try {
            long ms = Long.parseLong(parts[0]);
            long seq = Long.parseLong(parts[1]);

            if (ms < 0 || seq < 0) {
                return null;
            }
            return new long[]{ms, seq};
        }
        catch (NumberFormatException e) {
            return null;
        }
    }
}
