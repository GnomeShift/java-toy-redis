public class StreamId {
    long millis;
    long sequence;

    StreamId(long millis, long sequence) {
        this.millis = millis;
        this.sequence = sequence;
    }

    public static StreamId parse(String id) {
        // Internal auto-generate marker
        if (id.equals("*")) {
            return new StreamId(-1, -1);
        }

        String[] parts = id.split("-", -1);

        if (parts.length != 2) {
            return null;
        }

        try {
            long ms = Long.parseLong(parts[0]);

            if (ms < 0 ) {
                return null;
            }
            if (parts[1].equals("*")) {
                return new StreamId(ms, -1);
            }

            long seq = Long.parseLong(parts[1]);

            if (seq < 0) {
                return null;
            }
            return new StreamId(ms ,seq);
        }
        catch (NumberFormatException e) {
            return null;
        }
    }

    boolean isGreater(StreamId streamId) {
        return millis > streamId.millis || (millis == streamId.millis && sequence > streamId.sequence);
    }

    StreamId withGeneratedSeq(StreamId last) {
        if (sequence != -1) {
            return this;
        }
        if (millis == -1) {
            long now = System.currentTimeMillis();

            if (now > last.millis) {
                return new StreamId(now, 0);
            }
            return new StreamId(last.millis, last.sequence + 1);
        }
        if (millis < last.millis) {
            return null;
        }

        long seq = (millis == last.millis) ? last.sequence + 1 : 0;
        return new StreamId(millis, seq);
    }

    public String toString() {
        return millis + "-" + sequence;
    }
}
