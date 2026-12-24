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

    boolean isGreaterOrEqual(StreamId streamId) {
        return millis > streamId.millis || (millis == streamId.millis && sequence >= streamId.sequence);
    }

    boolean isSmallerOrEqual(StreamId streamId) {
        return millis < streamId.millis || (millis == streamId.millis && sequence <= streamId.sequence);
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

    public static StreamId parseRange(String text, boolean isEnd) {
        if (text.equals("-")) {
            return new StreamId(0, 0);
        }
        if (text.equals("+")) {
            return new StreamId(Long.MAX_VALUE, Long.MAX_VALUE);
        }
        if (!text.contains("-")) {
            try {
                long ms = Long.parseLong(text);

                if (ms < 0) {
                    return null;
                }
                return new StreamId(ms, isEnd ? Long.MAX_VALUE : 0);
            }
            catch (NumberFormatException e) {
                return null;
            }
        }

        StreamId parsed = StreamId.parse(text);

        if (parsed == null || parsed.sequence == -1) {
            return null;
        }
        return parsed;
    }

    public static StreamId parseXreadId(String id) {
        if (!id.contains("-")) {
            try {
                long ms = Long.parseLong(id);

                if (ms < 0) {
                    return null;
                }
                return new StreamId(ms, 0);
            }
            catch (NumberFormatException e) {
                return null;
            }
        }

        StreamId parsed = StreamId.parse(id);

        if (parsed == null || parsed.sequence == -1) {
            return null;
        }
        return parsed;
    }

    public String toString() {
        return millis + "-" + sequence;
    }
}
