public class GeoScore {
    public static long spreadBits(long v) {
        v &= 0xFFFFFFFFL;
        v = (v | (v << 16)) & 0x0000FFFF0000FFFFL;
        v = (v | (v << 8)) & 0x00FF00FF00FF00FFL;
        v = (v | (v << 4)) & 0x0F0F0F0F0F0F0F0FL;
        v = (v | (v << 2)) & 0x3333333333333333L;
        v = (v | (v << 1)) & 0x5555555555555555L;
        return v;
    }

    public static long compactBits(long v) {
        v &= 0x5555555555555555L;
        v = (v | (v >> 1)) & 0x3333333333333333L;
        v = (v | (v >> 2)) & 0x0F0F0F0F0F0F0F0FL;
        v = (v | (v >> 4)) & 0x00FF00FF00FF00FFL;
        v = (v | (v >> 8)) & 0x0000FFFF0000FFFFL;
        v = (v | (v >> 16)) & 0x00000000FFFFFFFFL;
        return v;
    }

    public static double encode(double longitude, double latitude) {
        double normLatitude = (1 << 26) * (latitude + 85.05112878) / (2 * 85.05112878);
        double normLongitude = (1 << 26) * (longitude + 180.0) / 360.0;
        long lat = (long) normLatitude;
        long lon = (long) normLongitude;
        long score = spreadBits(lat) | (spreadBits(lon) << 1);
        return (double) score;
    }

    public static double[] decode(double scoreValue) {
        long score = (long) scoreValue;
        long lat = compactBits(score);
        long lon = compactBits(score >> 1);
        double latitude = -85.05112878 + (2 * 85.05112878) * ((lat + 0.5) / (1 << 26));
        double longitude = -180.0 + 360.0 * ((lon + 0.5) / (1 << 26));
        return new double[]{longitude, latitude};
    }

    public static double distanceMeters(double lon1, double lat1, double lon2, double lat2) {
        double lat1Rad = Math.toRadians(lat1);
        double lat2Rad = Math.toRadians(lat2);
        double lon1Rad = Math.toRadians(lon1);
        double lon2Rad = Math.toRadians(lon2);
        double u = Math.sin((lat2Rad - lat1Rad) / 2);
        double v = Math.sin((lon2Rad - lon1Rad) / 2);
        return 2.0 * 6372797.560856 * Math.asin(Math.sqrt(u * u + Math.cos(lat1Rad) * Math.cos(lat2Rad) * v * v));
    }
}
