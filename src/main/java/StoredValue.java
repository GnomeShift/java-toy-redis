public class StoredValue {
    String value;
    long expiresAtMillis;

    StoredValue(String value, long expiresAtMillis) {
        this.value = value;
        this.expiresAtMillis = expiresAtMillis;
    }
}
