package logetl.mr;

import org.apache.hadoop.io.Text;

/** Helper to read one line of ParseJob output. Field indexes follow spec.PARSED_FIELDS (+1 for the tag). */
final class Parsed {
    static final int HOST = 1;
    static final int LOG_DATE = 3;
    static final int LOG_HOUR = 4;
    static final int RESOURCE_PATH = 6;
    static final int STATUS_CODE = 8;
    static final int BYTES = 9;
    static final int FIELD_COUNT = 10;

    /** @return the tab-separated fields of a well-formed ("V") record, or null for malformed ("M") ones. */
    static String[] valid(Text value) {
        String s = value.toString();                       // UTF-8 decode of what ParseJob wrote
        if (s.isEmpty() || s.charAt(0) != 'V') {
            return null;
        }
        String[] f = s.split("\t", -1);                    // -1 keeps empty trailing fields
        if (f.length != FIELD_COUNT) {
            throw new IllegalStateException("corrupt parsed record: " + s);
        }
        return f;
    }

    static boolean isError(int status) {
        return status >= 400 && status <= 599;             // spec.ERROR_STATUS_MIN/MAX
    }

    private Parsed() { }
}
