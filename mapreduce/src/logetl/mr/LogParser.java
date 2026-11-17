package logetl.mr;

import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.hadoop.conf.Configuration;

/**
 * Implements parsing rules R1-R4 of logetl/spec.py.
 *
 * The three regular expressions are NOT hard-coded here: the Python controller passes the
 * exact strings from spec.py through the job Configuration (base64-encoded so that no shell
 * or Windows quoting can alter them). This guarantees MapReduce and MongoDB execute the same
 * patterns.
 *
 * Pattern.UNIX_LINES makes '\n' the only line terminator, matching Python and PCRE behaviour
 * (by default Java would also treat U+0085, which latin-1 byte 0x85 decodes to, as one).
 */
public final class LogParser {

    public static final String CONF_LINE = "logetl.regex.line.b64";
    public static final String CONF_REQUEST = "logetl.regex.request.b64";
    public static final String CONF_PROTOCOL = "logetl.regex.protocol.b64";

    private static final String[] MONTHS = {
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"};

    private final Pattern line;
    private final Pattern request;
    private final Pattern protocol;

    public LogParser(Configuration conf) {
        this.line = compile(conf, CONF_LINE);
        this.request = compile(conf, CONF_REQUEST);
        this.protocol = compile(conf, CONF_PROTOCOL);
    }

    private static Pattern compile(Configuration conf, String key) {
        String b64 = conf.get(key);
        if (b64 == null) {
            throw new IllegalArgumentException("missing job configuration property " + key);
        }
        String regex = new String(Base64.getDecoder().decode(b64), StandardCharsets.UTF_8);
        return Pattern.compile(regex, Pattern.UNIX_LINES);
    }

    /** Decode a Hadoop Text value as ISO-8859-1: one byte = one char, never fails. */
    public static String latin1(byte[] bytes, int length) {
        return new String(bytes, 0, length, StandardCharsets.ISO_8859_1);
    }

    /**
     * @return the structured record in spec.PARSED_FIELDS order
     *         (host, timestamp, log_date, log_hour, http_method, resource_path,
     *          protocol_version, status_code, bytes_transferred), or null if malformed.
     */
    public String[] parse(String s) {
        Matcher m = line.matcher(s);
        if (!m.find()) {
            return null;                                   // R2: malformed
        }
        String host = m.group(1);
        String day = m.group(2);
        String month = monthNumber(m.group(3));
        String year = m.group(4);
        String hh = m.group(5);
        String logDate = year + "-" + month + "-" + day;
        String timestamp = logDate + " " + hh + ":" + m.group(6) + ":" + m.group(7) + " " + m.group(8);
        String req = m.group(9);
        int status = Integer.parseInt(m.group(10));
        String bytesField = m.group(11);
        long bytes = "-".equals(bytesField) ? 0L : Long.parseLong(bytesField);   // R3: '-' -> 0

        String method = "";
        String path = "";
        Matcher r = request.matcher(req);
        if (r.find()) {                                    // R4
            method = r.group(1);
            path = r.group(2);
        }
        String proto = "";
        Matcher p = protocol.matcher(req);
        if (p.find()) {
            proto = p.group(1);
        }
        return new String[] {
            host, timestamp, logDate, Integer.toString(Integer.parseInt(hh)), method, path, proto,
            Integer.toString(status), Long.toString(bytes)};
    }

    private static String monthNumber(String mon) {
        for (int i = 0; i < MONTHS.length; i++) {
            if (MONTHS[i].equals(mon)) {
                return (i < 9 ? "0" : "") + (i + 1);
            }
        }
        throw new IllegalStateException("regex admitted unknown month " + mon);
    }
}
