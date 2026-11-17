package logetl.mr;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.mapreduce.Counters;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

/**
 * Entry point used by the Python controller:
 *
 *   hadoop jar logetl-mr.jar [-D prop=value ...] parse <rawBatchFile> <parsedOutDir>
 *   hadoop jar logetl-mr.jar [-D prop=value ...] q1|q2|q3 <parsedGlob> <outDir>
 *
 * The regexes arrive as -D logetl.regex.*.b64 properties (see LogParser).
 * On success the driver prints one machine-readable line that the controller parses:
 *   LOGETL_COUNTERS records=<n> valid=<n> malformed=<n>     (parse)
 *   LOGETL_DONE job=<name>                                 (queries)
 */
public class Driver extends Configured implements Tool {

    @Override
    public int run(String[] args) throws Exception {
        if (args.length != 3) {
            System.err.println("usage: Driver parse|q1|q2|q3 <in> <out>");
            return 2;
        }
        Configuration conf = getConf();
        String cmd = args[0];
        Job job;
        switch (cmd) {
            case "parse":
                job = ParseJob.create(conf, args[1], args[2]);
                break;
            case "q1":
                job = DailyTrafficJob.create(conf, args[1], args[2]);
                break;
            case "q2":
                job = TopResourcesJob.create(conf, args[1], args[2]);
                break;
            case "q3":
                job = HourlyErrorsJob.create(conf, args[1], args[2]);
                break;
            default:
                System.err.println("unknown job " + cmd);
                return 2;
        }
        if (!job.waitForCompletion(false)) {
            System.err.println("LOGETL_FAILED job=" + cmd);
            return 1;
        }
        if ("parse".equals(cmd)) {
            Counters c = job.getCounters();
            System.out.println("LOGETL_COUNTERS records=" + c.findCounter(ParseJob.Counter.RECORDS).getValue()
                + " valid=" + c.findCounter(ParseJob.Counter.VALID).getValue()
                + " malformed=" + c.findCounter(ParseJob.Counter.MALFORMED).getValue());
        } else {
            System.out.println("LOGETL_DONE job=" + cmd);
        }
        return 0;
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new Configuration(), new Driver(), args));
    }
}
