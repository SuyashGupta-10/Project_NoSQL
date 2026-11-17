package logetl.mr;

import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

/**
 * Extract + Transform for ONE batch (map-only job).
 *
 * Input : /etl/{run}/raw/batch_NNNNN.log      raw, unmodified log lines of the batch
 * Output: /etl/{run}/parsed/batch_NNNNN/      tagged TSV, UTF-8
 *           V \t host \t timestamp \t log_date \t log_hour \t http_method \t resource_path
 *             \t protocol_version \t status_code \t bytes_transferred
 *           M \t batch_id \t byte_offset          (malformed record, kept for auditing)
 *
 * Counters ETL.RECORDS / VALID / MALFORMED are reported back to the controller.
 */
public final class ParseJob {

    public enum Counter { RECORDS, VALID, MALFORMED }

    public static final String CONF_BATCH_ID = "logetl.batch.id";

    public static class ParseMapper extends Mapper<LongWritable, Text, NullWritable, Text> {
        private LogParser parser;
        private String batchId;
        private final Text out = new Text();
        private final StringBuilder sb = new StringBuilder(256);

        @Override
        protected void setup(Context ctx) {
            parser = new LogParser(ctx.getConfiguration());
            batchId = ctx.getConfiguration().get(CONF_BATCH_ID, "0");
        }

        @Override
        protected void map(LongWritable offset, Text value, Context ctx) throws IOException, InterruptedException {
            ctx.getCounter(Counter.RECORDS).increment(1);
            String line = LogParser.latin1(value.getBytes(), value.getLength());
            String[] f = parser.parse(line);
            sb.setLength(0);
            if (f == null) {
                ctx.getCounter(Counter.MALFORMED).increment(1);
                sb.append("M\t").append(batchId).append('\t').append(offset.get());
            } else {
                ctx.getCounter(Counter.VALID).increment(1);
                sb.append('V');
                for (String field : f) {
                    sb.append('\t').append(field);
                }
            }
            out.set(sb.toString());                       // Text.set(String) encodes UTF-8
            ctx.write(NullWritable.get(), out);
        }
    }

    public static Job create(Configuration conf, String in, String out) throws IOException {
        Job job = Job.getInstance(conf, "logetl-parse batch " + conf.get(CONF_BATCH_ID));
        job.setJarByClass(ParseJob.class);
        job.setMapperClass(ParseMapper.class);
        job.setNumReduceTasks(0);                          // map-only
        job.setOutputKeyClass(NullWritable.class);
        job.setOutputValueClass(Text.class);
        FileInputFormat.addInputPath(job, new Path(in));
        FileOutputFormat.setOutputPath(job, new Path(out));
        return job;
    }

    private ParseJob() { }
}
