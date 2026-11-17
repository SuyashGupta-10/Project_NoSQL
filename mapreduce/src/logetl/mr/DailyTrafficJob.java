package logetl.mr;

import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

/**
 * Query 1 - Daily Traffic Summary.
 *   map    : V record -> key (log_date \t status_code), value (1, bytes)
 *   combine: partial sums (safe: count and sum are associative)
 *   reduce : request_count, total_bytes
 * Output: log_date \t status_code \t request_count \t total_bytes   (sorted by key, 1 reducer)
 */
public final class DailyTrafficJob {

    public static class Q1Mapper extends Mapper<LongWritable, Text, Text, LongPairWritable> {
        private final Text key = new Text();
        private final LongPairWritable val = new LongPairWritable();

        @Override
        protected void map(LongWritable off, Text value, Context ctx) throws IOException, InterruptedException {
            String[] f = Parsed.valid(value);
            if (f == null) {
                return;                                   // malformed records are excluded from queries
            }
            key.set(f[Parsed.LOG_DATE] + "\t" + f[Parsed.STATUS_CODE]);
            val.set(1L, Long.parseLong(f[Parsed.BYTES]));
            ctx.write(key, val);
        }
    }

    public static class Q1Combiner extends Reducer<Text, LongPairWritable, Text, LongPairWritable> {
        private final LongPairWritable out = new LongPairWritable();

        @Override
        protected void reduce(Text key, Iterable<LongPairWritable> vals, Context ctx) throws IOException, InterruptedException {
            long n = 0, b = 0;
            for (LongPairWritable v : vals) {
                n += v.getFirst();
                b += v.getSecond();
            }
            out.set(n, b);
            ctx.write(key, out);
        }
    }

    public static class Q1Reducer extends Reducer<Text, LongPairWritable, Text, NullWritable> {
        private final Text out = new Text();

        @Override
        protected void reduce(Text key, Iterable<LongPairWritable> vals, Context ctx) throws IOException, InterruptedException {
            long n = 0, b = 0;
            for (LongPairWritable v : vals) {
                n += v.getFirst();
                b += v.getSecond();
            }
            out.set(key.toString() + "\t" + n + "\t" + b);
            ctx.write(out, NullWritable.get());
        }
    }

    public static Job create(Configuration conf, String in, String out) throws IOException {
        Job job = Job.getInstance(conf, "logetl-q1-daily-traffic");
        job.setJarByClass(DailyTrafficJob.class);
        job.setMapperClass(Q1Mapper.class);
        job.setCombinerClass(Q1Combiner.class);
        job.setReducerClass(Q1Reducer.class);
        job.setNumReduceTasks(1);
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(LongPairWritable.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(NullWritable.class);
        FileInputFormat.addInputPath(job, new Path(in));
        FileOutputFormat.setOutputPath(job, new Path(out));
        return job;
    }

    private DailyTrafficJob() { }
}
