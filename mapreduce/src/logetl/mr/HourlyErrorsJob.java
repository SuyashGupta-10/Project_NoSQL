package logetl.mr;

import java.io.IOException;
import java.util.HashSet;
import java.util.Set;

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
 * Query 3 - Hourly Error Analysis.
 *   map    : V record -> key (log_date \t HH zero-padded so the shuffle sorts hours numerically),
 *            value (isError \t host)
 *   reduce : total_request_count, error_request_count, |distinct hosts among error requests|,
 *            error_rate = error / total (IEEE double, unrounded)
 * Output: log_date \t log_hour \t error_request_count \t total_request_count \t error_rate \t distinct_error_hosts
 */
public final class HourlyErrorsJob {

    public static class Q3Mapper extends Mapper<LongWritable, Text, Text, Text> {
        private final Text key = new Text();
        private final Text val = new Text();

        @Override
        protected void map(LongWritable off, Text value, Context ctx) throws IOException, InterruptedException {
            String[] f = Parsed.valid(value);
            if (f == null) {
                return;
            }
            int hour = Integer.parseInt(f[Parsed.LOG_HOUR]);
            key.set(f[Parsed.LOG_DATE] + "\t" + (hour < 10 ? "0" : "") + hour);
            boolean err = Parsed.isError(Integer.parseInt(f[Parsed.STATUS_CODE]));
            val.set((err ? "1\t" : "0\t") + f[Parsed.HOST]);
            ctx.write(key, val);
        }
    }

    public static class Q3Reducer extends Reducer<Text, Text, Text, NullWritable> {
        private final Text out = new Text();

        @Override
        protected void reduce(Text key, Iterable<Text> vals, Context ctx) throws IOException, InterruptedException {
            long total = 0, errors = 0;
            Set<String> errorHosts = new HashSet<>();
            for (Text v : vals) {
                String s = v.toString();
                total++;
                if (s.charAt(0) == '1') {
                    errors++;
                    errorHosts.add(s.substring(2));
                }
            }
            String k = key.toString();
            int tab = k.indexOf('\t');
            String date = k.substring(0, tab);
            int hour = Integer.parseInt(k.substring(tab + 1));
            double rate = (double) errors / (double) total;
            out.set(date + "\t" + hour + "\t" + errors + "\t" + total + "\t" + rate + "\t" + errorHosts.size());
            ctx.write(out, NullWritable.get());
        }
    }

    public static Job create(Configuration conf, String in, String out) throws IOException {
        Job job = Job.getInstance(conf, "logetl-q3-hourly-errors");
        job.setJarByClass(HourlyErrorsJob.class);
        job.setMapperClass(Q3Mapper.class);
        job.setReducerClass(Q3Reducer.class);
        job.setNumReduceTasks(1);
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Text.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(NullWritable.class);
        FileInputFormat.addInputPath(job, new Path(in));
        FileOutputFormat.setOutputPath(job, new Path(out));
        return job;
    }

    private HourlyErrorsJob() { }
}
