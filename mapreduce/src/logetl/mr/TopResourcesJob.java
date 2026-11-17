package logetl.mr;

import java.io.IOException;
import java.util.Comparator;
import java.util.HashSet;
import java.util.Set;
import java.util.TreeSet;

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
 * Query 2 - Top 20 Requested Resources.
 *   map    : V record -> key resource_path, value (host \t bytes)
 *   reduce : per path request_count, total_bytes, |distinct hosts|; a single reducer keeps
 *            the global top 20 ordered by (request_count DESC, resource_path ASC) and emits
 *            them in cleanup().
 * No combiner: a distinct-host count cannot be merged from partial counts.
 * Output: rank \t resource_path \t request_count \t total_bytes \t distinct_host_count
 */
public final class TopResourcesJob {

    static final int TOP_N = 20;                           // spec.TOP_N

    static final class Entry {
        final String path;
        final long count;
        final long bytes;
        final long hosts;

        Entry(String path, long count, long bytes, long hosts) {
            this.path = path;
            this.count = count;
            this.bytes = bytes;
            this.hosts = hosts;
        }
    }

    /** request_count DESC, then resource_path ASC (String.compareTo = code-point order for latin-1 text). */
    static final Comparator<Entry> ORDER = (a, b) -> {
        int c = Long.compare(b.count, a.count);
        return c != 0 ? c : a.path.compareTo(b.path);
    };

    public static class Q2Mapper extends Mapper<LongWritable, Text, Text, Text> {
        private final Text key = new Text();
        private final Text val = new Text();

        @Override
        protected void map(LongWritable off, Text value, Context ctx) throws IOException, InterruptedException {
            String[] f = Parsed.valid(value);
            if (f == null) {
                return;
            }
            key.set(f[Parsed.RESOURCE_PATH]);
            val.set(f[Parsed.HOST] + "\t" + f[Parsed.BYTES]);
            ctx.write(key, val);
        }
    }

    public static class Q2Reducer extends Reducer<Text, Text, Text, NullWritable> {
        private final TreeSet<Entry> top = new TreeSet<>(ORDER);

        @Override
        protected void reduce(Text key, Iterable<Text> vals, Context ctx) {
            long n = 0, b = 0;
            Set<String> hosts = new HashSet<>();
            for (Text v : vals) {
                String s = v.toString();
                int tab = s.lastIndexOf('\t');
                hosts.add(s.substring(0, tab));
                b += Long.parseLong(s.substring(tab + 1));
                n++;
            }
            top.add(new Entry(key.toString(), n, b, hosts.size()));
            if (top.size() > TOP_N) {
                top.pollLast();
            }
        }

        @Override
        protected void cleanup(Context ctx) throws IOException, InterruptedException {
            int rank = 1;
            Text out = new Text();
            for (Entry e : top) {
                out.set(rank++ + "\t" + e.path + "\t" + e.count + "\t" + e.bytes + "\t" + e.hosts);
                ctx.write(out, NullWritable.get());
            }
        }
    }

    public static Job create(Configuration conf, String in, String out) throws IOException {
        Job job = Job.getInstance(conf, "logetl-q2-top-resources");
        job.setJarByClass(TopResourcesJob.class);
        job.setMapperClass(Q2Mapper.class);
        job.setReducerClass(Q2Reducer.class);
        job.setNumReduceTasks(1);                          // global top-N needs a single reducer
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Text.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(NullWritable.class);
        FileInputFormat.addInputPath(job, new Path(in));
        FileOutputFormat.setOutputPath(job, new Path(out));
        return job;
    }

    private TopResourcesJob() { }
}
