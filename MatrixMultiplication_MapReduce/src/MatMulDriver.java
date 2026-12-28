import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

/** Driver for matrix multiplication {@code C = A (m×n) * B (n×p)} on Apache Hadoop MapReduce. */
public class MatMulDriver {

    public static boolean run(Configuration baseConf, int m, int n, int p, Path inputPath, Path outputPath)
            throws IOException, InterruptedException, ClassNotFoundException {
        Configuration conf = new Configuration(baseConf);
        conf.setInt("m", m);
        conf.setInt("n", n);
        conf.setInt("p", p);

        Job job = Job.getInstance(conf, "Matrix Multiplication");
        job.setJarByClass(MatMulDriver.class);
        job.setMapperClass(MatMulMap.class);
        job.setReducerClass(MatMulReduce.class);
        job.setNumReduceTasks(1);
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Text.class);
        job.setOutputKeyClass(NullWritable.class);
        job.setOutputValueClass(Text.class);

        FileInputFormat.addInputPath(job, inputPath);
        FileOutputFormat.setOutputPath(job, outputPath);
        return job.waitForCompletion(true);
    }

    public static void main(String[] args) throws IOException, InterruptedException, ClassNotFoundException {
        if (args.length != 5) {
            System.err.println("Usage: MatMulDriver <m> <n> <p> <inputPath> <outputPath>");
            System.exit(1);
        }
        int m = Integer.parseInt(args[0]);
        int n = Integer.parseInt(args[1]);
        int p = Integer.parseInt(args[2]);
        System.exit(run(new Configuration(), m, n, p, new Path(args[3]), new Path(args[4])) ? 0 : 1);
    }
}
