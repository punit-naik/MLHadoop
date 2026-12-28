import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

/** Driver for computing global Top-N items by summed integer count on Apache Hadoop MapReduce. */
public class Top_N_Driver {

    public static boolean run(Configuration baseConf, int n, Path inputPath, Path outputPath)
            throws IOException, InterruptedException, ClassNotFoundException {
        Configuration conf = new Configuration(baseConf);
        conf.setInt("N", n);

        Job job = Job.getInstance(conf, "Top_N_Driver");
        job.setJarByClass(Top_N_Driver.class);
        FileInputFormat.setInputPaths(job, inputPath);
        FileOutputFormat.setOutputPath(job, outputPath);
        job.setMapperClass(Top_N_Mapper.class);
        job.setReducerClass(Top_N_Reducer.class);
        job.setNumReduceTasks(1);
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(IntWritable.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(NullWritable.class);
        return job.waitForCompletion(true);
    }

    public static void main(String[] args) throws IOException, InterruptedException, ClassNotFoundException {
        if (args.length != 3) {
            System.err.println("Usage: Top_N_Driver <N> <inputPath> <outputPath>");
            System.exit(1);
        }
        System.exit(run(new Configuration(), Integer.parseInt(args[0]), new Path(args[1]), new Path(args[2])) ? 0 : 1);
    }
}
