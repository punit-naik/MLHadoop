import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

/** Driver for building an ID3 decision tree on Apache Hadoop MapReduce. */
public class DT_ID3_Driver {

    public static boolean run(Configuration conf, Path inputPath, Path outputPath)
            throws IOException, InterruptedException, ClassNotFoundException {
        Job job = Job.getInstance(conf, "Decision_Tree_ID3_MapReduce");
        job.setJarByClass(DT_ID3_Driver.class);
        FileInputFormat.setInputPaths(job, inputPath);
        FileOutputFormat.setOutputPath(job, outputPath);
        job.setMapperClass(DT_ID3_Map.class);
        job.setReducerClass(DT_ID3_Reduce.class);
        job.setNumReduceTasks(1);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        return job.waitForCompletion(true);
    }

    public static void main(String[] args) throws IOException, InterruptedException, ClassNotFoundException {
        if (args.length != 2) {
            System.err.println("Usage: DT_ID3_Driver <inputPath> <outputPath>");
            System.exit(1);
        }
        System.exit(run(new Configuration(), new Path(args[0]), new Path(args[1])) ? 0 : 1);
    }
}
