import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

/** Driver for global Laplace-smoothed Naive Bayes classification on Apache Hadoop MapReduce. */
public class NBCDriver {

    public static boolean run(Configuration baseConf, String testInput, Path trainingPath, Path outputPath)
            throws IOException, InterruptedException, ClassNotFoundException {
        Configuration conf = new Configuration(baseConf);
        conf.set("test_input", testInput);

        Job job = Job.getInstance(conf, "Naive Bayes Classifier on Hadoop");
        job.setJarByClass(NBCDriver.class);
        FileInputFormat.setInputPaths(job, trainingPath);
        FileOutputFormat.setOutputPath(job, outputPath);
        job.setMapperClass(NBCMap.class);
        job.setReducerClass(NBCReduce.class);
        job.setNumReduceTasks(1);
        job.setMapOutputKeyClass(IntWritable.class);
        job.setMapOutputValueClass(Text.class);
        job.setOutputKeyClass(NullWritable.class);
        job.setOutputValueClass(Text.class);
        return job.waitForCompletion(true);
    }

    public static void main(String[] args) throws IOException, InterruptedException, ClassNotFoundException {
        if (args.length != 3) {
            System.err.println("Usage: NBCDriver <commaSeparatedTestFeatures> <trainingPath> <outputPath>");
            System.exit(1);
        }
        System.exit(run(new Configuration(), args[0], new Path(args[1]), new Path(args[2])) ? 0 : 1);
    }
}
