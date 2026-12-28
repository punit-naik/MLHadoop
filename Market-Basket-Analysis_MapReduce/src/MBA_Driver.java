import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

/** Driver for frequent itemset counting (Market Basket Analysis) on Apache Hadoop MapReduce. */
public class MBA_Driver {

    public static boolean run(Configuration baseConf, Path inputPath, Path outputPath, int groupNum, int minSupport)
            throws IOException, InterruptedException, ClassNotFoundException {
        Configuration conf = new Configuration(baseConf);
        conf.setInt("group_num", groupNum);
        conf.setInt("min_support", minSupport);

        Job job = Job.getInstance(conf, "Market Basket Analysis");
        job.setJarByClass(MBA_Driver.class);
        FileInputFormat.setInputPaths(job, inputPath);
        FileOutputFormat.setOutputPath(job, outputPath);
        job.setMapperClass(MBA_Mapper.class);
        job.setCombinerClass(MBA_Combiner.class);
        job.setReducerClass(MBA_Reducer.class);
        job.setNumReduceTasks(1);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(IntWritable.class);
        return job.waitForCompletion(true);
    }

    public static void main(String[] args) throws IOException, InterruptedException, ClassNotFoundException {
        if (args.length < 3 || args.length > 4) {
            System.err.println("Usage: MBA_Driver <inputPath> <outputPath> <groupNum> [minSupport=2]");
            System.exit(1);
        }
        int groupNum = Integer.parseInt(args[2]);
        int minSupport = args.length >= 4 ? Integer.parseInt(args[3]) : 2;
        System.exit(run(new Configuration(), new Path(args[0]), new Path(args[1]), groupNum, minSupport) ? 0 : 1);
    }
}
