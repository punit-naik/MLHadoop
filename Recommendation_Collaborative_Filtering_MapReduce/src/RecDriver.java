import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

/**
 * Driver for two-stage item-based collaborative filtering recommendations on Apache Hadoop MapReduce.
 *
 * <p>Stages:
 * <ol>
 *   <li><strong>Prepare job ({@link RecMap} / {@link RecReduce}):</strong> builds the symmetric
 *       item-item co-occurrence matrix and emits predicted scores for all unrated {@code (user, item)} pairs.</li>
 *   <li><strong>Final job ({@link FinalMap} / {@link FinalReduce}):</strong> selects the single
 *       highest-scoring unrated item per user.</li>
 * </ol>
 */
public class RecDriver {

    public static boolean run(Configuration baseConf, Path inputPath, Path midOutput, Path finalOutput)
            throws IOException, InterruptedException, ClassNotFoundException {
        if (!runPrepareJob(baseConf, inputPath, midOutput)) {
            return false;
        }
        return runFinalJob(baseConf, midOutput, finalOutput);
    }

    private static boolean runPrepareJob(Configuration baseConf, Path inputPath, Path midOutput)
            throws IOException, InterruptedException, ClassNotFoundException {
        Job prepareJob = Job.getInstance(baseConf, "Recommendations_CollaborativeFiltering_Prepare");
        prepareJob.setJarByClass(RecDriver.class);
        prepareJob.setMapperClass(RecMap.class);
        prepareJob.setReducerClass(RecReduce.class);
        prepareJob.setNumReduceTasks(1);
        prepareJob.setMapOutputKeyClass(Text.class);
        prepareJob.setMapOutputValueClass(Text.class);
        prepareJob.setOutputKeyClass(NullWritable.class);
        prepareJob.setOutputValueClass(Text.class);
        FileInputFormat.addInputPath(prepareJob, inputPath);
        FileOutputFormat.setOutputPath(prepareJob, midOutput);
        return prepareJob.waitForCompletion(true);
    }

    private static boolean runFinalJob(Configuration baseConf, Path midOutput, Path finalOutput)
            throws IOException, InterruptedException, ClassNotFoundException {
        Job finalJob = Job.getInstance(baseConf, "Recommendations_CollaborativeFiltering_Final");
        finalJob.setJarByClass(RecDriver.class);
        finalJob.setMapperClass(FinalMap.class);
        finalJob.setReducerClass(FinalReduce.class);
        finalJob.setNumReduceTasks(1);
        finalJob.setOutputKeyClass(Text.class);
        finalJob.setOutputValueClass(Text.class);
        FileInputFormat.addInputPath(finalJob, midOutput);
        FileOutputFormat.setOutputPath(finalJob, finalOutput);
        return finalJob.waitForCompletion(true);
    }

    public static void main(String[] args) throws IOException, InterruptedException, ClassNotFoundException {
        // Support both 3-arg (<input> <midOut> <finalOut>) and legacy 4-arg (<unusedMetaDir> <input> <midOut> <finalOut>).
        if (args.length == 3) {
            boolean ok = run(new Configuration(), new Path(args[0]), new Path(args[1]), new Path(args[2]));
            System.exit(ok ? 0 : 1);
        } else if (args.length == 4) {
            boolean ok = run(new Configuration(), new Path(args[1]), new Path(args[2]), new Path(args[3]));
            System.exit(ok ? 0 : 1);
        } else {
            System.err.println("Usage: RecDriver <inputPath> <midOutputPath> <finalOutputPath>");
            System.exit(1);
        }
    }
}
