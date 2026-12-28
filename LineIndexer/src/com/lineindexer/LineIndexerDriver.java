package com.lineindexer;

import com.lineindexer.job1.LineCountJob;
import com.lineindexer.job2.LineIndexJob;
import com.lineindexer.util.OffsetFileBuilder;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.mapreduce.Job;

/**
 * Driver for LineIndexer: assigns zero-based global line numbers to text files in HDFS
 * using a two-job MapReduce pipeline and a prefix-sum offset table.
 */
public class LineIndexerDriver {

    /**
     * Runs the full LineIndexer pipeline (Job 1 line counting, offset table build, Job 2 indexing).
     *
     * @return {@code true} if both MapReduce jobs succeeded
     */
    public static boolean run(Configuration conf,
                              Path inputPath,
                              Path tempDir,
                              Path finalOutput,
                              boolean sortedOutput) throws Exception {

        Path job1Output = new Path(tempDir, "job1_line_counts");
        Path offsetFile = new Path(tempDir, "split_offsets.txt");

        System.out.println("Starting Job 1: Counting lines per split...");
        Job job1 = LineCountJob.createJob(conf, inputPath, job1Output);
        if (!job1.waitForCompletion(true)) {
            System.err.println("Job 1 failed!");
            return false;
        }

        System.out.println("Building offset file...");
        OffsetFileBuilder.buildOffsetFile(conf, job1Output, offsetFile);
        System.out.println("Offset file created at: " + offsetFile);

        System.out.println("Starting Job 2: Global line indexing (sorted=" + sortedOutput + ")...");
        Job job2 = LineIndexJob.createJob(conf, inputPath, finalOutput, offsetFile, sortedOutput);
        if (!job2.waitForCompletion(true)) {
            System.err.println("Job 2 failed!");
            return false;
        }

        return true;
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 3 || args.length > 4) {
            System.err.println("Usage: LineIndexerDriver <inputPath> <tempDir> <finalOutputDir> [sortedOutput=true|false]");
            System.exit(1);
        }

        Path inputPath = new Path(args[0]);
        Path tempDir = new Path(args[1]);
        Path finalOutput = new Path(args[2]);
        boolean sortedOutput = args.length < 4 || Boolean.parseBoolean(args[3]);

        Configuration conf = new Configuration();
        if (!run(conf, inputPath, tempDir, finalOutput, sortedOutput)) {
            System.exit(1);
        }

        System.out.println("LineIndexer completed successfully.");
    }
}
