package com.lineindexer;

import java.io.IOException;

import com.lineindexer.job1.LineCountJob;
import com.lineindexer.job2.LineIndexJob;
import com.lineindexer.util.OffsetFileBuilder;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.mapreduce.Job;

/**
 * Driver for LineIndexer: assigns zero-based global line numbers to text files in HDFS
 * using a two-job MapReduce pipeline and a prefix-sum offset table.
 *
 * <p>Pipeline stages:
 * <ol>
 *   <li><strong>Job 1 ({@link LineCountJob}):</strong> map-only pass counting lines per split.</li>
 *   <li><strong>Offset scan ({@link OffsetFileBuilder}):</strong> driver-side prefix sum sorted
 *       by {@code (fileName, numeric splitStart)}.</li>
 *   <li><strong>Job 2 ({@link LineIndexJob}):</strong> adds each split's prefix offset to its
 *       local line counter; optionally sorts globally using a single reducer.</li>
 *   <li><strong>Cleanup:</strong> deletes {@code tempDir} on success unless
 *       {@value #KEEP_TEMP_KEY} is set to {@code true}.</li>
 * </ol>
 */
public class LineIndexerDriver {

    /** Configuration flag to retain Job 1 counts and {@code split_offsets.txt} after completion. */
    public static final String KEEP_TEMP_KEY = "lineindexer.keep.temp";

    /**
     * Runs the full LineIndexer pipeline.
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

        if (!runLineCountJob(conf, inputPath, job1Output)) {
            return false;
        }
        buildOffsetTable(conf, job1Output, offsetFile);
        if (!runIndexingJob(conf, inputPath, finalOutput, offsetFile, sortedOutput)) {
            return false;
        }

        if (!conf.getBoolean(KEEP_TEMP_KEY, false)) {
            cleanupTempDir(conf, tempDir);
        }
        return true;
    }

    private static boolean runLineCountJob(Configuration conf, Path inputPath, Path job1Output)
            throws Exception {
        System.out.println("Starting Job 1: Counting lines per split...");
        Job job1 = LineCountJob.createJob(conf, inputPath, job1Output);
        if (!job1.waitForCompletion(true)) {
            System.err.println("Job 1 failed!");
            return false;
        }
        return true;
    }

    private static void buildOffsetTable(Configuration conf, Path job1Output, Path offsetFile)
            throws IOException {
        System.out.println("Building offset file...");
        OffsetFileBuilder.buildOffsetFile(conf, job1Output, offsetFile);
        System.out.println("Offset file created at: " + offsetFile);
    }

    private static boolean runIndexingJob(Configuration conf,
                                          Path inputPath,
                                          Path finalOutput,
                                          Path offsetFile,
                                          boolean sortedOutput) throws Exception {
        System.out.println("Starting Job 2: Global line indexing (sorted=" + sortedOutput + ")...");
        Job job2 = LineIndexJob.createJob(conf, inputPath, finalOutput, offsetFile, sortedOutput);
        if (!job2.waitForCompletion(true)) {
            System.err.println("Job 2 failed!");
            return false;
        }
        return true;
    }

    private static void cleanupTempDir(Configuration conf, Path tempDir) throws IOException {
        FileSystem fs = tempDir.getFileSystem(conf);
        if (fs.exists(tempDir)) {
            fs.delete(tempDir, true);
        }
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
