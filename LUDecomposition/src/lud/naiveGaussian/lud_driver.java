package lud.naiveGaussian;

import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.KeyValueTextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

import lud.Utils;
import lud.naiveGaussian.mergeResults.merge_results_driver;
import lud.naiveGaussian.totalRecords.total_records_driver;

/**
 * Driver for LU decomposition ({@code A = L * U}) via naive Gaussian elimination.
 *
 * <p>Pipeline stages:
 * <ol>
 *   <li>Count matrix dimension {@code N} via {@link total_records_driver}.</li>
 *   <li>For each pivot {@code n = 0 .. N - 2}:
 *     <ul>
 *       <li>Locate pivot row {@code n} across all {@code part-*} files of the prior stage.</li>
 *       <li>Validate square row width and non-zero diagonal pivot ({@code |a[n][n]| >= 1e-12}).</li>
 *       <li>Write pivot row {@code n} to HDFS and share it via Hadoop's distributed cache
 *           (keeps {@code job.xml} small even for wide matrices).</li>
 *       <li>Run a synchronized map-only elimination job ({@link lud_mapper}).</li>
 *     </ul>
 *   </li>
 *   <li>Merge final output into {@code <output>/LU_Components/L} and {@code <output>/LU_Components/U}
 *       using numeric secondary sorting ({@code TextPair}).</li>
 *   <li>Delete intermediate {@code tmp-run-*} and {@code tmp-pivots} directories unless
 *       {@value #KEEP_INTERMEDIATES_KEY} is set to {@code true}.</li>
 * </ol>
 */
public class lud_driver {

    /** Configuration flag to retain {@code tmp-run-*} and {@code tmp-pivots} after completion. */
    public static final String KEEP_INTERMEDIATES_KEY = "lud.keep.intermediates";

    /** Executes the full LU decomposition pipeline. Returns {@code true} if all jobs succeed. */
    public static boolean run(Configuration baseConf, Path inputPath, Path outputPath)
            throws IOException, ClassNotFoundException, InterruptedException {

        long totalRecords = runTotalRecordsStep(baseConf, inputPath, outputPath);
        if (totalRecords <= 0) {
            throw new IOException("Input matrix is empty: " + inputPath);
        }

        Path pivotsDir = new Path(outputPath, "tmp-pivots");
        Path currentInput = inputPath;
        Path finalElimOutput = inputPath;

        for (long n = 0; n < totalRecords - 1; n++) {
            Path pivotFile = stageValidatedPivotRow(baseConf, currentInput, pivotsDir, n, totalRecords);

            boolean isLastStep = (n == totalRecords - 2);
            Path stepOutput = isLastStep
                    ? new Path(outputPath, "after-" + (totalRecords - 1) + "-runs")
                    : new Path(outputPath, "tmp-run-" + n);

            if (!runEliminationStep(baseConf, currentInput, stepOutput, pivotFile, n, totalRecords)) {
                System.err.println("Elimination step n=" + n + " failed.");
                return false;
            }

            currentInput = stepOutput;
            finalElimOutput = stepOutput;
        }

        if (!runMergeComponentStep(baseConf, finalElimOutput, outputPath, totalRecords, false, "LU_Components/L")) {
            System.err.println("Merging L matrix failed.");
            return false;
        }
        if (!runMergeComponentStep(baseConf, finalElimOutput, outputPath, totalRecords, true, "LU_Components/U")) {
            System.err.println("Merging U matrix failed.");
            return false;
        }

        if (!baseConf.getBoolean(KEEP_INTERMEDIATES_KEY, false)) {
            cleanupIntermediates(baseConf, outputPath, pivotsDir, totalRecords);
        }

        return true;
    }

    private static long runTotalRecordsStep(Configuration baseConf, Path inputPath, Path outputPath)
            throws IOException, ClassNotFoundException, InterruptedException {
        Path totalRecordsOutput = new Path(outputPath, "total_records");
        return total_records_driver.run(baseConf, inputPath, totalRecordsOutput);
    }

    private static Path stageValidatedPivotRow(Configuration conf,
                                               Path currentInput,
                                               Path pivotsDir,
                                               long n,
                                               long totalRecords) throws IOException {
        String pivotCsv = Utils.findRowInHDFS(currentInput, n, conf);
        double[] pivotRow = Utils.parseDoubleRow(pivotCsv);
        if (pivotRow.length != totalRecords) {
            throw new IOException("Expected square " + totalRecords + "x" + totalRecords
                    + " matrix, but row " + n + " has " + pivotRow.length + " columns.");
        }
        if (Math.abs(pivotRow[(int) n]) < Utils.PIVOT_EPSILON) {
            throw new ArithmeticException("Zero pivot encountered at diagonal (" + n + "," + n
                    + "); naive Gaussian elimination requires non-zero pivots.");
        }
        Path pivotFile = new Path(pivotsDir, "pivot-" + n + ".txt");
        Utils.storeToHDFS(pivotCsv, pivotFile.toString(), conf);
        return pivotFile;
    }

    private static boolean runEliminationStep(Configuration baseConf,
                                              Path inputPath,
                                              Path outputPath,
                                              Path pivotFile,
                                              long n,
                                              long totalRecords)
            throws IOException, ClassNotFoundException, InterruptedException {
        Configuration stepConf = new Configuration(baseConf);
        stepConf.setLong("total_records", totalRecords);
        stepConf.setLong("n", n);

        Job stepJob = Job.getInstance(stepConf, "LUDecomposition - Elimination step n=" + n);
        stepJob.setJarByClass(lud_driver.class);
        stepJob.setMapperClass(lud_mapper.class);
        stepJob.setNumReduceTasks(0);
        stepJob.setInputFormatClass(KeyValueTextInputFormat.class);
        stepJob.setOutputKeyClass(Text.class);
        stepJob.setOutputValueClass(Text.class);
        stepJob.addCacheFile(pivotFile.toUri());
        FileInputFormat.addInputPath(stepJob, inputPath);
        FileOutputFormat.setOutputPath(stepJob, outputPath);

        return stepJob.waitForCompletion(true);
    }

    private static boolean runMergeComponentStep(Configuration baseConf,
                                                 Path finalElimOutput,
                                                 Path outputBase,
                                                 long totalRecords,
                                                 boolean upper,
                                                 String relativeOutDir)
            throws IOException, ClassNotFoundException, InterruptedException {
        Configuration mergeConf = new Configuration(baseConf);
        mergeConf.setLong("total_records", totalRecords);
        mergeConf.setBoolean("upper", upper);

        Job mergeJob = Job.getInstance(mergeConf);
        FileInputFormat.addInputPath(mergeJob, finalElimOutput);
        return merge_results_driver.runWithJob(mergeJob, new Path(outputBase, relativeOutDir).toString());
    }

    private static void cleanupIntermediates(Configuration conf,
                                             Path outputPath,
                                             Path pivotsDir,
                                             long totalRecords) throws IOException {
        FileSystem fs = outputPath.getFileSystem(conf);
        if (fs.exists(pivotsDir)) {
            fs.delete(pivotsDir, true);
        }
        for (long n = 0; n < totalRecords - 2; n++) {
            Path tmpRun = new Path(outputPath, "tmp-run-" + n);
            if (fs.exists(tmpRun)) {
                fs.delete(tmpRun, true);
            }
        }
    }

    public static void main(String[] args) throws IOException, ClassNotFoundException, InterruptedException {
        if (args.length != 2) {
            System.err.println("Usage: lud_driver <inputPath> <outputPath>");
            System.exit(1);
        }
        Configuration conf = new Configuration();
        if (!run(conf, new Path(args[0]), new Path(args[1]))) {
            System.exit(1);
        }
    }
}
