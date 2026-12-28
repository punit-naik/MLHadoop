package lud.naiveGaussian;

import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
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
 * Driver for LU decomposition via naive Gaussian elimination.
 *
 * <p>Runs one synchronized map-only elimination job per pivot {@code n = 0 .. N-2}
 * (reading the pivot row cleanly from the previous stage's output across all splits),
 * then merges the final output into {@code <output>/LU_Components/L} and
 * {@code <output>/LU_Components/U}.
 */
public class lud_driver {

    /**
     * Executes the full LU decomposition pipeline.
     *
     * @return {@code true} if all jobs succeeded
     */
    public static boolean run(Configuration baseConf, Path inputPath, Path outputPath)
            throws IOException, ClassNotFoundException, InterruptedException {

        Path totalRecordsOutput = new Path(outputPath, "total_records");
        long totalRecords = total_records_driver.run(baseConf, inputPath, totalRecordsOutput);
        if (totalRecords <= 0) {
            throw new IOException("Input matrix is empty: " + inputPath);
        }

        Path currentInput = inputPath;
        Path finalElimOutput = inputPath;

        for (long n = 0; n < totalRecords - 1; n++) {
            String pivotCsv = Utils.findRowInHDFS(currentInput, n, baseConf);
            Double[] pivotRow = Utils.stringToDoubleArray(pivotCsv.split(","));
            if (pivotRow.length != totalRecords) {
                throw new IOException("Expected square " + totalRecords + "x" + totalRecords
                        + " matrix, but row " + n + " has " + pivotRow.length + " columns.");
            }
            if (Math.abs(pivotRow[(int) n]) < Utils.PIVOT_EPSILON) {
                throw new ArithmeticException("Zero pivot encountered at diagonal (" + n + "," + n
                        + "); naive Gaussian elimination requires non-zero pivots.");
            }

            Configuration stepConf = new Configuration(baseConf);
            stepConf.setLong("total_records", totalRecords);
            stepConf.setLong("n", n);
            stepConf.set("pivot_row", pivotCsv);

            boolean isLastStep = (n == totalRecords - 2);
            Path stepOutput = isLastStep
                    ? new Path(outputPath, "after-" + (totalRecords - 1) + "-runs")
                    : new Path(outputPath, "tmp-run-" + n);

            Job stepJob = Job.getInstance(stepConf, "LUDecomposition - Elimination step n=" + n);
            stepJob.setJarByClass(lud_driver.class);
            stepJob.setMapperClass(lud_mapper.class);
            stepJob.setNumReduceTasks(0);
            stepJob.setInputFormatClass(KeyValueTextInputFormat.class);
            stepJob.setOutputKeyClass(Text.class);
            stepJob.setOutputValueClass(Text.class);
            FileInputFormat.addInputPath(stepJob, currentInput);
            FileOutputFormat.setOutputPath(stepJob, stepOutput);

            if (!stepJob.waitForCompletion(true)) {
                System.err.println("Elimination step n=" + n + " failed.");
                return false;
            }

            currentInput = stepOutput;
            finalElimOutput = stepOutput;
        }

        Configuration lConf = new Configuration(baseConf);
        lConf.setLong("total_records", totalRecords);
        lConf.setBoolean("upper", false);
        Job lJob = Job.getInstance(lConf);
        FileInputFormat.addInputPath(lJob, finalElimOutput);
        if (!merge_results_driver.runWithJob(lJob, new Path(outputPath, "LU_Components/L").toString())) {
            System.err.println("Merging L matrix failed.");
            return false;
        }

        Configuration uConf = new Configuration(baseConf);
        uConf.setLong("total_records", totalRecords);
        uConf.setBoolean("upper", true);
        Job uJob = Job.getInstance(uConf);
        FileInputFormat.addInputPath(uJob, finalElimOutput);
        if (!merge_results_driver.runWithJob(uJob, new Path(outputPath, "LU_Components/U").toString())) {
            System.err.println("Merging U matrix failed.");
            return false;
        }

        return true;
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
