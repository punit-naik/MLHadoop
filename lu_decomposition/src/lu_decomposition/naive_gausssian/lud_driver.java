package lu_decomposition.naive_gausssian;

import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

import lu_decomposition.naive_gausssian.FindNthRow.find_nth_driver;
import lu_decomposition.naive_gausssian.MergeResults.merge_results_driver;
import lu_decomposition.naive_gausssian.TotalRecords.total_records_driver;

/**
 * Legacy multi-job LU decomposition driver (deprecated in favor of {@code LUDecomposition}).
 */
public class lud_driver {

    public static String arrayToCSV(String[] a) {
        if (a == null || a.length == 0) {
            return "";
        }
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < a.length; i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append(a[i]);
        }
        return sb.toString();
    }

    public static boolean runWithConf(String[] args, Configuration conf)
            throws IOException, InterruptedException, ClassNotFoundException {
        Job job = Job.getInstance(conf, "Legacy LU decomposition elimination pass");
        job.setJarByClass(lud_driver.class);

        long n = conf.getLong("n", 0);
        FileInputFormat.setInputPaths(job, new Path((n == 0) ? args[0] : (args[1] + "-run-" + (n - 1))));
        FileOutputFormat.setOutputPath(job, new Path(args[1] + "-run-" + n));
        job.setNumReduceTasks(0);
        job.setMapperClass(lud_mapper.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        return job.waitForCompletion(true);
    }

    public static boolean run(Configuration baseConf, String input, String output)
            throws ClassNotFoundException, IOException, InterruptedException {
        String totalRecordsOutput = output + "/total_records";
        String findNthRowOutput = output + "/nth";

        long totalRecords = total_records_driver.run(baseConf, new String[]{input, totalRecordsOutput});
        if (totalRecords <= 0) {
            throw new IOException("Input matrix is empty: " + input);
        }

        String[] ludArgs = {input, output};
        for (long n = 0; n < totalRecords - 1; n++) {
            String findNthRowInput = (n == 0) ? input : output + "-run-" + (n - 1);
            String nVal = find_nth_driver.run(baseConf, new String[]{findNthRowInput, findNthRowOutput}, n, totalRecords);

            Configuration stepConf = new Configuration(baseConf);
            stepConf.setLong("n", n);
            stepConf.setLong("total_records", totalRecords);
            stepConf.set("nVal", nVal);
            if (!runWithConf(ludArgs, stepConf)) {
                return false;
            }
        }

        Configuration lConf = new Configuration(baseConf);
        lConf.setLong("total_records", totalRecords);
        lConf.setBoolean("upper", false);
        Job lJob = Job.getInstance(lConf);
        if (totalRecords == 1) {
            FileInputFormat.addInputPath(lJob, new Path(input));
        } else {
            String[] paths = new String[(int) (totalRecords - 1)];
            for (long n = 0; n < totalRecords - 1; n++) {
                paths[(int) n] = output + "-run-" + n;
            }
            FileInputFormat.setInputPaths(lJob, arrayToCSV(paths));
        }
        if (!merge_results_driver.runWithJob(lJob, output + "-merged/lower")) {
            return false;
        }

        Configuration uConf = new Configuration(baseConf);
        uConf.setLong("total_records", totalRecords);
        uConf.setBoolean("upper", true);
        Job uJob = Job.getInstance(uConf);
        Path uInput = totalRecords == 1 ? new Path(input) : new Path(output + "-run-" + (totalRecords - 2));
        FileInputFormat.addInputPath(uJob, uInput);
        return merge_results_driver.runWithJob(uJob, output + "-merged/upper");
    }

    public static void main(String[] args) throws ClassNotFoundException, IOException, InterruptedException {
        if (args.length != 2) {
            System.err.println("Usage: lud_driver <inputPath> <outputPath>");
            System.exit(1);
        }
        if (!run(new Configuration(), args[0], args[1])) {
            System.exit(1);
        }
    }
}
