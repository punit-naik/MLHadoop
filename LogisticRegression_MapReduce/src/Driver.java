import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

/**
 * Driver for iterative batch gradient descent logistic regression on Hadoop MapReduce.
 */
public class Driver {

    public static double[] readTheta(Path outputDir, int numParams, Configuration conf) throws IOException {
        double[] theta = new double[numParams];
        FileSystem fs = outputDir.getFileSystem(conf);
        for (FileStatus status : fs.listStatus(outputDir)) {
            if (!status.isFile() || !status.getPath().getName().startsWith("part-")) {
                continue;
            }
            try (BufferedReader br = new BufferedReader(
                    new InputStreamReader(fs.open(status.getPath()), StandardCharsets.UTF_8))) {
                String line;
                while ((line = br.readLine()) != null) {
                    if (line.trim().isEmpty()) {
                        continue;
                    }
                    String[] parts = line.split("\\t");
                    if (parts.length == 2 && parts[0].startsWith("theta")) {
                        int idx = Integer.parseInt(parts[0].substring("theta".length()));
                        theta[idx] = Double.parseDouble(parts[1].trim());
                    }
                }
            }
        }
        return theta;
    }

    public static double[] run(Configuration baseConf,
                               int numFeatures,
                               double alpha,
                               int iterations,
                               Path inputPath,
                               Path outputPath)
            throws IOException, InterruptedException, ClassNotFoundException {

        int numParams = numFeatures + 1;
        double[] theta = new double[numParams];
        FileSystem fs = outputPath.getFileSystem(baseConf);

        for (int iter = 0; iter < iterations; iter++) {
            if (iter > 0) {
                theta = readTheta(outputPath, numParams, baseConf);
            }
            if (fs.exists(outputPath)) {
                fs.delete(outputPath, true);
            }

            Configuration conf = new Configuration(baseConf);
            conf.setInt("num_params", numParams);
            conf.setDouble("alpha", alpha);
            for (int j = 0; j < numParams; j++) {
                conf.setDouble("theta" + j, theta[j]);
            }

            Job job = Job.getInstance(conf, "LogisticRegression - Iteration " + (iter + 1));
            job.setJarByClass(Driver.class);
            FileInputFormat.setInputPaths(job, inputPath);
            FileOutputFormat.setOutputPath(job, outputPath);
            job.setMapperClass(thetaMAP.class);
            job.setReducerClass(thetaREDUCE.class);
            job.setNumReduceTasks(1);
            job.setMapOutputKeyClass(Text.class);
            job.setMapOutputValueClass(Text.class);
            job.setOutputKeyClass(Text.class);
            job.setOutputValueClass(DoubleWritable.class);

            if (!job.waitForCompletion(true)) {
                throw new IOException("LogisticRegression job failed at iteration " + (iter + 1));
            }
        }

        return iterations > 0 ? readTheta(outputPath, numParams, baseConf) : theta;
    }

    public static void main(String[] args) throws IOException, InterruptedException, ClassNotFoundException {
        if (args.length != 5) {
            System.err.println("Usage: Driver <numFeatures> <alpha> <iterations> <inputPath> <outputPath>");
            System.exit(1);
        }
        int numFeatures = Integer.parseInt(args[0]);
        double alpha = Double.parseDouble(args[1]);
        int iterations = Integer.parseInt(args[2]);
        run(new Configuration(), numFeatures, alpha, iterations, new Path(args[3]), new Path(args[4]));
    }
}
