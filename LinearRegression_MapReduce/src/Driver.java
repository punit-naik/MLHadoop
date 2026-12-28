import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.net.URI;
import java.nio.charset.StandardCharsets;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

/**
 * Driver for iterative batch gradient descent linear regression on Hadoop MapReduce.
 *
 * <p>Stages the current {@code theta} vector in HDFS and shares it via the distributed cache
 * on every iteration so high-dimensional datasets do not bloat {@code job.xml}.
 */
public class Driver {

    /** Opens a distributed cache file via its cluster symlink, falling back to HDFS URI locally. */
    static InputStream openCacheFile(URI uri, Configuration conf) throws IOException {
        String localName = new Path(uri.getPath()).getName();
        File localLink = new File(localName);
        if (localLink.exists() && localLink.isFile()) {
            return new FileInputStream(localLink);
        }
        Path remotePath = new Path(uri);
        return remotePath.getFileSystem(conf).open(remotePath);
    }

    /** Reads {@code theta<idx>\t<value>} across all {@code part-*} files by numeric index. */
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

    private static Path stageThetaFile(Configuration conf, Path cacheFile, double[] theta) throws IOException {
        FileSystem fs = cacheFile.getFileSystem(conf);
        try (FSDataOutputStream out = fs.create(cacheFile, true);
             BufferedWriter bw = new BufferedWriter(new OutputStreamWriter(out, StandardCharsets.UTF_8))) {
            for (int j = 0; j < theta.length; j++) {
                bw.write("theta" + j + "\t" + theta[j] + "\n");
            }
        }
        return cacheFile;
    }

    private static void runIteration(Configuration baseConf,
                                     int iter,
                                     int numParams,
                                     double alpha,
                                     double[] theta,
                                     Path thetaCacheFile,
                                     Path inputPath,
                                     Path outputPath)
            throws IOException, InterruptedException, ClassNotFoundException {
        FileSystem fs = outputPath.getFileSystem(baseConf);
        if (fs.exists(outputPath)) {
            fs.delete(outputPath, true);
        }

        stageThetaFile(baseConf, thetaCacheFile, theta);

        Configuration conf = new Configuration(baseConf);
        conf.setInt("num_params", numParams);
        conf.setDouble("alpha", alpha);
        // Reducer reads the previous parameter value directly from configuration.
        for (int j = 0; j < numParams; j++) {
            conf.setDouble("theta" + j, theta[j]);
        }

        Job job = Job.getInstance(conf, "LinearRegression - Iteration " + (iter + 1));
        job.setJarByClass(Driver.class);
        job.addCacheFile(thetaCacheFile.toUri());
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
            throw new IOException("LinearRegression job failed at iteration " + (iter + 1));
        }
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
        Path thetaCacheFile = new Path(outputPath.getParent(), outputPath.getName() + "-theta-cache.txt");
        FileSystem fs = thetaCacheFile.getFileSystem(baseConf);

        try {
            for (int iter = 0; iter < iterations; iter++) {
                if (iter > 0) {
                    theta = readTheta(outputPath, numParams, baseConf);
                }
                runIteration(baseConf, iter, numParams, alpha, theta, thetaCacheFile, inputPath, outputPath);
            }
            return iterations > 0 ? readTheta(outputPath, numParams, baseConf) : theta;
        } finally {
            if (fs.exists(thetaCacheFile)) {
                fs.delete(thetaCacheFile, true);
            }
        }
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
