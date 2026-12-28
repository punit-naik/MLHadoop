import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

/**
 * Iterative K-Means clustering driver supporting arbitrary dimensions, exact weighted
 * combiners, Euclidean convergence checks, and a maximum iteration cap.
 */
public class KMeansCentroidCalculationDriver_ClassificationDriver {

    public static final double CONVERGENCE_EPSILON = 0.0002;
    public static final int DEFAULT_MAX_ITERATIONS = 100;

    static List<double[][]> readCentroidPairs(Path fileOrDir, int numCenters, int dimension, Configuration conf)
            throws IOException {
        FileSystem fs = fileOrDir.getFileSystem(conf);
        FileStatus status = fs.getFileStatus(fileOrDir);
        FileStatus[] files = status.isDirectory() ? fs.listStatus(fileOrDir) : new FileStatus[]{status};

        List<double[]> oldCenters = new ArrayList<>();
        List<double[]> newCenters = new ArrayList<>();

        for (FileStatus f : files) {
            if (!f.isFile()) {
                continue;
            }
            if (status.isDirectory() && !f.getPath().getName().startsWith("part-")) {
                continue;
            }
            try (BufferedReader br = new BufferedReader(
                    new InputStreamReader(fs.open(f.getPath()), StandardCharsets.UTF_8))) {
                String line;
                while ((line = br.readLine()) != null) {
                    if (line.trim().isEmpty()) {
                        continue;
                    }
                    String[] tok = line.split("\\t");
                    if (tok.length != 2) {
                        continue;
                    }
                    oldCenters.add(parseVector(tok[0], dimension));
                    newCenters.add(parseVector(tok[1], dimension));
                }
            }
        }

        while (oldCenters.size() < numCenters) {
            oldCenters.add(new double[dimension]);
            newCenters.add(new double[dimension]);
        }

        List<double[][]> pairs = new ArrayList<>(numCenters);
        for (int i = 0; i < numCenters; i++) {
            pairs.add(new double[][]{oldCenters.get(i), newCenters.get(i)});
        }
        return pairs;
    }

    private static double[] parseVector(String csv, int dimension) throws IOException {
        String[] parts = csv.trim().split(",");
        if (parts.length != dimension) {
            throw new IOException("Expected " + dimension + "-dimensional centroid, got: " + csv);
        }
        double[] vec = new double[dimension];
        for (int d = 0; d < dimension; d++) {
            vec[d] = Double.parseDouble(parts[d].trim());
        }
        return vec;
    }

    private static void setCenters(Configuration conf, int numCenters, int dimension, List<double[]> centers) {
        conf.setInt("noc", numCenters);
        conf.setInt("dimension", dimension);
        for (int c = 0; c < numCenters; c++) {
            double[] vec = centers.get(c);
            for (int d = 0; d < dimension; d++) {
                conf.setDouble("c" + (c * dimension + d), vec[d]);
            }
        }
    }

    static boolean hasConverged(List<double[]> oldCenters, List<double[]> newCenters, int dimension, double eps) {
        for (int c = 0; c < oldCenters.size(); c++) {
            if (KMeansCentroidCalculationMap.euclideanDistance(oldCenters.get(c), newCenters.get(c), dimension) > eps) {
                return false;
            }
        }
        return true;
    }

    public static List<double[]> run(Configuration baseConf,
                                     int numCenters,
                                     int dimension,
                                     Path inputPath,
                                     Path outputPath,
                                     int maxIterations)
            throws IOException, InterruptedException, ClassNotFoundException {

        FileSystem fs = outputPath.getFileSystem(baseConf);
        List<double[][]> initialPairs = readCentroidPairs(outputPath, numCenters, dimension, baseConf);
        List<double[]> currentCenters = new ArrayList<>(numCenters);
        for (double[][] pair : initialPairs) {
            currentCenters.add(pair[1]);
        }

        for (int iter = 0; iter < maxIterations; iter++) {
            if (fs.exists(outputPath)) {
                fs.delete(outputPath, true);
            }

            Configuration conf = new Configuration(baseConf);
            conf.setBoolean("classify_mode", false);
            setCenters(conf, numCenters, dimension, currentCenters);

            Job job = Job.getInstance(conf, "K-Means Clustering - Centroids Iteration " + (iter + 1));
            job.setJarByClass(KMeansCentroidCalculationDriver_ClassificationDriver.class);
            FileInputFormat.setInputPaths(job, inputPath);
            FileOutputFormat.setOutputPath(job, outputPath);
            job.setMapperClass(KMeansCentroidCalculationMap.class);
            job.setCombinerClass(KMeansCentroidCombiner.class);
            job.setReducerClass(KMeansCentroidCalculationReduce.class);
            job.setNumReduceTasks(1);
            job.setOutputKeyClass(Text.class);
            job.setOutputValueClass(Text.class);

            if (!job.waitForCompletion(true)) {
                throw new IOException("K-Means centroid job failed at iteration " + (iter + 1));
            }

            List<double[][]> updatedPairs = readCentroidPairs(outputPath, numCenters, dimension, baseConf);
            List<double[]> oldCenters = new ArrayList<>(numCenters);
            List<double[]> newCenters = new ArrayList<>(numCenters);
            for (int i = 0; i < numCenters; i++) {
                oldCenters.add(updatedPairs.get(i)[0]);
                newCenters.add(updatedPairs.get(i)[1]);
            }

            // Preserve previous position for any cluster that received no points.
            boolean converged = true;
            for (int i = 0; i < numCenters; i++) {
                double[] prev = oldCenters.get(i);
                double[] next = newCenters.get(i);
                boolean matched = false;
                for (double[] c : currentCenters) {
                    if (KMeansCentroidCalculationMap.euclideanDistance(c, prev, dimension) < 1e-9) {
                        matched = true;
                        break;
                    }
                }
                if (!matched) {
                    oldCenters.set(i, currentCenters.get(i));
                    newCenters.set(i, currentCenters.get(i));
                }
            }
            converged = hasConverged(oldCenters, newCenters, dimension, CONVERGENCE_EPSILON);
            currentCenters = newCenters;
            if (converged) {
                break;
            }
        }

        if (fs.exists(outputPath)) {
            fs.delete(outputPath, true);
        }

        Configuration classifyConf = new Configuration(baseConf);
        classifyConf.setBoolean("classify_mode", true);
        setCenters(classifyConf, numCenters, dimension, currentCenters);

        Job classifyJob = Job.getInstance(classifyConf, "K-Means Clustering - Final Classification");
        classifyJob.setJarByClass(KMeansCentroidCalculationDriver_ClassificationDriver.class);
        FileInputFormat.setInputPaths(classifyJob, inputPath);
        FileOutputFormat.setOutputPath(classifyJob, outputPath);
        classifyJob.setMapperClass(KMeansCentroidCalculationMap.class);
        classifyJob.setReducerClass(KMeansClassificationReduce.class);
        classifyJob.setNumReduceTasks(1);
        classifyJob.setOutputKeyClass(Text.class);
        classifyJob.setOutputValueClass(Text.class);

        if (!classifyJob.waitForCompletion(true)) {
            throw new IOException("K-Means final classification job failed.");
        }

        return currentCenters;
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 4 || args.length > 5) {
            System.err.println("Usage: KMeansCentroidCalculationDriver_ClassificationDriver "
                    + "<numCenters> <dimension> <inputPath> <outputPath> [maxIterations]");
            System.exit(1);
        }
        int numCenters = Integer.parseInt(args[0]);
        int dimension = Integer.parseInt(args[1]);
        Path inputPath = new Path(args[2]);
        Path outputPath = new Path(args[3]);
        int maxIter = args.length >= 5 ? Integer.parseInt(args[4]) : DEFAULT_MAX_ITERATIONS;

        run(new Configuration(), numCenters, dimension, inputPath, outputPath, maxIter);
    }
}
