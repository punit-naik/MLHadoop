import java.io.BufferedReader;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URI;
import java.nio.charset.StandardCharsets;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

/**
 * Driver for K-Nearest Neighbors classification on Apache Hadoop MapReduce.
 *
 * <p>Distributes the query feature vector via Hadoop's distributed cache so even
 * high-dimensional query vectors never bloat {@code job.xml}.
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

    public static boolean run(Configuration baseConf,
                              Path queryFile,
                              String entityName,
                              Path trainingPath,
                              Path outputPath,
                              int k)
            throws IOException, InterruptedException, ClassNotFoundException {

        Configuration conf = new Configuration(baseConf);
        FileSystem fs = queryFile.getFileSystem(conf);
        int numFeatures = 0;

        try (BufferedReader br = new BufferedReader(
                new InputStreamReader(fs.open(queryFile), StandardCharsets.UTF_8))) {
            String line;
            while ((line = br.readLine()) != null) {
                String trimmed = line.trim();
                if (!trimmed.isEmpty()) {
                    numFeatures = trimmed.split("\\s+").length;
                    break;
                }
            }
        }

        if (numFeatures == 0) {
            throw new IOException("Query file is empty: " + queryFile);
        }
        conf.setInt("num_features", numFeatures);
        conf.setInt("k", k);
        conf.set("name", entityName);

        Job job = Job.getInstance(conf, "KNN Classification MapReduce");
        job.setJarByClass(Driver.class);
        job.addCacheFile(queryFile.toUri());
        FileInputFormat.setInputPaths(job, trainingPath);
        FileOutputFormat.setOutputPath(job, outputPath);
        job.setMapperClass(Map.class);
        job.setReducerClass(Reduce.class);
        job.setNumReduceTasks(1);
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Text.class);
        job.setOutputKeyClass(NullWritable.class);
        job.setOutputValueClass(Text.class);

        return job.waitForCompletion(true);
    }

    public static void main(String[] args) throws IOException, InterruptedException, ClassNotFoundException {
        if (args.length < 4 || args.length > 5) {
            System.err.println("Usage: Driver <queryFile> <entityName> <trainingPath> <outputPath> [k=3]");
            System.exit(1);
        }
        int k = args.length >= 5 ? Integer.parseInt(args[4]) : 3;
        boolean ok = run(new Configuration(), new Path(args[0]), args[1],
                new Path(args[2]), new Path(args[3]), k);
        System.exit(ok ? 0 : 1);
    }
}
