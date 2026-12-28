package lu_decomposition.naive_gausssian.FindNthRow;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

import lu_decomposition.naive_gausssian.io.LongAndTextWritable;

public class find_nth_driver {

    public static String readNthRow(String path, Configuration conf) throws IOException {
        Path outDir = new Path(path);
        FileSystem fs = outDir.getFileSystem(conf);
        for (FileStatus status : fs.listStatus(outDir)) {
            if (!status.isFile() || !status.getPath().getName().startsWith("part-")) {
                continue;
            }
            try (BufferedReader br = new BufferedReader(
                    new InputStreamReader(fs.open(status.getPath()), StandardCharsets.UTF_8))) {
                String line;
                while ((line = br.readLine()) != null) {
                    if (!line.trim().isEmpty()) {
                        String[] parts = line.trim().split("\\s+", 2);
                        if (parts.length == 2) {
                            return parts[1];
                        }
                    }
                }
            }
        }
        throw new IOException("Target row not found in output directory: " + path);
    }

    public static String run(String[] args, long n, long totalRecords)
            throws IOException, InterruptedException, ClassNotFoundException {
        return run(new Configuration(), args, n, totalRecords);
    }

    public static String run(Configuration baseConf, String[] args, long n, long totalRecords)
            throws IOException, InterruptedException, ClassNotFoundException {
        if (n < 0 || n >= totalRecords) {
            throw new IllegalArgumentException("Pivot index out of bounds: " + n + " for total=" + totalRecords);
        }
        return runSafely(baseConf, args, n);
    }

    public static String runSafely(String[] args, long n)
            throws IOException, InterruptedException, ClassNotFoundException {
        return runSafely(new Configuration(), args, n);
    }

    public static String runSafely(Configuration baseConf, String[] args, long n)
            throws IOException, InterruptedException, ClassNotFoundException {
        Configuration conf = new Configuration(baseConf);
        Path outPath = new Path(args[1]);
        FileSystem fs = outPath.getFileSystem(conf);
        if (fs.exists(outPath)) {
            fs.delete(outPath, true);
        }
        conf.setLong("n", n);

        Job job = Job.getInstance(conf, "Finds the nth row of the HDFS file");
        job.setJarByClass(find_nth_driver.class);
        FileInputFormat.setInputPaths(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, outPath);
        job.setMapperClass(find_nth_mapper.class);
        job.setNumReduceTasks(0);
        job.setOutputKeyClass(NullWritable.class);
        job.setOutputValueClass(LongAndTextWritable.class);

        if (!job.waitForCompletion(true)) {
            throw new IOException("FindNthRow job failed for n=" + n);
        }
        return readNthRow(args[1], conf);
    }
}
