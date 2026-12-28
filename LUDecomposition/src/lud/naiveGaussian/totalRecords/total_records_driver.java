package lud.naiveGaussian.totalRecords;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

/** Counts total rows in the input matrix file(s). */
public class total_records_driver {

    /** Sums counts across all {@code part-r-*} output files without closing the cached {@link FileSystem}. */
    public static long readTotalRecords(String path, Configuration conf) throws IOException {
        Path outDir = new Path(path);
        FileSystem fs = outDir.getFileSystem(conf);
        long total = 0L;
        for (FileStatus status : fs.listStatus(outDir)) {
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
                    if (parts.length == 2) {
                        total += Long.parseLong(parts[1].trim());
                    }
                }
            }
        }
        return total;
    }

    public static long run(String[] args) throws IOException, InterruptedException, ClassNotFoundException {
        return run(new Configuration(), new Path(args[0]), new Path(args[1]));
    }

    public static long run(Configuration conf, Path inputPath, Path outputPath)
            throws IOException, InterruptedException, ClassNotFoundException {
        Job job = Job.getInstance(conf, "LUDecomposition - Count total matrix rows");
        job.setJarByClass(total_records_driver.class);

        FileInputFormat.setInputPaths(job, inputPath);
        FileOutputFormat.setOutputPath(job, outputPath);

        job.setMapperClass(total_records_mapper.class);
        job.setCombinerClass(total_records_reducer.class);
        job.setReducerClass(total_records_reducer.class);
        job.setNumReduceTasks(1);

        job.setOutputKeyClass(LongWritable.class);
        job.setOutputValueClass(LongWritable.class);

        if (!job.waitForCompletion(true)) {
            throw new IOException("Total records counting job failed for input: " + inputPath);
        }

        return readTotalRecords(outputPath.toString(), conf);
    }
}
