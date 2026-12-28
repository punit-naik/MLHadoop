package com.lineindexer.job2;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URI;
import java.nio.charset.StandardCharsets;

import com.lineindexer.util.OffsetFileBuilder;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

/**
 * Assigns each record a zero-based global line index by adding its local line counter
 * to the split's prefix-sum starting offset.
 *
 * <p>Uses {@code O(1)} streaming lookup against the distributed cache offset file:
 * reads line by line and stops immediately once this mapper's {@code splitId} is found,
 * avoiding allocating a full {@code HashMap} of all splits in every mapper JVM.
 */
public class LineIndexingMapper
        extends Mapper<LongWritable, Text, LongWritable, Text> {

    private long splitOffset = 0;
    private long localIndex = 0;
    private final LongWritable outKey = new LongWritable();

    @Override
    protected void setup(Context context) throws IOException {
        String splitId = OffsetFileBuilder.extractSplitId(context.getInputSplit());

        URI[] cacheFiles = context.getCacheFiles();
        if (cacheFiles == null || cacheFiles.length == 0) {
            throw new IOException("No offset file found in distributed cache.");
        }

        Configuration conf = context.getConfiguration();
        for (URI uri : cacheFiles) {
            try (InputStream in = openCacheFile(uri, conf);
                 BufferedReader br = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
                String line;
                while ((line = br.readLine()) != null) {
                    if (line.trim().isEmpty()) {
                        continue;
                    }
                    String[] parts = line.split("\t", -1);
                    if (parts.length != 2) {
                        throw new IOException("Malformed offset file line: " + line);
                    }
                    if (parts[0].equals(splitId)) {
                        this.splitOffset = Long.parseLong(parts[1]);
                        this.localIndex = 0;
                        return;
                    }
                }
            }
        }

        throw new IOException("Missing offset entry for split ID: " + splitId);
    }

    /**
     * Opens a distributed cache file via its localized working-directory symlink when
     * available (cluster mode), falling back to the Hadoop {@link FileSystem} URI (local mode).
     */
    private static InputStream openCacheFile(URI uri, Configuration conf) throws IOException {
        String localName = new Path(uri.getPath()).getName();
        File localLink = new File(localName);
        if (localLink.exists() && localLink.isFile()) {
            return new FileInputStream(localLink);
        }
        Path remotePath = new Path(uri);
        FileSystem fs = remotePath.getFileSystem(conf);
        return fs.open(remotePath);
    }

    @Override
    protected void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {
        this.outKey.set(this.splitOffset + this.localIndex);
        context.write(this.outKey, value);
        this.localIndex++;
    }
}
