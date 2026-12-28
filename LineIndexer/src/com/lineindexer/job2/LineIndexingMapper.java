package com.lineindexer.job2;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;

import com.lineindexer.util.OffsetFileBuilder;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.lib.input.FileSplit;

/**
 * Assigns each record a zero-based global line index by adding its local line counter
 * to the split's prefix-sum starting offset loaded from the distributed cache.
 */
public class LineIndexingMapper
        extends Mapper<LongWritable, Text, LongWritable, Text> {

    private long splitOffset = 0;
    private long localIndex = 0;
    private final LongWritable outKey = new LongWritable();

    @Override
    protected void setup(Context context) throws IOException {
        FileSplit split = (FileSplit) context.getInputSplit();
        String splitId = OffsetFileBuilder.formatSplitId(split.getPath().getName(), split.getStart());

        URI[] cacheFiles = context.getCacheFiles();
        if (cacheFiles == null || cacheFiles.length == 0) {
            throw new IOException("No offset file found in distributed cache.");
        }

        Map<String, Long> offsetMap = new HashMap<>();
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
                    offsetMap.put(parts[0], Long.parseLong(parts[1]));
                }
            }
        }

        Long resolvedOffset = offsetMap.get(splitId);
        if (resolvedOffset == null) {
            throw new IOException("Missing offset entry for split ID: " + splitId);
        }
        splitOffset = resolvedOffset;
        localIndex = 0;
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
        outKey.set(splitOffset + localIndex);
        context.write(outKey, value);
        localIndex++;
    }
}
