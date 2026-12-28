package com.lineindexer.util;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.mapreduce.InputSplit;
import org.apache.hadoop.mapreduce.lib.input.CombineFileSplit;
import org.apache.hadoop.mapreduce.lib.input.FileSplit;

/**
 * Builds a prefix-sum offset table from Job 1 split line counts.
 *
 * <p>Each split is identified by {@code <fileName>_<splitStart>} and ordered by
 * {@code fileName} (lexicographically) then {@code splitStart} (numerically).
 */
public final class OffsetFileBuilder {

    /** Configuration flag enabling {@code CombineTextInputFormat} to reduce tiny splits. */
    public static final String COMBINE_SPLITS_KEY = "lineindexer.combine.splits";

    private OffsetFileBuilder() {
    }

    /** Formats a canonical split identifier shared by Job 1, offset building, and Job 2. */
    public static String formatSplitId(String fileName, long splitStart) {
        return fileName + "_" + splitStart;
    }

    /**
     * Extracts the canonical split identifier from either a {@link FileSplit} or a
     * {@link CombineFileSplit} (using its first sub-split path and byte offset).
     */
    public static String extractSplitId(InputSplit split) throws IOException {
        if (split instanceof FileSplit) {
            FileSplit fileSplit = (FileSplit) split;
            return formatSplitId(fileSplit.getPath().getName(), fileSplit.getStart());
        }
        if (split instanceof CombineFileSplit) {
            CombineFileSplit combineSplit = (CombineFileSplit) split;
            if (combineSplit.getNumPaths() == 0) {
                throw new IOException("Encountered empty CombineFileSplit.");
            }
            return formatSplitId(combineSplit.getPath(0).getName(), combineSplit.getOffset(0));
        }
        throw new IOException("Unsupported InputSplit type: " + split.getClass().getName());
    }

    /** Parses a split identifier of the form {@code <fileName>_<splitStart>}. */
    static SplitKey parseSplitId(String splitId) throws IOException {
        int sep = splitId.lastIndexOf('_');
        if (sep <= 0 || sep == splitId.length() - 1) {
            throw new IOException("Malformed split ID (expected <fileName>_<splitStart>): " + splitId);
        }
        String fileName = splitId.substring(0, sep);
        String offsetPart = splitId.substring(sep + 1);
        try {
            long splitStart = Long.parseLong(offsetPart);
            return new SplitKey(fileName, splitStart);
        } catch (NumberFormatException e) {
            throw new IOException("Malformed split start offset in split ID: " + splitId, e);
        }
    }

    /**
     * Reads all {@code part-*} files in {@code job1OutputDir}, computes prefix sums across
     * all splits in deterministic {@code (fileName, splitStart)} order, and writes the
     * resulting {@code <splitId>\t<globalStartIndex>} table to {@code offsetOutputPath}.
     */
    public static Path buildOffsetFile(Configuration conf,
                                       Path job1OutputDir,
                                       Path offsetOutputPath) throws IOException {

        FileSystem fs = job1OutputDir.getFileSystem(conf);
        TreeMap<SplitKey, Long> splitLineCounts = new TreeMap<>();

        FileStatus[] files = fs.listStatus(job1OutputDir);
        for (FileStatus status : files) {
            if (!status.isFile() || !status.getPath().getName().startsWith("part-")) {
                continue;
            }

            try (FSDataInputStream in = fs.open(status.getPath());
                 BufferedReader br = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {

                String line;
                while ((line = br.readLine()) != null) {
                    if (line.trim().isEmpty()) {
                        continue;
                    }
                    String[] parts = line.split("\t", -1);
                    if (parts.length != 2) {
                        throw new IOException("Malformed line in Job 1 output " + status.getPath() + ": " + line);
                    }
                    SplitKey splitKey = parseSplitId(parts[0]);
                    long count;
                    try {
                        count = Long.parseLong(parts[1]);
                    } catch (NumberFormatException e) {
                        throw new IOException("Malformed line count in Job 1 output: " + line, e);
                    }
                    splitLineCounts.put(splitKey, count);
                }
            }
        }

        FileSystem outFs = offsetOutputPath.getFileSystem(conf);
        try (FSDataOutputStream out = outFs.create(offsetOutputPath, true);
             BufferedWriter bw = new BufferedWriter(new OutputStreamWriter(out, StandardCharsets.UTF_8))) {

            long runningTotal = 0;
            for (Map.Entry<SplitKey, Long> entry : splitLineCounts.entrySet()) {
                SplitKey splitKey = entry.getKey();
                long count = entry.getValue();
                bw.write(formatSplitId(splitKey.fileName, splitKey.splitStart) + "\t" + runningTotal + "\n");
                runningTotal += count;
            }
        }

        return offsetOutputPath;
    }

    /** Comparable key ordering splits by filename then numeric byte offset. */
    static final class SplitKey implements Comparable<SplitKey> {
        final String fileName;
        final long splitStart;

        SplitKey(String fileName, long splitStart) {
            this.fileName = Objects.requireNonNull(fileName, "fileName");
            this.splitStart = splitStart;
        }

        @Override
        public int compareTo(SplitKey other) {
            int cmp = this.fileName.compareTo(other.fileName);
            if (cmp != 0) {
                return cmp;
            }
            return Long.compare(this.splitStart, other.splitStart);
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof SplitKey)) {
                return false;
            }
            SplitKey other = (SplitKey) o;
            return splitStart == other.splitStart && fileName.equals(other.fileName);
        }

        @Override
        public int hashCode() {
            return Objects.hash(fileName, splitStart);
        }
    }
}
