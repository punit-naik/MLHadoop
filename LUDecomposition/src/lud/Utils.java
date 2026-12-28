package lud;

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

/**
 * Shared CSV conversion, pivot-row lookup, and HDFS I/O helpers for LU decomposition.
 *
 * <p>Methods intentionally never close the cached {@link FileSystem} returned by
 * {@link Path#getFileSystem(Configuration)}, because closing it mid-task terminates the
 * filesystem handle used by Hadoop's own task committer and readers.
 */
public final class Utils {

    /** Tolerance below which a diagonal pivot is treated as zero. */
    public static final double PIVOT_EPSILON = 1e-12;

    /** Separator used between matrix row index and CSV elements. */
    public static final String ROW_SEPARATOR = "\t";

    private Utils() {
    }

    /** Formats a boxed {@link Double} array as a comma-separated string. */
    public static String arrayToCSV(Double[] values) {
        if (values == null || values.length == 0) {
            return "";
        }
        StringBuilder sb = new StringBuilder(values.length * 6);
        for (int i = 0; i < values.length; i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append(values[i]);
        }
        return sb.toString();
    }

    /** Formats a {@link String} array as a comma-separated string. */
    public static String arrayToCSV(String[] values) {
        if (values == null || values.length == 0) {
            return "";
        }
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < values.length; i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append(values[i]);
        }
        return sb.toString();
    }

    /** Parses an array of numeric strings (trimming whitespace) into {@link Double} values. */
    public static Double[] stringToDoubleArray(String[] raw) {
        Double[] result = new Double[raw.length];
        for (int i = 0; i < raw.length; i++) {
            result[i] = Double.valueOf(raw[i].trim());
        }
        return result;
    }

    /** Parses a CSV row line into {@code double[]} without boxing overhead. */
    public static double[] parseDoubleRow(String csv) {
        String[] parts = csv.split(",");
        double[] result = new double[parts.length];
        for (int i = 0; i < parts.length; i++) {
            result[i] = Double.parseDouble(parts[i].trim());
        }
        return result;
    }

    /** Formats a primitive {@code double[]} row as CSV. */
    public static String arrayToCSV(double[] values) {
        if (values == null || values.length == 0) {
            return "";
        }
        StringBuilder sb = new StringBuilder(values.length * 8);
        for (int i = 0; i < values.length; i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append(values[i]);
        }
        return sb.toString();
    }

    /** Writes {@code data} as UTF-8 text to {@code output}, overwriting any existing file. */
    public static void storeToHDFS(String data, String output, Configuration conf) throws IOException {
        Path outPath = new Path(output);
        FileSystem fs = outPath.getFileSystem(conf);
        if (fs.exists(outPath)) {
            fs.delete(outPath, true);
        }
        try (FSDataOutputStream outStream = fs.create(outPath, true);
             BufferedWriter bw = new BufferedWriter(new OutputStreamWriter(outStream, StandardCharsets.UTF_8))) {
            bw.write(data);
        }
    }

    /** Reads the first non-empty line from {@code path} as trimmed UTF-8 text. */
    public static String readFromHDFS(String path, Configuration conf) throws IOException {
        Path inPath = new Path(path);
        FileSystem fs = inPath.getFileSystem(conf);
        try (BufferedReader br = new BufferedReader(new InputStreamReader(fs.open(inPath), StandardCharsets.UTF_8))) {
            String line;
            while ((line = br.readLine()) != null) {
                String trimmed = line.trim();
                if (!trimmed.isEmpty()) {
                    return trimmed;
                }
            }
        }
        throw new IOException("No data found in HDFS file: " + path);
    }

    /**
     * Opens a Hadoop distributed cache file via its localized working-directory symlink
     * when running on a cluster, falling back to {@link FileSystem#open(Path)} in local mode.
     */
    public static InputStream openCacheFile(URI uri, Configuration conf) throws IOException {
        String localName = new Path(uri.getPath()).getName();
        File localLink = new File(localName);
        if (localLink.exists() && localLink.isFile()) {
            return new FileInputStream(localLink);
        }
        Path remotePath = new Path(uri);
        return remotePath.getFileSystem(conf).open(remotePath);
    }

    /**
     * Scans all {@code part-*} files (or a single file) under {@code dirOrFile} and returns
     * the CSV row elements for {@code targetRow}.
     */
    public static String findRowInHDFS(Path dirOrFile, long targetRow, Configuration conf) throws IOException {
        FileSystem fs = dirOrFile.getFileSystem(conf);
        FileStatus status = fs.getFileStatus(dirOrFile);
        FileStatus[] candidates = status.isDirectory() ? fs.listStatus(dirOrFile) : new FileStatus[]{status};

        for (FileStatus file : candidates) {
            if (!file.isFile()) {
                continue;
            }
            if (status.isDirectory() && !file.getPath().getName().startsWith("part-")) {
                continue;
            }
            try (BufferedReader br = new BufferedReader(
                    new InputStreamReader(fs.open(file.getPath()), StandardCharsets.UTF_8))) {
                String line;
                while ((line = br.readLine()) != null) {
                    if (line.trim().isEmpty()) {
                        continue;
                    }
                    String[] parts = line.split(ROW_SEPARATOR, 2);
                    // Skip lower-triangular multiplier entries (keyed as "row,col").
                    if (parts.length == 2 && !parts[0].contains(",")) {
                        if (Long.parseLong(parts[0].trim()) == targetRow) {
                            return parts[1].trim();
                        }
                    }
                }
            }
        }
        throw new IOException("Row " + targetRow + " not found in " + dirOrFile);
    }
}
