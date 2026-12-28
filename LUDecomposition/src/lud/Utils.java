package lud;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;

/**
 * Shared CSV conversion and HDFS I/O helpers for LU decomposition.
 *
 * <p>Note: methods intentionally do <em>not</em> close the shared cached {@link FileSystem}
 * returned by {@link Path#getFileSystem(Configuration)}.
 */
public class Utils {

    /** Tolerance below which a diagonal pivot is treated as zero. */
    public static final double PIVOT_EPSILON = 1e-12;

    public static String arrayToCSV(Double[] values) {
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

    public static Double[] stringToDoubleArray(String[] raw) {
        Double[] result = new Double[raw.length];
        for (int i = 0; i < raw.length; i++) {
            result[i] = Double.valueOf(raw[i].trim());
        }
        return result;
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
     * Scans all {@code part-*} files (or a single file) under {@code dirOrFile} and returns
     * the CSV row elements for the specified {@code targetRow}.
     */
    public static String findRowInHDFS(Path dirOrFile, long targetRow, Configuration conf) throws IOException {
        FileSystem fs = dirOrFile.getFileSystem(conf);
        FileStatus status = fs.getFileStatus(dirOrFile);
        FileStatus[] candidates = status.isDirectory() ? fs.listStatus(dirOrFile) : new FileStatus[]{status};

        for (FileStatus file : candidates) {
            if (!file.isFile()) {
                continue;
            }
            String name = file.getPath().getName();
            if (status.isDirectory() && !name.startsWith("part-")) {
                continue;
            }
            try (BufferedReader br = new BufferedReader(
                    new InputStreamReader(fs.open(file.getPath()), StandardCharsets.UTF_8))) {
                String line;
                while ((line = br.readLine()) != null) {
                    if (line.trim().isEmpty()) {
                        continue;
                    }
                    String[] parts = line.split("\t", 2);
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
