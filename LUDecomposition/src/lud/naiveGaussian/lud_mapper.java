package lud.naiveGaussian;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URI;
import java.nio.charset.StandardCharsets;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import lud.Utils;

/**
 * Executes one step of naive Gaussian elimination for pivot index {@code n}.
 *
 * <p>Pivot row {@code n} is loaded once in {@link #setup(Context)} from the Hadoop
 * distributed cache (avoiding large {@code job.xml} payloads on wide matrices), with
 * fallbacks for legacy {@code pivot_row} and {@code find_nth_row_output} properties.
 *
 * <p>Per-record behavior:
 * <ul>
 *   <li>Lower-triangular multiplier entries ({@code "row,col"}) pass through unchanged.</li>
 *   <li>Rows with {@code row <= n} are already finalized and pass through unchanged.</li>
 *   <li>Rows with {@code row > n} emit both {@code (row,n) -> multiplier} for {@code L}
 *       and the updated row {@code row -> row - multiplier * pivotRow} for {@code U}.</li>
 * </ul>
 */
public class lud_mapper extends Mapper<Text, Text, Text, Text> {

    private int totalRecords;
    private int n;
    private double[] pivotRow;
    private final Text outKey = new Text();
    private final Text outVal = new Text();

    @Override
    public void setup(Context context) throws IOException {
        Configuration conf = context.getConfiguration();
        this.totalRecords = (int) conf.getLong("total_records", 0);
        this.n = (int) conf.getLong("n", 0);
        this.pivotRow = loadPivotRow(context, conf);
    }

    private double[] loadPivotRow(Context context, Configuration conf) throws IOException {
        URI[] cacheFiles = context.getCacheFiles();
        if (cacheFiles != null && cacheFiles.length > 0) {
            try (InputStream in = Utils.openCacheFile(cacheFiles[0], conf);
                 BufferedReader br = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
                String line;
                while ((line = br.readLine()) != null) {
                    String trimmed = line.trim();
                    if (!trimmed.isEmpty()) {
                        return Utils.parseDoubleRow(trimmed);
                    }
                }
            }
            throw new IOException("Pivot cache file is empty: " + cacheFiles[0]);
        }

        String pivotCsv = conf.get("pivot_row");
        if (pivotCsv != null && !pivotCsv.isEmpty()) {
            return Utils.parseDoubleRow(pivotCsv);
        }

        if (conf.get("find_nth_row_output") != null) {
            Double[] boxed = initial_input_mapper.readNthRow(conf);
            double[] unboxed = new double[boxed.length];
            for (int i = 0; i < boxed.length; i++) {
                unboxed[i] = boxed[i];
            }
            return unboxed;
        }

        throw new IOException("Pivot row for step n=" + this.n + " is not available in cache or configuration.");
    }

    @Override
    public void map(Text key, Text value, Context context) throws IOException, InterruptedException {
        String keyStr = key.toString().trim();
        String valStr = value.toString().trim();

        if (keyStr.contains(",")) {
            // Existing L entry from an earlier elimination step: forward untouched.
            this.outKey.set(keyStr);
            this.outVal.set(valStr.split(";")[0]);
            context.write(this.outKey, this.outVal);
            return;
        }

        String rowCsv = valStr.split(";")[0];
        long row = Long.parseLong(keyStr);

        if (row <= this.n) {
            // Pivot row and all earlier rows are finalized in U.
            this.outKey.set(keyStr);
            this.outVal.set(rowCsv);
            context.write(this.outKey, this.outVal);
            return;
        }

        double[] rowElements = Utils.parseDoubleRow(rowCsv);
        int width = this.totalRecords > 0 ? this.totalRecords : rowElements.length;
        if (rowElements.length != width || this.pivotRow.length != width) {
            throw new IOException("Matrix row dimension mismatch at row=" + row
                    + " (expected " + width + ", got row=" + rowElements.length
                    + ", pivot=" + this.pivotRow.length + ")");
        }

        double pivot = this.pivotRow[this.n];
        if (Math.abs(pivot) < Utils.PIVOT_EPSILON) {
            throw new ArithmeticException("Zero pivot encountered at diagonal (" + this.n + "," + this.n
                    + "); naive Gaussian elimination requires non-zero pivots.");
        }

        double multiplier = rowElements[this.n] / pivot;
        this.outKey.set(row + "," + this.n);
        this.outVal.set(String.valueOf(multiplier));
        context.write(this.outKey, this.outVal);

        // Update only columns >= n; entries < n are already zero from prior steps.
        for (int j = this.n + 1; j < width; j++) {
            rowElements[j] -= this.pivotRow[j] * multiplier;
        }
        rowElements[this.n] = 0.0;

        this.outKey.set(keyStr);
        this.outVal.set(Utils.arrayToCSV(rowElements));
        context.write(this.outKey, this.outVal);
    }
}
