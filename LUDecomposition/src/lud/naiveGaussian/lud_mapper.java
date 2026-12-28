package lud.naiveGaussian;

import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import lud.Utils;

/**
 * Performs one step of naive Gaussian elimination for pivot index {@code n}.
 *
 * <p>Rows with {@code row > n} are updated by subtracting {@code multiplier * pivotRow},
 * and the corresponding lower-triangular entry {@code (row,n) -> multiplier} is emitted.
 * Rows with {@code row <= n} and previously emitted {@code L} entries pass through unchanged.
 */
public class lud_mapper extends Mapper<Text, Text, Text, Text> {

    private long totalRecords;
    private int n;
    private Double[] nVal = null;

    @Override
    public void setup(Context context) throws IOException, InterruptedException {
        Configuration conf = context.getConfiguration();
        this.totalRecords = conf.getLong("total_records", 0);
        this.n = (int) conf.getLong("n", 0);
        String pivotCsv = conf.get("pivot_row");
        if (pivotCsv != null && !pivotCsv.isEmpty()) {
            this.nVal = Utils.stringToDoubleArray(pivotCsv.split(","));
        } else if (conf.get("find_nth_row_output") != null) {
            this.nVal = initial_input_mapper.readNthRow(conf);
        } else {
            throw new IOException("Pivot row for step n=" + this.n + " is not configured.");
        }
    }

    @Override
    public void map(Text key, Text value, Context context) throws IOException, InterruptedException {
        String keyStr = key.toString().trim();
        String valStr = value.toString().trim();

        if (keyStr.contains(",")) {
            // Pass through existing lower-triangular entry unchanged.
            context.write(new Text(keyStr), new Text(valStr.split(";")[0]));
            return;
        }

        String rowCsv = valStr.split(";")[0];
        long row = Long.parseLong(keyStr);

        if (row <= this.n) {
            context.write(new Text(keyStr), new Text(rowCsv));
            return;
        }

        if (this.nVal == null) {
            throw new IOException("Pivot row is null at row=" + row + ", n=" + this.n);
        }

        Double[] rowElements = Utils.stringToDoubleArray(rowCsv.split(","));
        int width = (int) (this.totalRecords > 0 ? this.totalRecords : rowElements.length);
        if (rowElements.length != width || this.nVal.length != width) {
            throw new IOException("Matrix row dimension mismatch at row=" + row
                    + " (expected " + width + ", got row=" + rowElements.length
                    + ", pivot=" + this.nVal.length + ")");
        }

        double pivot = this.nVal[this.n];
        if (Math.abs(pivot) < Utils.PIVOT_EPSILON) {
            throw new ArithmeticException("Zero pivot encountered at diagonal (" + this.n + "," + this.n
                    + "); naive Gaussian elimination requires non-zero pivots.");
        }

        double multiplier = rowElements[this.n] / pivot;
        context.write(new Text(row + "," + this.n), new Text(String.valueOf(multiplier)));

        Double[] rowElementsModified = new Double[width];
        for (int i = 0; i < width; i++) {
            rowElementsModified[i] = rowElements[i] - this.nVal[i] * multiplier;
        }
        // Explicitly clamp eliminated entry to avoid -0.0 / floating-point noise.
        rowElementsModified[this.n] = 0.0;

        context.write(new Text(String.valueOf(row)), new Text(Utils.arrayToCSV(rowElementsModified)));
    }
}
