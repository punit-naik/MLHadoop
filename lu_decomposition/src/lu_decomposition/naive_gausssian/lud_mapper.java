package lu_decomposition.naive_gausssian;

import java.io.IOException;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

public class lud_mapper extends Mapper<LongWritable, Text, Text, Text> {

    private static final double PIVOT_EPSILON = 1e-12;

    private int n;
    private Double[] nVal;
    private int totalRecords;

    public Double[] stringToDoubleArray(String[] a) {
        Double[] x = new Double[a.length];
        for (int i = 0; i < a.length; i++) {
            x[i] = Double.valueOf(a[i].trim());
        }
        return x;
    }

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

    @Override
    public void setup(Context context) {
        this.n = (int) context.getConfiguration().getLong("n", 0);
        this.totalRecords = (int) context.getConfiguration().getLong("total_records", 0);
        this.nVal = stringToDoubleArray(context.getConfiguration().get("nVal").split(","));
    }

    @Override
    public void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
        String line = value.toString().trim();
        if (line.isEmpty()) {
            return;
        }
        String[] parts = line.split("\\t", 2);
        if (parts.length != 2 || parts[0].contains(",")) {
            return;
        }

        long row = Long.parseLong(parts[0].trim());
        if (row > this.n) {
            Double[] rowElements = stringToDoubleArray(parts[1].split(","));
            double pivot = this.nVal[this.n];
            if (Math.abs(pivot) < PIVOT_EPSILON) {
                throw new ArithmeticException("Zero pivot at diagonal (" + this.n + "," + this.n + ").");
            }
            double multiplier = rowElements[this.n] / pivot;
            context.write(new Text(row + "," + this.n), new Text(String.valueOf(multiplier)));

            int width = this.totalRecords > 0 ? this.totalRecords : rowElements.length;
            Double[] rowElementsModified = new Double[width];
            for (int i = 0; i < width; i++) {
                rowElementsModified[i] = rowElements[i] - this.nVal[i] * multiplier;
            }
            rowElementsModified[this.n] = 0.0;
            context.write(new Text(String.valueOf(row)), new Text(arrayToCSV(rowElementsModified)));
        } else {
            // Pass through row <= n exactly once (including pivot row n).
            context.write(new Text(parts[0].trim()), new Text(parts[1].trim()));
        }
    }
}
