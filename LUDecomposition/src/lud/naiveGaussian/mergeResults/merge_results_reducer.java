package lud.naiveGaussian.mergeResults;

import java.io.IOException;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

import lud.Utils;
import lud.io.TextPair;

/** Reassembles numerically sorted matrix rows for either {@code U} or unit-lower-triangular {@code L}. */
public class merge_results_reducer extends Reducer<TextPair, Text, TextPair, Text> {

    private boolean upper;
    private int totalRecords;

    @Override
    public void setup(Context context) {
        this.upper = context.getConfiguration().getBoolean("upper", false);
        this.totalRecords = (int) context.getConfiguration().getLong("total_records", 0);
    }

    /** Delegates to {@link Utils#arrayToCSV(String[])} for backward compatibility. */
    public static String arrayToCSV(String[] a) {
        return Utils.arrayToCSV(a);
    }

    @Override
    public void reduce(TextPair key, Iterable<Text> values, Context context)
            throws IOException, InterruptedException {
        if (this.upper) {
            for (Text val : values) {
                context.write(new TextPair(key.getFirst(), ""), val);
            }
            return;
        }

        double[] rowElements = new double[this.totalRecords];
        int row = Integer.parseInt(key.getFirst());
        for (Text val : values) {
            String[] parts = val.toString().split(",");
            int col = Integer.parseInt(parts[0]);
            rowElements[col] = Double.parseDouble(parts[1]);
        }
        // Unit lower triangular matrix always has 1.0 on the diagonal.
        rowElements[row] = 1.0;

        context.write(new TextPair(key.getFirst(), ""), new Text(Utils.arrayToCSV(rowElements)));
    }
}
