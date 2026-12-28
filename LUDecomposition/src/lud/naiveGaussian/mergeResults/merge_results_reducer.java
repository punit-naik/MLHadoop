package lud.naiveGaussian.mergeResults;

import java.io.IOException;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

import lud.Utils;
import lud.io.TextPair;

/** Reassembles sorted matrix rows for either {@code U} or unit-lower-triangular {@code L}. */
public class merge_results_reducer extends Reducer<TextPair, Text, TextPair, Text> {

    private boolean upper;
    private int totalRecords;

    @Override
    public void setup(Context context) {
        this.upper = context.getConfiguration().getBoolean("upper", false);
        this.totalRecords = (int) context.getConfiguration().getLong("total_records", 0);
    }

    public static String arrayToCSV(String[] a) {
        if (a == null || a.length == 0) {
            return "";
        }
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < a.length; i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append(a[i]);
        }
        return sb.toString();
    }

    @Override
    public void reduce(TextPair key, Iterable<Text> values, Context context)
            throws IOException, InterruptedException {
        if (this.upper) {
            for (Text val : values) {
                context.write(new TextPair(key.getFirst(), ""), val);
            }
        } else {
            Double[] rowElements = new Double[this.totalRecords];
            int row = Integer.parseInt(key.getFirst());
            for (Text val : values) {
                String[] parts = val.toString().split(",");
                int col = Integer.parseInt(parts[0]);
                rowElements[col] = Double.valueOf(parts[1]);
            }
            rowElements[row] = 1.0;
            for (int j = 0; j < this.totalRecords; j++) {
                if (rowElements[j] == null) {
                    rowElements[j] = 0.0;
                }
            }
            context.write(new TextPair(key.getFirst(), ""), new Text(Utils.arrayToCSV(rowElements)));
        }
    }
}
