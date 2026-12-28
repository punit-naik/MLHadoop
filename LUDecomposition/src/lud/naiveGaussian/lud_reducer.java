package lud.naiveGaussian;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

import lud.Utils;

/**
 * Legacy reducer retained for compatibility with single-pass iteration safety:
 * reads {@code n} from configuration and buffers values before processing so
 * Hadoop's single-pass {@link Iterable} is never iterated twice.
 */
public class lud_reducer extends Reducer<Text, Text, Text, Text> {

    private int n;

    @Override
    public void setup(Context context) {
        this.n = (int) context.getConfiguration().getLong("n", 0);
    }

    @Override
    public void reduce(Text key, Iterable<Text> values, Context context)
            throws IOException, InterruptedException {
        String keyStr = key.toString().trim();
        Double[] nVal = null;
        List<String> rows = new ArrayList<>();

        for (Text value : values) {
            String valStr = value.toString();
            if (valStr.contains("Nth Row->")) {
                nVal = Utils.stringToDoubleArray(valStr.split("->")[1].split(","));
            } else {
                rows.add(valStr);
            }
        }

        for (String valStr : rows) {
            if (keyStr.contains(",")) {
                context.write(new Text(keyStr), new Text(valStr));
                continue;
            }

            long row = Long.parseLong(keyStr);
            if (row <= this.n) {
                context.write(new Text(keyStr), new Text(valStr));
                continue;
            }

            if (nVal == null) {
                throw new IOException("Pivot row " + this.n + " was not received for key " + keyStr);
            }
            double pivot = nVal[this.n];
            if (Math.abs(pivot) < Utils.PIVOT_EPSILON) {
                throw new ArithmeticException("Zero pivot encountered at diagonal (" + this.n + "," + this.n + ").");
            }

            Double[] rowElements = Utils.stringToDoubleArray(valStr.split(","));
            double multiplier = rowElements[this.n] / pivot;
            context.write(new Text(row + "," + this.n), new Text(String.valueOf(multiplier)));

            Double[] rowElementsModified = new Double[rowElements.length];
            for (int i = 0; i < rowElementsModified.length; i++) {
                rowElementsModified[i] = rowElements[i] - nVal[i] * multiplier;
            }
            rowElementsModified[this.n] = 0.0;

            context.write(new Text(String.valueOf(row)), new Text(Utils.arrayToCSV(rowElementsModified)));
        }
    }
}
