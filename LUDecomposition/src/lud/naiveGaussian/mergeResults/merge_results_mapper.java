package lud.naiveGaussian.mergeResults;

import java.io.IOException;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import lud.io.TextPair;

/** Maps intermediate elimination output into {@code L} or {@code U} component rows. */
public class merge_results_mapper extends Mapper<LongWritable, Text, TextPair, Text> {

    private boolean upper;

    @Override
    public void setup(Context context) {
        this.upper = context.getConfiguration().getBoolean("upper", false);
    }

    @Override
    public void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
        String line = value.toString().trim();
        if (line.isEmpty()) {
            return;
        }
        String[] parts = line.split("\\t", 2);
        if (parts.length != 2) {
            return;
        }

        if (this.upper) {
            if (!parts[0].contains(",")) {
                context.write(new TextPair(parts[0], ""), new Text(parts[1]));
            }
        } else {
            if (parts[0].contains(",")) {
                String[] rowCol = parts[0].split(",");
                String row = rowCol[0];
                String column = rowCol[1];
                String element = parts[1];
                context.write(new TextPair(row, column), new Text(column + "," + element));
            } else if ("0".equals(parts[0])) {
                // Emit a sentinel for row 0 so the reducer always emits row 0 of L (including for 1x1 matrices).
                context.write(new TextPair("0", "0"), new Text("0,1.0"));
            }
        }
    }
}
