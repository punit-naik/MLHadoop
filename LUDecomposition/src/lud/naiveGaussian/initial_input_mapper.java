package lud.naiveGaussian;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import lud.Utils;
import lud.io.TextPair;

/**
 * Legacy helper mapper retained for compatibility; attaches the current pivot row
 * to matrix rows before passing them downstream.
 */
public class initial_input_mapper extends Mapper<Text, Text, Text, Text> {

    private long n;
    private long totalRecords;
    private String nVal = null;
    private long minRow = Long.MAX_VALUE;
    private long maxRow = Long.MIN_VALUE;
    private final List<TextPair> toBeSent = new ArrayList<>();

    public static Double[] readNthRow(Configuration conf) throws IOException {
        String path = conf.get("find_nth_row_output");
        if (path == null || path.isEmpty()) {
            throw new IOException("Configuration property 'find_nth_row_output' is not set.");
        }
        String[] nValArr = Utils.readFromHDFS(path, conf).split(",");
        return Utils.stringToDoubleArray(nValArr);
    }

    @Override
    public void setup(Context context) throws IOException, InterruptedException {
        Configuration conf = context.getConfiguration();
        this.n = conf.getLong("n", 0);
        this.totalRecords = conf.getLong("total_records", 0);
        this.nVal = null;
        this.minRow = Long.MAX_VALUE;
        this.maxRow = Long.MIN_VALUE;
        this.toBeSent.clear();
    }

    @Override
    public void map(Text key, Text value, Context context) throws IOException, InterruptedException {
        String keyStr = key.toString().trim();
        if (!keyStr.contains(",")) {
            long row = Long.parseLong(keyStr);
            if (row < minRow) {
                minRow = row;
            }
            if (row > maxRow) {
                maxRow = row;
            }
            if (row == this.n) {
                this.nVal = value.toString().trim();
            }
            if (this.n > 0) {
                toBeSent.add(new TextPair(keyStr, value.toString().trim()));
            } else {
                context.write(key, value);
            }
        } else {
            context.write(key, value);
        }
    }

    @Override
    public void cleanup(Context context) throws IOException, InterruptedException {
        if (this.nVal == null && this.n > 0) {
            this.nVal = Utils.arrayToCSV(readNthRow(context.getConfiguration()));
        }

        if (this.n == 0) {
            if (this.nVal != null && minRow <= this.n && this.n <= maxRow) {
                long upper = this.totalRecords > 0 ? this.totalRecords - 1 : maxRow;
                for (long i = 0; i <= upper; i++) {
                    context.write(new Text(String.valueOf(i)), new Text("Nth Row->" + this.nVal));
                }
            }
        } else {
            if (this.nVal == null) {
                throw new IOException("Pivot row " + this.n + " could not be resolved.");
            }
            for (TextPair tp : toBeSent) {
                context.write(new Text(tp.getFirst()), new Text(tp.getSecond() + ";" + this.nVal));
            }
        }
    }
}
