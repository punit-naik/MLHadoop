import java.io.IOException;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

/**
 * Emits row vectors of matrix {@code A} (m x n) and column vectors of matrix {@code B} (n x p)
 * keyed by target output coordinates {@code (i,j)}.
 */
public class MatMulMap extends Mapper<LongWritable, Text, Text, Text> {

    private int m;
    private int n;
    private int p;

    @Override
    public void setup(Context context) {
        this.m = context.getConfiguration().getInt("m", 0);
        this.n = context.getConfiguration().getInt("n", 0);
        this.p = context.getConfiguration().getInt("p", 0);
    }

    @Override
    public void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
        String line = value.toString().trim();
        if (line.isEmpty()) {
            return;
        }
        String[] val = line.split(",");
        if (val.length != this.n + 2) {
            throw new IOException("Expected " + (this.n + 2) + " comma-separated tokens (<A|B>,n values,index), got: " + line);
        }

        String tag = val[0].trim();
        String index = val[val.length - 1].trim();
        StringBuilder sb = new StringBuilder(tag);
        for (int i = 1; i < val.length - 1; i++) {
            sb.append(',').append(val[i].trim());
        }
        Text outVal = new Text(sb.toString());

        if ("A".equals(tag)) {
            for (int col = 0; col < this.p; col++) {
                context.write(new Text(index + "," + col), outVal);
            }
        } else if ("B".equals(tag)) {
            for (int row = 0; row < this.m; row++) {
                context.write(new Text(row + "," + index), outVal);
            }
        } else {
            throw new IOException("Matrix tag must be 'A' or 'B', got: " + tag);
        }
    }
}
