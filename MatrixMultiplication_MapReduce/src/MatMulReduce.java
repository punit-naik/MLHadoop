import java.io.IOException;

import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

/**
 * Computes the dot product for output matrix cell {@code (i,j)} using primitive
 * {@code double[]} arrays instead of boxed maps to reduce memory and GC overhead.
 */
public class MatMulReduce extends Reducer<Text, Text, NullWritable, Text> {

    private int n;

    @Override
    public void setup(Context context) {
        this.n = context.getConfiguration().getInt("n", 0);
    }

    @Override
    public void reduce(Text key, Iterable<Text> values, Context context)
            throws IOException, InterruptedException {
        double[] vecA = new double[this.n];
        double[] vecB = new double[this.n];

        for (Text val : values) {
            String[] parts = val.toString().split(",");
            double[] target = "A".equals(parts[0]) ? vecA : vecB;
            for (int k = 0; k < this.n; k++) {
                target[k] = Double.parseDouble(parts[k + 1]);
            }
        }

        double result = 0.0;
        for (int k = 0; k < this.n; k++) {
            result += vecA[k] * vecB[k];
        }
        context.write(NullWritable.get(), new Text(key.toString() + "," + result));
    }
}
