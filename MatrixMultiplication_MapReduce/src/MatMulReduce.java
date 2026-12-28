import java.io.IOException;
import java.util.HashMap;

import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

/** Computes the dot product for output matrix cell {@code (i,j)}. */
public class MatMulReduce extends Reducer<Text, Text, NullWritable, Text> {

    private int n;

    @Override
    public void setup(Context context) {
        this.n = context.getConfiguration().getInt("n", 0);
    }

    @Override
    public void reduce(Text key, Iterable<Text> values, Context context)
            throws IOException, InterruptedException {
        HashMap<Integer, Double> vecA = new HashMap<>();
        HashMap<Integer, Double> vecB = new HashMap<>();

        for (Text val : values) {
            String[] parts = val.toString().split(",");
            if ("A".equals(parts[0])) {
                for (int k = 1; k <= this.n; k++) {
                    vecA.put(k, Double.parseDouble(parts[k]));
                }
            } else {
                for (int k = 1; k <= this.n; k++) {
                    vecB.put(k, Double.parseDouble(parts[k]));
                }
            }
        }

        double result = 0.0;
        for (int k = 1; k <= this.n; k++) {
            result += vecA.getOrDefault(k, 0.0) * vecB.getOrDefault(k, 0.0);
        }
        context.write(NullWritable.get(), new Text(key.toString() + "," + result));
    }
}
