import java.io.IOException;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

/** Sums global itemset frequencies and emits itemsets meeting {@code min_support} (default {@code 2}). */
public class MBA_Reducer extends Reducer<Text, IntWritable, Text, IntWritable> {

    private int minSupport = 2;

    @Override
    public void setup(Context context) {
        this.minSupport = context.getConfiguration().getInt("min_support", 2);
    }

    @Override
    public void reduce(Text key, Iterable<IntWritable> values, Context context)
            throws IOException, InterruptedException {
        int sum = 0;
        for (IntWritable value : values) {
            sum += value.get();
        }
        if (sum >= this.minSupport) {
            context.write(key, new IntWritable(sum));
        }
    }
}
