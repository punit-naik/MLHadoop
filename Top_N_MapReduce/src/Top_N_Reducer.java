import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

/**
 * Sums counts globally for every key and emits strictly the top {@code N} keys
 * sorted by descending total count (ties broken lexicographically by key).
 */
public class Top_N_Reducer extends Reducer<Text, IntWritable, Text, NullWritable> {

    private int n;
    private Map<String, Integer> globalCounts;

    @Override
    public void setup(Context context) {
        this.n = context.getConfiguration().getInt("N", 0);
        this.globalCounts = new HashMap<>();
    }

    @Override
    public void reduce(Text key, Iterable<IntWritable> values, Context context) {
        int sum = 0;
        for (IntWritable value : values) {
            sum += value.get();
        }
        this.globalCounts.merge(key.toString(), sum, Integer::sum);
    }

    @Override
    public void cleanup(Context context) throws IOException, InterruptedException {
        List<Map.Entry<String, Integer>> entries = new ArrayList<>(this.globalCounts.entrySet());
        entries.sort(Comparator.<Map.Entry<String, Integer>>comparingInt(Map.Entry::getValue)
                .reversed()
                .thenComparing(Map.Entry::getKey));

        int limit = Math.min(Math.max(this.n, 0), entries.size());
        for (int i = 0; i < limit; i++) {
            Map.Entry<String, Integer> e = entries.get(i);
            context.write(new Text(e.getKey() + "," + e.getValue()), NullWritable.get());
        }
    }
}
