import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

/**
 * Sums counts globally for every key and maintains a bounded min-heap of size {@code N}
 * ({@code O(K log N)} time, {@code O(N)} heap space) to emit strictly the top {@code N}
 * entries sorted by descending total count (ties broken lexicographically by key).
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
        if (this.n <= 0 || this.globalCounts.isEmpty()) {
            return;
        }
        // Min-heap ordered so the worst candidate (lowest count, then lexicographically largest key) sits at peek().
        Comparator<Map.Entry<String, Integer>> worstFirst = Comparator
                .<Map.Entry<String, Integer>>comparingInt(Map.Entry::getValue)
                .thenComparing(Map.Entry::getKey, Comparator.reverseOrder());

        PriorityQueue<Map.Entry<String, Integer>> heap = new PriorityQueue<>(this.n + 1, worstFirst);
        for (Map.Entry<String, Integer> entry : this.globalCounts.entrySet()) {
            if (heap.size() < this.n) {
                heap.offer(entry);
            } else if (worstFirst.compare(entry, heap.peek()) > 0) {
                heap.poll();
                heap.offer(entry);
            }
        }

        List<Map.Entry<String, Integer>> top = new ArrayList<>(heap);
        top.sort(worstFirst.reversed());
        for (Map.Entry<String, Integer> e : top) {
            context.write(new Text(e.getKey() + "," + e.getValue()), NullWritable.get());
        }
    }
}
