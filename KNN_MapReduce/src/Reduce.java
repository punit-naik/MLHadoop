import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.PriorityQueue;

import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

/**
 * Merges local top-{@code k} neighbor candidates from all mappers using a bounded
 * max-heap of size {@code k}, then predicts the majority class label (breaking ties
 * by closest neighbor distance).
 */
public class Reduce extends Reducer<Text, Text, NullWritable, Text> {

    private String entityName;
    private int k;

    @Override
    public void setup(Context context) {
        this.entityName = context.getConfiguration().get("name", "item");
        this.k = context.getConfiguration().getInt("k", 3);
    }

    @Override
    public void reduce(Text key, Iterable<Text> values, Context context)
            throws IOException, InterruptedException {
        if (this.k <= 0) {
            return;
        }
        PriorityQueue<Map.Neighbor> topK = new PriorityQueue<>(this.k + 1,
                Comparator.comparingDouble((Map.Neighbor n) -> n.distance).reversed());

        for (Text value : values) {
            String[] parts = value.toString().split("\t", 2);
            if (parts.length != 2) {
                continue;
            }
            double dist = Double.parseDouble(parts[0]);
            String label = parts[1];
            if (topK.size() < this.k) {
                topK.offer(new Map.Neighbor(dist, label));
            } else if (dist < topK.peek().distance) {
                topK.poll();
                topK.offer(new Map.Neighbor(dist, label));
            }
        }
        if (topK.isEmpty()) {
            return;
        }

        List<Map.Neighbor> nearest = new ArrayList<>(topK);
        nearest.sort(Comparator.comparingDouble(n -> n.distance));

        HashMap<String, Integer> counts = new HashMap<>();
        String bestLabel = nearest.get(0).label;
        int bestCount = 0;

        // Iterate in ascending distance order so ties favor closer neighbors.
        for (Map.Neighbor neighbor : nearest) {
            int updated = counts.merge(neighbor.label, 1, Integer::sum);
            if (updated > bestCount) {
                bestCount = updated;
                bestLabel = neighbor.label;
            }
        }

        context.write(NullWritable.get(), new Text(this.entityName + " belongs to the species of " + bestLabel));
    }
}
