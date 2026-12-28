import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;

import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

/**
 * Merges local top-{@code k} neighbor candidates from all mappers, selects the global
 * top-{@code k} numerically closest records, and predicts the majority class label
 * (breaking ties by closest neighbor distance).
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
        List<Map.Neighbor> all = new ArrayList<>();
        for (Text value : values) {
            String[] parts = value.toString().split("\t", 2);
            if (parts.length == 2) {
                all.add(new Map.Neighbor(Double.parseDouble(parts[0]), parts[1]));
            }
        }
        if (all.isEmpty()) {
            return;
        }

        all.sort(Comparator.comparingDouble(n -> n.distance));
        int limit = Math.min(this.k, all.size());

        HashMap<String, Integer> counts = new HashMap<>();
        String bestLabel = all.get(0).label;
        int bestCount = 0;

        // Iterate in ascending distance order so ties favor closer neighbors.
        for (int i = 0; i < limit; i++) {
            String label = all.get(i).label;
            int updated = counts.merge(label, 1, Integer::sum);
            if (updated > bestCount) {
                bestCount = updated;
                bestLabel = label;
            }
        }

        context.write(NullWritable.get(), new Text(this.entityName + " belongs to the species of " + bestLabel));
    }
}
