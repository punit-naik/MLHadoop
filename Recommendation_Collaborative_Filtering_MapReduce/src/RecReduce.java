import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;

import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

/**
 * Job 1 reducer: computes the global item-item co-occurrence matrix {@code C} and emits
 * predicted scores {@code itemId,userId;score} for every unrated {@code (user, item)} pair.
 */
public class RecReduce extends Reducer<Text, Text, NullWritable, Text> {

    @Override
    public void reduce(Text key, Iterable<Text> values, Context context)
            throws IOException, InterruptedException {
        List<String> lines = new ArrayList<>();
        TreeSet<Integer> users = new TreeSet<>();
        TreeSet<Integer> items = new TreeSet<>();
        Map<Integer, Map<Integer, Double>> ratingsByUser = new HashMap<>();

        for (Text value : values) {
            String line = value.toString().trim();
            if (line.isEmpty()) {
                continue;
            }
            String[] parts = line.split(",");
            if (parts.length < 3) {
                continue;
            }
            int user = Integer.parseInt(parts[0].trim());
            int item = Integer.parseInt(parts[1].trim());
            double rating = Double.parseDouble(parts[2].trim());
            lines.add(user + "," + item + "," + rating);
            users.add(user);
            items.add(item);
            ratingsByUser.computeIfAbsent(user, k -> new HashMap<>()).put(item, rating);
        }

        if (lines.isEmpty()) {
            return;
        }

        TreeMap<Integer, TreeMap<Integer, Integer>> coOc = get_co_oc_mat.buildNested(lines);

        for (int user : users) {
            Map<Integer, Double> userRatings = ratingsByUser.getOrDefault(user, Collections.emptyMap());
            for (int item : items) {
                if (userRatings.containsKey(item)) {
                    continue; // Already rated by this user.
                }
                TreeMap<Integer, Integer> row = coOc.get(item);
                double score = 0.0;
                for (Map.Entry<Integer, Double> rated : userRatings.entrySet()) {
                    score += row.getOrDefault(rated.getKey(), 0) * rated.getValue();
                }
                context.write(NullWritable.get(), new Text(item + "," + user + ";" + score));
            }
        }
    }
}
