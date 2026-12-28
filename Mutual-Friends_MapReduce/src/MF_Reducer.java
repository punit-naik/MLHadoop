import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeSet;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

/**
 * Intersects the friend lists emitted for a pair of users and outputs
 * {@code <mutualFriendCsv|count>} (or {@code null} when there are no mutual friends).
 */
public class MF_Reducer extends Reducer<Text, Text, Text, Text> {

    @Override
    public void reduce(Text key, Iterable<Text> values, Context context)
            throws IOException, InterruptedException {
        List<TreeSet<String>> lists = new ArrayList<>();
        for (Text value : values) {
            String raw = value.toString().trim();
            TreeSet<String> set = new TreeSet<>(gen_mutual_friends_matrix::compareIds);
            if (!raw.isEmpty()) {
                for (String friend : raw.split(",")) {
                    if (!friend.isEmpty()) {
                        set.add(friend);
                    }
                }
            }
            lists.add(set);
        }
        if (lists.size() < 2) {
            context.write(key, new Text("null"));
            return;
        }
        TreeSet<String> intersection = new TreeSet<>(gen_mutual_friends_matrix::compareIds);
        intersection.addAll(lists.get(0));
        for (int i = 1; i < lists.size(); i++) {
            intersection.retainAll(lists.get(i));
        }
        if (intersection.isEmpty()) {
            context.write(key, new Text("null"));
        } else {
            context.write(key, new Text(String.join(",", intersection) + "|" + intersection.size()));
        }
    }
}
