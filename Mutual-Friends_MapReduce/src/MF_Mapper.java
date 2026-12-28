import java.io.IOException;
import java.util.TreeSet;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

/**
 * Emits {@code (canonicalUserPair, sortedFriendList)} for each edge in the adjacency list
 * so mutual friends are computed globally across all input splits.
 */
public class MF_Mapper extends Mapper<LongWritable, Text, Text, Text> {

    @Override
    public void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {
        String line = value.toString().trim();
        if (line.isEmpty()) {
            return;
        }
        String[] vals = line.split(",", 2);
        if (vals.length != 2) {
            return;
        }
        String user = vals[0].trim();
        TreeSet<String> sortedFriends = new TreeSet<>(gen_mutual_friends_matrix::compareIds);
        for (String f : vals[1].trim().split("\\s+")) {
            if (!f.isEmpty()) {
                sortedFriends.add(f);
            }
        }
        String friendListCsv = String.join(",", sortedFriends);
        for (String friend : sortedFriends) {
            String pairKey = gen_mutual_friends_matrix.compareIds(user, friend) < 0
                    ? user + "," + friend
                    : friend + "," + user;
            context.write(new Text(pairKey), new Text(friendListCsv));
        }
    }
}
