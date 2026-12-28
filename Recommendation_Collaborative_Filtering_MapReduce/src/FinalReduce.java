import java.io.IOException;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

/**
 * Job 2 reducer: selects the global highest-scoring recommended item for each user.
 */
public class FinalReduce extends Reducer<Text, Text, Text, Text> {

    @Override
    public void reduce(Text key, Iterable<Text> values, Context context)
            throws IOException, InterruptedException {
        int bestItem = -1;
        double bestScore = Double.NEGATIVE_INFINITY;
        boolean found = false;

        for (Text val : values) {
            String[] parts = val.toString().split(",", 2);
            if (parts.length != 2) {
                continue;
            }
            int itemId = Integer.parseInt(parts[0].trim());
            double score = Double.parseDouble(parts[1].trim());
            if (!found || FinalMap.isBetter(score, itemId, bestScore, bestItem)) {
                bestItem = itemId;
                bestScore = score;
                found = true;
            }
        }

        if (found) {
            context.write(key, new Text(bestItem + "," + bestScore));
        }
    }
}
