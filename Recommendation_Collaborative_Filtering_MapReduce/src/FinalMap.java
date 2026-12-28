import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

/**
 * Job 2 mapper: tracks the highest-scoring unrated item per user within the split
 * (comparing prediction {@code score}, never {@code itemId}).
 */
public class FinalMap extends Mapper<LongWritable, Text, Text, Text> {

    private Map<String, Candidate> bestByUser;

    static final class Candidate {
        final int itemId;
        final double score;

        Candidate(int itemId, double score) {
            this.itemId = itemId;
            this.score = score;
        }
    }

    static boolean isBetter(double candidateScore, int candidateItem, double currentScore, int currentItem) {
        if (candidateScore != currentScore) {
            return candidateScore > currentScore;
        }
        return candidateItem < currentItem;
    }

    @Override
    public void setup(Context context) {
        this.bestByUser = new HashMap<>();
    }

    @Override
    public void map(LongWritable key, Text value, Context context) {
        String line = value.toString().trim();
        if (line.isEmpty()) {
            return;
        }
        String[] parts = line.split(";", 2);
        if (parts.length != 2) {
            return;
        }
        double score = Double.parseDouble(parts[1].trim());
        String[] itemUser = parts[0].split(",", 2);
        if (itemUser.length != 2) {
            return;
        }
        int itemId = Integer.parseInt(itemUser[0].trim());
        String userId = itemUser[1].trim();

        Candidate existing = this.bestByUser.get(userId);
        if (existing == null || isBetter(score, itemId, existing.score, existing.itemId)) {
            this.bestByUser.put(userId, new Candidate(itemId, score));
        }
    }

    @Override
    public void cleanup(Context context) throws IOException, InterruptedException {
        for (Map.Entry<String, Candidate> entry : this.bestByUser.entrySet()) {
            Candidate c = entry.getValue();
            context.write(new Text(entry.getKey()), new Text(c.itemId + "," + c.score));
        }
    }
}
