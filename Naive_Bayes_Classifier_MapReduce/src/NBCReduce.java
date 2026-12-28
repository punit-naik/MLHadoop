import java.io.IOException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

/**
 * Aggregates global class, feature-conditional, and vocabulary counts across all mappers,
 * and predicts the class maximizing the Laplace-smoothed log posterior probability.
 */
public class NBCReduce extends Reducer<IntWritable, Text, NullWritable, Text> {

    @Override
    public void reduce(IntWritable key, Iterable<Text> values, Context context)
            throws IOException, InterruptedException {
        String rawTest = context.getConfiguration().get("test_input", "");
        String[] testInput = rawTest.split(",");
        int numFeatures = testInput.length;

        long totalRows = 0L;
        Map<String, Long> classCounts = new TreeMap<>();
        Map<String, Long> featClassCounts = new HashMap<>();
        Map<Integer, Set<String>> vocabByFeature = new HashMap<>();

        for (Text value : values) {
            String[] parts = value.toString().split("\t");
            switch (parts[0]) {
                case "TOTAL":
                    totalRows += Long.parseLong(parts[1]);
                    break;
                case "CLASS":
                    classCounts.merge(parts[1], Long.parseLong(parts[2]), Long::sum);
                    break;
                case "FEAT":
                    featClassCounts.merge(parts[1] + "\t" + parts[2], Long.parseLong(parts[3]), Long::sum);
                    break;
                case "VOCAB":
                    vocabByFeature.computeIfAbsent(Integer.parseInt(parts[1]), k -> new HashSet<>()).add(parts[2]);
                    break;
                default:
                    break;
            }
        }

        if (totalRows == 0L || classCounts.isEmpty()) {
            return;
        }

        // Include test values in per-feature vocab sizes for consistent Laplace smoothing.
        for (int j = 0; j < numFeatures; j++) {
            vocabByFeature.computeIfAbsent(j, k -> new HashSet<>()).add(testInput[j].trim());
        }

        String bestClass = null;
        double bestLogProb = Double.NEGATIVE_INFINITY;
        int numClasses = classCounts.size();

        for (Map.Entry<String, Long> entry : classCounts.entrySet()) {
            String label = entry.getKey();
            long cCount = entry.getValue();
            double logProb = Math.log((cCount + 1.0) / (totalRows + numClasses));

            for (int j = 0; j < numFeatures; j++) {
                long fCount = featClassCounts.getOrDefault(j + "\t" + label, 0L);
                int vocabSize = vocabByFeature.get(j).size();
                logProb += Math.log((fCount + 1.0) / (cCount + vocabSize));
            }

            if (logProb > bestLogProb) {
                bestLogProb = logProb;
                bestClass = label;
            }
        }

        if (bestClass != null) {
            context.write(NullWritable.get(), new Text(bestClass));
        }
    }
}
