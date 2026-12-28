import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * Stateless ID3 decision tree builder using Shannon entropy and information gain.
 */
public class BuildTree {

    private BuildTree() {
    }

    /**
     * Builds an ID3 decision tree from CSV training rows (last column is the class label)
     * and returns deterministic rule mappings {@code conditionPath -> predictedLabel}.
     */
    public static LinkedHashMap<String, String> build(List<String> rawRows) {
        List<String[]> rows = new ArrayList<>();
        for (String line : rawRows) {
            if (line == null || line.trim().isEmpty()) {
                continue;
            }
            String[] cols = line.trim().split(",");
            if (cols.length >= 2) {
                for (int i = 0; i < cols.length; i++) {
                    cols[i] = cols[i].trim();
                }
                rows.add(cols);
            }
        }
        LinkedHashMap<String, String> rules = new LinkedHashMap<>();
        if (rows.isEmpty()) {
            return rules;
        }
        int numFeatures = rows.get(0).length - 1;
        Set<Integer> availableFeatures = new LinkedHashSet<>();
        for (int i = 0; i < numFeatures; i++) {
            availableFeatures.add(i);
        }
        buildRecursive(rows, availableFeatures, "", rules);
        return rules;
    }

    static double entropy(List<String[]> rows) {
        if (rows.isEmpty()) {
            return 0.0;
        }
        Map<String, Integer> counts = classCounts(rows);
        double total = rows.size();
        double ent = 0.0;
        for (int c : counts.values()) {
            double p = c / total;
            if (p > 0.0) {
                ent -= p * (Math.log(p) / Math.log(2.0));
            }
        }
        return ent;
    }

    static double informationGain(List<String[]> rows, int featureIdx) {
        double baseEntropy = entropy(rows);
        Map<String, List<String[]>> partitions = partitionByFeature(rows, featureIdx);
        double total = rows.size();
        double weightedEntropy = 0.0;
        for (List<String[]> subset : partitions.values()) {
            weightedEntropy += (subset.size() / total) * entropy(subset);
        }
        return baseEntropy - weightedEntropy;
    }

    private static void buildRecursive(List<String[]> rows,
                                       Set<Integer> availableFeatures,
                                       String path,
                                       LinkedHashMap<String, String> rules) {
        Map<String, Integer> counts = classCounts(rows);
        if (counts.size() == 1) {
            String soleLabel = counts.keySet().iterator().next();
            rules.put(path.isEmpty() ? "ALL" : path, soleLabel);
            return;
        }
        if (availableFeatures.isEmpty()) {
            rules.put(path.isEmpty() ? "ALL" : path, majorityLabel(counts));
            return;
        }

        int bestFeature = -1;
        double bestGain = Double.NEGATIVE_INFINITY;
        for (int featIdx : availableFeatures) {
            double gain = informationGain(rows, featIdx);
            if (gain > bestGain) {
                bestGain = gain;
                bestFeature = featIdx;
            }
        }

        if (bestFeature < 0 || bestGain <= 1e-12) {
            rules.put(path.isEmpty() ? "ALL" : path, majorityLabel(counts));
            return;
        }

        Set<Integer> remaining = new LinkedHashSet<>(availableFeatures);
        remaining.remove(bestFeature);

        Map<String, List<String[]>> partitions = partitionByFeature(rows, bestFeature);
        for (Map.Entry<String, List<String[]>> entry : partitions.entrySet()) {
            String condition = "f" + bestFeature + "=" + entry.getKey();
            String nextPath = path.isEmpty() ? condition : path + " & " + condition;
            buildRecursive(entry.getValue(), remaining, nextPath, rules);
        }
    }

    private static Map<String, Integer> classCounts(List<String[]> rows) {
        Map<String, Integer> counts = new TreeMap<>();
        for (String[] row : rows) {
            String label = row[row.length - 1];
            counts.merge(label, 1, Integer::sum);
        }
        return counts;
    }

    private static String majorityLabel(Map<String, Integer> counts) {
        String bestLabel = "";
        int bestCount = -1;
        for (Map.Entry<String, Integer> entry : counts.entrySet()) {
            if (entry.getValue() > bestCount) {
                bestCount = entry.getValue();
                bestLabel = entry.getKey();
            }
        }
        return bestLabel;
    }

    private static Map<String, List<String[]>> partitionByFeature(List<String[]> rows, int featureIdx) {
        Map<String, List<String[]>> partitions = new TreeMap<>();
        for (String[] row : rows) {
            partitions.computeIfAbsent(row[featureIdx], k -> new ArrayList<>()).add(row);
        }
        return partitions;
    }

    /** Predicts a class label for a CSV feature vector using the rule map from {@link #build(List)}. */
    public static String predict(Map<String, String> rules, String[] features) {
        for (Map.Entry<String, String> entry : rules.entrySet()) {
            String cond = entry.getKey();
            if ("ALL".equals(cond)) {
                return entry.getValue();
            }
            boolean matches = true;
            for (String clause : cond.split(" & ")) {
                String[] kv = clause.split("=", 2);
                int idx = Integer.parseInt(kv[0].substring(1));
                if (idx >= features.length || !features[idx].equals(kv[1])) {
                    matches = false;
                    break;
                }
            }
            if (matches) {
                return entry.getValue();
            }
        }
        return Collections.emptyMap().toString();
    }
}
