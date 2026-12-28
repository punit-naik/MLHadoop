import java.io.IOException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

/**
 * Collects global sufficient statistics per input split for multinomial/categorical
 * Naive Bayes with Laplace (+1) smoothing.
 *
 * <p>Emitted records under key {@code 1}:
 * <ul>
 *   <li>{@code TOTAL\t<count>}</li>
 *   <li>{@code CLASS\t<label>\t<count>}</li>
 *   <li>{@code FEAT\t<featIdx>\t<label>\t<count>} (only when training value matches test input)</li>
 *   <li>{@code VOCAB\t<featIdx>\t<featVal>} (distinct observed values per feature for smoothing)</li>
 * </ul>
 */
public class NBCMap extends Mapper<LongWritable, Text, IntWritable, Text> {

    private static final IntWritable ONE = new IntWritable(1);

    private String[] testInput;
    private long totalRows;
    private Map<String, Long> classCounts;
    private Map<String, Long> featClassCounts;
    private Map<Integer, Set<String>> vocabByFeature;

    @Override
    public void setup(Context context) {
        String raw = context.getConfiguration().get("test_input", "");
        this.testInput = raw.split(",");
        for (int i = 0; i < this.testInput.length; i++) {
            this.testInput[i] = this.testInput[i].trim();
        }
        this.totalRows = 0L;
        this.classCounts = new HashMap<>();
        this.featClassCounts = new HashMap<>();
        this.vocabByFeature = new HashMap<>();
    }

    @Override
    public void map(LongWritable key, Text value, Context context) {
        String line = value.toString().trim();
        if (line.isEmpty()) {
            return;
        }
        String[] cols = line.split(",");
        if (cols.length < 2) {
            return;
        }
        String label = cols[cols.length - 1].trim();
        this.totalRows++;
        this.classCounts.merge(label, 1L, Long::sum);

        int numFeatures = cols.length - 1;
        for (int j = 0; j < numFeatures; j++) {
            String featVal = cols[j].trim();
            this.vocabByFeature.computeIfAbsent(j, k -> new HashSet<>()).add(featVal);
            if (j < this.testInput.length && featVal.equals(this.testInput[j])) {
                this.featClassCounts.merge(j + "\t" + label, 1L, Long::sum);
            }
        }
    }

    @Override
    public void cleanup(Context context) throws IOException, InterruptedException {
        if (this.totalRows == 0L) {
            return;
        }
        context.write(ONE, new Text("TOTAL\t" + this.totalRows));
        for (Map.Entry<String, Long> e : this.classCounts.entrySet()) {
            context.write(ONE, new Text("CLASS\t" + e.getKey() + "\t" + e.getValue()));
        }
        for (Map.Entry<String, Long> e : this.featClassCounts.entrySet()) {
            context.write(ONE, new Text("FEAT\t" + e.getKey() + "\t" + e.getValue()));
        }
        for (Map.Entry<Integer, Set<String>> e : this.vocabByFeature.entrySet()) {
            int featIdx = e.getKey();
            for (String v : e.getValue()) {
                context.write(ONE, new Text("VOCAB\t" + featIdx + "\t" + v));
            }
        }
    }
}
