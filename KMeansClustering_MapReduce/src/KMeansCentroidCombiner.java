import java.io.IOException;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

/**
 * Combiner that sums coordinate vectors and point counts per centroid key,
 * preserving exact weighted averages when passed to {@link KMeansCentroidCalculationReduce}.
 */
public class KMeansCentroidCombiner extends Reducer<Text, Text, Text, Text> {

    /** Accumulates weighted coordinate sums and total point count from {@code "x,y,...|w"} entries. */
    static final class VectorAccumulator {
        double[] sums;
        long count;

        void addAll(Iterable<Text> values) {
            for (Text val : values) {
                String[] parts = val.toString().split("\\|");
                String[] coords = parts[0].split(",");
                long weight = parts.length > 1 ? Long.parseLong(parts[1]) : 1L;
                if (this.sums == null) {
                    this.sums = new double[coords.length];
                }
                for (int d = 0; d < coords.length; d++) {
                    this.sums[d] += Double.parseDouble(coords[d]);
                }
                this.count += weight;
            }
        }

        boolean isEmpty() {
            return this.sums == null || this.count == 0L;
        }
    }

    @Override
    public void reduce(Text key, Iterable<Text> values, Context context)
            throws IOException, InterruptedException {
        VectorAccumulator acc = new VectorAccumulator();
        acc.addAll(values);
        if (!acc.isEmpty()) {
            context.write(key, new Text(KMeansCentroidCalculationMap.formatVector(acc.sums) + "|" + acc.count));
        }
    }
}
