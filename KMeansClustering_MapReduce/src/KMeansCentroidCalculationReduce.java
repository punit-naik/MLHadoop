import java.io.IOException;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

/**
 * Computes the exact weighted mean vector for each centroid across arbitrary dimensions.
 */
public class KMeansCentroidCalculationReduce extends Reducer<Text, Text, Text, Text> {

    @Override
    public void reduce(Text key, Iterable<Text> values, Context context)
            throws IOException, InterruptedException {
        double[] sums = null;
        long count = 0L;

        for (Text val : values) {
            String[] parts = val.toString().split("\\|");
            String[] coords = parts[0].split(",");
            long w = parts.length > 1 ? Long.parseLong(parts[1]) : 1L;
            if (sums == null) {
                sums = new double[coords.length];
            }
            for (int d = 0; d < coords.length; d++) {
                sums[d] += Double.parseDouble(coords[d]);
            }
            count += w;
        }

        if (sums == null || count == 0) {
            return;
        }
        double[] mean = new double[sums.length];
        for (int d = 0; d < sums.length; d++) {
            mean[d] = sums[d] / count;
        }
        context.write(key, new Text(KMeansCentroidCalculationMap.formatVector(mean)));
    }
}
