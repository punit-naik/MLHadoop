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
        KMeansCentroidCombiner.VectorAccumulator acc = new KMeansCentroidCombiner.VectorAccumulator();
        acc.addAll(values);
        if (acc.isEmpty()) {
            return;
        }
        double[] mean = new double[acc.sums.length];
        for (int d = 0; d < acc.sums.length; d++) {
            mean[d] = acc.sums[d] / acc.count;
        }
        context.write(key, new Text(KMeansCentroidCalculationMap.formatVector(mean)));
    }
}
