import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.DoubleWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

/**
 * Aggregates partial gradients and sample counts from all mappers and applies
 * a single exact batch gradient descent update for each parameter {@code theta_i}.
 */
public class thetaREDUCE extends Reducer<Text, Text, Text, DoubleWritable> {

    @Override
    public void reduce(Text key, Iterable<Text> values, Context context)
            throws IOException, InterruptedException {
        double totalGrad = 0.0;
        long totalCount = 0L;
        for (Text val : values) {
            String[] parts = val.toString().split(",");
            totalGrad += Double.parseDouble(parts[0]);
            totalCount += Long.parseLong(parts[1]);
        }
        if (totalCount == 0L) {
            return;
        }
        Configuration conf = context.getConfiguration();
        double alpha = conf.getDouble("alpha", 0.01);
        double currentTheta = conf.getDouble(key.toString(), 0.0);
        double updatedTheta = currentTheta + (alpha / totalCount) * totalGrad;
        context.write(key, new DoubleWritable(updatedTheta));
    }
}
