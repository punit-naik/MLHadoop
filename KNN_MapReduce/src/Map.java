import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

/**
 * Computes Euclidean distances between the query point and training records in the split,
 * emitting up to the local top-{@code k} closest {@code (distance, label)} candidates.
 */
public class Map extends Mapper<LongWritable, Text, Text, Text> {

    private static final Text GROUP_KEY = new Text("1");

    private double[] query;
    private int numFeatures;
    private int k;
    private List<Neighbor> neighbors;

    static final class Neighbor {
        final double distance;
        final String label;

        Neighbor(double distance, String label) {
            this.distance = distance;
            this.label = label;
        }
    }

    public static double euclideanDistance(double[] a, double[] b, int num) {
        double sum = 0.0;
        for (int i = 0; i < num; i++) {
            double diff = a[i] - b[i];
            sum += diff * diff;
        }
        return Math.sqrt(sum);
    }

    @Override
    public void setup(Context context) {
        Configuration conf = context.getConfiguration();
        this.numFeatures = conf.getInt("num_features", 1);
        this.k = conf.getInt("k", 3);
        this.query = new double[this.numFeatures];
        for (int i = 0; i < this.numFeatures; i++) {
            this.query[i] = conf.getDouble("feat" + i, 0.0);
        }
        this.neighbors = new ArrayList<>();
    }

    @Override
    public void map(LongWritable key, Text value, Context context) throws IOException {
        String line = value.toString().trim();
        if (line.isEmpty()) {
            return;
        }
        String[] parts = line.split("\\s+");
        if (parts.length < this.numFeatures + 1) {
            throw new IOException("Expected " + this.numFeatures + " features and label, got: " + line);
        }
        double[] candidate = new double[this.numFeatures];
        for (int i = 0; i < this.numFeatures; i++) {
            candidate[i] = Double.parseDouble(parts[i]);
        }
        String label = parts[this.numFeatures].replace("\"", "");
        double dist = euclideanDistance(this.query, candidate, this.numFeatures);
        this.neighbors.add(new Neighbor(dist, label));
    }

    @Override
    public void cleanup(Context context) throws IOException, InterruptedException {
        this.neighbors.sort(Comparator.comparingDouble(n -> n.distance));
        int limit = Math.min(this.k, this.neighbors.size());
        for (int i = 0; i < limit; i++) {
            Neighbor n = this.neighbors.get(i);
            context.write(GROUP_KEY, new Text(n.distance + "\t" + n.label));
        }
    }
}
