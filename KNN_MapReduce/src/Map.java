import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.PriorityQueue;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

/**
 * Computes Euclidean distances between the query point and training records in the split,
 * maintaining a bounded max-heap of size {@code k} so memory stays {@code O(k)} and runtime
 * stays {@code O(M log k)} regardless of split size.
 */
public class Map extends Mapper<LongWritable, Text, Text, Text> {

    private static final Text GROUP_KEY = new Text("1");

    private double[] query;
    private int numFeatures;
    private int k;
    private PriorityQueue<Neighbor> topK;
    private final Text outVal = new Text();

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
    public void setup(Context context) throws IOException {
        Configuration conf = context.getConfiguration();
        this.numFeatures = conf.getInt("num_features", 1);
        this.k = conf.getInt("k", 3);
        this.query = loadQuery(context, conf, this.numFeatures);
        // Max-heap by distance: peek() is always the farthest among the current top-k.
        this.topK = new PriorityQueue<>(Math.max(1, this.k + 1),
                Comparator.comparingDouble((Neighbor n) -> n.distance).reversed());
    }

    private static double[] loadQuery(Context context, Configuration conf, int numFeatures) throws IOException {
        URI[] cacheFiles = context.getCacheFiles();
        if (cacheFiles != null && cacheFiles.length > 0) {
            try (InputStream in = Driver.openCacheFile(cacheFiles[0], conf);
                 BufferedReader br = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
                String line;
                while ((line = br.readLine()) != null) {
                    String trimmed = line.trim();
                    if (!trimmed.isEmpty()) {
                        String[] feat = trimmed.split("\\s+");
                        double[] vec = new double[feat.length];
                        for (int i = 0; i < feat.length; i++) {
                            vec[i] = Double.parseDouble(feat[i]);
                        }
                        return vec;
                    }
                }
            }
        }
        double[] vec = new double[numFeatures];
        for (int i = 0; i < numFeatures; i++) {
            vec[i] = conf.getDouble("feat" + i, 0.0);
        }
        return vec;
    }

    @Override
    public void map(LongWritable key, Text value, Context context) throws IOException {
        String line = value.toString().trim();
        if (line.isEmpty() || this.k <= 0) {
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

        if (this.topK.size() < this.k) {
            this.topK.offer(new Neighbor(dist, label));
        } else if (dist < this.topK.peek().distance) {
            this.topK.poll();
            this.topK.offer(new Neighbor(dist, label));
        }
    }

    @Override
    public void cleanup(Context context) throws IOException, InterruptedException {
        List<Neighbor> ordered = new ArrayList<>(this.topK);
        ordered.sort(Comparator.comparingDouble(n -> n.distance));
        for (Neighbor n : ordered) {
            this.outVal.set(n.distance + "\t" + n.label);
            context.write(GROUP_KEY, this.outVal);
        }
        this.topK.clear();
    }
}
