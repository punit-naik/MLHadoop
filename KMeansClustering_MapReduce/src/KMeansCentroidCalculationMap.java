import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

/**
 * Assigns each {@code D}-dimensional point (multiple points separated by {@code |})
 * to its nearest centroid using Euclidean distance.
 */
public class KMeansCentroidCalculationMap extends Mapper<LongWritable, Text, Text, Text> {

    private int noc;
    private int dimension;
    private List<double[]> centers;
    private boolean classifyMode;

    public static double euclideanDistance(double[] a, double[] b, int dim) {
        double sum = 0.0;
        for (int i = 0; i < dim; i++) {
            double diff = a[i] - b[i];
            sum += diff * diff;
        }
        return Math.sqrt(sum);
    }

    static String formatVector(double[] vec) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < vec.length; i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append(vec[i]);
        }
        return sb.toString();
    }

    @Override
    public void setup(Context context) {
        Configuration conf = context.getConfiguration();
        this.noc = conf.getInt("noc", 0);
        this.dimension = conf.getInt("dimension", 0);
        this.classifyMode = conf.getBoolean("classify_mode", false);
        this.centers = new ArrayList<>(this.noc);

        for (int c = 0; c < this.noc; c++) {
            double[] center = new double[this.dimension];
            for (int d = 0; d < this.dimension; d++) {
                center[d] = conf.getDouble("c" + (c * this.dimension + d), 0.0);
            }
            this.centers.add(center);
        }
    }

    @Override
    public void map(LongWritable key, Text value, Context context) throws IOException, InterruptedException {
        String line = value.toString().trim();
        if (line.isEmpty()) {
            return;
        }
        String[] points = line.split("\\|");
        for (String rawPoint : points) {
            if (rawPoint.trim().isEmpty()) {
                continue;
            }
            String[] coords = rawPoint.trim().split(",");
            if (coords.length != this.dimension) {
                throw new IOException("Expected " + this.dimension + " coordinates, got point: " + rawPoint);
            }
            double[] point = new double[this.dimension];
            for (int d = 0; d < this.dimension; d++) {
                point[d] = Double.parseDouble(coords[d].trim());
            }

            int bestIdx = 0;
            double bestDist = Double.POSITIVE_INFINITY;
            for (int c = 0; c < this.centers.size(); c++) {
                double dist = euclideanDistance(point, this.centers.get(c), this.dimension);
                if (dist < bestDist) {
                    bestDist = dist;
                    bestIdx = c;
                }
            }

            String centerKey = formatVector(this.centers.get(bestIdx));
            String pointVal = formatVector(point);
            if (this.classifyMode) {
                context.write(new Text(centerKey), new Text(pointVal));
            } else {
                // Append "|1" count so combiners/reducers compute exact weighted means.
                context.write(new Text(centerKey), new Text(pointVal + "|1"));
            }
        }
    }
}
