import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URI;
import java.nio.charset.StandardCharsets;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

/**
 * Accumulates partial batch gradient descent updates for logistic regression
 * using a numerically stable sigmoid activation {@code 1 / (1 + exp(-theta^T x))}.
 *
 * <p>Current parameters {@code theta} are loaded once from the distributed cache
 * in {@link #setup(Context)}, and only one summary record per parameter is emitted
 * in {@link #cleanup(Context)}.
 */
public class thetaMAP extends Mapper<LongWritable, Text, Text, Text> {

    private int numParams;
    private double[] theta;
    private double[] gradSums;
    private long sampleCount;
    private final Text outKey = new Text();
    private final Text outVal = new Text();

    static double sigmoid(double z) {
        if (z >= 0) {
            double ez = Math.exp(-z);
            return 1.0 / (1.0 + ez);
        }
        double ez = Math.exp(z);
        return ez / (1.0 + ez);
    }

    @Override
    public void setup(Context context) throws IOException {
        Configuration conf = context.getConfiguration();
        this.numParams = conf.getInt("num_params", 0);
        this.sampleCount = 0L;
        if (this.numParams > 0) {
            this.theta = loadTheta(context, conf, this.numParams);
            this.gradSums = new double[this.numParams];
        }
    }

    private static double[] loadTheta(Context context, Configuration conf, int numParams) throws IOException {
        double[] values = new double[numParams];
        URI[] cacheFiles = context.getCacheFiles();
        if (cacheFiles != null && cacheFiles.length > 0) {
            try (InputStream in = Driver.openCacheFile(cacheFiles[0], conf);
                 BufferedReader br = new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
                String line;
                while ((line = br.readLine()) != null) {
                    String trimmed = line.trim();
                    if (trimmed.isEmpty()) {
                        continue;
                    }
                    String[] parts = trimmed.split("\t");
                    if (parts.length == 2 && parts[0].startsWith("theta")) {
                        int idx = Integer.parseInt(parts[0].substring("theta".length()));
                        values[idx] = Double.parseDouble(parts[1]);
                    }
                }
            }
            return values;
        }
        for (int i = 0; i < numParams; i++) {
            values[i] = conf.getDouble("theta" + i, 0.0);
        }
        return values;
    }

    @Override
    public void map(LongWritable key, Text value, Context context) throws IOException {
        String line = value.toString().trim();
        if (line.isEmpty()) {
            return;
        }
        String[] tok = line.split(",");
        int expectedParams = tok.length;
        if (this.numParams == 0) {
            this.numParams = expectedParams;
            this.theta = loadTheta(context, context.getConfiguration(), this.numParams);
            this.gradSums = new double[this.numParams];
        } else if (expectedParams != this.numParams) {
            throw new IOException("Expected " + (this.numParams - 1) + " features + label, got line: " + line);
        }

        double[] x = new double[this.numParams];
        x[0] = 1.0;
        double z = this.theta[0];
        for (int i = 1; i < this.numParams; i++) {
            x[i] = Double.parseDouble(tok[i - 1].trim());
            z += x[i] * this.theta[i];
        }

        double hTheta = sigmoid(z);
        double y = Double.parseDouble(tok[tok.length - 1].trim());
        double error = y - hTheta;
        for (int i = 0; i < this.numParams; i++) {
            this.gradSums[i] += error * x[i];
        }
        this.sampleCount++;
    }

    @Override
    public void cleanup(Context context) throws IOException, InterruptedException {
        if (this.sampleCount == 0) {
            return;
        }
        for (int i = 0; i < this.numParams; i++) {
            this.outKey.set("theta" + i);
            this.outVal.set(this.gradSums[i] + "," + this.sampleCount);
            context.write(this.outKey, this.outVal);
        }
    }
}
