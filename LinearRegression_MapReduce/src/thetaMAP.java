import java.io.IOException;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

/**
 * Accumulates partial batch gradient descent updates {@code (y - h(x)) * x_i}
 * and the local sample count per mapper split.
 */
public class thetaMAP extends Mapper<LongWritable, Text, Text, Text> {

    private int numParams;
    private double[] theta;
    private double[] gradSums;
    private long sampleCount;

    @Override
    public void setup(Context context) {
        Configuration conf = context.getConfiguration();
        this.numParams = conf.getInt("num_params", 0);
        this.theta = new double[this.numParams];
        this.gradSums = new double[this.numParams];
        this.sampleCount = 0L;
        for (int i = 0; i < this.numParams; i++) {
            this.theta[i] = conf.getDouble("theta" + i, 0.0);
        }
    }

    @Override
    public void map(LongWritable key, Text value, Context context) throws IOException {
        String line = value.toString().trim();
        if (line.isEmpty()) {
            return;
        }
        String[] tok = line.split(",");
        int expectedParams = tok.length; // (features) + bias term == (features + y)
        if (this.numParams == 0) {
            this.numParams = expectedParams;
            this.theta = new double[this.numParams];
            this.gradSums = new double[this.numParams];
            Configuration conf = context.getConfiguration();
            for (int i = 0; i < this.numParams; i++) {
                this.theta[i] = conf.getDouble("theta" + i, 0.0);
            }
        } else if (expectedParams != this.numParams) {
            throw new IOException("Expected " + (this.numParams - 1) + " features + target, got line: " + line);
        }

        double[] x = new double[this.numParams];
        x[0] = 1.0;
        double hTheta = this.theta[0];
        for (int i = 1; i < this.numParams; i++) {
            x[i] = Double.parseDouble(tok[i - 1].trim());
            hTheta += x[i] * this.theta[i];
        }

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
            context.write(new Text("theta" + i), new Text(this.gradSums[i] + "," + this.sampleCount));
        }
    }
}
