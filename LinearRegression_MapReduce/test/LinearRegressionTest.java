import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.List;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class LinearRegressionTest {

    @Rule
    public TemporaryFolder tmp = new TemporaryFolder();

    private Configuration localConf() {
        Configuration conf = new Configuration();
        conf.set("mapreduce.framework.name", "local");
        conf.set("fs.defaultFS", "file:///");
        return conf;
    }

    @Test
    public void fitsIdentityLineAcrossMultipleSplits() throws Exception {
        Configuration conf = localConf();
        conf.setLong("mapreduce.input.fileinputformat.split.maxsize", 10L);
        File input = new File("input/linear.txt");
        File output = new File(tmp.getRoot(), "linreg_out");

        double[] theta = Driver.run(conf, 1, 0.02, 40, new Path(input.toURI()), new Path(output.toURI()));
        assertEquals(2, theta.length);
        assertTrue("Slope should approach 1.0, got " + theta[1], Math.abs(theta[1] - 1.0) < 0.05);
        assertTrue("Intercept should approach 0.0, got " + theta[0], Math.abs(theta[0]) < 0.25);
    }

    @Test
    public void readsMoreThanTenThetaParametersByIndexNotLexOrder() throws Exception {
        File outDir = tmp.newFolder("theta_12");
        StringBuilder sb = new StringBuilder();
        // Intentionally write in lexicographic order: theta0, theta1, theta10, theta11, theta2, ...
        int[] order = {0, 1, 10, 11, 2, 3, 4, 5, 6, 7, 8, 9};
        for (int idx : order) {
            sb.append("theta").append(idx).append("\t").append(idx * 1.5).append("\n");
        }
        Files.writeString(new File(outDir, "part-r-00000").toPath(), sb.toString(), StandardCharsets.UTF_8);

        double[] theta = Driver.readTheta(new Path(outDir.toURI()), 12, localConf());
        for (int i = 0; i < 12; i++) {
            assertEquals(i * 1.5, theta[i], 1e-9);
        }
    }
}
