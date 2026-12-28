import static org.junit.Assert.assertFalse;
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

public class LogisticRegressionTest {

    @Rule
    public TemporaryFolder tmp = new TemporaryFolder();

    private Configuration localConf() {
        Configuration conf = new Configuration();
        conf.set("mapreduce.framework.name", "local");
        conf.set("fs.defaultFS", "file:///");
        return conf;
    }

    @Test
    public void separatesLinearlySeparableBinaryData() throws Exception {
        File input = tmp.newFile("binary.csv");
        Files.write(input.toPath(), List.of(
                "-3,0", "-2,0", "-1,0",
                "1,1", "2,1", "3,1"
        ), StandardCharsets.UTF_8);
        File output = new File(tmp.getRoot(), "logreg_out");

        double[] theta = Driver.run(localConf(), 1, 1.0, 15, new Path(input.toURI()), new Path(output.toURI()));
        assertFalse(Double.isNaN(theta[0]) || Double.isInfinite(theta[0]));
        assertTrue("Weight should be positive for positive correlation, got " + theta[1], theta[1] > 0.5);
        assertTrue(thetaMAP.sigmoid(theta[0] + theta[1] * (-2.0)) < 0.25);
        assertTrue(thetaMAP.sigmoid(theta[0] + theta[1] * 2.0) > 0.75);
    }

    @Test
    public void runsOnDiabetesSampleWithoutNaN() throws Exception {
        File input = new File("input/diabetes.txt");
        File output = new File(tmp.getRoot(), "diabetes_out");
        double[] theta = Driver.run(localConf(), 8, 0.0001, 3, new Path(input.toURI()), new Path(output.toURI()));
        for (double w : theta) {
            assertFalse("Expected finite weight, got NaN", Double.isNaN(w));
            assertFalse("Expected finite weight, got Infinity", Double.isInfinite(w));
        }
    }
}
