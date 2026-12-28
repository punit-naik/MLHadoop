import static org.junit.Assert.assertEquals;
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

public class KMeansClusteringTest {

    @Rule
    public TemporaryFolder tmp = new TemporaryFolder();

    private Configuration localConf() {
        Configuration conf = new Configuration();
        conf.set("mapreduce.framework.name", "local");
        conf.set("fs.defaultFS", "file:///");
        return conf;
    }

    @Test
    public void clusters3DPointsWithUnevenSplits() throws Exception {
        File input = tmp.newFile("points_3d.txt");
        Files.write(input.toPath(), List.of(
                "0,0,0|2,2,2|1,1,1",
                "100,100,100|102,102,102"
        ), StandardCharsets.UTF_8);

        File seedAndOut = tmp.newFile("centroids_seed.txt");
        Files.write(seedAndOut.toPath(), List.of(
                "0,0,0\t5,5,5",
                "0,0,0\t90,90,90"
        ), StandardCharsets.UTF_8);

        Configuration conf = localConf();
        conf.setLong("mapreduce.input.fileinputformat.split.maxsize", 20L);

        List<double[]> centers = KMeansCentroidCalculationDriver_ClassificationDriver.run(
                conf, 2, 3, new Path(input.toURI()), new Path(seedAndOut.toURI()), 20);
        centers.sort((a, b) -> Double.compare(a[0], b[0]));

        assertEquals(1.0, centers.get(0)[0], 1e-4);
        assertEquals(1.0, centers.get(0)[1], 1e-4);
        assertEquals(1.0, centers.get(0)[2], 1e-4);
        assertEquals(101.0, centers.get(1)[0], 1e-4);
        assertEquals(101.0, centers.get(1)[1], 1e-4);
        assertEquals(101.0, centers.get(1)[2], 1e-4);

        List<String> classified = Files.readAllLines(new File(seedAndOut, "part-r-00000").toPath(),
                StandardCharsets.UTF_8);
        assertEquals(5, classified.size());
    }

    @Test
    public void convergenceUsesEuclideanDistanceNotCancelingSum() {
        List<double[]> oldC = List.of(new double[]{0.0, 0.0});
        List<double[]> newC = List.of(new double[]{1.0, -1.0});
        assertFalse(KMeansCentroidCalculationDriver_ClassificationDriver.hasConverged(oldC, newC, 2, 0.0002));
        assertTrue(KMeansCentroidCalculationDriver_ClassificationDriver.hasConverged(oldC, oldC, 2, 0.0002));
    }
}
