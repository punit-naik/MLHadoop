package lu_decomposition;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.List;

import lu_decomposition.naive_gausssian.lud_driver;
import lu_decomposition.naive_gausssian.io.TextPair;
import lu_decomposition.naive_gausssian.io.TextPairPartitioner;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.Text;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class LegacyLUDecompositionTest {

    @Rule
    public TemporaryFolder tmp = new TemporaryFolder();

    private Configuration localConf() {
        Configuration conf = new Configuration();
        conf.set("mapreduce.framework.name", "local");
        conf.set("fs.defaultFS", "file:///");
        return conf;
    }

    private double[][] readMatrix(File partFile, int n) throws IOException {
        double[][] m = new double[n][n];
        List<String> lines = Files.readAllLines(partFile.toPath(), StandardCharsets.UTF_8);
        assertEquals(n, lines.size());
        for (int i = 0; i < n; i++) {
            String[] kv = lines.get(i).split("\t");
            assertEquals(i, Integer.parseInt(kv[0]));
            String[] vals = kv[1].split(",");
            for (int j = 0; j < n; j++) {
                m[i][j] = Double.parseDouble(vals[j]);
            }
        }
        return m;
    }

    @Test
    public void decomposes4x4MatrixAcrossMultipleSplitsWithoutDuplicateRows() throws Exception {
        double[][] a = {
                {1, 5, 0, 0},
                {2, 12, 5, 0},
                {0, 4, 13, 5},
                {0, 0, 6, 11}
        };
        Configuration conf = localConf();
        conf.setLong("mapreduce.input.fileinputformat.split.maxsize", 15L);

        File input = new File("input/test_input_4x4.txt");
        File out = new File(tmp.getRoot(), "legacy_out");

        assertTrue(lud_driver.run(conf, input.toURI().toString(), out.toURI().toString()));

        double[][] l = readMatrix(new File(out.getPath() + "-merged/lower/part-r-00000"), 4);
        double[][] u = readMatrix(new File(out.getPath() + "-merged/upper/part-r-00000"), 4);
        for (int i = 0; i < 4; i++) {
            for (int j = 0; j < 4; j++) {
                double sum = 0.0;
                for (int k = 0; k < 4; k++) {
                    sum += l[i][k] * u[k][j];
                }
                assertEquals(a[i][j], sum, 1e-9);
            }
        }
    }

    @Test
    public void textPairOrdersNumericallyAndPartitionsNonNegatively() {
        assertTrue(new TextPair("2", "").compareTo(new TextPair("10", "")) < 0);
        TextPairPartitioner p = new TextPairPartitioner();
        int idx = p.getPartition(new TextPair("row-negative-hash-AaAaBBBB", "0"), new Text("v"), 5);
        assertTrue(idx >= 0 && idx < 5);
    }
}
