package lud;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;

import lud.io.TextPair;
import lud.io.TextPairPartitioner;
import lud.naiveGaussian.lud_driver;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class LUDecompositionTest {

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
        assertEquals("Unexpected row count in " + partFile, n, lines.size());
        for (int i = 0; i < n; i++) {
            String[] kv = lines.get(i).split("\t");
            assertEquals("Expected numerically sorted row index at line " + i, i, Integer.parseInt(kv[0]));
            String[] vals = kv[1].split(",");
            assertEquals(n, vals.length);
            for (int j = 0; j < n; j++) {
                m[i][j] = Double.parseDouble(vals[j]);
            }
        }
        return m;
    }

    private void assertLUProduct(double[][] a, double[][] l, double[][] u, double eps) {
        int n = a.length;
        for (int i = 0; i < n; i++) {
            assertEquals("L diagonal should be 1 at " + i, 1.0, l[i][i], eps);
            for (int j = i + 1; j < n; j++) {
                assertEquals("L upper entry should be 0 at " + i + "," + j, 0.0, l[i][j], eps);
            }
            for (int j = 0; j < i; j++) {
                assertEquals("U lower entry should be 0 at " + i + "," + j, 0.0, u[i][j], eps);
            }
            for (int j = 0; j < n; j++) {
                double sum = 0.0;
                for (int k = 0; k < n; k++) {
                    sum += l[i][k] * u[k][j];
                }
                assertEquals("Mismatch in (L*U)[" + i + "," + j + "]", a[i][j], sum, eps);
            }
        }
    }

    @Test
    public void decomposes4x4SampleMatrix() throws Exception {
        double[][] a = {
                {1, 5, 0, 0},
                {2, 12, 5, 0},
                {0, 4, 13, 5},
                {0, 0, 6, 11}
        };
        File input = new File("input/test_input_4x4.txt");
        File out = new File(tmp.getRoot(), "out_4x4");

        assertTrue(lud_driver.run(localConf(), new Path(input.toURI()), new Path(out.toURI())));

        double[][] l = readMatrix(new File(out, "LU_Components/L/part-r-00000"), 4);
        double[][] u = readMatrix(new File(out, "LU_Components/U/part-r-00000"), 4);
        assertLUProduct(a, l, u, 1e-9);
        assertFalse("Expected tmp-pivots to be cleaned up by default", new File(out, "tmp-pivots").exists());
        assertFalse("Expected tmp-run-0 to be cleaned up by default", new File(out, "tmp-run-0").exists());
    }

    @Test
    public void preservesIntermediatesWhenConfigured() throws Exception {
        File input = new File("input/test_input_4x4.txt");
        File out = new File(tmp.getRoot(), "out_keep");
        Configuration conf = localConf();
        conf.setBoolean(lud_driver.KEEP_INTERMEDIATES_KEY, true);

        assertTrue(lud_driver.run(conf, new Path(input.toURI()), new Path(out.toURI())));
        assertTrue(new File(out, "tmp-pivots").exists());
        assertTrue(new File(out, "tmp-run-0").exists());
    }

    @Test
    public void decomposes12x12DiagonallyDominantMatrixAcrossMultipleSplits() throws Exception {
        int n = 12;
        double[][] a = new double[n][n];
        List<String> lines = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            StringBuilder row = new StringBuilder();
            for (int j = 0; j < n; j++) {
                a[i][j] = (i == j) ? 20.0 + i : ((i + j) % 3 == 0 ? 1.5 : -0.5);
                if (j > 0) {
                    row.append(',');
                }
                row.append(a[i][j]);
            }
            lines.add(i + "\t" + row);
        }

        File input = tmp.newFile("matrix_12x12.txt");
        Files.write(input.toPath(), lines, StandardCharsets.UTF_8);
        File out = new File(tmp.getRoot(), "out_12x12");

        Configuration conf = localConf();
        conf.setLong("mapreduce.input.fileinputformat.split.maxsize", 80L);

        assertTrue(lud_driver.run(conf, new Path(input.toURI()), new Path(out.toURI())));

        double[][] l = readMatrix(new File(out, "LU_Components/L/part-r-00000"), n);
        double[][] u = readMatrix(new File(out, "LU_Components/U/part-r-00000"), n);
        assertLUProduct(a, l, u, 1e-8);
    }

    @Test
    public void decomposes1x1Matrix() throws Exception {
        double[][] a = {{7.5}};
        File input = tmp.newFile("matrix_1x1.txt");
        Files.write(input.toPath(), List.of("0\t7.5"), StandardCharsets.UTF_8);
        File out = new File(tmp.getRoot(), "out_1x1");

        assertTrue(lud_driver.run(localConf(), new Path(input.toURI()), new Path(out.toURI())));

        double[][] l = readMatrix(new File(out, "LU_Components/L/part-r-00000"), 1);
        double[][] u = readMatrix(new File(out, "LU_Components/U/part-r-00000"), 1);
        assertLUProduct(a, l, u, 1e-9);
    }

    @Test(expected = ArithmeticException.class)
    public void rejectsZeroPivotMatrix() throws Exception {
        File input = tmp.newFile("zero_pivot.txt");
        Files.write(input.toPath(), List.of("0\t0,1", "1\t1,2"), StandardCharsets.UTF_8);
        File out = new File(tmp.getRoot(), "out_zero");
        lud_driver.run(localConf(), new Path(input.toURI()), new Path(out.toURI()));
    }

    @Test
    public void textPairOrdersNumericallyAndPartitionsNonNegatively() {
        assertTrue(new TextPair("2", "").compareTo(new TextPair("10", "")) < 0);
        assertTrue(new TextPair("3", "2").compareTo(new TextPair("3", "10")) < 0);

        TextPairPartitioner partitioner = new TextPairPartitioner();
        for (String key : List.of("0", "1", "10", "100", "row-negative-hash-AaAaBBBB")) {
            int p = partitioner.getPartition(new TextPair(key, "0"), new Text("v"), 7);
            assertTrue("Partition must be in [0, 7), got " + p, p >= 0 && p < 7);
        }
    }
}
