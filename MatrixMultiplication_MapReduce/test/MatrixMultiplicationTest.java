import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.HashMap;
import java.util.Map;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class MatrixMultiplicationTest {

    @Rule
    public TemporaryFolder tmp = new TemporaryFolder();

    private Configuration localConf() {
        Configuration conf = new Configuration();
        conf.set("mapreduce.framework.name", "local");
        conf.set("fs.defaultFS", "file:///");
        return conf;
    }

    @Test
    public void multipliesSample3x3By3x2AcrossMultipleSplits() throws Exception {
        Configuration conf = localConf();
        conf.setLong("mapreduce.input.fileinputformat.split.maxsize", 20L);
        File out = new File(tmp.getRoot(), "matmul_out");

        assertTrue(MatMulDriver.run(conf, 3, 3, 2, new Path(new File("input/1.txt").toURI()), new Path(out.toURI())));

        Map<String, Double> c = new HashMap<>();
        for (String line : Files.readAllLines(new File(out, "part-r-00000").toPath(), StandardCharsets.UTF_8)) {
            String[] parts = line.split(",");
            c.put(parts[0] + "," + parts[1], Double.parseDouble(parts[2]));
        }

        // A = [[1,2,3],[3,4,5],[5,6,7]], B = [[2,3],[12,1],[4,4]]
        assertEquals(38.0, c.get("0,0"), 1e-9);
        assertEquals(17.0, c.get("0,1"), 1e-9);
        assertEquals(74.0, c.get("1,0"), 1e-9);
        assertEquals(33.0, c.get("1,1"), 1e-9);
        assertEquals(110.0, c.get("2,0"), 1e-9);
        assertEquals(49.0, c.get("2,1"), 1e-9);
    }
}
