import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class MBATest {

    @Rule
    public TemporaryFolder tmp = new TemporaryFolder();

    private Configuration localConf() {
        Configuration conf = new Configuration();
        conf.set("mapreduce.framework.name", "local");
        conf.set("fs.defaultFS", "file:///");
        return conf;
    }

    @Test
    public void countsAllCombinationsAcrossMultipleSplitsWithoutCombinerLoss() throws Exception {
        File input = tmp.newFile("baskets.txt");
        Files.write(input.toPath(), List.of(
                "apple,banana,cherry",
                "apple,cherry,date"
        ), StandardCharsets.UTF_8);
        File out = new File(tmp.getRoot(), "mba_out");

        Configuration conf = localConf();
        conf.setLong("mapreduce.input.fileinputformat.split.maxsize", 20L);

        assertTrue(MBA_Driver.run(conf, new Path(input.toURI()), new Path(out.toURI()), 2, 2));

        Map<String, Integer> counts = new HashMap<>();
        for (String line : Files.readAllLines(new File(out, "part-r-00000").toPath(), StandardCharsets.UTF_8)) {
            String[] kv = line.split("\t");
            counts.put(kv[0], Integer.parseInt(kv[1]));
        }
        // Non-adjacent pair (apple,cherry) occurs once in EACH split -> global count 2.
        assertEquals(Map.of("apple,cherry", 2), counts);
    }

    @Test
    public void runsOnSampleInput() throws Exception {
        File out = new File(tmp.getRoot(), "mba_sample_out");
        assertTrue(MBA_Driver.run(localConf(), new Path(new File("input/in.txt.txt").toURI()),
                new Path(out.toURI()), 2, 2));
        Map<String, Integer> counts = new HashMap<>();
        for (String line : Files.readAllLines(new File(out, "part-r-00000").toPath(), StandardCharsets.UTF_8)) {
            String[] kv = line.split("\t");
            counts.put(kv[0], Integer.parseInt(kv[1]));
        }
        assertEquals(Integer.valueOf(5), counts.get("bread,crackers"));
        assertEquals(Integer.valueOf(3), counts.get("butter,coke"));
        assertEquals(Integer.valueOf(2), counts.get("coffee,crackers"));
    }
}
