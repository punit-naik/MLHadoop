import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class DecisionTreeID3Test {

    @Rule
    public TemporaryFolder tmp = new TemporaryFolder();

    private Configuration localConf() {
        Configuration conf = new Configuration();
        conf.set("mapreduce.framework.name", "local");
        conf.set("fs.defaultFS", "file:///");
        return conf;
    }

    @Test
    public void buildsAccurateID3TreeAcrossMultipleSplits() throws Exception {
        Configuration conf = localConf();
        conf.setLong("mapreduce.input.fileinputformat.split.maxsize", 35L);
        File input = new File("input/1.txt");
        File out = new File(tmp.getRoot(), "id3_out");

        assertTrue(DT_ID3_Driver.run(conf, new Path(input.toURI()), new Path(out.toURI())));

        List<String> lines = Files.readAllLines(new File(out, "part-r-00000").toPath(), StandardCharsets.UTF_8);
        Map<String, String> rules = new LinkedHashMap<>();
        for (String line : lines) {
            String[] kv = line.split("\t", 2);
            rules.put(kv[0], kv[1]);
        }

        // Verify tree classifies the sample training rows correctly.
        for (String row : Files.readAllLines(input.toPath(), StandardCharsets.UTF_8)) {
            if (row.trim().isEmpty()) {
                continue;
            }
            String[] cols = row.trim().split(",");
            String expected = cols[cols.length - 1];
            assertEquals("Misclassified row: " + row, expected, BuildTree.predict(rules, cols));
        }
    }

    @Test
    public void handlesRepeatedCallsWithoutStaticStateLeakage() {
        List<String> a = List.of("Yes,A", "Yes,A", "No,B");
        List<String> b = List.of("Red,X", "Blue,Y", "Blue,Y", "Blue,Y");
        assertEquals("A", BuildTree.build(a).get("f0=Yes"));
        assertEquals("B", BuildTree.build(a).get("f0=No"));
        assertEquals("X", BuildTree.build(b).get("f0=Red"));
        assertEquals("Y", BuildTree.build(b).get("f0=Blue"));
    }

    @Test
    public void handlesPureAndMajorityLeaves() {
        assertEquals("ALL", BuildTree.build(List.of("a,b,Yes", "c,d,Yes")).keySet().iterator().next());
        assertEquals("Yes", BuildTree.build(List.of("a,Yes", "a,Yes", "a,No")).get("ALL"));
    }
}
