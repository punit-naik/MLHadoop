import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class MutualFriendsTest {

    @Rule
    public TemporaryFolder tmp = new TemporaryFolder();

    private Configuration localConf() {
        Configuration conf = new Configuration();
        conf.set("mapreduce.framework.name", "local");
        conf.set("fs.defaultFS", "file:///");
        return conf;
    }

    @Test
    public void computesMutualFriendsAcrossMultipleSplits() throws Exception {
        Configuration conf = localConf();
        conf.setLong("mapreduce.input.fileinputformat.split.maxsize", 30L);
        File out = new File(tmp.getRoot(), "mf_out");

        assertTrue(MF_Driver.run(conf, new Path(new File("input/in.txt.txt").toURI()), new Path(out.toURI())));

        Map<String, String> result = new HashMap<>();
        for (String line : Files.readAllLines(new File(out, "part-r-00000").toPath(), StandardCharsets.UTF_8)) {
            String[] kv = line.split("\t", 2);
            result.put(kv[0], kv[1]);
        }
        assertEquals("300,400|2", result.get("100,200"));
        assertEquals("200,400,500|3", result.get("100,300"));
        assertEquals("100,300|2", result.get("200,400"));
        assertEquals("null", result.get("100,600"));
    }

    @Test
    public void helperDoesNotMutateInputLists() {
        TreeMap<String, ArrayList<String>> friends = new TreeMap<>();
        friends.put("1", new ArrayList<>(List.of("2", "3", "4")));
        friends.put("2", new ArrayList<>(List.of("1", "3")));
        friends.put("3", new ArrayList<>(List.of("1", "4")));

        TreeMap<String, ArrayList<String>> mutual = new gen_mutual_friends_matrix().generate(friends);
        assertEquals(List.of("3"), mutual.get("1,2"));
        assertEquals(List.of("4"), mutual.get("1,3"));
        assertEquals(List.of("2", "3", "4"), friends.get("1"));
    }
}
