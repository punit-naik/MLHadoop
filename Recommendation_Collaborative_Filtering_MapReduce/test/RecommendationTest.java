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

public class RecommendationTest {

    @Rule
    public TemporaryFolder tmp = new TemporaryFolder();

    private Configuration localConf() {
        Configuration conf = new Configuration();
        conf.set("mapreduce.framework.name", "local");
        conf.set("fs.defaultFS", "file:///");
        return conf;
    }

    @Test
    public void recommendsHighestScoringUnratedItemAcrossMultipleSplits() throws Exception {
        Configuration conf = localConf();
        conf.setLong("mapreduce.input.fileinputformat.split.maxsize", 40L);
        File input = new File("input/recommendation.txt");
        File midOut = new File(tmp.getRoot(), "rec_mid");
        File finalOut = new File(tmp.getRoot(), "rec_final");

        assertTrue(RecDriver.run(conf, new Path(input.toURI()), new Path(midOut.toURI()), new Path(finalOut.toURI())));

        Map<String, String> recs = new HashMap<>();
        for (String line : Files.readAllLines(new File(finalOut, "part-r-00000").toPath(), StandardCharsets.UTF_8)) {
            String[] kv = line.split("\t", 2);
            recs.put(kv[0], kv[1]);
        }
        assertTrue("Expected recommendation for user 1", recs.containsKey("1"));
        String[] user1Rec = recs.get("1").split(",");
        int recommendedItem = Integer.parseInt(user1Rec[0]);
        assertTrue("User 1 already rated items 101-103", recommendedItem >= 104);
    }

    @Test
    public void finalMapComparesScoreNotItemId() {
        assertTrue(FinalMap.isBetter(10.0, 2, 5.0, 100));
        assertTrue(FinalMap.isBetter(5.0, 2, 5.0, 100));
    }

    @Test
    public void coOccurrenceMatrixIsOrderIndependentAndExact() {
        List<String> ratings = List.of(
                "2,10,5.0",
                "1,10,4.0",
                "2,2,3.0",
                "1,2,2.0"
        );
        Map<String, Integer> coOc = new get_co_oc_mat().get(ratings, ratings.size());
        assertEquals(Integer.valueOf(2), coOc.get("2,2"));
        assertEquals(Integer.valueOf(2), coOc.get("10,10"));
        assertEquals(Integer.valueOf(2), coOc.get("2,10"));
        assertEquals(Integer.valueOf(2), coOc.get("10,2"));
    }
}
