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

public class TopNTest {

    @Rule
    public TemporaryFolder tmp = new TemporaryFolder();

    private Configuration localConf() {
        Configuration conf = new Configuration();
        conf.set("mapreduce.framework.name", "local");
        conf.set("fs.defaultFS", "file:///");
        return conf;
    }

    @Test
    public void computesExactGlobalTopNWithoutDroppingCrossSplitKeys() throws Exception {
        File inputDir = tmp.newFolder("topn_in");
        // Key "MID" is never #1 in either split individually, yet has the highest global sum (18).
        Files.write(new File(inputDir, "s1.txt").toPath(), List.of("A,10", "MID,9", "X,1"), StandardCharsets.UTF_8);
        Files.write(new File(inputDir, "s2.txt").toPath(), List.of("B,11", "MID,9", "Y,2"), StandardCharsets.UTF_8);
        File out = new File(tmp.getRoot(), "topn_out");

        assertTrue(Top_N_Driver.run(localConf(), 2, new Path(inputDir.toURI()), new Path(out.toURI())));
        List<String> lines = Files.readAllLines(new File(out, "part-r-00000").toPath(), StandardCharsets.UTF_8);
        assertEquals(List.of("MID,18", "B,11"), lines);
    }

    @Test
    public void handlesEmptyInputAndSpecialCharactersInKeys() throws Exception {
        File empty = tmp.newFile("empty.txt");
        File outEmpty = new File(tmp.getRoot(), "out_empty");
        assertTrue(Top_N_Driver.run(localConf(), 5, new Path(empty.toURI()), new Path(outEmpty.toURI())));
        assertEquals(List.of(), Files.readAllLines(new File(outEmpty, "part-r-00000").toPath(), StandardCharsets.UTF_8));

        File special = tmp.newFile("special.txt");
        Files.write(special.toPath(), List.of("a=b,5", "c{d},7", "x,y,10"), StandardCharsets.UTF_8);
        File outSpecial = new File(tmp.getRoot(), "out_special");
        assertTrue(Top_N_Driver.run(localConf(), 2, new Path(special.toURI()), new Path(outSpecial.toURI())));
        assertEquals(List.of("x,y,10", "c{d},7"),
                Files.readAllLines(new File(outSpecial, "part-r-00000").toPath(), StandardCharsets.UTF_8));
    }
}
