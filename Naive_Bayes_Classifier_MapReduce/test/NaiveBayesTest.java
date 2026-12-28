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

public class NaiveBayesTest {

    @Rule
    public TemporaryFolder tmp = new TemporaryFolder();

    private Configuration localConf() {
        Configuration conf = new Configuration();
        conf.set("mapreduce.framework.name", "local");
        conf.set("fs.defaultFS", "file:///");
        return conf;
    }

    @Test
    public void classifiesSampleAcrossMultipleSplits() throws Exception {
        Configuration conf = localConf();
        conf.setLong("mapreduce.input.fileinputformat.split.maxsize", 35L);
        File input = new File("input/1.txt");
        File out = new File(tmp.getRoot(), "nbc_out");

        assertTrue(NBCDriver.run(conf, "Near,Yes,Yes", new Path(input.toURI()), new Path(out.toURI())));
        List<String> lines = Files.readAllLines(new File(out, "part-r-00000").toPath(), StandardCharsets.UTF_8);
        assertEquals(List.of("Party"), lines);
    }

    @Test
    public void appliesLaplaceSmoothingForUnseenFeatureValues() throws Exception {
        File input = tmp.newFile("nbc_unseen.txt");
        Files.write(input.toPath(), List.of(
                "Sunny,Hot,No",
                "Sunny,Mild,No",
                "Overcast,Hot,Yes",
                "Overcast,Cool,Yes",
                "Rain,Cool,Yes"
        ), StandardCharsets.UTF_8);
        File out = new File(tmp.getRoot(), "nbc_unseen_out");

        // "Snow" never appears in training; smoothing must still pick higher-prior class "Yes".
        assertTrue(NBCDriver.run(localConf(), "Snow,Cool", new Path(input.toURI()), new Path(out.toURI())));
        List<String> lines = Files.readAllLines(new File(out, "part-r-00000").toPath(), StandardCharsets.UTF_8);
        assertEquals(List.of("Yes"), lines);
    }
}
