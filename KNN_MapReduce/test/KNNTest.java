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

public class KNNTest {

    @Rule
    public TemporaryFolder tmp = new TemporaryFolder();

    private Configuration localConf() {
        Configuration conf = new Configuration();
        conf.set("mapreduce.framework.name", "local");
        conf.set("fs.defaultFS", "file:///");
        return conf;
    }

    @Test
    public void classifiesIrisSampleAcrossMultipleSplits() throws Exception {
        Configuration conf = localConf();
        conf.setLong("mapreduce.input.fileinputformat.split.maxsize", 80L);
        File query = new File("input/input_to_be_classified.txt");
        File train = new File("input/iris_training_data.txt");
        File out = new File(tmp.getRoot(), "knn_iris_out");

        assertTrue(Driver.run(conf, new Path(query.toURI()), "flower1", new Path(train.toURI()), new Path(out.toURI()), 3));
        List<String> lines = Files.readAllLines(new File(out, "part-r-00000").toPath(), StandardCharsets.UTF_8);
        assertEquals(List.of("flower1 belongs to the species of setosa"), lines);
    }

    @Test
    public void sortsDistancesNumericallyPreservesDigitsInLabelsAndBreaksTies() throws Exception {
        File query = tmp.newFile("q.txt");
        Files.writeString(query.toPath(), "0.0\n", StandardCharsets.UTF_8);
        File train = tmp.newFile("t.txt");
        // "10.0" vs "2.0" would sort wrong lexicographically; labels contain digits/dots.
        Files.write(train.toPath(), List.of(
                "10.0 \"class_10\"",
                "10.1 \"class_10\"",
                "2.0 \"class.2\"",
                "3.0 \"class_3\""
        ), StandardCharsets.UTF_8);
        File out = new File(tmp.getRoot(), "knn_tie_out");

        assertTrue(Driver.run(localConf(), new Path(query.toURI()), "sample", new Path(train.toURI()), new Path(out.toURI()), 3));
        List<String> lines = Files.readAllLines(new File(out, "part-r-00000").toPath(), StandardCharsets.UTF_8);
        assertEquals(List.of("sample belongs to the species of class.2"), lines);
    }

    @Test
    public void handlesSplitWithFewerThanKRecords() throws Exception {
        File query = tmp.newFile("q2.txt");
        Files.writeString(query.toPath(), "1.0 1.0\n", StandardCharsets.UTF_8);
        File train = tmp.newFile("t2.txt");
        Files.write(train.toPath(), List.of("1.1 1.1 alpha"), StandardCharsets.UTF_8);
        File out = new File(tmp.getRoot(), "knn_small_out");

        assertTrue(Driver.run(localConf(), new Path(query.toURI()), "item", new Path(train.toURI()), new Path(out.toURI()), 5));
        List<String> lines = Files.readAllLines(new File(out, "part-r-00000").toPath(), StandardCharsets.UTF_8);
        assertEquals(List.of("item belongs to the species of alpha"), lines);
    }
}
